"""Worker heartbeat transport, ownership, lease and resource tests."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import httpx
import mongomock
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from backend import database
from backend.api import internal_workers as server
from backend.config import Settings
from backend.constants import TaskType
from backend.main import create_app
from backend.models.heartbeat import ActiveAttempt, Heartbeat, WorkerRegistration
from backend.scheduler.engine import Scheduler
from backend.workers import heartbeat, monitoring, registry

NOW = datetime(2026, 12, 5, tzinfo=UTC)


def registration(*, offset=0):
    return WorkerRegistration(
        worker_id="worker1",
        instance_id=uuid4(),
        hostname="worker1",
        queue_name="worker1",
        concurrency=2,
        started_at=NOW + timedelta(seconds=offset),
        supported_task_types=[TaskType.DELAY],
    )


def pulse(worker, **fields):
    return Heartbeat(
        worker_id=worker.worker_id,
        instance_id=worker.instance_id,
        active_tasks=0,
        completed_tasks=1,
        failed_tasks=0,
        uptime_seconds=15,
        active_attempts=[],
    ).model_copy(update=fields)


@pytest.fixture
def db(monkeypatch):
    client = mongomock.MongoClient(tz_aware=True)
    monkeypatch.setattr(server, "utc_now", lambda: NOW)
    return client.taskgrid


def test_backend_receipt_time_and_idempotent_registration(db):
    worker = registration(offset=-60)
    server.register(db, worker)
    server.heartbeat(db, pulse(worker, cpu_usage=25.0), 60)
    server.register(db, worker)
    record = db.workers.find_one({"worker_id": worker.worker_id})
    assert record["last_heartbeat"] == NOW
    assert record["registered_at"] == NOW
    assert record["completed_tasks"] == 1
    assert record["cpu_usage"] == 25
    assert record["queued_tasks"] is None


def test_delayed_worker_becomes_ineligible_until_heartbeat(db, monkeypatch):
    worker = registration()
    server.register(db, worker)
    scheduler = Scheduler(db, Settings(_env_file=None), Mock())
    assert scheduler._workers(NOW - timedelta(seconds=15))
    assert not scheduler._workers(NOW + timedelta(seconds=1))
    monkeypatch.setattr(server, "utc_now", lambda: NOW + timedelta(seconds=16))
    server.heartbeat(db, pulse(worker), 60)
    assert scheduler._workers(NOW + timedelta(seconds=1))


def test_worker_restart_fences_stale_registration_and_heartbeat(db):
    old, new = registration(offset=-10), registration()
    server.register(db, old)
    db.workers.update_one({}, {"$set": {"status": "offline"}})
    server.register(db, new)
    with pytest.raises(HTTPException, match="superseded") as error:
        server.register(db, old)
    assert error.value.status_code == 409
    with pytest.raises(HTTPException) as error:
        server.heartbeat(db, pulse(old), 60)
    assert error.value.status_code == 409
    assert db.workers.find_one()["instance_id"] == str(new.instance_id)


def test_long_running_work_renews_only_live_running_owned_attempts(db, monkeypatch):
    worker = registration()
    server.register(db, worker)
    expiry = NOW + timedelta(seconds=12)
    attempts = [ActiveAttempt(task_id=uuid4(), attempt_id=uuid4()) for _ in range(4)]
    wrong_instance = str(uuid4())
    for attempt, status, owner, lease in zip(
        attempts,
        ["running", "running", "queued", "running"],
        [
            str(worker.instance_id),
            wrong_instance,
            str(worker.instance_id),
            str(worker.instance_id),
        ],
        [expiry, expiry, expiry, NOW - timedelta(seconds=1)],
        strict=True,
    ):
        db.tasks.insert_one(
            {
                "task_id": str(attempt.task_id),
                "attempt_id": str(attempt.attempt_id),
                "assigned_worker": worker.worker_id,
                "status": status,
                "lease_expires_at": lease,
                "dispatch": {"instance_id": owner},
            }
        )
    for seconds in (0, 30, 55):
        monkeypatch.setattr(
            server, "utc_now", lambda seconds=seconds: NOW + timedelta(seconds=seconds)
        )
        server.heartbeat(
            db, pulse(worker, active_tasks=1, active_attempts=[attempts[0]]), 60
        )
    server.heartbeat(db, pulse(worker, active_attempts=attempts[1:3]), 60)
    server.heartbeat(db, pulse(worker, active_attempts=[attempts[3]]), 60)
    result = [
        db.tasks.find_one({"task_id": str(a.task_id)})["lease_expires_at"]
        for a in attempts
    ]
    assert result == [
        NOW + timedelta(seconds=115),
        expiry,
        expiry,
        NOW - timedelta(seconds=1),
    ]


def test_http_authentication_and_shutdown(db, monkeypatch):
    monkeypatch.setattr(database, "create_client", lambda _: db.client)
    settings = Settings(_env_file=None)
    worker = registration()
    token = settings.internal_api_key.get_secret_value()
    with TestClient(create_app(settings)) as http:
        prefix = "/internal/v1/workers/"
        assert (
            http.post(
                prefix + "register", json=worker.model_dump(mode="json")
            ).status_code
            == 401
        )
        headers = {"Authorization": f"Bearer {token}"}
        assert (
            http.post(
                prefix + "register",
                headers=headers,
                json=worker.model_dump(mode="json"),
            ).status_code
            == 204
        )
        assert (
            http.post(
                prefix + "heartbeat",
                headers=headers,
                json=pulse(worker).model_dump(mode="json"),
            ).status_code
            == 204
        )
        identity = pulse(worker).model_dump(
            mode="json", include={"worker_id", "instance_id"}
        )
        assert (
            http.post(prefix + "offline", headers=headers, json=identity).status_code
            == 204
        )
        assert (
            http.post(
                prefix + "heartbeat",
                headers=headers,
                json=pulse(worker).model_dump(mode="json"),
            ).status_code
            == 409
        )


def test_interrupted_network_retries_with_backoff_and_same_identity(monkeypatch):
    worker = registration()
    clock = [0.0]
    waits = []
    stop = Mock()

    def wait(seconds):
        waits.append(seconds)
        clock[0] += seconds

    stop.wait.side_effect = wait
    finished = [False]
    stop.is_set.side_effect = lambda: finished[0]
    monkeypatch.setattr(heartbeat, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        heartbeat, "ProcessMonitor", lambda: Mock(sample=monitoring.ResourceSample)
    )
    monkeypatch.setattr(heartbeat, "active_executions", lambda: ([], 0))
    client = Mock()
    client.register.side_effect = [
        httpx.ConnectError("down"),
        registry.TemporaryFailure(),
        None,
    ]
    client.send.side_effect = lambda _: finished.__setitem__(0, True)
    heartbeat.run_heartbeat(stop, worker, 0, client, 5, 5, 7)
    assert waits == [1, 2]
    assert [call.args[0].instance_id for call in client.register.call_args_list] == [
        worker.instance_id
    ] * 3
    client.offline.assert_called_once_with(worker)


def test_process_metrics_use_container_limits_and_report_unknown_without_limit(
    monkeypatch,
):
    root = Mock(pid=1)
    child = Mock(pid=2)
    root.children.return_value = [child]
    root.cpu_affinity.return_value = [0, 1, 2, 3]
    root.cpu_percent.return_value = 20
    child.cpu_percent.return_value = 30
    root.memory_info.return_value = SimpleNamespace(rss=100)
    child.memory_info.return_value = SimpleNamespace(rss=200)
    monkeypatch.setattr(monitoring.psutil, "Process", lambda: root)
    monkeypatch.setattr(monitoring, "_cpu_quota", lambda: 1.0)
    monkeypatch.setattr(monitoring, "_memory_limit", lambda: None)
    monitor = monitoring.ProcessMonitor()
    assert monitor.sample().cpu_usage is None
    sample = monitor.sample()
    assert sample.cpu_usage == 50
    assert sample.memory_rss_bytes == 300
    assert sample.memory_usage is None
    monkeypatch.setattr(monitoring, "_memory_limit", lambda: 1000)
    assert monitor.sample().memory_usage == 30
