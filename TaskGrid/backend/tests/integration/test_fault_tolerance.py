"""Lease recovery integration checks and an opt-in real Compose crash test."""

import json
import os
import subprocess
from datetime import timedelta
from pathlib import Path
from threading import Event
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pytest

from backend.api.internal_workers import heartbeat
from backend.constants import TaskType
from backend.models.heartbeat import Heartbeat
from backend.scheduler.base import runnable_tasks
from backend.services.fault_tolerance import (
    failure_outcome,
    recover_expired,
    suspect_workers,
)
from backend.tests.integration import test_dispatcher
from backend.tests.integration.test_dispatcher import register, scheduler, submit
from backend.utils.datetime_utils import utc_now
from backend.workers import tasks as execution

database = test_dispatcher.db


def test_suspected_worker_can_reconnect_without_losing_live_attempt(database):
    db = database
    now = utc_now()
    worker = register(db, heartbeat=now - timedelta(seconds=20))
    task_id = submit(db)
    producer = Mock()
    service = scheduler(db, producer)
    assigned = service.dispatcher.reserve(
        next(runnable_tasks(db.tasks)), worker, now=now
    )
    service.tick(Event())
    stored = db.workers.find_one({"worker_id": worker.worker_id})
    assert stored["offline_reason"] == "heartbeat_timeout"
    assert stored["health_events"][-1]["kind"] == "worker_suspected_offline"
    assert (
        db.tasks.find_one({"task_id": task_id})["attempt_id"] == assigned["attempt_id"]
    )
    producer.send_task.assert_not_called()
    heartbeat(
        db,
        Heartbeat(
            worker_id=worker.worker_id,
            instance_id=worker.instance_id,
            active_tasks=0,
            completed_tasks=0,
            failed_tasks=0,
            uptime_seconds=30,
            active_attempts=[],
        ),
        60,
    )
    assert db.workers.find_one()["health_events"][-1]["kind"] == "worker_reconnected"
    service.tick(Event())
    assert producer.send_task.call_args.kwargs["task_id"] == assigned["attempt_id"]


def test_recovery_is_idempotent_and_reassigns_after_backoff(database):
    db = database
    now = utc_now()
    lost = register(db, worker_id="worker2", heartbeat=now - timedelta(minutes=2))
    healthy = register(db)
    task_id = submit(db)
    service = scheduler(db, Mock())
    expired = service.dispatcher.reserve(
        next(runnable_tasks(db.tasks)),
        lost,
        now=now - timedelta(seconds=61),
    )
    suspect_workers(db, now=now, cutoff=now - timedelta(seconds=15), limit=10)
    recover_expired(db.tasks, now=now, limit=10)
    recover_expired(db.tasks, now=now, limit=10)
    waiting = db.tasks.find_one({"task_id": task_id})
    assert waiting["retry_count"] == 1
    assert waiting["retry_not_before"] == waiting["updated_at"] + timedelta(seconds=2)
    assert waiting["attempt_id"] is None
    assert list(runnable_tasks(db.tasks, now=now)) == []
    timestamp = now + timedelta(seconds=3)
    candidate = next(runnable_tasks(db.tasks, now=timestamp))
    replacement = service.dispatcher.reserve(candidate, healthy, now=timestamp)
    assert replacement["assigned_worker"] == healthy.worker_id
    assert replacement["attempt_id"] != expired["attempt_id"]
    assert [entry["kind"] for entry in replacement["scheduling_events"]] == [
        "reserved",
        "lease_expired",
        "recovery_initiated",
        "reassigned",
    ]


def test_retry_budget_backoff_and_permanent_failure():
    now = utc_now()
    for count, seconds in enumerate((2, 4, 8)):
        outcome = failure_outcome(
            {"retry_count": count, "max_retries": 9},
            now=now,
            error="timeout",
            retryable=True,
        )
        assert outcome["status"] == "retrying"
        assert outcome["retry_not_before"] == now + timedelta(seconds=seconds)
    failed = failure_outcome(
        {"retry_count": 3, "max_retries": 9},
        now=now,
        error="timeout",
        retryable=True,
    )
    invalid = failure_outcome(
        {"retry_count": 0, "max_retries": 3},
        now=now,
        error="validation",
        retryable=False,
    )
    for outcome in (failed, invalid):
        assert outcome["status"] == "failed"
        assert outcome["retry_not_before"] is None
        assert "retry_count" not in outcome


def test_stale_completion_is_audited_without_retry(monkeypatch):
    client = MagicMock()
    db_client = client.__enter__.return_value["taskgrid"]
    task_id, attempt_id = str(uuid4()), str(uuid4())
    monkeypatch.setattr(execution, "create_client", lambda _: client)
    db_client.tasks.find_one.return_value = {"payload": {"n": 8}}
    db_client.tasks.find_one_and_update.return_value = {
        "payload": {"n": 8},
        "created_at": utc_now(),
        "retry_count": 0,
        "max_retries": 3,
    }
    db_client.tasks.update_one.return_value.modified_count = 0
    execution.execute_attempt.run(
        task_id, attempt_id, "worker1", TaskType.FIBONACCI.value, {"n": 8}
    )
    query = db_client.tasks.update_one.call_args.args[0]
    assert query["attempt_id"] == attempt_id and query["assigned_worker"] == "worker1"
    assert query["status"] == "running" and "$expr" in query
    assert (
        db_client.execution_logs.insert_one.call_args.args[0]["event"]
        == "stale_result_rejected"
    )


def test_persisted_invalid_payload_fails_without_automatic_retry(monkeypatch):
    client = MagicMock()
    records = client.__enter__.return_value["taskgrid"].tasks
    payload = {"n": -1}
    records.find_one.return_value = {"payload": payload}
    records.find_one_and_update.return_value = {
        "payload": payload,
        "created_at": utc_now(),
        "retry_count": 0,
        "max_retries": 3,
    }
    compute = Mock()
    monkeypatch.setattr(execution, "create_client", lambda _: client)
    monkeypatch.setattr(execution, "execute", compute)
    execution.execute_attempt.run(
        str(uuid4()), str(uuid4()), "worker1", "fibonacci", payload
    )
    compute.assert_not_called()
    fields = records.update_one.call_args.args[1]["$set"]
    assert fields["status"] == "failed"
    assert fields["retry_not_before"] is None
    assert "retry_count" not in fields


@pytest.mark.skipif(
    os.getenv("TASKGRID_LIVE_TEST") != "1", reason="requires a Docker daemon"
)
def test_compose_worker_crash_and_duplicate_delivery():
    """Use a disposable stack with real Redis, MongoDB, Celery, API and scheduler."""
    project = f"taskgridft{uuid4().hex[:10]}"
    root = Path(__file__).resolve().parents[3]
    env = {
        **os.environ,
        "MONGO_URI": "mongodb://mongo:27017",
        "MONGO_DB_NAME": "taskgrid",
        "REDIS_URL": "redis://redis:6379/0",
        "CELERY_RESULT_BACKEND": "redis://redis:6379/1",
        "REDIS_PASSWORD": "",
        "WORKER_REGISTRY_URL": "http://api:8000",
        "HEARTBEAT_INTERVAL_SECONDS": "2",
        "MONITORING_INTERVAL_SECONDS": "2",
        "WORKER_TIMEOUT_SECONDS": "7",
        "TASK_LEASE_SECONDS": "26",
        "CELERY_SOFT_TIME_LIMIT": "22",
        "CELERY_TIME_LIMIT": "25",
        **{
            f"WORKER{i}_{key}": value
            for i in (1, 2, 3)
            for key, value in (
                ("ID", f"worker{i}"),
                ("QUEUE", f"worker{i}"),
                ("CONCURRENCY", "1"),
            )
        },
    }

    def compose(*args, script=None, timeout=60, check=True):
        return subprocess.run(
            ["docker", "compose", "-p", project, *args],
            cwd=root,
            env=env,
            input=script,
            text=True,
            capture_output=True,
            timeout=timeout,
            check=check,
        ).stdout

    def app_command(script, timeout=60):
        return compose(
            "exec", "-T", "scheduler", "python", "-", script=script, timeout=timeout
        )

    prelude = """from datetime import timedelta
from time import monotonic, sleep
from backend.config import get_settings
from backend.database import create_client
from backend.utils.datetime_utils import utc_now
from backend.workers.celery_app import app
settings = get_settings()
db = create_client(settings)[settings.mongo_db_name]
"""
    task_id, attempt_id = str(uuid4()), str(uuid4())
    try:
        compose("up", "-d", "--build", "--wait", "--wait-timeout", "120", timeout=600)
        app_command(
            prelude
            + f"""
deadline = monotonic() + 25
while monotonic() < deadline:
    workers = list(db.workers.find({{"status": "online"}}))
    if len(workers) == 3:
        break
    sleep(0.2)
else:
    raise RuntimeError("Workers did not register")
worker = next(worker for worker in workers if worker["worker_id"] == "worker2")
now = utc_now()
db.tasks.insert_one({{
    "task_id": {task_id!r}, "attempt_id": {attempt_id!r}, "priority": 3,
    "task_type": "delay", "payload": {{"milliseconds": 20000}}, "status": "queued",
    "assigned_worker": "worker2", "created_at": now, "queued_at": now, "updated_at": now,
    "lease_expires_at": now + timedelta(seconds=26), "retry_count": 0, "max_retries": 3,
    "dispatch": {{"state": "pending", "queue": "worker2", "instance_id": worker["instance_id"]}},
}})
deadline = monotonic() + 12
while monotonic() < deadline:
    if db.tasks.find_one({{"task_id": {task_id!r}}})["status"] == "running":
        break
    sleep(0.1)
else:
    raise RuntimeError("worker2 did not begin the attempt")
"""
        )
        compose("kill", "worker2")
        result = app_command(
            prelude
            + f"""
import json
deadline = monotonic() + 75
while monotonic() < deadline:
    doc = db.tasks.find_one({{"task_id": {task_id!r}}})
    if doc["status"] == "completed":
        print(json.dumps({{"worker": doc["assigned_worker"], "attempt": doc["attempt_id"],
                          "retry_count": doc["retry_count"],
                          "events": [event["kind"] for event in doc["scheduling_events"]]}}))
        break
    sleep(0.3)
else:
    raise RuntimeError("Attempt was not recovered")
""",
            timeout=85,
        )
        result = json.loads(result)
        assert result["worker"] in {"worker1", "worker3"}
        assert result["attempt"] != attempt_id and result["retry_count"] == 1
        assert {"lease_expired", "recovery_initiated", "reassigned"} <= set(
            result["events"]
        )
        compose("start", "worker2")
        app_command(
            prelude
            + f"""
deadline = monotonic() + 20
while monotonic() < deadline:
    worker = db.workers.find_one({{"worker_id": "worker2", "status": "online",
                                  "health_events.kind": "worker_reconnected"}})
    if worker:
        break
    sleep(0.2)
else:
    raise RuntimeError("worker2 did not reconnect")
for attempt, worker in [({attempt_id!r}, "worker2"), ({result["attempt"]!r}, {result["worker"]!r})]:
    app.send_task("taskgrid.execute_attempt", queue=worker,
                  args=[{task_id!r}, attempt, worker, "delay", {{"milliseconds": 20000}}])
    app.send_task("taskgrid.worker_probe", queue=worker).get(timeout=12)
doc = db.tasks.find_one({{"task_id": {task_id!r}}})
assert len(doc["execution_events"]) == 1
assert doc["result"] == {{"milliseconds": 20000}}
"""
        )
    finally:
        compose("down", "--volumes", "--remove-orphans", timeout=120, check=False)
