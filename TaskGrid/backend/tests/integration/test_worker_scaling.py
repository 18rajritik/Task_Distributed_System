"""Dynamic registry, routing and draining tests."""

from datetime import timedelta
from threading import Event
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import mongomock
import pytest
from celery import Celery
from fastapi import HTTPException
from fastapi.testclient import TestClient

from backend import database
from backend.api import internal_workers
from backend.config import Settings
from backend.main import create_app
from backend.models.heartbeat import ActiveAttempt, Heartbeat, WorkerRegistration
from backend.tests.integration.test_dispatcher import scheduler, submit
from backend.utils.datetime_utils import utc_now
from backend.workers import run
from backend.workers.celery_app import (
    WorkerSettings,
    queue_for_worker,
    validate_remote_settings,
)


@pytest.fixture
def db():
    return mongomock.MongoClient(tz_aware=True).taskgrid


def worker(worker_id="laptop2", queue="laptop2.tasks", started=None):
    return WorkerRegistration(
        worker_id=worker_id,
        instance_id=uuid4(),
        hostname=worker_id,
        queue_name=queue,
        concurrency=1,
        started_at=started or utc_now(),
        supported_task_types=["fibonacci"],
    )


def test_existing_scheduler_discovers_worker_while_tasks_are_pending(db):
    producer = Mock()
    engine = scheduler(db, producer)
    task_id = submit(db)
    engine.tick(Event())
    producer.send_task.assert_not_called()
    new = worker()
    internal_workers.register(db, new)
    engine.tick(Event())
    assert db.tasks.find_one({"task_id": task_id})["assigned_worker"] == new.worker_id
    assert producer.send_task.call_args.kwargs["queue"].name == new.queue_name


def test_dynamic_queue_routes_with_missing_queue_creation_disabled():
    settings = WorkerSettings(_env_file=None, worker_queue="branch.four")
    assert settings.queues[-1] == "branch.four"
    producer = Celery("test-dynamic-route", broker="memory://")
    producer.conf.task_create_missing_queues = False
    queue = queue_for_worker(settings.worker_queue)
    producer.send_task("test-routed-task", args=[1], queue=queue, ignore_result=True)
    with (
        producer.connection_for_read() as connection,
        connection.SimpleQueue(queue) as consumer,
    ):
        delivery = consumer.get(timeout=1)
        assert delivery.headers["task"] == "test-routed-task"
        delivery.ack()
    producer.close()


def test_active_duplicate_id_and_duplicate_queue_are_rejected(db):
    first = worker(started=utc_now() - timedelta(seconds=1))
    second = worker()
    internal_workers.register(db, first)
    with pytest.raises(HTTPException) as duplicate:
        internal_workers.register(db, second)
    assert duplicate.value.status_code == 423
    with pytest.raises(HTTPException) as queue_conflict:
        internal_workers.register(db, worker(worker_id="laptop3"))
    assert queue_conflict.value.status_code == 409
    with pytest.raises(HTTPException) as instance_conflict:
        internal_workers.register(
            db,
            worker("laptop3", "third.queue").model_copy(
                update={"instance_id": first.instance_id}
            ),
        )
    assert instance_conflict.value.status_code == 409
    assert db.workers.find_one()["instance_id"] == str(first.instance_id)


def test_restart_after_expiry_and_stale_registration(db):
    first = worker(started=utc_now() - timedelta(minutes=1))
    second = worker()
    internal_workers.register(db, first)
    db.workers.update_one(
        {}, {"$set": {"last_heartbeat": utc_now() - timedelta(seconds=16)}}
    )
    internal_workers.register(db, second)
    assert db.workers.find_one()["instance_id"] == str(second.instance_id)
    with pytest.raises(HTTPException) as late:
        internal_workers.register(db, first)
    assert late.value.status_code == 409


def test_draining_preserves_running_lease_releases_queued_work_and_deregisters_idle_worker(
    db,
    monkeypatch,
):
    monkeypatch.setattr(database, "create_client", lambda _: db.client)
    member = worker()
    internal_workers.register(db, member)
    settings = Settings(_env_file=None)
    headers = {
        "Authorization": "Bearer " + settings.internal_api_key.get_secret_value()
    }
    identity = {"worker_id": member.worker_id, "instance_id": str(member.instance_id)}
    queued, running = str(uuid4()), str(uuid4())
    attempt = str(uuid4())
    expiry = utc_now() + timedelta(seconds=5)
    for task_id, status in [(queued, "queued"), (running, "running")]:
        db.tasks.insert_one(
            {
                "task_id": task_id,
                "status": status,
                "attempt_id": attempt if status == "running" else str(uuid4()),
                "assigned_worker": member.worker_id,
                "dispatch": {"instance_id": str(member.instance_id)},
                "lease_expires_at": expiry,
                "retry_count": 0,
            }
        )
    pulse = Heartbeat(
        **identity,
        active_tasks=1,
        completed_tasks=0,
        failed_tasks=0,
        uptime_seconds=5,
        active_attempts=[ActiveAttempt(task_id=running, attempt_id=attempt)],
    )
    internal_workers.heartbeat(db, pulse, 60)
    assert db.workers.find_one()["status"] == "busy"
    with TestClient(create_app(settings)) as http:
        route = "/internal/v1/workers/"
        assert (
            http.post(route + "drain", headers=headers, json=identity).status_code
            == 204
        )
        assert db.tasks.find_one({"task_id": queued})["status"] == "retrying"
        assert db.tasks.find_one({"task_id": queued})["retry_count"] == 0
        assert db.tasks.find_one({"task_id": running})["status"] == "running"
        assert (
            http.post(
                route + "heartbeat", headers=headers, json=pulse.model_dump(mode="json")
            ).status_code
            == 204
        )
        assert db.workers.find_one()["status"] == "draining"
        assert db.tasks.find_one({"task_id": running})["lease_expires_at"] > expiry
        engine = scheduler(db, Mock())
        assert not engine._workers(utc_now() - timedelta(seconds=15))
        assert (
            http.post(route + "offline", headers=headers, json=identity).status_code
            == 204
        )
        assert db.workers.find_one()["status"] == "offline"
        idle = worker("idle", "idle.tasks")
        internal_workers.register(db, idle)
        idle_identity = {
            "worker_id": idle.worker_id,
            "instance_id": str(idle.instance_id),
        }
        assert (
            http.post(
                route + "offline", headers=headers, json=idle_identity
            ).status_code
            == 204
        )
        assert not engine._workers(utc_now() - timedelta(seconds=15))


def test_remote_workers_require_verified_tls_and_credentials():
    remote = WorkerSettings(_env_file=None, worker_remote=True)
    endpoints = {
        "app_env": "production",
        "internal_api_key": "test-only-abcdefghijklmnopqrstuvwxyz",
        "worker_registry_url": "https://api.example.test",
        "redis_url": "rediss://worker:secret@redis.example.test/0?ssl_cert_reqs=required",
        "celery_result_backend": "rediss://worker:secret@redis.example.test/1?ssl_cert_reqs=required",
        "mongo_uri": "mongodb://worker:secret@mongo.example.test/taskgrid?tls=true",
    }
    validate_remote_settings(Settings(_env_file=None, **endpoints), remote)
    for key, value in [
        ("worker_registry_url", "http://api.example.test"),
        ("redis_url", "rediss://worker:secret@redis.example.test/0?ssl_cert_reqs=none"),
        (
            "mongo_uri",
            "mongodb://worker:secret@mongo.example.test/taskgrid?tls=true&tlsInsecure=true",
        ),
    ]:
        with pytest.raises(ValueError):
            validate_remote_settings(
                Settings(_env_file=None, **(endpoints | {key: value})), remote
            )


def test_worker_launcher_registers_before_opening_its_consumer(monkeypatch):
    calls = []
    registration = worker()
    control = Mock()
    control.register.side_effect = lambda value: calls.append(
        ("register", value.instance_id)
    )
    control.offline.side_effect = lambda value: calls.append(
        ("offline", value.instance_id)
    )
    monkeypatch.setattr(run.heartbeat, "initialize_identity", Mock())
    monkeypatch.setattr(run.heartbeat, "worker_registration", lambda: registration)
    monkeypatch.setattr(run.heartbeat, "registry_http", MagicMock())
    monkeypatch.setattr(run.registry, "RegistrationClient", lambda _: control)
    monkeypatch.setattr(run.signal, "signal", Mock())
    monkeypatch.setattr(
        run.app, "worker_main", lambda _: calls.append(("consume", None))
    )
    run.main()
    assert calls == [
        ("register", registration.instance_id),
        ("consume", None),
        ("offline", registration.instance_id),
    ]
