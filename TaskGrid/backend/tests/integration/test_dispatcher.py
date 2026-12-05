"""Dispatch workflow against MongoDB or its test double, with injected broker faults."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Event
from unittest.mock import Mock
from uuid import uuid4

import mongomock
import pytest
from kombu.exceptions import OperationalError
from pymongo import MongoClient
from pymongo.errors import AutoReconnect

from backend.config import Settings
from backend.constants import TaskStatus, TaskType
from backend.database import ensure_indexes
from backend.models.task import TaskRecord
from backend.models.worker import WorkerRecord
from backend.scheduler.base import runnable_tasks
from backend.scheduler.dispatcher import BrokerUnavailable, Dispatcher
from backend.scheduler.engine import Scheduler
from backend.utils.datetime_utils import utc_now
from backend.workers import tasks as worker_tasks


@pytest.fixture
def db():
    uri = os.getenv("TASKGRID_TEST_MONGO_URI")
    client = (
        MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=3000)
        if uri
        else mongomock.MongoClient(tz_aware=True)
    )
    name = f"taskgrid_dispatch_test_{uuid4().hex}"
    try:
        database = client[name]
        ensure_indexes(database)
        yield database
    finally:
        client.drop_database(name)
        client.close()


def submit(db, *, kind=TaskType.FIBONACCI, payload=None, batch_id=None, max_retries=3):
    task = TaskRecord(
        task_id=uuid4(),
        task_type=kind,
        payload={"n": 8} if payload is None else payload,
        batch_id=batch_id,
        max_retries=max_retries,
    )
    record = task.model_dump(mode="json")
    record["created_at"] = task.created_at
    record["updated_at"] = task.updated_at
    db.tasks.insert_one(record)
    return record["task_id"]


def register(
    db, *, worker_id="worker1", status="online", concurrency=1, heartbeat=None
):
    worker = WorkerRecord(
        worker_id=worker_id,
        instance_id=uuid4(),
        hostname=worker_id,
        queue_name=worker_id,
        concurrency=concurrency,
        supported_task_types=[TaskType.FIBONACCI],
        status=status,
        last_heartbeat=heartbeat or utc_now(),
    )
    record = worker.model_dump(mode="json")
    record["last_heartbeat"] = worker.last_heartbeat
    record["registered_at"] = worker.registered_at
    db.workers.insert_one(record)
    return worker


def scheduler(db, producer):
    settings = Settings(_env_file=None)
    return Scheduler(
        db, settings, Dispatcher(db.tasks, producer, settings.task_lease_seconds)
    )


def test_restart_recovers_reservation_before_publish(db):
    worker = register(db)
    task_id = submit(db)
    producer = Mock()
    first = scheduler(db, producer)
    candidate = next(iter(runnable_tasks(db.tasks)))
    assigned = first.dispatcher.reserve(candidate, worker, now=utc_now())
    producer.send_task.assert_not_called()
    scheduler(db, producer).tick(Event())
    record = db.tasks.find_one({"task_id": task_id})
    assert record["attempt_id"] == assigned["attempt_id"]
    assert record["dispatch"]["state"] == "published"
    assert [event["kind"] for event in record["scheduling_events"]] == [
        "reserved",
        "published",
    ]
    assert producer.send_task.call_args.kwargs["queue"].name == "worker1"


def test_redis_outage_keeps_outbox_and_capacity(db):
    register(db)
    first = submit(db)
    second = submit(db)
    db.tasks.update_one(
        {"task_id": first}, {"$set": {"created_at": utc_now() - timedelta(seconds=1)}}
    )
    producer = Mock()
    producer.send_task.side_effect = OperationalError("redis unavailable")
    with pytest.raises(BrokerUnavailable):
        scheduler(db, producer).tick(Event())
    assigned = db.tasks.find_one({"task_id": first})
    assert assigned["status"] == "queued"
    assert assigned["dispatch"]["state"] == "pending"
    producer.send_task.side_effect = None
    scheduler(db, producer).tick(Event())
    assert producer.send_task.call_args.kwargs["task_id"] == assigned["attempt_id"]
    assert db.tasks.find_one({"task_id": second})["status"] == "pending"


def test_publish_then_lost_confirmation_reuses_celery_id(db, monkeypatch):
    register(db)
    task_id = submit(db)
    producer = Mock()
    first = scheduler(db, producer)
    with monkeypatch.context() as patch:
        patch.setattr(
            first.dispatcher.tasks, "update_one", Mock(side_effect=AutoReconnect())
        )
        with pytest.raises(AutoReconnect):
            first.tick(Event())
    scheduler(db, producer).tick(Event())
    assert producer.send_task.call_count == 2
    first_call, second_call = producer.send_task.call_args_list
    assert first_call == second_call
    record = db.tasks.find_one({"task_id": task_id})
    assert record["dispatch"]["state"] == "published"
    assert record["retry_count"] == 0
    if os.getenv("TASKGRID_TEST_MONGO_URI"):
        monkeypatch.setattr(
            worker_tasks,
            "create_client",
            lambda _: MongoClient(
                os.environ["TASKGRID_TEST_MONGO_URI"],
                tz_aware=True,
            ),
        )
        monkeypatch.setattr(
            worker_tasks,
            "get_settings",
            lambda: Settings(
                _env_file=None,
                mongo_db_name=db.name,
            ),
        )
        worker_tasks.execute_attempt.run(*first_call.kwargs["args"])
        worker_tasks.execute_attempt.run(*second_call.kwargs["args"])
        completed = db.tasks.find_one({"task_id": task_id})
        assert completed["result"] == 21
        assert len(completed["execution_events"]) == 1


def test_failure_before_reservation_leaves_pending(db, monkeypatch):
    worker = register(db)
    task_id = submit(db)
    producer = Mock()
    dispatcher = scheduler(db, producer).dispatcher
    candidate = next(iter(runnable_tasks(db.tasks)))
    with monkeypatch.context() as patch:
        patch.setattr(
            dispatcher.tasks, "find_one_and_update", Mock(side_effect=AutoReconnect())
        )
        with pytest.raises(AutoReconnect):
            dispatcher.reserve(candidate, worker, now=utc_now())
    assert db.tasks.find_one({"task_id": task_id})["status"] == "pending"
    producer.send_task.assert_not_called()


def test_batches_and_concurrent_submissions_respect_capacity(db):
    register(db, concurrency=2)
    register(db, worker_id="worker2", concurrency=2)
    batch_id = uuid4()
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _: submit(db, batch_id=batch_id), range(12)))
    producer = Mock()
    service = scheduler(db, producer)
    service.tick(Event())
    service.tick(Event())
    assert producer.send_task.call_count == 4
    assert (
        db.tasks.count_documents({"batch_id": str(batch_id), "status": "queued"}) == 4
    )
    assert (
        db.tasks.count_documents({"batch_id": str(batch_id), "status": "pending"}) == 8
    )
    assert len(db.tasks.distinct("attempt_id", {"status": "queued"})) == 4


def test_unavailable_workers_and_incompatible_head_task(db):
    register(db, status="offline")
    register(db, worker_id="worker2", heartbeat=utc_now() - timedelta(minutes=1))
    blocked = submit(db, kind=TaskType.PRIME_COUNT, payload={"limit": 5})
    runnable = submit(db)
    producer = Mock()
    service = scheduler(db, producer)
    service.tick(Event())
    producer.send_task.assert_not_called()
    register(db, worker_id="worker3")
    service.tick(Event())
    assert db.tasks.find_one({"task_id": blocked})["status"] == "pending"
    assert db.tasks.find_one({"task_id": runnable})["assigned_worker"] == "worker3"


def test_invalid_state_and_stale_claim_cannot_assign_twice(db):
    worker = register(db)
    submit(db)
    candidate = next(iter(runnable_tasks(db.tasks)))
    service = scheduler(db, Mock())
    assigned = service.dispatcher.reserve(candidate, worker, now=utc_now())
    assert assigned is not None
    assert service.dispatcher.reserve(candidate, worker, now=utc_now()) is None
    invalid = candidate.__class__(
        candidate.task_id,
        candidate.task_type,
        candidate.priority,
        candidate.created_at,
        TaskStatus.RUNNING,
    )
    with pytest.raises(ValueError, match="Cannot reserve"):
        service.dispatcher.reserve(invalid, worker, now=utc_now())


@pytest.mark.parametrize(("max_retries", "expected"), [(0, "failed"), (1, "retrying")])
def test_expired_lease_releases_capacity(db, max_retries, expected):
    worker = register(db)
    task_id = submit(db, max_retries=max_retries)
    producer = Mock()
    service = scheduler(db, producer)
    candidate = next(iter(runnable_tasks(db.tasks)))
    assigned = service.dispatcher.reserve(
        candidate, worker, now=utc_now() - timedelta(minutes=5)
    )
    service.dispatcher.recover_expired(now=utc_now(), limit=10)
    recovered = db.tasks.find_one({"task_id": task_id})
    assert recovered["status"] == expected
    assert recovered["lease_expires_at"] is None
    assert recovered["scheduling_events"][-2]["kind"] == "lease_expired"
    assert recovered["scheduling_events"][-1]["kind"] == (
        "recovery_initiated" if max_retries else "retry_exhausted"
    )
    if max_retries:
        service.tick(Event())
        assert db.tasks.find_one({"task_id": task_id})["status"] == "retrying"
        db.tasks.update_one(
            {"task_id": task_id}, {"$set": {"retry_not_before": utc_now()}}
        )
        service.tick(Event())
        replacement = db.tasks.find_one({"task_id": task_id})
        assert replacement["attempt_id"] != assigned["attempt_id"]
        assert replacement["retry_count"] == 1
