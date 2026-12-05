"""Checks for queue registration and MongoDB attempt ownership."""

from datetime import UTC, datetime
from unittest.mock import MagicMock
from uuid import uuid4

from backend.workers.celery_app import (
    DEMO_TASK,
    WorkerSettings,
    app,
    get_worker_settings,
)
from backend.workers.tasks import execute_attempt, worker_probe


def test_worker_task_protocol():
    app.loader.import_default_modules()
    assert DEMO_TASK in app.tasks
    assert "taskgrid.execute_attempt" in app.tasks
    assert app.conf.accept_content == ["json"]
    assert app.conf.result_accept_content == ["json"]
    assert app.conf.worker_prefetch_multiplier == 1
    assert set(WorkerSettings(_env_file=None).queues) == {
        "worker1",
        "worker2",
        "worker3",
    }
    assert worker_probe.apply().get()["worker_id"]


def test_duplicate_attempt_cannot_commit_twice(monkeypatch):
    client = MagicMock()
    tasks = client.__enter__.return_value["taskgrid"].tasks
    tasks.find_one.return_value = {"payload": {"limit": 10}}
    tasks.find_one_and_update.side_effect = [
        {
            "created_at": datetime.now(UTC),
            "task_type": "prime_count",
            "payload": {"limit": 10},
            "priority": 3,
        },
        None,
    ]
    monkeypatch.setattr("backend.workers.tasks.create_client", lambda _: client)
    task_id, attempt_id = str(uuid4()), str(uuid4())

    execute_attempt.run(
        task_id,
        attempt_id,
        get_worker_settings().worker_id,
        "prime_count",
        {"limit": 10},
    )
    execute_attempt.run(
        task_id,
        attempt_id,
        get_worker_settings().worker_id,
        "prime_count",
        {"limit": 10},
    )

    assert tasks.find_one_and_update.call_count == 2
    tasks.update_one.assert_called_once()
    query, mutation = tasks.update_one.call_args.args
    assert query["status"] == "running"
    assert query["attempt_id"] == attempt_id
    assert query["$expr"] == {"$gt": ["$lease_expires_at", "$$NOW"]}
    assert mutation["$set"]["status"] == "completed"
    assert mutation["$set"]["result"] == 4
