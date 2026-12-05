"""Computational bounds and task attempt lifecycle tests."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from pydantic import ValidationError

from backend.models.task import TaskSubmission, validate_payload
from backend.workers import tasks
from backend.workers.registry import execute


@pytest.mark.parametrize(
    ("kind", "payload", "expected"),
    [
        ("prime_count", {"limit": 2}, 1),
        ("prime_count", {"limit": 1_000_000}, 78_498),
        ("fibonacci", {"n": 0}, 0),
        ("fibonacci", {"n": 78}, 8944394323791464),
        ("factorial", {"n": 0}, "1"),
        ("factorial", {"n": 6}, "720"),
        ("array_sort", {"values": []}, []),
        ("array_sort", {"values": [3, -2, 3]}, [-2, 3, 3]),
        (
            "matrix_multiply",
            {"left": [[1, 2], [3, 4]], "right": [[2], [1]]},
            [[4], [10]],
        ),
        (
            "sha256",
            {"text": "abc"},
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
        ("delay", {"milliseconds": 0}, {"milliseconds": 0}),
    ],
)
def test_computations(kind, payload, expected):
    submission = TaskSubmission(task_type=kind, payload=payload)
    assert (
        execute(submission.task_type, validate_payload(submission.task_type, payload))
        == expected
    )


@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        ("prime_count", {"limit": 1_000_001}),
        ("fibonacci", {"n": True}),
        ("factorial", {"n": 1001}),
        ("array_sort", {"values": [0] * 4097}),
        ("matrix_multiply", {"left": [[1], [1, 2]], "right": [[1]]}),
        ("matrix_multiply", {"left": [[1, 2]], "right": [[1]]}),
        ("matrix_multiply", {"left": [[1] * 33], "right": [[1]]}),
        ("sha256", {"text": "é" * 32769}),
        ("delay", {"milliseconds": 20_001}),
        ("unknown", {}),
    ],
)
def test_invalid_computational_inputs(kind, payload):
    with pytest.raises(ValidationError):
        TaskSubmission(task_type=kind, payload=payload)


def test_upper_bounds(monkeypatch):
    mocked_sleep = MagicMock()
    monkeypatch.setattr("backend.workers.executor.sleep", mocked_sleep)
    for kind, payload in [
        ("delay", {"milliseconds": 20_000}),
        ("factorial", {"n": 1000}),
        ("sha256", {"text": "é" * 32768}),
        ("array_sort", {"values": [1] * 4096}),
        ("matrix_multiply", {"left": [[1] * 32] * 32, "right": [[1] * 32] * 32}),
    ]:
        submission = TaskSubmission(task_type=kind, payload=payload)
        execute(submission.task_type, validate_payload(submission.task_type, payload))
    mocked_sleep.assert_called_once_with(20)


@pytest.fixture
def attempt(monkeypatch):
    db_tasks = MagicMock()
    db_client = MagicMock()
    db_client.__enter__.return_value["test_tasks"].tasks = db_tasks
    monkeypatch.setattr(
        tasks, "get_settings", lambda: SimpleNamespace(mongo_db_name="test_tasks")
    )
    monkeypatch.setattr(
        tasks, "get_worker_settings", lambda: SimpleNamespace(worker_id="worker1")
    )
    monkeypatch.setattr(tasks, "create_client", lambda _: db_client)
    payload = {"limit": 10}
    db_tasks.find_one.return_value = {"payload": payload}
    db_tasks.find_one_and_update.return_value = {
        "created_at": datetime.now(UTC),
        "retry_count": 0,
        "max_retries": 3,
    }
    args = (str(uuid4()), str(uuid4()), "worker1", "prime_count", payload)
    return db_tasks, args


@pytest.mark.parametrize(("used_retries", "status"), [(0, "retrying"), (3, "failed")])
def test_execution_failure_commits_event_and_retry_policy(
    attempt, monkeypatch, used_retries, status
):
    db_tasks, args = attempt
    db_tasks.find_one_and_update.return_value["retry_count"] = used_retries
    monkeypatch.setattr(
        tasks, "execute", MagicMock(side_effect=TimeoutError("private details"))
    )
    tasks.execute_attempt.run(*args)
    query, mutation = db_tasks.update_one.call_args.args
    assert query["attempt_id"] == args[1]
    assert query["status"] == "running"
    assert mutation["$set"]["status"] == status
    assert mutation["$set"]["error_message"] == "Execution failed (TimeoutError)"
    event = mutation["$push"]["execution_events"]["$each"][0]
    assert event["status"] == status
    assert event["attempt_id"] == args[1]
    if status == "retrying":
        assert mutation["$set"]["retry_count"] == 1
        assert mutation["$set"]["assigned_worker"] is None
        assert mutation["$set"]["attempt_id"] is None
    else:
        assert mutation["$set"]["completed_at"] is not None


def test_rejects_stale_or_mismatched_messages(attempt):
    db_tasks, args = attempt
    tasks.execute_attempt.run(*args[:2], "worker2", *args[3:])
    tasks.execute_attempt.run(*args[:3], "unknown", {})
    db_tasks.find_one.assert_not_called()

    tasks.execute_attempt.run(*args[:4], {"limit": 20})
    db_tasks.find_one_and_update.assert_not_called()

    db_tasks.find_one_and_update.return_value = None
    tasks.execute_attempt.run(*args)
    db_tasks.update_one.assert_not_called()
