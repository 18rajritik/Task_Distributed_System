"""Policy behavior over worker and persistent task snapshots."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

from backend.constants import TaskStatus, TaskType, WorkerStatus
from backend.models.worker import WorkerRecord
from backend.scheduler.base import (
    FifoOrdering,
    TaskCandidate,
    heartbeat_cutoff,
    leased_occupancy,
    runnable_tasks,
)
from backend.scheduler.least_loaded import LeastLoaded
from backend.scheduler.priority import PriorityOrdering
from backend.scheduler.round_robin import RoundRobin

NOW = datetime(2026, 12, 5, tzinfo=UTC)
CUTOFF = heartbeat_cutoff(NOW, 15)


def worker(worker_id, **overrides):
    return WorkerRecord.model_validate(
        {
            "worker_id": worker_id,
            "instance_id": uuid4(),
            "hostname": worker_id,
            "queue_name": worker_id,
            "concurrency": 1,
            "last_heartbeat": NOW,
            "supported_task_types": [TaskType.FIBONACCI],
            **overrides,
        }
    )


def task(identifier, *, age=0, priority=3, status=TaskStatus.PENDING):
    return TaskCandidate(
        UUID(int=identifier),
        TaskType.FIBONACCI,
        priority,
        NOW - timedelta(seconds=age),
        status,
    )


def choose(policy, workers, occupancy=None):
    selected = policy.select(
        TaskType.FIBONACCI,
        workers,
        occupancy=occupancy or {},
        heartbeat_cutoff=CUTOFF,
    )
    return selected.worker_id if selected else None


def test_round_robin_distributes_equally_in_stable_order():
    policy = RoundRobin()
    workers = [worker("c"), worker("a"), worker("b")]
    assert [choose(policy, workers) for _ in range(9)] == ["a", "b", "c"] * 3


def test_round_robin_tracks_membership_and_preserves_cursor_through_empty_poll():
    policy = RoundRobin()
    a, b, c, d = [worker(name) for name in "abcd"]
    assert choose(policy, [a, c]) == "a"
    assert choose(policy, []) is None
    assert choose(policy, [c, b]) == "b"
    assert choose(policy, [d, c, a]) == "c"
    assert choose(policy, [a, d]) == "d"
    assert choose(policy, [a, d]) == "a"


def test_round_robin_cursor_is_thread_safe():
    policy = RoundRobin()
    workers = [worker(name) for name in "abc"]
    samples = 90
    with ThreadPoolExecutor(max_workers=8) as threads:
        results = list(threads.map(lambda _: choose(policy, workers), range(samples)))
    assert all(results.count(name) == samples // 3 for name in "abc")


@pytest.mark.parametrize("policy", [RoundRobin, LeastLoaded])
def test_eligibility_before_comparison(policy):
    workers = [
        worker("a", status=WorkerStatus.OFFLINE),
        worker("b", status=WorkerStatus.DRAINING),
        worker("c", last_heartbeat=CUTOFF - timedelta(seconds=1)),
        worker("d", supported_task_types=[TaskType.SHA256]),
        worker("e", active_tasks=1),
        worker("f", status=WorkerStatus.BUSY, concurrency=2, queued_tasks=1),
        worker("g"),
    ]
    assert choose(policy(), workers, {"g": 1}) == "f"
    assert choose(policy(), workers, {"f": 2, "g": 1}) is None
    assert choose(policy(), []) is None


def test_least_loaded_uses_normalized_load_and_stable_ties():
    a, b, c = [
        worker(name, concurrency=count)
        for name, count in [("a", 2), ("b", 4), ("c", 8)]
    ]
    assert choose(LeastLoaded(), [b, a, c], {"a": 1, "b": 2, "c": 3}) == "c"
    assert choose(LeastLoaded(), [c, b, a], {"a": 1, "b": 2, "c": 4}) == "a"


def test_fifo_and_priority_are_independent():
    old = task(1, age=10, priority=1)
    high = task(2, priority=5)
    running = task(3, age=20, priority=5, status=TaskStatus.RUNNING)
    items = [high, old, running]
    assert FifoOrdering().select(items, now=NOW) == old
    assert PriorityOrdering().select(items, now=NOW) == high


def test_priority_equal_values_preserve_fifo_then_task_id():
    first = task(1, age=10)
    same_time = task(2, age=10)
    last = task(3)
    assert PriorityOrdering().select([last, same_time, first], now=NOW) == first


def test_aging_prevents_starvation_and_includes_retries():
    policy = PriorityOrdering(timedelta(seconds=10))
    old = task(1, age=39, priority=1, status=TaskStatus.RETRYING)
    high = task(2, priority=5)
    assert policy.select([old, high], now=NOW) == high
    assert policy.select([high, old], now=NOW + timedelta(seconds=1)) == old
    assert policy.select([], now=NOW) is None
    with pytest.raises(ValueError):
        PriorityOrdering(timedelta(0))


@pytest.mark.parametrize("policy", [RoundRobin, LeastLoaded])
def test_priority_composes_with_either_worker_selection(policy):
    chosen = PriorityOrdering().select([task(1), task(2, priority=5)], now=NOW)
    assert chosen is not None and chosen.task_id == UUID(int=2)
    worker_record = policy().select(
        chosen.task_type,
        [worker("a")],
        occupancy={},
        heartbeat_cutoff=CUTOFF,
    )
    assert worker_record is not None and worker_record.worker_id == "a"


def test_mongo_snapshots_use_runnable_status_and_live_leases():
    collection = MagicMock()
    collection.find.return_value.__enter__.return_value = iter(
        [
            {
                "task_id": str(UUID(int=1)),
                "task_type": "fibonacci",
                "priority": 3,
                "created_at": NOW,
                "status": "pending",
            }
        ]
    )
    collection.aggregate.return_value.__enter__.return_value = iter(
        [{"_id": "a", "count": 2}]
    )
    assert list(runnable_tasks(collection)) == [task(1)]
    assert collection.find.call_args.args[0] == {
        "status": {"$in": ["pending", "retrying"]}
    }
    assert leased_occupancy(collection, now=NOW) == {"a": 2}
    match = collection.aggregate.call_args.args[0][0]["$match"]
    assert match["status"] == {"$in": ["queued", "running"]}
    assert match["lease_expires_at"] == {"$gt": NOW}
