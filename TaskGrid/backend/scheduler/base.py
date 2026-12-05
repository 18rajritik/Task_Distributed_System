"""Shared scheduling interfaces and MongoDB snapshot readers."""

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol
from uuid import UUID

from pymongo.collection import Collection

from ..constants import TaskStatus, TaskType, WorkerStatus
from ..models.worker import WorkerRecord
from ..services.fault_tolerance import retry_due

RUNNABLE = (TaskStatus.PENDING, TaskStatus.RETRYING)


@dataclass(frozen=True, slots=True)
class TaskCandidate:
    """Scheduling projection of the authoritative MongoDB task record."""

    task_id: UUID
    task_type: TaskType
    priority: int
    created_at: datetime
    status: TaskStatus


class TaskOrderingPolicy(Protocol):
    def select(
        self, tasks: Iterable[TaskCandidate], *, now: datetime
    ) -> TaskCandidate | None:
        """Return the next runnable task without mutating the queue."""
        ...


class WorkerSelectionPolicy(Protocol):
    def select(
        self,
        task_type: TaskType,
        workers: Iterable[WorkerRecord],
        *,
        occupancy: Mapping[str, int],
        heartbeat_cutoff: datetime,
    ) -> WorkerRecord | None:
        """Select a worker from the current occupancy snapshot."""
        ...


def runnable_tasks(
    tasks: Collection,
    *,
    now: datetime | None = None,
    benchmark_policy: dict[str, str] | None = None,
    fifo_types: set[TaskType] | None = None,
) -> Iterator[TaskCandidate]:
    """Stream pending and retrying tasks from MongoDB without retaining a local queue."""
    query = {"status": {"$in": [status.value for status in RUNNABLE]}}
    if now is not None:
        query["$or"] = retry_due(now)
    if benchmark_policy is not None:
        query["$and"] = [
            {
                "$or": [
                    {"benchmark_policy": None},
                    {
                        "benchmark_policy.order": benchmark_policy["order"],
                        "benchmark_policy.selection": benchmark_policy["selection"],
                    },
                ]
            }
        ]
    projection = {
        "_id": False,
        "task_id": True,
        "task_type": True,
        "priority": True,
        "created_at": True,
        "status": True,
    }
    if fifo_types is not None:
        query["task_type"] = {"$in": sorted(kind.value for kind in fifo_types)}
    with tasks.find(query, projection) as cursor:
        if fifo_types is not None:
            cursor.sort([("created_at", 1), ("task_id", 1)]).limit(1)
        for record in cursor:
            yield TaskCandidate(
                task_id=UUID(record["task_id"]),
                task_type=TaskType(record["task_type"]),
                priority=record["priority"],
                created_at=record["created_at"],
                status=TaskStatus(record["status"]),
            )


def leased_occupancy(tasks: Collection, *, now: datetime) -> dict[str, int]:
    """Count live queued and running reservations by assigned worker."""
    with tasks.aggregate(
        [
            {
                "$match": {
                    "status": {
                        "$in": [TaskStatus.QUEUED.value, TaskStatus.RUNNING.value]
                    },
                    "lease_expires_at": {"$gt": now},
                    "assigned_worker": {"$type": "string"},
                }
            },
            {"$group": {"_id": "$assigned_worker", "count": {"$sum": 1}}},
        ]
    ) as cursor:
        return {row["_id"]: row["count"] for row in cursor}


def eligible_workers(
    task_type: TaskType,
    workers: Iterable[WorkerRecord],
    *,
    occupancy: Mapping[str, int],
    heartbeat_cutoff: datetime,
) -> Iterator[tuple[WorkerRecord, int]]:
    """Yield live, compatible workers with at least one available slot."""
    for worker in workers:
        if (
            worker.status not in {WorkerStatus.ONLINE, WorkerStatus.BUSY}
            or worker.last_heartbeat < heartbeat_cutoff
            or task_type not in worker.supported_task_types
        ):
            continue
        heartbeat_load = worker.active_tasks + (worker.queued_tasks or 0)
        load = max(occupancy.get(worker.worker_id, 0), heartbeat_load)
        if load < worker.concurrency:
            yield worker, load


def heartbeat_cutoff(now: datetime, timeout_seconds: int) -> datetime:
    """Compute the cutoff from a scheduler tick and its configured timeout."""
    return now - timedelta(seconds=timeout_seconds)


class FifoOrdering:
    """Prefer the oldest runnable task, breaking exact timestamp ties by ID."""

    def select(
        self, tasks: Iterable[TaskCandidate], *, now: datetime
    ) -> TaskCandidate | None:
        return min(
            (task for task in tasks if task.status in RUNNABLE),
            key=lambda task: (task.created_at, task.task_id),
            default=None,
        )
