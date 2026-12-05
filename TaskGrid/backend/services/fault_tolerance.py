"""Shared automatic retry policy and lease/heartbeat reconciliation."""

import logging
from collections.abc import Callable
from datetime import datetime, timedelta

from pymongo.collection import Collection
from pymongo.database import Database

from ..constants import TaskStatus, WorkerStatus

logger = logging.getLogger(__name__)
HISTORY_SIZE = 32
MAX_AUTOMATIC_RETRIES = 3
HEARTBEAT_TIMEOUT = "heartbeat_timeout"


def task_event(kind: str, attempt_id: str, worker_id: str, now: datetime) -> dict:
    return {
        "kind": kind,
        "attempt_id": attempt_id,
        "worker_id": worker_id,
        "created_at": now,
    }


def history(*events: dict) -> dict:
    return {"scheduling_events": {"$each": list(events), "$slice": -HISTORY_SIZE}}


def worker_event(kind: str, instance_id: str, now: datetime) -> dict:
    return {"kind": kind, "instance_id": instance_id, "created_at": now}


def benchmark_timestamp(record: dict, attempt_id: str, marker: str) -> dict:
    """Stamp selected benchmark transitions on the MongoDB server clock."""
    if record.get("benchmark_timing") is None:
        return {}
    return {"$currentDate": {f"benchmark_timing.attempts.{attempt_id}.{marker}": True}}


def retry_due(now: datetime) -> list[dict]:
    return [{"retry_not_before": None}, {"retry_not_before": {"$lte": now}}]


def failure_outcome(
    record: dict, *, now: datetime, error: str, retryable: bool
) -> dict:
    """Return the common failure transition for an owned execution or expired lease."""
    fields = {
        "status": TaskStatus.FAILED.value,
        "lease_expires_at": None,
        "retry_not_before": None,
        "updated_at": now,
        "completed_at": now,
        "error_message": error,
        "failure_retryable": retryable,
    }
    retries = record["retry_count"]
    if retryable and retries < min(record["max_retries"], MAX_AUTOMATIC_RETRIES):
        fields.update(
            status=TaskStatus.RETRYING.value,
            assigned_worker=None,
            attempt_id=None,
            completed_at=None,
            retry_count=retries + 1,
            retry_not_before=now + timedelta(seconds=2 ** (retries + 1)),
        )
    return fields


def suspect_workers(
    db: Database,
    *,
    now: datetime,
    cutoff: datetime,
    limit: int,
    on_event: Callable[[str, dict, datetime], None] | None = None,
) -> None:
    """Make stale workers unavailable using their observed instance and heartbeat."""
    query = {
        "status": {
            "$in": [
                WorkerStatus.ONLINE.value,
                WorkerStatus.BUSY.value,
                WorkerStatus.DRAINING.value,
            ]
        },
        "last_heartbeat": {"$lt": cutoff},
    }
    with db.workers.find(query).sort("last_heartbeat", 1).limit(limit) as stale:
        for record in stale:
            instance = record["instance_id"]
            event = worker_event("worker_suspected_offline", instance, now)
            result = db.workers.update_one(
                {
                    "worker_id": record["worker_id"],
                    "instance_id": instance,
                    "last_heartbeat": record["last_heartbeat"],
                    "status": record["status"],
                },
                {
                    "$set": {
                        "status": WorkerStatus.OFFLINE.value,
                        "offline_reason": HEARTBEAT_TIMEOUT,
                        "offline_previous_status": record["status"],
                    },
                    "$push": {
                        "health_events": {"$each": [event], "$slice": -HISTORY_SIZE}
                    },
                },
            )
            if result.modified_count:
                if on_event is not None:
                    on_event(
                        "worker.offline",
                        {
                            "worker_id": record["worker_id"],
                            "instance_id": str(instance),
                            "reason": HEARTBEAT_TIMEOUT,
                        },
                        now,
                    )
                logger.warning(
                    "Worker %s instance %s suspected offline",
                    record["worker_id"],
                    instance,
                )


def recover_expired(
    tasks: Collection,
    *,
    now: datetime,
    limit: int,
    on_event: Callable[[str, dict, datetime], None] | None = None,
) -> None:
    """Reconcile expired queue and execution leases regardless of heartbeat status."""
    query = {
        "status": {"$in": [TaskStatus.QUEUED.value, TaskStatus.RUNNING.value]},
        "lease_expires_at": {"$lte": now},
    }
    with tasks.find(query).sort("lease_expires_at", 1).limit(limit) as expired:
        for record in expired:
            fields = failure_outcome(
                record, now=now, error="Execution lease expired", retryable=True
            )
            outcome = (
                "recovery_initiated"
                if fields["status"] == TaskStatus.RETRYING.value
                else "retry_exhausted"
            )
            args = record["attempt_id"], record["assigned_worker"], now
            result = tasks.update_one(
                {
                    "task_id": record["task_id"],
                    "attempt_id": record["attempt_id"],
                    "assigned_worker": record["assigned_worker"],
                    "status": record["status"],
                    "lease_expires_at": record["lease_expires_at"],
                },
                {
                    "$set": fields,
                    "$unset": {"dispatch": ""},
                    **benchmark_timestamp(
                        record,
                        record["attempt_id"],
                        "recovery_at"
                        if outcome == "recovery_initiated"
                        else "terminal_at",
                    ),
                    "$push": history(
                        task_event("lease_expired", *args), task_event(outcome, *args)
                    ),
                },
            )
            if result.modified_count:
                if on_event is not None:
                    on_event(
                        "task.retrying"
                        if outcome == "recovery_initiated"
                        else "task.failed",
                        {
                            "task_id": record["task_id"],
                            "attempt_id": record["attempt_id"],
                            "worker_id": record["assigned_worker"],
                            "reason": "lease_expired",
                        },
                        now,
                    )
                logger.warning(
                    "Task %s attempt %s lease expired: %s",
                    record["task_id"],
                    record["attempt_id"],
                    outcome,
                )
