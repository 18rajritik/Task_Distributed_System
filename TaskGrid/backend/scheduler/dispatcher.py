"""Atomic reservations and recoverable Celery publication."""

import logging
from collections.abc import Iterator
from datetime import datetime, timedelta

from celery import Celery
from kombu.exceptions import OperationalError
from pymongo.collection import Collection

from ..constants import TaskStatus, WorkerStatus
from ..models.worker import WorkerRecord
from ..repositories.task_repository import TaskRepository
from ..services.event_service import EventService
from ..services.fault_tolerance import history, task_event
from ..utils.datetime_utils import utc_now
from ..workers.celery_app import queue_for_worker
from .base import TaskCandidate

logger = logging.getLogger(__name__)
EXECUTION_TASK = "taskgrid.execute_attempt"


class BrokerUnavailable(RuntimeError):
    """The broker did not confirm a publish."""


class Dispatcher:
    """Use the task document as both the capacity reservation and outbox."""

    def __init__(
        self,
        tasks: Collection,
        producer: Celery,
        lease_seconds: int,
        events: EventService | None = None,
    ) -> None:
        self.tasks = tasks
        self.producer = producer
        self.lease = timedelta(seconds=lease_seconds)
        self.events = events

    def reserve(
        self, task: TaskCandidate, worker: WorkerRecord, *, now: datetime
    ) -> dict | None:
        record = TaskRepository(self.tasks).reserve(
            task, worker, now=now, lease=self.lease
        )
        if record is not None:
            logger.info(
                "Reserved task %s attempt %s for %s",
                task.task_id,
                record["attempt_id"],
                worker.worker_id,
            )
            if self.events is not None:
                reassigned = task.status == TaskStatus.RETRYING
                self.events.emit(
                    "task.reassigned" if reassigned else "task.queued",
                    {
                        "task_id": record["task_id"],
                        "attempt_id": record["attempt_id"],
                        "worker_id": worker.worker_id,
                        "queue": worker.queue_name,
                    },
                    timestamp=now,
                )
        return record

    def unpublished(
        self, *, now: datetime, limit: int, worker_instances: list[str]
    ) -> Iterator[dict]:
        query = {
            "status": TaskStatus.QUEUED.value,
            "dispatch.state": "pending",
            "dispatch.instance_id": {"$in": worker_instances},
            "lease_expires_at": {"$gt": now},
        }
        with (
            self.tasks.find(query)
            .sort([("queued_at", 1), ("task_id", 1)])
            .limit(limit) as cursor
        ):
            yield from cursor

    def publish(self, record: dict) -> bool:
        """Republish the same attempt until its outbox is confirmed or its lease expires."""
        task_id = record["task_id"]
        attempt_id = record["attempt_id"]
        worker_id = record["assigned_worker"]
        identity = {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "assigned_worker": worker_id,
            "dispatch.state": "pending",
        }
        now = utc_now()
        if not self.tasks.database.workers.find_one(
            {
                "worker_id": worker_id,
                "instance_id": record["dispatch"]["instance_id"],
                "queue_name": record["dispatch"]["queue"],
                "status": {"$in": [WorkerStatus.ONLINE.value, WorkerStatus.BUSY.value]},
            },
            {"_id": 1},
        ):
            return False
        if (
            self.tasks.find_one(
                {
                    **identity,
                    "status": TaskStatus.QUEUED.value,
                    "lease_expires_at": {"$gt": now},
                },
                {"_id": 1},
            )
            is None
        ):
            return False

        try:
            self.producer.send_task(
                EXECUTION_TASK,
                args=[
                    task_id,
                    attempt_id,
                    worker_id,
                    record["task_type"],
                    record["payload"],
                ],
                queue=queue_for_worker(record["dispatch"]["queue"]),
                task_id=attempt_id,
                expires=record["lease_expires_at"],
                retry=False,
                ignore_result=True,
            )
        except (OperationalError, OSError) as exc:
            raise BrokerUnavailable(
                f"Publish unconfirmed for attempt {attempt_id}"
            ) from exc

        published_at = utc_now()
        self.tasks.update_one(
            identity,
            {
                "$set": {
                    "dispatch.state": "published",
                    "dispatch.published_at": published_at,
                },
                "$push": history(
                    task_event("published", attempt_id, worker_id, published_at)
                ),
            },
        )
        logger.info(
            "Published task %s attempt %s to %s",
            task_id,
            attempt_id,
            record["dispatch"]["queue"],
        )
        return True

    def recover_expired(self, *, now: datetime, limit: int) -> None:
        if self.events is None:
            TaskRepository(self.tasks).recover_expired(now=now, limit=limit)
        else:
            from ..services.fault_tolerance import recover_expired

            recover_expired(
                self.tasks,
                now=now,
                limit=limit,
                on_event=lambda event_type, data, timestamp: self.events.emit(
                    event_type, data, timestamp=timestamp
                ),
            )
