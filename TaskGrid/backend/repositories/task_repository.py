"""Task persistence and the shared attempt ownership boundary."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from uuid import UUID, uuid4

from pydantic import JsonValue
from pymongo import ReturnDocument
from pymongo.collection import Collection
from pymongo.errors import DuplicateKeyError

from ..constants import TASK_TRANSITIONS, TaskStatus, TaskType
from ..exceptions import Conflict, InvalidInput, NotFound
from ..models.pagination import Cursor
from ..models.task import TaskQuery, TaskRecord, TaskSubmission
from ..models.worker import WorkerRecord
from ..scheduler.base import TaskCandidate, runnable_tasks
from ..services.fault_tolerance import (
    benchmark_timestamp,
    history,
    recover_expired,
    retry_due,
    task_event,
)
from ..utils.datetime_utils import utc_now


@dataclass(frozen=True, slots=True)
class AttemptOwner:
    task_id: UUID
    attempt_id: UUID
    worker_id: str
    instance_id: UUID | None = None

    def live_filter(self) -> dict:
        query = {
            "task_id": str(self.task_id),
            "attempt_id": str(self.attempt_id),
            "assigned_worker": self.worker_id,
            "$expr": {"$gt": ["$lease_expires_at", "$$NOW"]},
        }
        if self.instance_id is not None:
            query["dispatch.instance_id"] = str(self.instance_id)
        return query


class TaskRepository:
    def __init__(self, records: Collection) -> None:
        self.records = records

    def create(
        self,
        submission: TaskSubmission,
        *,
        batch_id: UUID | None = None,
        max_retries: int = 3,
    ) -> TaskRecord:
        task = TaskRecord(
            **submission.model_dump(),
            task_id=uuid4(),
            batch_id=batch_id,
            max_retries=max_retries,
        )
        document = task.model_dump(mode="json", exclude={"created_at", "updated_at"})
        document.update(created_at=task.created_at, updated_at=task.updated_at)
        self.records.insert_one(document)
        return task

    def submit(
        self,
        submissions: list[TaskSubmission],
        *,
        batch: bool,
        idempotency_key: str | None,
        fingerprint: str,
        max_retries: int,
        retry_of: UUID | None = None,
    ) -> tuple[list[TaskRecord], bool]:
        """Reserve request identity before inserting tasks; replay completes interrupted batches."""
        now = utc_now()
        # MongoDB stores millisecond dates. Use exactly the same time on every replay.
        now = now.replace(microsecond=(now.microsecond // 1000) * 1000)
        proposed = {
            "fingerprint": fingerprint,
            "task_ids": [str(uuid4()) for _ in submissions],
            "batch_id": str(uuid4()) if batch else None,
            "created_at": now,
            "max_retries": max_retries,
        }
        manifest = proposed
        if idempotency_key is not None:
            scope = (
                "manual_retry"
                if retry_of is not None
                else "batch"
                if batch
                else "single"
            )
            ident = sha256(f"{scope}:{idempotency_key}".encode()).hexdigest()
            manifests = self.records.database.task_submissions
            try:
                manifest = manifests.find_one_and_update(
                    {"_id": ident},
                    {"$setOnInsert": proposed},
                    upsert=True,
                    return_document=ReturnDocument.AFTER,
                )
            except DuplicateKeyError:
                manifest = manifests.find_one({"_id": ident})
            if manifest is None or manifest["fingerprint"] != fingerprint:
                raise Conflict(
                    "Idempotency key was already used for a different request"
                )

        for item, identifier in zip(submissions, manifest["task_ids"], strict=True):
            timestamp = manifest["created_at"]
            task = TaskRecord(
                **item.model_dump(),
                task_id=identifier,
                batch_id=manifest["batch_id"],
                retry_of=retry_of,
                max_retries=manifest["max_retries"],
                created_at=timestamp,
                updated_at=timestamp,
            )
            doc = task.model_dump(mode="json", exclude={"created_at", "updated_at"})
            doc.update(created_at=timestamp, updated_at=timestamp)
            try:
                self.records.update_one(
                    {"task_id": identifier}, {"$setOnInsert": doc}, upsert=True
                )
            except DuplicateKeyError:
                if not self.records.find_one({"task_id": identifier}, {"_id": 1}):
                    raise
        identifiers = manifest["task_ids"]
        rows = self.records.find({"task_id": {"$in": identifiers}}, {"_id": False})
        by_id = {row["task_id"]: TaskRecord.model_validate(row) for row in rows}
        return [
            by_id[identifier] for identifier in identifiers
        ], identifiers != proposed["task_ids"]

    def get(self, task_id: UUID) -> TaskRecord | None:
        row = self.records.find_one({"task_id": str(task_id)}, {"_id": False})
        return TaskRecord.model_validate(row) if row is not None else None

    def pending(
        self,
        *,
        now: datetime,
        benchmark_policy: dict[str, str] | None = None,
        fifo_types: set[TaskType] | None = None,
    ) -> Iterator[TaskCandidate]:
        return runnable_tasks(
            self.records,
            now=now,
            benchmark_policy=benchmark_policy,
            fifo_types=fifo_types,
        )

    def list(
        self, page: TaskQuery, *, statuses: tuple[TaskStatus, ...] = ()
    ) -> tuple[list[TaskRecord], str | None]:
        query = {}
        if page.status is not None and statuses and page.status not in statuses:
            return [], None
        if page.status is not None:
            query["status"] = page.status.value
        elif statuses:
            query["status"] = {"$in": [status.value for status in statuses]}
        if page.task_type is not None:
            query["task_type"] = page.task_type.value
        if page.priority is not None:
            query["priority"] = page.priority
        if page.assigned_worker is not None:
            query["assigned_worker"] = page.assigned_worker
        dates = {}
        if page.created_from is not None:
            dates["$gte"] = page.created_from
        if page.created_to is not None:
            dates["$lt"] = page.created_to
        if dates:
            query["created_at"] = dates
        if page.batch_id is not None:
            query["batch_id"] = str(page.batch_id)
        if page.cursor is not None:
            after = Cursor.decode(page.cursor)
            try:
                task_id = str(UUID(after.identifier))
            except ValueError as exc:
                raise InvalidInput("Invalid task pagination cursor") from exc
            query["$or"] = [
                {"created_at": {"$lt": after.created_at}},
                {"created_at": after.created_at, "task_id": {"$lt": task_id}},
            ]
        rows = list(
            self.records.find(query, {"_id": False})
            .sort([("created_at", -1), ("task_id", -1)])
            .limit(page.limit + 1)
        )
        tasks = [TaskRecord.model_validate(row) for row in rows[: page.limit]]
        last = tasks[-1] if len(rows) > page.limit else None
        return tasks, Cursor(
            created_at=last.created_at, identifier=str(last.task_id)
        ).encode() if last else None

    def count_statuses(self, statuses: tuple[TaskStatus, ...]) -> dict[TaskStatus, int]:
        return {
            TaskStatus(row["_id"]): row["count"]
            for row in self.records.aggregate(
                [
                    {
                        "$match": {
                            "status": {"$in": [state.value for state in statuses]}
                        }
                    },
                    {"$group": {"_id": "$status", "count": {"$sum": 1}}},
                ]
            )
        }

    def cancel(self, task_id: UUID, *, now: datetime) -> TaskRecord:
        cancellable = [
            state.value
            for state, targets in TASK_TRANSITIONS.items()
            if TaskStatus.CANCELLED in targets
        ]
        row = self.records.find_one_and_update(
            {"task_id": str(task_id), "status": {"$in": cancellable}},
            {
                "$set": {
                    "status": TaskStatus.CANCELLED.value,
                    "assigned_worker": None,
                    "attempt_id": None,
                    "updated_at": now,
                    "completed_at": now,
                    "lease_expires_at": None,
                    "retry_not_before": None,
                },
                "$unset": {"dispatch": ""},
            },
            projection={"_id": False},
            return_document=ReturnDocument.AFTER,
        )
        if row is not None:
            return TaskRecord.model_validate(row)
        current = self.get(task_id)
        if current is None:
            raise NotFound("Task not found")
        if current.status is TaskStatus.CANCELLED:
            return current
        raise Conflict("Task cannot be cancelled in its current state")

    def reserve(
        self,
        task: TaskCandidate,
        worker: WorkerRecord,
        *,
        now: datetime,
        lease: timedelta,
    ) -> dict | None:
        if TaskStatus.QUEUED not in TASK_TRANSITIONS[task.status]:
            raise ValueError(f"Cannot reserve a task in {task.status}")
        attempt_id = str(uuid4())
        return self.records.find_one_and_update(
            {
                "task_id": str(task.task_id),
                "status": task.status.value,
                "task_type": task.task_type.value,
                "$or": retry_due(now),
            },
            {
                "$set": {
                    "status": TaskStatus.QUEUED.value,
                    "attempt_id": attempt_id,
                    "assigned_worker": worker.worker_id,
                    "queued_at": now,
                    "updated_at": now,
                    "lease_expires_at": now + lease,
                    "started_at": None,
                    "completed_at": None,
                    "retry_not_before": None,
                    "waiting_time_ms": None,
                    "execution_time_ms": None,
                    "result": None,
                    "error_message": None,
                    "failure_retryable": None,
                    "dispatch": {
                        "state": "pending",
                        "queue": worker.queue_name,
                        "instance_id": str(worker.instance_id),
                    },
                },
                "$push": history(
                    task_event(
                        "reassigned"
                        if task.status == TaskStatus.RETRYING
                        else "reserved",
                        attempt_id,
                        worker.worker_id,
                        now,
                    )
                ),
            },
            return_document=ReturnDocument.AFTER,
        )

    def start_attempt(
        self,
        owner: AttemptOwner,
        task_type: str,
        payload: dict[str, JsonValue],
        *,
        now: datetime,
    ) -> dict | None:
        queued = {
            **owner.live_filter(),
            "status": TaskStatus.QUEUED.value,
            "task_type": task_type,
        }
        stored = self.records.find_one(queued, {"payload": 1, "benchmark_timing": 1})
        if stored is None or stored.get("payload") != payload:
            return None
        return self.records.find_one_and_update(
            {**queued, "payload": stored["payload"]},
            {
                "$set": {
                    "status": TaskStatus.RUNNING.value,
                    "started_at": now,
                    "updated_at": now,
                },
                **benchmark_timestamp(stored, str(owner.attempt_id), "started_at"),
            },
            return_document=ReturnDocument.AFTER,
        )

    def complete_attempt(
        self,
        owner: AttemptOwner,
        fields: dict,
        *,
        event: dict,
        benchmark_record: dict,
        retryable: bool,
    ) -> bool:
        """Persist an authorized outcome and its audit event in the same write."""
        status = TaskStatus(fields["status"])
        if status not in TASK_TRANSITIONS[TaskStatus.RUNNING]:
            raise ValueError("Invalid running-task outcome")
        update = {
            "$set": fields,
            "$push": {"execution_events": {"$each": [event], "$slice": -32}},
        }
        if status != TaskStatus.COMPLETED:
            update["$unset"] = {"dispatch": ""}
            if retryable:
                kind = (
                    "recovery_initiated"
                    if status == TaskStatus.RETRYING
                    else "retry_exhausted"
                )
                update["$push"].update(
                    history(
                        task_event(
                            kind,
                            str(owner.attempt_id),
                            owner.worker_id,
                            event["created_at"],
                        )
                    )
                )
        stamp = "recovery_at" if status == TaskStatus.RETRYING else "terminal_at"
        update.update(
            benchmark_timestamp(benchmark_record, str(owner.attempt_id), stamp)
        )
        result = self.records.update_one(
            {**owner.live_filter(), "status": TaskStatus.RUNNING.value}, update
        )
        return bool(result.modified_count)

    def recover_expired(self, *, now: datetime, limit: int) -> None:
        recover_expired(self.records, now=now, limit=limit)
