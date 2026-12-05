"""Task management without broker dispatch."""

import hashlib
import json
from typing import Annotated
from uuid import UUID

from fastapi import Depends
from pymongo import timeout

from ..config import Settings
from ..dependencies import (
    DashboardEventsDependency,
    SettingsDependency,
    log_repository,
    task_repository,
)
from ..exceptions import Conflict, InvalidInput, NotFound
from ..models.event import LogLevel
from ..models.pagination import PageParams
from ..models.task import TaskRecord, TaskSubmission
from ..repositories.benchmark_repository import BenchmarkRepository
from ..repositories.log_repository import LogRepository
from ..repositories.task_repository import TaskRepository
from ..utils.datetime_utils import utc_now
from .event_service import EventService

MAX_BATCH_BYTES = 4 * 1024 * 1024


class TaskService:
    def __init__(
        self,
        tasks: TaskRepository,
        logs: LogRepository,
        settings: Settings,
        events: EventService,
    ) -> None:
        self.tasks = tasks
        self.logs = logs
        self.settings = settings
        self.events = events

    def get(self, task_id: UUID) -> TaskRecord:
        task = self.tasks.get(task_id)
        if task is None:
            raise NotFound("Task not found")
        return task

    def submit(
        self,
        requests: list[TaskSubmission],
        *,
        batch: bool,
        idempotency_key: str | None,
    ) -> tuple[list[TaskRecord], bool]:
        with BenchmarkRepository(self.tasks.records.database).task_admission():
            if batch and len(requests) > self.settings.max_batch_size:
                raise InvalidInput(
                    f"Batch may contain at most {self.settings.max_batch_size} tasks"
                )
            encoded = json.dumps(
                [item.model_dump(mode="json") for item in requests],
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
            ).encode()
            if len(encoded) > MAX_BATCH_BYTES:
                raise InvalidInput("Task batch exceeds the 4 MiB payload limit")
            with timeout(15):
                created, replay = self.tasks.submit(
                    requests,
                    batch=batch,
                    idempotency_key=idempotency_key,
                    fingerprint=hashlib.sha256(encoded).hexdigest(),
                    max_retries=self.settings.max_task_retries,
                )
        if not replay:
            for task in created:
                self.events.emit(
                    "task.created",
                    {
                        "task_id": str(task.task_id),
                        "status": task.status.value,
                        "task_type": task.task_type.value,
                        "batch_id": str(task.batch_id) if task.batch_id else None,
                    },
                    timestamp=task.created_at,
                )
        return created, replay

    def retry(self, task_id: UUID) -> tuple[TaskRecord, bool]:
        with BenchmarkRepository(self.tasks.records.database).task_admission():
            original = self.get(task_id)
            if original.status.value != "failed":
                raise Conflict("Only failed tasks can be manually retried")
            if original.failure_retryable is not True and not (
                original.failure_retryable is None
                and any(
                    event.kind == "retry_exhausted"
                    for event in original.scheduling_events
                )
            ):
                raise Conflict("This task has a permanent or unclassified failure")
            submission = TaskSubmission(
                task_type=original.task_type,
                payload=original.payload,
                priority=original.priority,
            )
            with timeout(5):
                tasks, replay = self.tasks.submit(
                    [submission],
                    batch=False,
                    idempotency_key=str(task_id),
                    fingerprint=str(task_id),
                    max_retries=self.settings.max_task_retries,
                    retry_of=task_id,
                )
        if not replay:
            self.events.emit(
                "task.retrying",
                {"task_id": str(task_id), "retry_task_id": str(tasks[0].task_id)},
            )
        return tasks[0], replay

    def cancel(self, task_id: UUID) -> TaskRecord:
        current = self.get(task_id)
        if current.benchmark_policy is not None:
            raise Conflict("Benchmark tasks cannot be cancelled through the task API")
        task = self.tasks.cancel(task_id, now=utc_now())
        self.events.emit(
            "task.cancelled", {"task_id": str(task_id), "status": task.status.value}
        )
        return task

    def history(self, task_id: UUID, page: PageParams, level: LogLevel | None):
        task = self.get(task_id)
        entries, cursor = self.logs.list(page, task_id=task_id, level=level)
        return task, entries, cursor


def task_service(
    tasks: Annotated[TaskRepository, Depends(task_repository)],
    logs: Annotated[LogRepository, Depends(log_repository)],
    settings: SettingsDependency,
    events: DashboardEventsDependency,
) -> TaskService:
    return TaskService(tasks, logs, settings, events)


TaskServiceDependency = Annotated[TaskService, Depends(task_service)]
