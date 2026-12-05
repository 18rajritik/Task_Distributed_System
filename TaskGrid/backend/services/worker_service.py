"""Worker registry and management operations."""

from typing import Annotated
from uuid import UUID

from fastapi import Depends
from pymongo import timeout

from ..config import Settings
from ..dependencies import (
    DashboardEventsDependency,
    SettingsDependency,
    task_repository,
    worker_repository,
)
from ..exceptions import NotFound
from ..models.heartbeat import Heartbeat, WorkerIdentity, WorkerRegistration
from ..models.task import TaskQuery
from ..models.worker import WorkerName, WorkerRecord
from ..repositories.task_repository import TaskRepository
from ..repositories.worker_repository import WorkerRepository
from .event_service import EventService


class WorkerService:
    def __init__(
        self,
        workers: WorkerRepository,
        tasks: TaskRepository,
        settings: Settings,
        events: EventService,
    ) -> None:
        self.workers = workers
        self.tasks = tasks
        self.settings = settings
        self.events = events

    def get(self, worker_id: str) -> WorkerRecord:
        worker = self.workers.get(worker_id)
        if worker is None:
            raise NotFound("Worker not found")
        return worker

    def register(self, request: WorkerRegistration) -> None:
        previous = self.workers.get(request.worker_id)
        with timeout(3):
            self.workers.register(request, self.settings.worker_timeout_seconds)
        kind = (
            "worker.recovered"
            if previous and previous.status.value == "offline"
            else "worker.registered"
        )
        if previous is None or previous.instance_id != request.instance_id:
            self.events.emit(
                kind,
                {
                    "worker_id": request.worker_id,
                    "instance_id": str(request.instance_id),
                    "queue_name": request.queue_name,
                    "concurrency": request.concurrency,
                },
            )

    def heartbeat(self, request: Heartbeat) -> None:
        previous = self.workers.get(request.worker_id)
        if previous is None or previous.instance_id != request.instance_id:
            # The repository performs the authoritative stale-instance rejection.
            previous = None
        with timeout(3):
            self.workers.heartbeat(request, self.settings.task_lease_seconds)
        if previous and previous.status.value == "offline":
            self.events.emit(
                "worker.recovered",
                {
                    "worker_id": request.worker_id,
                    "instance_id": str(request.instance_id),
                },
            )
        self.events.emit(
            "worker.heartbeat",
            {
                "worker_id": request.worker_id,
                "instance_id": str(request.instance_id),
                "active_tasks": request.active_tasks,
                "queued_tasks": request.queued_tasks,
                "cpu_usage": request.cpu_usage,
                "memory_usage": request.memory_usage,
            },
            throttle_key=f"heartbeat:{request.worker_id}",
            throttle_seconds=self.settings.monitoring_interval_seconds,
            persist=False,
        )

    def assigned_tasks(self, worker_id: WorkerName, page: TaskQuery):
        self.get(worker_id)
        return self.tasks.list(page.model_copy(update={"assigned_worker": worker_id}))

    def drain(self, worker_id: str, instance_id: UUID) -> WorkerRecord:
        self.get(worker_id)
        with timeout(3):
            record = self.workers.drain(
                WorkerIdentity(worker_id=worker_id, instance_id=instance_id)
            )
        self.events.emit(
            "worker.draining", {"worker_id": worker_id, "instance_id": str(instance_id)}
        )
        return record


def worker_service(
    workers: Annotated[WorkerRepository, Depends(worker_repository)],
    tasks: Annotated[TaskRepository, Depends(task_repository)],
    settings: SettingsDependency,
    events: DashboardEventsDependency,
) -> WorkerService:
    return WorkerService(workers, tasks, settings, events)


WorkerServiceDependency = Annotated[WorkerService, Depends(worker_service)]
