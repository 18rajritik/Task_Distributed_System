"""Authenticated worker registration and telemetry contracts."""

from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, PositiveInt

from ..constants import TaskType
from ..utils.datetime_utils import UtcDatetime
from .worker import Count, Name, Percentage, WorkerName


class WorkerIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid")

    worker_id: WorkerName
    instance_id: UUID


class WorkerRegistration(WorkerIdentity):
    hostname: Name
    queue_name: WorkerName
    concurrency: Annotated[PositiveInt, Field(le=1024)]
    started_at: UtcDatetime
    supported_task_types: Annotated[
        list[TaskType], Field(min_length=1, max_length=len(TaskType))
    ]


class ActiveAttempt(BaseModel):
    task_id: UUID
    attempt_id: UUID


class Heartbeat(WorkerIdentity):
    active_tasks: Count
    queued_tasks: Count | None = None
    completed_tasks: Count
    failed_tasks: Count
    cpu_usage: Percentage | None = None
    memory_usage: Percentage | None = None
    memory_rss_bytes: Count | None = None
    memory_limit_bytes: PositiveInt | None = None
    uptime_seconds: Annotated[float, Field(ge=0, allow_inf_nan=False)]
    active_attempts: Annotated[list[ActiveAttempt], Field(max_length=1024)]
