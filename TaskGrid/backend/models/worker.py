"""Worker registration and monitoring record."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, StringConstraints

from ..constants import TaskType, WorkerStatus
from ..utils.datetime_utils import UtcDatetime, utc_now
from .pagination import PageParams

WorkerName = Annotated[
    str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
]
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Count = Annotated[int, Field(ge=0)]
Percentage = Annotated[float, Field(ge=0, le=100)]


class WorkerHealthEvent(BaseModel):
    kind: Literal["worker_suspected_offline", "worker_reconnected"]
    instance_id: UUID
    created_at: UtcDatetime


class WorkerRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    worker_id: Name
    instance_id: UUID
    hostname: Name
    queue_name: Name
    status: WorkerStatus = WorkerStatus.ONLINE
    offline_reason: Literal["heartbeat_timeout", "shutdown"] | None = None
    offline_previous_status: WorkerStatus | None = None
    health_events: list[WorkerHealthEvent] = Field(default_factory=list)
    concurrency: PositiveInt
    active_tasks: Count = 0
    queued_tasks: Count | None = 0
    completed_tasks: Count = 0
    failed_tasks: Count = 0
    cpu_usage: Percentage | None = None
    memory_usage: Percentage | None = None
    memory_rss_bytes: Count | None = None
    memory_limit_bytes: PositiveInt | None = None
    uptime_seconds: Annotated[float, Field(ge=0, allow_inf_nan=False)] = 0
    active_attempts: list[dict[str, UUID]] = Field(default_factory=list)
    instance_started_at: UtcDatetime | None = None
    registered_at: UtcDatetime = Field(default_factory=utc_now)
    last_heartbeat: UtcDatetime = Field(default_factory=utc_now)
    supported_task_types: Annotated[list[TaskType], Field(min_length=1)]


class WorkerQuery(PageParams):
    status: WorkerStatus | None = None
