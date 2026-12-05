"""Validated metric snapshots for the future monitoring API."""

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from ..constants import TaskStatus, WorkerStatus
from ..utils.datetime_utils import UtcDatetime, utc_now

Count = Annotated[int, Field(ge=0)]
Rate = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class SystemMetrics(BaseModel):
    model_config = ConfigDict(extra="forbid")

    created_at: UtcDatetime = Field(default_factory=utc_now)
    window_seconds: Annotated[int, Field(gt=0)] = 60
    task_counts: dict[TaskStatus, Count] = Field(default_factory=dict)
    worker_counts: dict[WorkerStatus, Count] = Field(default_factory=dict)
    completed_per_second: Rate = 0
    average_waiting_ms: Rate | None = None
    average_execution_ms: Rate | None = None
    total_tasks: Count = 0
    pending_tasks: Count = 0
    queued_tasks: Count = 0
    running_tasks: Count = 0
    completed_tasks: Count = 0
    failed_tasks: Count = 0
    retrying_tasks: Count = 0
    online_workers: Count = 0
    offline_workers: Count = 0
    queue_depth: Count = 0
    retry_count: Count = 0
    retried_tasks: Count = 0


class WorkerMetric(BaseModel):
    model_config = ConfigDict(extra="forbid")

    worker_id: str
    instance_id: str
    status: WorkerStatus
    active_tasks: Count
    queued_tasks: Count | None = None
    concurrency: Count
    cpu_usage: Rate | None = None
    memory_usage: Rate | None = None
    memory_rss_bytes: Count | None = None
    memory_limit_bytes: Count | None = None
    last_heartbeat: UtcDatetime


class TaskMetrics(BaseModel):
    model_config = ConfigDict(extra="forbid")

    total: Count
    pending: Count
    queued: Count
    running: Count
    completed: Count
    failed: Count
    retrying: Count
    cancelled: Count
    retry_count: Count
    retried_tasks: Count
    queue_depth: Count


class ThroughputMetrics(BaseModel):
    model_config = ConfigDict(extra="forbid")

    created_at: UtcDatetime = Field(default_factory=utc_now)
    window_seconds: Annotated[int, Field(gt=0)]
    completed_tasks: Count
    completed_per_second: Rate
    average_execution_ms: Rate | None = None
    average_waiting_ms: Rate | None = None


class WorkerMetrics(BaseModel):
    model_config = ConfigDict(extra="forbid")

    workers: list[WorkerMetric]
    online: Count
    offline: Count
    sampled_at: UtcDatetime = Field(default_factory=utc_now)
