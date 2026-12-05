"""Persistent scheduler policy."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from ..constants import TaskOrder, WorkerSelection
from ..utils.datetime_utils import UtcDatetime, utc_now


class SchedulerPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    worker_selection: WorkerSelection
    task_order: TaskOrder


class SchedulerConfig(SchedulerPolicy):
    config_id: Literal["default"] = "default"
    updated_at: UtcDatetime = Field(default_factory=utc_now)


class SchedulerProcessState(BaseModel):
    status: Literal["running", "degraded", "stopped"]
    last_tick_at: UtcDatetime
