"""Persisted execution logs and versioned dashboard event envelopes."""

from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, JsonValue

from ..utils.datetime_utils import UtcDatetime, utc_now

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
EventType = Literal[
    "task.created",
    "task.queued",
    "task.started",
    "task.completed",
    "task.failed",
    "task.retrying",
    "task.reassigned",
    "task.cancelled",
    "worker.registered",
    "worker.heartbeat",
    "worker.offline",
    "worker.recovered",
    "worker.draining",
    "scheduler.updated",
    "metrics.updated",
    "benchmark.completed",
]


class ExecutionLog(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    id: str | None = None
    event_id: UUID = Field(default_factory=uuid4)
    timestamp: UtcDatetime = Field(
        default_factory=utc_now,
        validation_alias=AliasChoices("timestamp", "created_at"),
    )
    severity: LogLevel = Field(validation_alias=AliasChoices("severity", "level"))
    source: Annotated[str, Field(min_length=1, max_length=128)]
    message: Annotated[str, Field(min_length=1, max_length=4096)]
    event_type: str | None = Field(
        default=None, validation_alias=AliasChoices("event_type", "event")
    )
    task_id: UUID | None = None
    attempt_id: UUID | None = None
    worker_id: str | None = None
    batch_id: UUID | None = None
    metadata: dict[str, JsonValue] = Field(default_factory=dict)

    @property
    def created_at(self) -> UtcDatetime:
        """Compatibility accessor for repositories written against the old schema."""
        return self.timestamp

    @property
    def level(self) -> LogLevel:
        return self.severity

    @property
    def event(self) -> str | None:
        return self.event_type


class DashboardEvent(BaseModel):
    """Wire envelope consumed by React and published on the shared Redis channel."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    event_type: EventType
    timestamp: UtcDatetime = Field(default_factory=utc_now)
    data: dict[str, JsonValue] = Field(default_factory=dict)
