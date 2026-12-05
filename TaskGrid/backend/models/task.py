"""Task submission and stored task records."""

from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    ValidationInfo,
    field_validator,
    model_validator,
)

from ..constants import TaskStatus, TaskType
from ..utils.datetime_utils import UtcDatetime, utc_now
from .pagination import PageParams


class PrimeCountPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    limit: Annotated[int, Field(strict=True, ge=2, le=1_000_000)]


class FibonacciPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    n: Annotated[int, Field(strict=True, ge=0, le=78)]


class FactorialPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    n: Annotated[int, Field(strict=True, ge=0, le=1000)]


BoundedInteger = Annotated[int, Field(strict=True, ge=-1_000_000, le=1_000_000)]
MatrixInteger = Annotated[int, Field(strict=True, ge=-1000, le=1000)]
MatrixRow = Annotated[list[MatrixInteger], Field(min_length=1, max_length=32)]
Matrix = Annotated[list[MatrixRow], Field(min_length=1, max_length=32)]


class ArraySortPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    values: Annotated[list[BoundedInteger], Field(max_length=4096)]


class MatrixMultiplyPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    left: Matrix
    right: Matrix

    @model_validator(mode="after")
    def validate_shape(self) -> Self:
        for matrix in (self.left, self.right):
            if any(len(row) != len(matrix[0]) for row in matrix):
                raise ValueError("Matrices must be rectangular")
        if len(self.left[0]) != len(self.right):
            raise ValueError("Left column count must match right row count")
        return self


class Sha256Payload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: Annotated[str, Field(strict=True, max_length=65_536)]

    @field_validator("text")
    @classmethod
    def validate_utf8(cls, text: str) -> str:
        if len(text.encode("utf-8")) > 65_536:
            raise ValueError("Text exceeds 65536 UTF-8 bytes")
        return text


class DelayPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    milliseconds: Annotated[int, Field(strict=True, ge=0, le=20_000)]


PAYLOAD_SCHEMAS: dict[TaskType, type[BaseModel]] = {
    TaskType.PRIME_COUNT: PrimeCountPayload,
    TaskType.FIBONACCI: FibonacciPayload,
    TaskType.FACTORIAL: FactorialPayload,
    TaskType.ARRAY_SORT: ArraySortPayload,
    TaskType.MATRIX_MULTIPLY: MatrixMultiplyPayload,
    TaskType.SHA256: Sha256Payload,
    TaskType.DELAY: DelayPayload,
}


def validate_payload(task_type: TaskType, payload: object) -> BaseModel:
    """Validate inputs consistently at submission and execution."""
    return PAYLOAD_SCHEMAS[task_type].model_validate(payload)


class TaskSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    task_type: TaskType
    payload: dict[str, JsonValue]
    priority: Annotated[int, Field(strict=True, ge=1, le=5)] = 3

    @field_validator(
        "task_type",
        mode="before",
        json_schema_input_type=TaskType | Literal["prime_calculation"],
    )
    @classmethod
    def normalize_task_type(cls, value: object) -> object:
        return TaskType.PRIME_COUNT.value if value == "prime_calculation" else value

    @field_validator("payload", mode="before")
    @classmethod
    def check_payload(
        cls, payload: object, info: ValidationInfo
    ) -> dict[str, JsonValue]:
        task_type = info.data.get("task_type")
        if task_type is None:
            raise ValueError(
                "A supported task_type is required before validating input"
            )
        return validate_payload(task_type, payload).model_dump()


class ExecutionEvent(BaseModel):
    attempt_id: UUID
    worker_id: str
    status: TaskStatus
    created_at: UtcDatetime
    execution_time_ms: Annotated[float, Field(ge=0)]
    error_message: str | None = None


class DispatchMetadata(BaseModel):
    state: Literal["pending", "published"]
    queue: str
    instance_id: UUID
    published_at: UtcDatetime | None = None


class SchedulingEvent(BaseModel):
    kind: Literal[
        "reserved",
        "published",
        "lease_expired",
        "recovery_initiated",
        "retry_exhausted",
        "reassigned",
    ]
    attempt_id: UUID
    worker_id: str
    created_at: UtcDatetime


class TaskRecord(TaskSubmission):
    benchmark_timing: dict | None = Field(default=None, exclude=True)
    benchmark_policy: dict[str, str] | None = Field(default=None, exclude=True)
    dispatch: DispatchMetadata | None = Field(default=None, exclude=True)
    scheduling_events: list[SchedulingEvent] = Field(default_factory=list, exclude=True)
    execution_events: list[ExecutionEvent] = Field(default_factory=list, exclude=True)
    task_id: UUID
    status: TaskStatus = TaskStatus.PENDING
    assigned_worker: str | None = None
    attempt_id: UUID | None = None
    retry_not_before: UtcDatetime | None = None
    retry_of: UUID | None = None
    failure_retryable: bool | None = None
    retry_count: Annotated[int, Field(ge=0)] = 0
    max_retries: Annotated[int, Field(ge=0)] = 3
    created_at: UtcDatetime = Field(default_factory=utc_now)
    queued_at: UtcDatetime | None = None
    started_at: UtcDatetime | None = None
    completed_at: UtcDatetime | None = None
    updated_at: UtcDatetime = Field(default_factory=utc_now)
    lease_expires_at: UtcDatetime | None = None
    execution_time_ms: Annotated[float, Field(ge=0)] | None = None
    waiting_time_ms: Annotated[float, Field(ge=0)] | None = None
    result: JsonValue = None
    error_message: str | None = None
    batch_id: UUID | None = None


class TaskQuery(PageParams):
    status: TaskStatus | None = None
    batch_id: UUID | None = None
    task_type: TaskType | None = None
    priority: Annotated[int, Field(ge=1, le=5)] | None = None
    assigned_worker: (
        Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")] | None
    ) = None
    created_from: UtcDatetime | None = None
    created_to: UtcDatetime | None = None

    @model_validator(mode="after")
    def validate_date_range(self) -> Self:
        if (
            self.created_from is not None
            and self.created_to is not None
            and self.created_from >= self.created_to
        ):
            raise ValueError("created_from must precede created_to")
        return self
