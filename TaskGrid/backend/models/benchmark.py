"""Shared benchmark configuration for the runner and future API."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    model_validator,
)

from ..constants import TaskOrder, WorkerSelection
from ..utils.datetime_utils import UtcDatetime

ExperimentID = Annotated[
    str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
]


class Policy(BaseModel):
    selection: WorkerSelection
    order: TaskOrder


class Workload(BaseModel):
    task_count: Literal[10, 50, 100, 500] = 100
    profile: Literal["uniform", "mixed"] = "mixed"
    seed: int = 42
    uniform_task: Literal["prime_count", "matrix_multiply", "array_sort"] = (
        "prime_count"
    )


class Hardware(BaseModel):
    model_config = ConfigDict(extra="forbid")

    machine: str = Field(min_length=1)
    cpu: str = Field(min_length=1)
    logical_cpus: int = Field(ge=1)
    ram_gib: float = Field(gt=0, allow_inf_nan=False)
    container_cpu_limit: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    container_memory_gib: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class Experiment(BaseModel):
    experiment_id: ExperimentID
    worker_ids: Annotated[list[str], Field(min_length=1, max_length=3)]
    hardware: dict[str, Hardware]
    repetitions: int = Field(default=3, ge=2, le=50)
    warmups: int = Field(default=1, ge=0, le=10)
    timeout_seconds: float = Field(default=600, gt=0, allow_inf_nan=False)
    poll_seconds: float = Field(default=0.1, gt=0, allow_inf_nan=False)


class BenchmarkJobRequest(BaseModel):
    """Durable scheduler-claimed request for Member 1's blocking benchmark runner."""

    model_config = ConfigDict(extra="forbid")

    experiment: Experiment
    workloads: Annotated[list[Workload], Field(min_length=1, max_length=16)]
    policies: Annotated[list[Policy], Field(min_length=1, max_length=4)] | None = None

    @model_validator(mode="after")
    def bound_work(self):
        policy_count = len(self.policies) if self.policies else 4
        task_runs = (
            sum(item.task_count for item in self.workloads)
            * (self.experiment.repetitions + self.experiment.warmups)
            * policy_count
        )
        if task_runs > 100_000:
            raise ValueError("Requested benchmark exceeds the 100,000 task run limit")
        estimated_seconds = (
            len(self.workloads)
            * policy_count
            * (self.experiment.repetitions + self.experiment.warmups)
            * self.experiment.timeout_seconds
        )
        if estimated_seconds > 86_400:
            raise ValueError("Requested benchmark suite may not exceed 24 hours")
        return self


class BenchmarkJob(BaseModel):
    # Job documents also contain the internal runner request and ownership lease.
    model_config = ConfigDict(extra="ignore")

    job_id: UUID
    experiment_id: ExperimentID
    status: Literal["queued", "running", "completed", "failed"]
    created_at: UtcDatetime
    updated_at: UtcDatetime
    started_at: UtcDatetime | None = None
    finished_at: UtcDatetime | None = None
    run_ids: list[UUID] = Field(default_factory=list)
    error: str | None = None


class BenchmarkRun(BaseModel):
    """Read contract for persisted runs, including runner metadata."""

    model_config = ConfigDict(extra="allow")

    benchmark_id: UUID
    batch_id: UUID
    experiment_id: ExperimentID
    workload: Workload
    workload_digest: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    algorithm: Policy
    worker_count: Annotated[int, Field(ge=1, le=3)]
    workers: list[dict[str, JsonValue]]
    warmup: bool
    repetition: Annotated[int, Field(ge=1)]
    status: Literal["running", "completed", "failed"]
    started_at: UtcDatetime
    finished_at: UtcDatetime | None = None
    metrics: dict[str, JsonValue] | None = None
    error: dict[str, JsonValue] | None = None
