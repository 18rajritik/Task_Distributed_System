"""Scheduler policy and persisted process status."""

from datetime import timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from ..constants import TaskStatus
from ..dependencies import (
    DashboardEventsDependency,
    SettingsDependency,
    require_internal_key,
)
from ..exceptions import Conflict
from ..models.pagination import Page
from ..models.scheduler import SchedulerConfig, SchedulerPolicy
from ..models.task import TaskQuery, TaskRecord
from ..repositories.benchmark_repository import BenchmarkRepository
from ..repositories.scheduler_repository import SchedulerRepository
from ..services.worker_service import WorkerServiceDependency
from ..utils.datetime_utils import UtcDatetime, utc_now

router = APIRouter(prefix="/api/scheduler", tags=["scheduler"])
WAITING = (TaskStatus.PENDING, TaskStatus.RETRYING)


class SchedulerStatus(BaseModel):
    status: Literal["running", "degraded", "stopped", "stale", "unknown"]
    last_tick_at: UtcDatetime | None
    waiting: int
    queued: int
    running: int
    healthy_workers: int
    leader_id: str | None = None
    fencing_token: int | None = None
    lease_expires_at: UtcDatetime | None = None


@router.get("/algorithm")
def algorithm(
    service: WorkerServiceDependency, settings: SettingsDependency
) -> SchedulerConfig:
    return SchedulerRepository(service.workers.db).get_or_seed(settings)


@router.put("/algorithm", dependencies=[Depends(require_internal_key)])
def set_algorithm(
    policy: SchedulerPolicy,
    service: WorkerServiceDependency,
    events: DashboardEventsDependency,
) -> SchedulerConfig:
    if BenchmarkRepository(service.workers.db).lock() is not None:
        raise Conflict("Scheduler policy is locked while a benchmark suite runs")
    result = SchedulerRepository(service.workers.db).set(policy)
    events.emit("scheduler.updated", result.model_dump(mode="json"))
    return result


@router.get("/status")
def current_status(
    service: WorkerServiceDependency, settings: SettingsDependency
) -> SchedulerStatus:
    now = utc_now()
    heartbeat = SchedulerRepository(service.workers.db).process_status()
    last_tick = heartbeat.last_tick_at if heartbeat is not None else None
    state = heartbeat.status if heartbeat is not None else "unknown"
    if (
        last_tick is not None
        and state != "stopped"
        and now - last_tick
        > timedelta(
            seconds=max(15, settings.scheduler_interval_seconds * 3),
        )
    ):
        state = "stale"
    counts = service.tasks.count_statuses(
        (*WAITING, TaskStatus.QUEUED, TaskStatus.RUNNING)
    )
    workers = service.workers.healthy(
        cutoff=now - timedelta(seconds=settings.worker_timeout_seconds)
    )
    return SchedulerStatus(
        status=state,
        last_tick_at=last_tick,
        waiting=sum(counts.get(item, 0) for item in WAITING),
        queued=counts.get(TaskStatus.QUEUED, 0),
        running=counts.get(TaskStatus.RUNNING, 0),
        healthy_workers=len(workers),
        **({"leader_id": leader.get("leader_id"), "fencing_token": leader.get("fencing_token"), "lease_expires_at": leader.get("lease_expires_at")} if (leader := SchedulerRepository(service.workers.db).leader_status()) else {}),
    )


@router.get("/queue")
def queue(
    page: Annotated[TaskQuery, Query()],
    service: WorkerServiceDependency,
) -> Page[TaskRecord]:
    items, cursor = service.tasks.list(page, statuses=WAITING)
    return Page(items=items, next_cursor=cursor)
