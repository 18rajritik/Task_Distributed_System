"""REST monitoring snapshots and persisted metrics history."""

from typing import Annotated

from fastapi import APIRouter, Query

from ..dependencies import DatabaseDependency, SettingsDependency
from ..models.metrics import (
    SystemMetrics,
    TaskMetrics,
    ThroughputMetrics,
    WorkerMetrics,
)
from ..services.metrics_service import MetricsService

router = APIRouter(prefix="/api/metrics", tags=["metrics"])
Window = Annotated[int, Query(ge=1, le=86_400)]


def service(db, settings) -> MetricsService:
    return MetricsService(db, settings.worker_timeout_seconds)


@router.get("", response_model=SystemMetrics)
def get_metrics(
    db: DatabaseDependency,
    settings: SettingsDependency,
    window_seconds: Window = 60,
) -> SystemMetrics:
    return service(db, settings).snapshot(window_seconds)


@router.get("/workers", response_model=WorkerMetrics)
def get_worker_metrics(
    db: DatabaseDependency, settings: SettingsDependency
) -> WorkerMetrics:
    return service(db, settings).workers()


@router.get("/tasks", response_model=TaskMetrics)
def get_task_metrics(
    db: DatabaseDependency, settings: SettingsDependency
) -> TaskMetrics:
    return service(db, settings).tasks()


@router.get("/throughput", response_model=ThroughputMetrics)
def get_throughput(
    db: DatabaseDependency,
    settings: SettingsDependency,
    window_seconds: Window = 60,
) -> ThroughputMetrics:
    return service(db, settings).throughput(window_seconds)


@router.get("/history", response_model=list[SystemMetrics])
def get_history(
    db: DatabaseDependency,
    settings: SettingsDependency,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
) -> list[SystemMetrics]:
    return service(db, settings).history_page(limit)
