"""Typed FastAPI access to settings, connection pools and repositories."""

from secrets import compare_digest
from typing import Annotated

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pymongo.database import Database

from .config import Settings
from .database import DatabaseResources
from .exceptions import StoreUnavailable
from .repositories.benchmark_repository import BenchmarkRepository
from .repositories.log_repository import LogRepository
from .repositories.metrics_repository import MetricsRepository
from .repositories.scheduler_repository import SchedulerRepository
from .repositories.task_repository import TaskRepository
from .repositories.worker_repository import WorkerRepository
from .services.event_service import EventService


def app_settings(request: Request) -> Settings:
    return request.app.state.settings


def resources(request: Request) -> DatabaseResources:
    return request.app.state.resources


def database(pools: Annotated[DatabaseResources, Depends(resources)]) -> Database:
    if not pools:
        raise StoreUnavailable()
    pools.initialize()
    return pools.database


DatabaseDependency = Annotated[Database, Depends(database)]
ResourcesDependency = Annotated[DatabaseResources, Depends(resources)]
SettingsDependency = Annotated[Settings, Depends(app_settings)]


def dashboard_events(pools: ResourcesDependency) -> EventService:
    if not pools:
        raise StoreUnavailable()
    return EventService(pools.database, pools.redis)


DashboardEventsDependency = Annotated[EventService, Depends(dashboard_events)]


def task_repository(db: DatabaseDependency) -> TaskRepository:
    return TaskRepository(db.tasks)


def worker_repository(db: DatabaseDependency) -> WorkerRepository:
    return WorkerRepository(db)


def log_repository(db: DatabaseDependency) -> LogRepository:
    return LogRepository(db)


def benchmark_repository(db: DatabaseDependency) -> BenchmarkRepository:
    return BenchmarkRepository(db)


def metrics_repository(db: DatabaseDependency) -> MetricsRepository:
    return MetricsRepository(db)


def scheduler_repository(db: DatabaseDependency) -> SchedulerRepository:
    return SchedulerRepository(db)


_bearer = HTTPBearer(auto_error=False)


def require_internal_key(
    settings: SettingsDependency,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> None:
    key = settings.internal_api_key.get_secret_value().encode()
    if credentials is None or not compare_digest(credentials.credentials.encode(), key):
        raise HTTPException(
            401, "Invalid service credentials", headers={"WWW-Authenticate": "Bearer"}
        )


def require_production_key(
    settings: SettingsDependency,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> None:
    if settings.app_env == "production":
        require_internal_key(settings, credentials)
