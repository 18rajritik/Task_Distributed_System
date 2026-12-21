"""FastAPI application factory and process-scoped lifespan."""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from time import perf_counter
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from redis.exceptions import RedisError

from .api.benchmarks import router as benchmarks_router
from .api.health import router as health_router
from .api.internal_workers import internal_worker_router
from .api.logs import router as logs_router
from .api.metrics import router as metrics_router
from .api.scheduler import router as scheduler_router
from .api.tasks import router as tasks_router
from .api.team import router as team_router
from .api.websocket import router as websocket_router
from .api.workers import router as workers_router
from .config import Settings, get_settings
from .database import DatabaseResources
from .exceptions import ErrorResponse, install_error_handlers
from .services.event_service import EventService
from .services.metrics_service import MetricsService
from .utils.datetime_utils import utc_now

logger = logging.getLogger(__name__)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "time": utc_now().isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            **getattr(record, "fields", {}),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        if record.stack_info:
            payload["stack_info"] = self.formatStack(record.stack_info)
        return json.dumps(payload)


def configure_logging(level: str) -> None:
    backend_logger = logging.getLogger("backend")
    backend_logger.setLevel(level)
    if not any(
        isinstance(handler.formatter, JsonFormatter)
        for handler in backend_logger.handlers
    ):
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        backend_logger.addHandler(handler)
    backend_logger.propagate = False


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        configure_logging(settings.log_level)
        pools = await run_in_threadpool(DatabaseResources, settings)
        sampler = None
        instance_id = settings.instance_id
        heartbeat = None
        try:
            app.state.resources = pools
            startup_lock = pools.redis.lock("taskgrid:startup-lock", timeout=60, blocking_timeout=30)
            acquired = await run_in_threadpool(startup_lock.acquire)
            if not acquired:
                raise RuntimeError("Timed out waiting for the shared startup lock")
            try:
                await run_in_threadpool(pools.check_mongodb)
            finally:
                await run_in_threadpool(startup_lock.release)
            sampler = asyncio.create_task(_sample_metrics(pools, settings))
            heartbeat = asyncio.create_task(_instance_heartbeat(pools, instance_id))
            yield
        finally:
            if sampler is not None:
                sampler.cancel()
                await asyncio.gather(sampler, return_exceptions=True)
            if heartbeat is not None:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
            try:
                pools.redis.delete(f"taskgrid:backend-instance:{instance_id}")
            except RedisError:
                pass
            await run_in_threadpool(pools.close)
            app.state.resources = None

    app = FastAPI(
        title=settings.app_name,
        lifespan=lifespan,
        responses={422: {"model": ErrorResponse}, 500: {"model": ErrorResponse}},
    )
    app.state.settings = settings
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_methods=["GET", "POST", "PUT"],
        allow_headers=["Content-Type", "Authorization", "Idempotency-Key"],
        expose_headers=["X-Request-ID", "X-Served-By", "Location", "Idempotency-Replayed"],
    )
    install_error_handlers(app)
    app.include_router(health_router)
    app.include_router(tasks_router)
    app.include_router(team_router)
    app.include_router(workers_router)
    app.include_router(scheduler_router)
    app.include_router(benchmarks_router)
    app.include_router(logs_router)
    app.include_router(metrics_router)
    app.include_router(websocket_router)
    app.include_router(internal_worker_router(settings))

    @app.middleware("http")
    async def log_request(request: Request, call_next):
        request_id = str(uuid4())
        started = perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-ID"] = request_id
            response.headers["X-Served-By"] = settings.instance_id
            return response
        finally:
            logger.info(
                "HTTP request",
                extra={
                    "fields": {
                        "request_id": request_id,
                        "method": request.method,
                        "route": getattr(request.scope.get("route"), "path", None),
                        "status": status,
                        "elapsed_ms": round((perf_counter() - started) * 1000, 2),
                    }
                },
            )

    return app


async def _instance_heartbeat(pools: DatabaseResources, instance_id: str) -> None:
    while True:
        await run_in_threadpool(pools.redis.setex, f"taskgrid:backend-instance:{instance_id}", 15, utc_now().isoformat())
        await asyncio.sleep(5)


async def _sample_metrics(pools: DatabaseResources, settings: Settings) -> None:
    """Persist and broadcast bounded snapshots at the configured monitoring rate."""
    while True:
        await asyncio.sleep(settings.monitoring_interval_seconds)
        try:
            snapshot = await run_in_threadpool(
                MetricsService(
                    pools.database, settings.worker_timeout_seconds
                ).record_snapshot,
                max(60, settings.monitoring_interval_seconds),
            )
            await run_in_threadpool(
                EventService(pools.database, pools.redis).emit,
                "metrics.updated",
                {"snapshot": snapshot.model_dump(mode="json")},
                timestamp=snapshot.created_at,
                persist=False,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("Monitoring snapshot failed", exc_info=True)
