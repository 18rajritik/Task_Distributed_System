"""Authenticated internal worker routes backed by the lifespan MongoDB pool."""

from fastapi import APIRouter, Depends, HTTPException, Response, status
from pymongo import timeout
from pymongo.database import Database

from ..config import Settings
from ..dependencies import DatabaseDependency, ResourcesDependency, require_internal_key
from ..exceptions import ApiError
from ..models.heartbeat import Heartbeat, WorkerIdentity, WorkerRegistration
from ..repositories.worker_repository import WorkerRepository
from ..services.event_service import EventService
from ..utils.datetime_utils import utc_now


def register(
    db: Database, request: WorkerRegistration, worker_timeout: int = 15
) -> None:
    """Compatibility entry point for direct registry calls."""
    repository = WorkerRepository(db, clock=utc_now)
    repository.ensure_identity_indexes()
    try:
        repository.register(request, worker_timeout)
    except ApiError as exc:
        raise HTTPException(exc.status, exc.message) from exc


def heartbeat(db: Database, request: Heartbeat, lease_seconds: int) -> None:
    """Compatibility entry point for direct heartbeat calls."""
    try:
        WorkerRepository(db, clock=utc_now).heartbeat(request, lease_seconds)
    except ApiError as exc:
        raise HTTPException(exc.status, exc.message) from exc


def internal_worker_router(settings: Settings) -> APIRouter:
    router = APIRouter(
        prefix="/internal/v1/workers",
        dependencies=[Depends(require_internal_key)],
        tags=["internal workers"],
    )

    @router.post("/register", status_code=status.HTTP_204_NO_CONTENT)
    def register_endpoint(
        request: WorkerRegistration, db: DatabaseDependency, pools: ResourcesDependency
    ) -> Response:
        previous = WorkerRepository(db).get(request.worker_id)
        with timeout(3):
            WorkerRepository(db, clock=utc_now).register(
                request, settings.worker_timeout_seconds
            )
        if previous is None or previous.instance_id != request.instance_id:
            kind = (
                "worker.recovered"
                if previous and previous.status.value == "offline"
                else "worker.registered"
            )
            EventService(db, pools.redis).emit(
                kind,
                {
                    "worker_id": request.worker_id,
                    "instance_id": str(request.instance_id),
                    "queue_name": request.queue_name,
                    "concurrency": request.concurrency,
                },
            )
        return Response(status_code=204)

    @router.post("/heartbeat", status_code=status.HTTP_204_NO_CONTENT)
    def heartbeat_endpoint(
        request: Heartbeat, db: DatabaseDependency, pools: ResourcesDependency
    ) -> Response:
        previous = WorkerRepository(db).get(request.worker_id)
        with timeout(3):
            WorkerRepository(db, clock=utc_now).heartbeat(
                request, settings.task_lease_seconds
            )
        events = EventService(db, pools.redis)
        if (
            previous
            and previous.instance_id == request.instance_id
            and previous.status.value == "offline"
        ):
            events.emit(
                "worker.recovered",
                {
                    "worker_id": request.worker_id,
                    "instance_id": str(request.instance_id),
                },
            )
        events.emit(
            "worker.heartbeat",
            {
                "worker_id": request.worker_id,
                "instance_id": str(request.instance_id),
                "active_tasks": request.active_tasks,
                "queued_tasks": request.queued_tasks,
                "cpu_usage": request.cpu_usage,
                "memory_usage": request.memory_usage,
            },
            throttle_key=f"heartbeat:{request.worker_id}",
            throttle_seconds=settings.monitoring_interval_seconds,
            persist=False,
        )
        return Response(status_code=204)

    @router.post("/drain", status_code=status.HTTP_204_NO_CONTENT)
    def drain_endpoint(
        request: WorkerIdentity, db: DatabaseDependency, pools: ResourcesDependency
    ) -> Response:
        with timeout(3):
            WorkerRepository(db, clock=utc_now).drain(request)
        EventService(db, pools.redis).emit(
            "worker.draining",
            {"worker_id": request.worker_id, "instance_id": str(request.instance_id)},
        )
        return Response(status_code=204)

    @router.post("/offline", status_code=status.HTTP_204_NO_CONTENT)
    def offline_endpoint(
        request: WorkerIdentity, db: DatabaseDependency, pools: ResourcesDependency
    ) -> Response:
        with timeout(3):
            WorkerRepository(db, clock=utc_now).offline(request)
        EventService(db, pools.redis).emit(
            "worker.offline",
            {"worker_id": request.worker_id, "instance_id": str(request.instance_id)},
        )
        return Response(status_code=204)

    return router
