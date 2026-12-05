"""Public worker views and authenticated lifecycle commands."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response
from pydantic import BaseModel, ConfigDict

from ..dependencies import require_internal_key
from ..models.heartbeat import Heartbeat, WorkerRegistration
from ..models.pagination import Page
from ..models.task import TaskQuery, TaskRecord
from ..models.worker import WorkerName, WorkerQuery, WorkerRecord
from ..services.worker_service import WorkerServiceDependency

router = APIRouter(prefix="/api/workers", tags=["workers"])
internal_only = [Depends(require_internal_key)]


class DrainRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instance_id: UUID


@router.post("/register", status_code=204, dependencies=internal_only)
def register_worker(
    request: WorkerRegistration, service: WorkerServiceDependency
) -> Response:
    service.register(request)
    return Response(status_code=204)


@router.post("/heartbeat", status_code=204, dependencies=internal_only)
def worker_heartbeat(request: Heartbeat, service: WorkerServiceDependency) -> Response:
    service.heartbeat(request)
    return Response(status_code=204)


@router.get("")
def list_workers(
    page: Annotated[WorkerQuery, Query()],
    service: WorkerServiceDependency,
) -> Page[WorkerRecord]:
    items, cursor = service.workers.list(page)
    return Page(items=items, next_cursor=cursor)


@router.get("/{worker_id}")
def get_worker(worker_id: WorkerName, service: WorkerServiceDependency) -> WorkerRecord:
    return service.get(worker_id)


@router.get("/{worker_id}/tasks")
def worker_tasks(
    worker_id: WorkerName,
    page: Annotated[TaskQuery, Query()],
    service: WorkerServiceDependency,
) -> Page[TaskRecord]:
    items, cursor = service.assigned_tasks(worker_id, page)
    return Page(items=items, next_cursor=cursor)


@router.post("/{worker_id}/drain", dependencies=internal_only)
def drain_worker(
    worker_id: WorkerName, request: DrainRequest, service: WorkerServiceDependency
) -> WorkerRecord:
    return service.drain(worker_id, request.instance_id)
