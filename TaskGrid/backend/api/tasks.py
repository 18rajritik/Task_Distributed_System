"""Task submission, state and history REST interfaces."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Response, status
from pydantic import BaseModel, ConfigDict, Field

from ..dependencies import require_production_key
from ..models.event import ExecutionLog, LogLevel
from ..models.pagination import Page, PageParams
from ..models.task import (
    ExecutionEvent,
    SchedulingEvent,
    TaskQuery,
    TaskRecord,
    TaskSubmission,
)
from ..services.task_service import TaskServiceDependency

router = APIRouter(prefix="/api/tasks", tags=["tasks"])
write_auth = [Depends(require_production_key)]
IdempotencyKey = Annotated[
    str | None,
    Header(alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[!-~]+$"),
]


class BatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tasks: Annotated[list[TaskSubmission], Field(min_length=1, max_length=500)]


class BatchResponse(BaseModel):
    batch_id: UUID
    tasks: list[TaskRecord]


class HistoryQuery(PageParams):
    level: LogLevel | None = None


class TaskHistory(Page[ExecutionLog]):
    execution_events: list[ExecutionEvent]
    scheduling_events: list[SchedulingEvent]


def submission_status(response: Response, replay: bool) -> None:
    if replay:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotency-Replayed"] = "true"


@router.post(
    "", status_code=201, dependencies=write_auth, responses={200: {"model": TaskRecord}}
)
def submit_task(
    request: TaskSubmission,
    response: Response,
    service: TaskServiceDependency,
    idempotency_key: IdempotencyKey = None,
) -> TaskRecord:
    tasks, replay = service.submit(
        [request], batch=False, idempotency_key=idempotency_key
    )
    submission_status(response, replay)
    response.headers["Location"] = f"/api/tasks/{tasks[0].task_id}"
    return tasks[0]


@router.post(
    "/batch",
    status_code=201,
    dependencies=write_auth,
    responses={200: {"model": BatchResponse}},
)
def submit_batch(
    request: BatchRequest,
    response: Response,
    service: TaskServiceDependency,
    idempotency_key: IdempotencyKey = None,
) -> BatchResponse:
    tasks, replay = service.submit(
        request.tasks, batch=True, idempotency_key=idempotency_key
    )
    submission_status(response, replay)
    return BatchResponse(batch_id=tasks[0].batch_id, tasks=tasks)


@router.get("")
def list_tasks(
    page: Annotated[TaskQuery, Query()], service: TaskServiceDependency
) -> Page[TaskRecord]:
    items, cursor = service.tasks.list(page)
    return Page(items=items, next_cursor=cursor)


@router.get("/{task_id}")
def get_task(task_id: UUID, service: TaskServiceDependency) -> TaskRecord:
    return service.get(task_id)


@router.post(
    "/{task_id}/retry",
    status_code=201,
    dependencies=write_auth,
    responses={200: {"model": TaskRecord}},
)
def retry_task(
    task_id: UUID, response: Response, service: TaskServiceDependency
) -> TaskRecord:
    task, replay = service.retry(task_id)
    submission_status(response, replay)
    response.headers["Location"] = f"/api/tasks/{task.task_id}"
    return task


@router.post("/{task_id}/cancel", dependencies=write_auth)
def cancel_task(task_id: UUID, service: TaskServiceDependency) -> TaskRecord:
    return service.cancel(task_id)


@router.get("/{task_id}/logs")
def task_logs(
    task_id: UUID,
    page: Annotated[HistoryQuery, Query()],
    service: TaskServiceDependency,
) -> TaskHistory:
    task, items, cursor = service.history(task_id, page, page.level)
    return TaskHistory(
        items=items,
        next_cursor=cursor,
        execution_events=task.execution_events,
        scheduling_events=task.scheduling_events,
    )
