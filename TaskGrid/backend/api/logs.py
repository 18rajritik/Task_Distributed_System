"""Paginated structured execution logs and bounded JSON/CSV export."""

import csv
import json
import re
from io import StringIO
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response
from pydantic import Field

from ..dependencies import log_repository
from ..models.event import ExecutionLog, LogLevel
from ..models.pagination import Page, PageParams
from ..models.worker import WorkerName
from ..repositories.log_repository import LogRepository
from ..utils.datetime_utils import UtcDatetime

router = APIRouter(prefix="/api/logs", tags=["logs"])
MAX_EXPORT_ROWS = 5000
MAX_EXPORT_BYTES = 5 * 1024 * 1024
SENSITIVE_KEYS = {
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "api_key",
    "internal_api_key",
    "mongo_uri",
    "redis_url",
    "broker_url",
    "payload",
    "result",
}
URL_CREDENTIALS = re.compile(r"(rediss?|mongodb(?:\+srv)?)://[^/@\s]+@", re.IGNORECASE)
QUERY_CREDENTIALS = re.compile(r"(?i)(token|password|secret|api_key)=([^&\s]+)")


class LogQuery(PageParams):
    severity: LogLevel | None = None
    task_id: UUID | None = None
    worker_id: WorkerName | None = None
    event_type: (
        Annotated[
            str,
            Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z][a-zA-Z0-9_.-]*$"),
        ]
        | None
    ) = None
    date_from: UtcDatetime | None = None
    date_to: UtcDatetime | None = None


def _redact(value):
    if isinstance(value, dict):
        output = {}
        for key, item in value.items():
            if key.lower() in SENSITIVE_KEYS or key.lower().endswith(
                ("_secret", "_token", "_password")
            ):
                output[key] = "[REDACTED]"
            else:
                output[key] = _redact(item)
        return output
    if isinstance(value, list):
        return [_redact(item) for item in value]
    if isinstance(value, str):
        value = URL_CREDENTIALS.sub(r"\1://[REDACTED]@", value)
        return QUERY_CREDENTIALS.sub(r"\1=[REDACTED]", value)
    return value


def _safe(event: ExecutionLog) -> ExecutionLog:
    return event.model_copy(
        update={"message": _redact(event.message), "metadata": _redact(event.metadata)}
    )


def _filters(query: LogQuery) -> dict:
    return {
        "page": PageParams(limit=query.limit, cursor=query.cursor),
        "severity": query.severity,
        "task_id": query.task_id,
        "worker_id": query.worker_id,
        "event_type": query.event_type,
        "date_from": query.date_from,
        "date_to": query.date_to,
    }


@router.get("/export")
def export_logs(
    filters: Annotated[LogQuery, Query()],
    repository: Annotated[LogRepository, Depends(log_repository)],
    format: Annotated[Literal["json", "csv"], Query()] = "json",
) -> Response:
    if filters.cursor is not None:
        raise HTTPException(
            422, "Exports do not accept cursors; narrow by date instead"
        )
    rows, truncated = repository.export_rows(
        limit=MAX_EXPORT_ROWS,
        severity=filters.severity,
        task_id=filters.task_id,
        worker_id=filters.worker_id,
        event_type=filters.event_type,
        date_from=filters.date_from,
        date_to=filters.date_to,
    )
    if truncated:
        raise HTTPException(
            413, f"Export exceeds {MAX_EXPORT_ROWS} records; narrow the filters"
        )
    safe_rows = [_safe(row).model_dump(mode="json") for row in rows]
    if format == "json":
        content = json.dumps(safe_rows, separators=(",", ":"), ensure_ascii=False)
        media_type = "application/json"
        filename = "taskgrid-logs.json"
    else:
        buffer = StringIO(newline="")
        fields = [
            "event_id",
            "timestamp",
            "severity",
            "event_type",
            "task_id",
            "worker_id",
            "attempt_id",
            "message",
            "metadata",
        ]
        writer = csv.DictWriter(buffer, fieldnames=fields)
        writer.writeheader()
        for row in safe_rows:
            row["metadata"] = json.dumps(row["metadata"], ensure_ascii=False)
            writer.writerow({key: row.get(key) for key in fields})
        content = buffer.getvalue()
        media_type = "text/csv"
        filename = "taskgrid-logs.csv"
    encoded = content.encode("utf-8")
    if len(encoded) > MAX_EXPORT_BYTES:
        raise HTTPException(
            413, f"Export exceeds {MAX_EXPORT_BYTES} bytes; narrow the filters"
        )
    return Response(
        encoded,
        media_type=media_type,
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/tasks/{task_id}", response_model=Page[ExecutionLog])
def task_logs(
    task_id: UUID,
    filters: Annotated[LogQuery, Query()],
    repository: Annotated[LogRepository, Depends(log_repository)],
) -> Page[ExecutionLog]:
    args = _filters(filters)
    args.pop("task_id")
    items, cursor = repository.list(task_id=task_id, **args)
    return Page(items=[_safe(item) for item in items], next_cursor=cursor)


@router.get("/workers/{worker_id}", response_model=Page[ExecutionLog])
def worker_logs(
    worker_id: WorkerName,
    filters: Annotated[LogQuery, Query()],
    repository: Annotated[LogRepository, Depends(log_repository)],
) -> Page[ExecutionLog]:
    args = _filters(filters)
    args.pop("worker_id")
    items, cursor = repository.list(worker_id=worker_id, **args)
    return Page(items=[_safe(item) for item in items], next_cursor=cursor)


@router.get("", response_model=Page[ExecutionLog])
def list_logs(
    filters: Annotated[LogQuery, Query()],
    repository: Annotated[LogRepository, Depends(log_repository)],
) -> Page[ExecutionLog]:
    args = _filters(filters)
    items, cursor = repository.list(**args)
    return Page(items=[_safe(item) for item in items], next_cursor=cursor)
