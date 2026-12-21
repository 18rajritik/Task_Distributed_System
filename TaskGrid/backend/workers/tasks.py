"""Celery diagnostics and MongoDB-owned computational attempts."""

import os
from time import perf_counter
from uuid import UUID

from celery import Task
from celery.utils.log import get_task_logger
from pydantic import JsonValue
from redis import Redis

from ..config import get_settings
from ..constants import TaskStatus, TaskType, WorkerStatus
from ..database import create_client
from ..models.event import ExecutionLog
from ..models.task import validate_payload
from ..repositories.log_repository import LogRepository
from ..repositories.task_repository import AttemptOwner, TaskRepository
from ..services.event_service import EventService
from ..services.fault_tolerance import failure_outcome
from ..utils.datetime_utils import utc_now
from . import registry
from .celery_app import DEMO_TASK, app, get_worker_settings
from .executor import is_retryable
from .registry import execute

logger = get_task_logger(__name__)


@app.task(bind=True, name=DEMO_TASK, max_retries=0)
def worker_probe(self: Task) -> dict[str, str | int]:
    """Report the worker and child process handling this delivery."""
    worker = get_worker_settings()
    queue = self.request.delivery_info.get("routing_key", worker.worker_queue)
    logger.info("Worker probe handled by %s on queue %s", worker.worker_id, queue)
    return {
        "worker_id": worker.worker_id,
        "queue": queue,
        "hostname": self.request.hostname,
        "pid": os.getpid(),
    }


@app.task(name="taskgrid.execute_attempt", max_retries=0, ignore_result=True)
def execute_attempt(
    task_id: str,
    attempt_id: str,
    worker_id: str,
    task_type: str,
    payload: dict[str, JsonValue],
) -> None:
    """Execute only the current authorized delivery and atomically record its outcome."""
    worker = get_worker_settings()
    if worker_id != worker.worker_id:
        return
    try:
        task_id = str(UUID(task_id))
        attempt_id = str(UUID(attempt_id))
        kind = TaskType(task_type)
    except (ValueError, TypeError, AttributeError):
        logger.warning(
            "Rejected malformed execution delivery on worker %s", worker.worker_id
        )
        return

    settings = get_settings()
    instance = registry.instance_id()
    ownership = AttemptOwner(UUID(task_id), UUID(attempt_id), worker_id, instance)
    with create_client(settings) as client:
        database = client[settings.mongo_db_name]
        if getattr(settings, "taskgrid_demo_mode", False) and settings.app_env != "production":
            fault = database.demo_faults.find_one({"type": {"$in": ["kill_worker", "pause_worker", "force_timeout"]}, "target": {"$in": [worker_id, "global"]}})
            if fault:
                logger.warning("Demo fault %s intercepted execution on %s", fault["type"], worker_id)
                return
        if instance is not None and not database.workers.find_one(
            {
                "worker_id": worker_id,
                "instance_id": str(instance),
                "status": {"$in": [WorkerStatus.ONLINE.value, WorkerStatus.BUSY.value]},
            },
            {"_id": 1},
        ):
            return
        tasks = TaskRepository(database.tasks)
        started = utc_now()
        record = tasks.start_attempt(ownership, task_type, payload, now=started)
        if record is None:
            return

        event_redis = None
        events = None
        redis_url = getattr(settings, "redis_url", None)
        if redis_url:
            event_redis = Redis.from_url(
                redis_url, socket_connect_timeout=1, socket_timeout=1
            )
            events = EventService(database, event_redis)
            events.emit(
                "task.started",
                {"task_id": task_id, "attempt_id": attempt_id, "worker_id": worker_id},
                timestamp=started,
            )

        elapsed_start = perf_counter()
        result = None
        error = None
        retryable = False
        try:
            validated_payload = validate_payload(kind, record.get("payload", payload))
            result = execute(kind, validated_payload)
        except Exception as exc:  # noqa: BLE001
            error = f"Execution failed ({type(exc).__name__})"
            retryable = is_retryable(exc)

        completed = utc_now()
        duration = (perf_counter() - elapsed_start) * 1000
        status = TaskStatus.COMPLETED
        fields = {
            "completed_at": completed,
            "updated_at": completed,
            "lease_expires_at": None,
            "execution_time_ms": duration,
            "waiting_time_ms": max(
                0, (started - record["created_at"]).total_seconds() * 1000
            ),
            "result": result,
            "error_message": error,
        }
        fields["status"] = status.value
        if error is not None:
            fields.update(
                failure_outcome(record, now=completed, error=error, retryable=retryable)
            )
            status = TaskStatus(fields["status"])

        event = {
            "attempt_id": attempt_id,
            "worker_id": worker_id,
            "status": status.value,
            "created_at": completed,
            "execution_time_ms": duration,
            "error_message": error,
        }
        if tasks.complete_attempt(
            ownership,
            fields,
            event=event,
            benchmark_record=record,
            retryable=retryable,
        ):
            registry.record_outcome(failed=error is not None)
            event_type = (
                "task.completed"
                if status == TaskStatus.COMPLETED
                else "task.retrying"
                if status == TaskStatus.RETRYING
                else "task.failed"
            )
            if events is not None:
                events.emit(
                    event_type,
                    {
                        "task_id": task_id,
                        "attempt_id": attempt_id,
                        "worker_id": worker_id,
                        "status": status.value,
                        "execution_time_ms": duration,
                        "error": error,
                    },
                    timestamp=completed,
                )
        else:
            logger.warning(
                "Stale result rejected for task %s attempt %s", task_id, attempt_id
            )
            LogRepository(database).append(
                ExecutionLog(
                    created_at=completed,
                    level="WARNING",
                    source="worker",
                    event="stale_result_rejected",
                    task_id=task_id,
                    attempt_id=attempt_id,
                    worker_id=worker_id,
                    message="Result lost its attempt ownership or lease",
                )
            )
        if event_redis is not None:
            event_redis.close()
