"""Threaded Celery worker heartbeat client."""

import logging
import os
import signal
import ssl
from collections.abc import Callable
from dataclasses import asdict
from socket import gethostname
from threading import Event, Thread
from time import monotonic

import httpx
import psutil
from celery.signals import worker_init, worker_ready, worker_shutdown
from celery.worker import state

from ..config import get_settings
from ..models.heartbeat import ActiveAttempt, Heartbeat, WorkerRegistration
from ..utils.datetime_utils import utc_now
from . import registry
from .celery_app import get_worker_settings
from .monitoring import ProcessMonitor, ResourceSample

logger = logging.getLogger(__name__)
_stop = Event()
_thread: Thread | None = None
_started = None
_started_monotonic = 0.0


def active_executions() -> tuple[list[ActiveAttempt], int]:
    """Use the parent worker's active requests and local reservations."""
    active = tuple(state.active_requests)
    reserved = tuple(state.reserved_requests)
    attempts = []
    for request in active:
        if request.name != "taskgrid.execute_attempt":
            continue
        args = request.args
        kwargs = request.kwargs
        try:
            task_id = args[0] if args else kwargs["task_id"]
            attempt_id = args[1] if len(args) > 1 else kwargs["attempt_id"]
            attempts.append(ActiveAttempt(task_id=task_id, attempt_id=attempt_id))
        except (ValueError, KeyError, IndexError, TypeError):
            continue
    active_ids = {request.id for request in active}
    queued = sum(
        request.name == "taskgrid.execute_attempt" and request.id not in active_ids
        for request in reserved
    )
    return attempts, queued


def run_heartbeat(
    stop: Event,
    registration: WorkerRegistration,
    started_monotonic: float,
    client: registry.RegistrationClient,
    interval: int,
    monitoring_interval: int,
    max_backoff: int,
    on_superseded: Callable[[], None] | None = None,
) -> None:
    """Retry transient failures without running in a Celery execution slot."""
    monitor = None
    metrics = ResourceSample()
    next_sample = 0.0
    next_heartbeat = 0.0
    registered = False
    obsolete = False
    delay = min(1, max_backoff)
    try:
        while not stop.is_set():
            now = monotonic()
            if now >= next_sample:
                next_sample = now + monitoring_interval
                try:
                    if monitor is None:
                        monitor = ProcessMonitor()
                    metrics = monitor.sample()
                except (OSError, ValueError, psutil.Error):
                    logger.warning("Worker resource sampling failed")
                    metrics = ResourceSample()

            if now < next_heartbeat:
                stop.wait(max(0, min(next_sample, next_heartbeat) - monotonic()))
                continue

            try:
                if not registered:
                    client.register(registration)
                    registered = True

                attempts, queued = active_executions()
                completed, failed = registry.outcome_counts()
                client.send(
                    Heartbeat(
                        worker_id=registration.worker_id,
                        instance_id=registration.instance_id,
                        active_tasks=len(attempts),
                        queued_tasks=queued,
                        completed_tasks=completed,
                        failed_tasks=failed,
                        uptime_seconds=max(0, now - started_monotonic),
                        active_attempts=attempts,
                        **asdict(metrics),
                    )
                )
            except registry.Superseded:
                logger.warning(
                    "Heartbeat rejected for superseded worker %s",
                    registration.worker_id,
                )
                obsolete = True
                if on_superseded is not None:
                    on_superseded()
                return
            except (httpx.RequestError, registry.TemporaryFailure):
                logger.warning(
                    "Worker registry unavailable; retrying in %s seconds", delay
                )
                next_heartbeat = monotonic() + delay
                delay = min(delay * 2, max_backoff)
                continue
            except httpx.HTTPStatusError as exc:
                logger.error(
                    "Worker registry rejected telemetry with HTTP %s",
                    exc.response.status_code,
                )
            except (RuntimeError, ValueError):
                logger.warning("Worker request snapshot unavailable this interval")
            delay = min(1, max_backoff)
            next_heartbeat = monotonic() + interval
    finally:
        if registered and not obsolete:
            try:
                client.offline(registration)
            except (httpx.HTTPError, registry.Superseded, registry.TemporaryFailure):
                logger.warning(
                    "Worker %s will expire by heartbeat timeout", registration.worker_id
                )


@worker_init.connect
def initialize_identity(**_kwargs: object) -> None:
    # Worker init runs before the prefork execution pool is started.
    global _started, _started_monotonic
    if registry.instance_id() is not None:
        return
    registry.initialize_instance()
    _started = utc_now()
    _started_monotonic = monotonic()


def worker_registration() -> WorkerRegistration:
    worker = get_worker_settings()
    instance = registry.instance_id()
    if instance is None or _started is None:
        raise RuntimeError("Worker identity has not been initialized")
    return WorkerRegistration(
        worker_id=worker.worker_id,
        instance_id=instance,
        hostname=gethostname(),
        queue_name=worker.worker_queue,
        concurrency=worker.worker_concurrency,
        supported_task_types=list(registry.TASK_HANDLERS),
        started_at=_started,
    )


def registry_http() -> httpx.Client:
    settings = get_settings()
    return httpx.Client(
        base_url=settings.worker_registry_url.rstrip("/") + "/internal/v1/workers/",
        headers={
            "Authorization": f"Bearer {settings.internal_api_key.get_secret_value()}"
        },
        timeout=httpx.Timeout(2.0),
        trust_env=False,
        verify=ssl.create_default_context(cafile=settings.worker_ca_file),
    )


def _run(stop: Event) -> None:
    settings = get_settings()
    with registry_http() as http:
        run_heartbeat(
            stop,
            worker_registration(),
            _started_monotonic,
            registry.RegistrationClient(http),
            settings.heartbeat_interval_seconds,
            settings.monitoring_interval_seconds,
            max(1, min(30, settings.worker_timeout_seconds // 2)),
            on_superseded=lambda: os.kill(os.getpid(), signal.SIGTERM),
        )


@worker_ready.connect
def start_registration(**_kwargs: object) -> None:
    global _thread
    _stop.clear()
    _thread = Thread(target=_run, args=(_stop,), daemon=True)
    _thread.start()


@worker_shutdown.connect
def stop_registration(**_kwargs: object) -> None:
    _stop.set()
    if _thread is not None:
        _thread.join(timeout=5)
