"""Celery transport and worker settings for TaskGrid."""

import ssl
from functools import lru_cache
from typing import Annotated, Self
from urllib.parse import parse_qs, urlsplit

from celery import Celery
from kombu import Exchange, Queue
from pydantic import Field, PositiveInt, StringConstraints, TypeAdapter, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from ..config import ENV_FILE, Settings, get_settings

QueueName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")]
DEMO_TASK = "taskgrid.worker_probe"


class WorkerSettings(BaseSettings):
    """Runtime settings specific to Celery processes."""

    model_config = SettingsConfigDict(env_file=ENV_FILE, extra="ignore")

    worker_id: QueueName = "worker1"
    worker_queue: QueueName = "worker1"
    worker_concurrency: Annotated[PositiveInt, Field(le=1024)] = 1
    worker_remote: bool = False
    celery_queues: str = "worker1,worker2,worker3"
    celery_soft_time_limit: PositiveInt = 30
    celery_time_limit: PositiveInt = 45
    celery_visibility_timeout: PositiveInt = 120
    celery_result_expires: PositiveInt = 3600
    celery_broker_max_retries: Annotated[int, Field(ge=0)] = 10

    @property
    def queues(self) -> tuple[str, ...]:
        configured = tuple(name.strip() for name in self.celery_queues.split(","))
        return (
            configured
            if self.worker_queue in configured
            else (*configured, self.worker_queue)
        )

    @model_validator(mode="after")
    def validate_worker(self) -> Self:
        TypeAdapter(tuple[QueueName, ...]).validate_python(self.queues)
        if len(set(self.queues)) != len(self.queues):
            raise ValueError("Celery queue names must be unique")
        if (
            not self.celery_soft_time_limit
            < self.celery_time_limit
            < self.celery_visibility_timeout
        ):
            raise ValueError(
                "Celery soft limit must precede hard limit and visibility timeout"
            )
        return self


@lru_cache
def get_worker_settings() -> WorkerSettings:
    return WorkerSettings()


def queue_for_worker(name: str) -> Queue:
    """Create the same direct binding on producers and remote consumers."""
    name = TypeAdapter(QueueName).validate_python(name)
    return Queue(name, Exchange(name, type="direct"), routing_key=name)


def validate_remote_settings(settings: Settings, worker: WorkerSettings) -> None:
    if not worker.worker_remote:
        return
    if (
        settings.app_env != "production"
        or urlsplit(settings.worker_registry_url).scheme != "https"
    ):
        raise ValueError(
            "Remote workers require APP_ENV=production and an HTTPS registry"
        )
    for endpoint in (settings.redis_url, settings.celery_result_backend):
        parsed = urlsplit(endpoint)
        options = parse_qs(parsed.query)
        if (
            parsed.scheme != "rediss"
            or not parsed.password
            or options.get("ssl_cert_reqs") != ["required"]
        ):
            raise ValueError(
                "Remote Redis endpoints require authenticated rediss and ssl_cert_reqs=required"
            )
        if options.get("ssl_check_hostname", ["true"]) != ["true"]:
            raise ValueError("Remote Redis endpoints require TLS hostname checking")
    # MongoDB connection strings can contain multiple hosts, so inspect options
    # without interpreting the authority as a single hostname.
    authority, _, option_string = settings.mongo_uri.partition("?")
    options = {key.lower(): values for key, values in parse_qs(option_string).items()}
    credentials, separator, _hosts = authority.split("://", 1)[1].rpartition("@")
    secure_default = authority.startswith("mongodb+srv://")
    tls = options.get("tls", options.get("ssl", ["true"] if secure_default else []))
    insecure_options = {
        "tlsinsecure",
        "tlsallowinvalidcertificates",
        "tlsallowinvalidhostnames",
    }
    if (
        not separator
        or not credentials.partition(":")[2]
        or tls != ["true"]
        or any(options.get(key, ["false"]) != ["false"] for key in insecure_options)
    ):
        raise ValueError("Remote MongoDB requires credentials and verified TLS")


def create_celery() -> Celery:
    settings = get_settings()
    worker = get_worker_settings()
    app = Celery(
        "taskgrid",
        broker=settings.redis_url,
        backend=settings.celery_result_backend,
        include=["backend.workers.tasks", "backend.workers.heartbeat"],
    )
    app.conf.update(
        accept_content=["json"],
        result_accept_content=["json"],
        task_serializer="json",
        result_serializer="json",
        enable_utc=True,
        timezone="UTC",
        task_queues=tuple(queue_for_worker(name) for name in worker.queues),
        task_default_queue=worker.queues[0],
        task_create_missing_queues=False,
        worker_concurrency=worker.worker_concurrency,
        worker_prefetch_multiplier=1,
        worker_cancel_long_running_tasks_on_connection_loss=True,
        task_acks_late=True,
        task_acks_on_failure_or_timeout=True,
        task_reject_on_worker_lost=False,
        task_soft_time_limit=worker.celery_soft_time_limit,
        task_time_limit=worker.celery_time_limit,
        result_expires=worker.celery_result_expires,
        broker_connection_retry=True,
        broker_connection_retry_on_startup=True,
        broker_connection_max_retries=worker.celery_broker_max_retries,
        broker_transport_options={
            "visibility_timeout": worker.celery_visibility_timeout
        },
        result_backend_transport_options={
            "visibility_timeout": worker.celery_visibility_timeout
        },
        visibility_timeout=worker.celery_visibility_timeout,
        task_publish_retry=True,
        task_publish_retry_policy={
            "max_retries": 3,
            "interval_start": 0,
            "interval_step": 0.5,
            "interval_max": 1,
        },
    )
    if worker.worker_remote:
        tls = {"ssl_cert_reqs": ssl.CERT_REQUIRED, "ssl_check_hostname": True}
        app.conf.broker_use_ssl = tls
        app.conf.redis_backend_use_ssl = tls.copy()
    return app


app = create_celery()
