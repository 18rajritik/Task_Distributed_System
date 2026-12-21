"""Environment settings shared by all TaskGrid processes."""

from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal
from uuid import uuid4

from pydantic import Field, PositiveInt, SecretStr, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from .constants import TaskOrder, WorkerSelection
from .utils.validators import parse_origins

ENV_FILE = Path(__file__).resolve().parents[1] / ".env"
LOCAL_SECRET = "replace-with-local-secret"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ENV_FILE, env_file_encoding="utf-8", extra="ignore"
    )

    supabase_url: str | None = None
    supabase_anon_key: SecretStr | None = None
    app_name: str = "TaskGrid"
    instance_id: str = Field(default_factory=lambda: uuid4().hex)
    app_env: Literal["development", "test", "production"] = "development"
    api_host: str = "0.0.0.0"
    api_port: Annotated[int, Field(ge=1, le=65535)] = 8000
    mongo_uri: Annotated[str, Field(pattern=r"^mongodb(\+srv)?://\S+$", repr=False)] = (
        "mongodb://mongo:27017"
    )
    mongo_db_name: Annotated[
        str, Field(min_length=1, max_length=63, pattern=r"^[\w-]+$")
    ] = "taskgrid"
    redis_url: Annotated[str, Field(pattern=r"^rediss?://\S+$", repr=False)] = (
        "redis://redis:6379/0"
    )
    celery_result_backend: Annotated[
        str, Field(pattern=r"^rediss?://\S+$", repr=False)
    ] = "redis://redis:6379/1"
    scheduler_interval_seconds: PositiveInt = 1
    scheduler_instance_id: str = Field(default_factory=lambda: uuid4().hex)
    scheduler_lease_seconds: PositiveInt = 15
    scheduler_renewal_interval_seconds: PositiveInt = 3
    scheduler_election_key: str = "taskgrid:scheduler:leader"
    notification_max_attempts: PositiveInt = 5
    notification_lease_seconds: PositiveInt = 30
    heartbeat_interval_seconds: PositiveInt = 5
    worker_timeout_seconds: PositiveInt = 15
    monitoring_interval_seconds: PositiveInt = 5
    worker_ca_file: str | None = None
    worker_registry_url: Annotated[
        str, Field(pattern=r"^https?://[^\s/]+(?::\d+)?$")
    ] = "http://api:8000"
    task_lease_seconds: PositiveInt = 60
    max_task_retries: Annotated[int, Field(ge=0, le=3)] = 3
    max_batch_size: Annotated[int, Field(ge=1, le=500)] = 100
    worker_concurrency: PositiveInt = 1
    default_worker_selection: WorkerSelection = WorkerSelection.ROUND_ROBIN
    default_task_order: TaskOrder = TaskOrder.FIFO
    cors_origins: Annotated[list[str], NoDecode, parse_origins] = [
        "http://localhost:5173"
    ]
    internal_api_key: SecretStr = SecretStr(LOCAL_SECRET)
    websocket_auth_token: SecretStr | None = None
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    health_admin_emails: str = ""
    taskgrid_demo_mode: bool = False

    @model_validator(mode="after")
    def validate_deployment(self) -> "Settings":
        if self.worker_timeout_seconds <= self.heartbeat_interval_seconds:
            raise ValueError("Worker timeout must exceed the heartbeat interval")
        if self.task_lease_seconds <= self.heartbeat_interval_seconds:
            raise ValueError("Task lease must exceed the heartbeat interval")
        if self.scheduler_renewal_interval_seconds >= self.scheduler_lease_seconds:
            raise ValueError("Scheduler renewal interval must be less than its lease")
        secret = self.internal_api_key.get_secret_value().strip()
        if not secret:
            raise ValueError("Internal API key must be set")
        if (
            self.websocket_auth_token is not None
            and not self.websocket_auth_token.get_secret_value().strip()
        ):
            object.__setattr__(self, "websocket_auth_token", None)
        elif (
            self.app_env == "production"
            and self.websocket_auth_token is not None
            and len(self.websocket_auth_token.get_secret_value()) < 32
        ):
            raise ValueError(
                "Production WebSocket tokens must contain at least 32 characters"
            )
        if self.app_env == "production" and (
            len(secret) < 32
            or secret == LOCAL_SECRET
            or secret.lower().startswith(("replace-", "change-me", "changeme", "your-"))
            or len(set(secret)) == 1
        ):
            raise ValueError(
                "Production requires a unique internal API key of at least 32 characters"
            )
        if self.app_env == "production" and any(
            marker in url.lower()
            for url in (self.redis_url, self.celery_result_backend)
            for marker in ("<", ">", "render_key_value_internal_host", "your-", "replace-")
        ):
            raise ValueError(
                "Production requires real Redis URLs; replace the platform placeholder "
                "in REDIS_URL and CELERY_RESULT_BACKEND"
            )
        return self


@lru_cache
def get_settings() -> Settings:
    """Load settings once per process."""
    return Settings()
