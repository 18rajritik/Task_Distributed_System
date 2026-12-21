"""Check shared environment and task validation."""

from datetime import UTC
from uuid import uuid4

import pytest
from pydantic import ValidationError

from backend.config import LOCAL_SECRET, Settings
from backend.constants import TaskStatus
from backend.models.task import TaskRecord, TaskSubmission


def test_comma_separated_origins(monkeypatch):
    monkeypatch.setenv("CORS_ORIGINS", "http://localhost:5173, https://example.org")
    assert Settings(_env_file=None).cors_origins == [
        "http://localhost:5173",
        "https://example.org",
    ]


def test_placeholder_rejected_in_production():
    with pytest.raises(ValidationError, match="Production requires"):
        Settings(_env_file=None, app_env="production", internal_api_key=LOCAL_SECRET)


def test_redis_platform_placeholder_rejected_in_production():
    with pytest.raises(ValidationError, match="real Redis URLs"):
        Settings(
            _env_file=None,
            app_env="production",
            internal_api_key="test-production-key-with-enough-entropy-1234",
            redis_url="redis://<render_key_value_internal_host>:6379/0",
            celery_result_backend="redis://<render_key_value_internal_host>:6379/1",
        )


@pytest.mark.parametrize("payload", [{"n": "5"}, {"n": 79}, {"n": 4, "code": "x"}])
def test_invalid_fibonacci_payload(payload):
    with pytest.raises(ValidationError):
        TaskSubmission(task_type="fibonacci", payload=payload)


def test_task_serialization():
    task_id = uuid4()
    task = TaskRecord(task_id=task_id, task_type="prime_count", payload={"limit": 10})
    assert task.created_at.tzinfo is UTC
    assert task.status is TaskStatus.PENDING
    assert task.model_dump(mode="json")["task_id"] == str(task_id)
