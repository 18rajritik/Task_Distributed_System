"""Deterministic checks for distributed-systems safety boundaries."""

from datetime import timedelta

from backend.config import Settings
from backend.services.fault_tolerance import failure_outcome
from backend.utils.datetime_utils import utc_now


def test_scheduler_renewal_is_strictly_inside_lease():
    settings = Settings(_env_file=None, scheduler_lease_seconds=10, scheduler_renewal_interval_seconds=2)
    assert settings.scheduler_renewal_interval_seconds < settings.scheduler_lease_seconds


def test_scheduler_rejects_renewal_equal_to_lease():
    try:
        Settings(_env_file=None, scheduler_lease_seconds=5, scheduler_renewal_interval_seconds=5)
    except ValueError as error:
        assert "renewal interval" in str(error)
    else:
        raise AssertionError("equal lease and renewal intervals must be rejected")


def test_retry_outcome_increases_retry_count_and_backoff():
    now = utc_now()
    result = failure_outcome({"retry_count": 1, "max_retries": 3}, now=now, error="worker stopped", retryable=True)
    assert result["retry_count"] == 2
    assert result["retry_not_before"] >= now + timedelta(seconds=4)
    assert result["status"] == "retrying"


def test_retry_exhaustion_is_terminal():
    result = failure_outcome({"retry_count": 3, "max_retries": 3}, now=utc_now(), error="poison", retryable=True)
    assert result["status"] == "failed"
    assert result.get("assigned_worker", True)
