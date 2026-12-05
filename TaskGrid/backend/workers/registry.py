"""Allowlisted worker implementations keyed by the shared task type."""

from collections.abc import Callable
from multiprocessing import Value
from uuid import UUID, uuid4

import httpx
from pydantic import BaseModel, JsonValue

from ..constants import TaskType
from ..models.heartbeat import Heartbeat, WorkerRegistration
from . import executor

TASK_HANDLERS: dict[TaskType, Callable[..., JsonValue]] = {
    TaskType.PRIME_COUNT: executor.prime_count,
    TaskType.FIBONACCI: executor.fibonacci,
    TaskType.FACTORIAL: executor.factorial,
    TaskType.ARRAY_SORT: executor.array_sort,
    TaskType.MATRIX_MULTIPLY: executor.matrix_multiply,
    TaskType.SHA256: executor.sha256,
    TaskType.DELAY: executor.delay,
}


def execute(task_type: TaskType, payload: BaseModel) -> JsonValue:
    """Dispatch already validated input to a predefined computation."""
    return TASK_HANDLERS[task_type](**payload.model_dump())


class Superseded(RuntimeError):
    """The registry no longer accepts this instance."""


class TemporaryFailure(RuntimeError):
    """The registry rejected a request temporarily."""


class RegistrationClient:
    """Authenticated HTTP transport configured by the heartbeat process."""

    def __init__(self, client: httpx.Client) -> None:
        self.client = client

    def _post(self, path: str, payload: dict) -> None:
        response = self.client.post(path, json=payload)
        if response.status_code == 409:
            raise Superseded
        if response.status_code in {423, 429} or response.status_code >= 500:
            raise TemporaryFailure
        response.raise_for_status()

    def register(self, worker: WorkerRegistration) -> None:
        self._post("register", worker.model_dump(mode="json"))

    def send(self, heartbeat: Heartbeat) -> None:
        self._post("heartbeat", heartbeat.model_dump(mode="json"))

    def offline(self, worker: WorkerRegistration) -> None:
        self._post(
            "offline",
            worker.model_dump(mode="json", include={"worker_id", "instance_id"}),
        )


_instance: UUID | None = None
_counters = None


def initialize_instance() -> None:
    """Allocate identity and counters in the parent before forking."""
    global _instance, _counters
    _instance = uuid4()
    _counters = (Value("Q", 0), Value("Q", 0))


def instance_id() -> UUID | None:
    return _instance


def record_outcome(*, failed: bool) -> None:
    if _counters is None:
        return
    counter = _counters[int(failed)]
    lock = counter.get_lock()
    if lock.acquire(timeout=0.05):
        try:
            counter.value += 1
        finally:
            lock.release()


def outcome_counts() -> tuple[int, int]:
    if _counters is None:
        return 0, 0
    completed, failed = _counters
    # Reading raw aligned counters avoids waiting on a lock held by a killed child.
    return completed.get_obj().value, failed.get_obj().value
