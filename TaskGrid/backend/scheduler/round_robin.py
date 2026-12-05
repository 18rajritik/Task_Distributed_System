"""Round robin worker selection."""

from collections.abc import Iterable, Mapping
from datetime import datetime
from threading import Lock

from ..constants import TaskType
from ..models.worker import WorkerRecord
from .base import eligible_workers


class RoundRobin:
    """Advance by worker ID, retaining position across membership changes."""

    def __init__(self) -> None:
        self._last_id: str | None = None
        self._lock = Lock()

    def select(
        self,
        task_type: TaskType,
        workers: Iterable[WorkerRecord],
        *,
        occupancy: Mapping[str, int],
        heartbeat_cutoff: datetime,
    ) -> WorkerRecord | None:
        with self._lock:
            first = successor = None
            for worker, _ in eligible_workers(
                task_type,
                workers,
                occupancy=occupancy,
                heartbeat_cutoff=heartbeat_cutoff,
            ):
                worker_id = worker.worker_id
                if first is None or worker_id < first.worker_id:
                    first = worker
                if (self._last_id is None or worker_id > self._last_id) and (
                    successor is None or worker_id < successor.worker_id
                ):
                    successor = worker

            selected = successor or first
            if selected is not None:
                self._last_id = selected.worker_id
            return selected
