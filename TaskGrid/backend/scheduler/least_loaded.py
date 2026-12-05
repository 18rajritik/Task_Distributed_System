"""Least loaded worker selection."""

from collections.abc import Iterable, Mapping
from datetime import datetime
from fractions import Fraction

from ..constants import TaskType
from ..models.worker import WorkerRecord
from .base import eligible_workers


class LeastLoaded:
    """Compare occupied fractions, with stable worker ID tie-breaking."""

    def select(
        self,
        task_type: TaskType,
        workers: Iterable[WorkerRecord],
        *,
        occupancy: Mapping[str, int],
        heartbeat_cutoff: datetime,
    ) -> WorkerRecord | None:
        selected = min(
            eligible_workers(
                task_type,
                workers,
                occupancy=occupancy,
                heartbeat_cutoff=heartbeat_cutoff,
            ),
            key=lambda candidate: (
                Fraction(candidate[1], candidate[0].concurrency),
                candidate[0].worker_id,
            ),
            default=None,
        )
        return selected[0] if selected is not None else None
