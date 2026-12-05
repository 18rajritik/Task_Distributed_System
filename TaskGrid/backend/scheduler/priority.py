"""Non-preemptive priority ordering with bounded aging."""

from collections.abc import Iterable
from datetime import datetime, timedelta
from uuid import UUID

from .base import RUNNABLE, TaskCandidate


class PriorityOrdering:
    """Promote waiting tasks toward priority five, then break ties by FIFO."""

    def __init__(self, aging_interval: timedelta = timedelta(seconds=60)) -> None:
        if aging_interval <= timedelta(0):
            raise ValueError("Aging interval must be positive")
        self.aging_interval = aging_interval

    def select(
        self, tasks: Iterable[TaskCandidate], *, now: datetime
    ) -> TaskCandidate | None:
        def rank(task: TaskCandidate) -> tuple[int, datetime, UUID]:
            promotions = max(0, (now - task.created_at) // self.aging_interval)
            effective = min(5, task.priority + promotions)
            return -effective, task.created_at, task.task_id

        return min(
            (task for task in tasks if task.status in RUNNABLE),
            key=rank,
            default=None,
        )
