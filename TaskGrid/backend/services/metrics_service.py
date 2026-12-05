"""Bounded, server-clock monitoring snapshots derived from MongoDB state."""

from datetime import timedelta

from pymongo.database import Database

from ..constants import TaskStatus, WorkerStatus
from ..models.metrics import (
    SystemMetrics,
    TaskMetrics,
    ThroughputMetrics,
    WorkerMetric,
    WorkerMetrics,
)
from ..repositories.metrics_repository import MetricsRepository
from ..utils.datetime_utils import utc_now

COMPLETED_SAMPLE_LIMIT = 10_000


def benchmark_charts(data: dict) -> dict[str, list[dict]]:
    """Flatten persisted benchmark summaries into chart-ready Recharts series."""
    def statistic(metrics: dict, field: str, name: str = "mean"):
        value = metrics.get(field)
        return value.get(name) if isinstance(value, dict) else None

    execution, algorithms, utilization, outcomes, retries, recovery = [], [], [], [], [], []
    for summary in data["summaries"]:
        metrics = summary.get("metrics", {})
        key = {
            "worker_count": summary["worker_count"],
            "worker_selection": summary["algorithm"]["selection"],
            "task_order": summary["algorithm"]["order"],
            "task_count": summary["workload"]["task_count"],
            "profile": summary["workload"]["profile"],
            "comparable": summary["comparable"],
        }

        execution.append(
            {
                **key,
                "mean_seconds": statistic(metrics, "elapsed_seconds"),
                "median_seconds": statistic(metrics, "elapsed_seconds", "median"),
                "makespan_seconds": statistic(metrics, "makespan_seconds"),
                "average_execution_ms": statistic(metrics, "average_execution_ms"),
                "average_waiting_ms": statistic(metrics, "average_wait_ms"),
            }
        )
        algorithms.append(
            {
                **key,
                "throughput_tasks_per_second": statistic(metrics, "throughput_tasks_per_second"),
                "speedup": statistic(metrics, "speedup"),
                "efficiency_percent": statistic(metrics, "efficiency_percent"),
            }
        )
        completed = statistic(metrics, "completed_tasks") or 0
        failed = statistic(metrics, "failed_tasks") or 0
        cancelled = statistic(metrics, "cancelled_tasks") or 0
        total = completed + failed + cancelled
        outcomes.append(
            {
                **key,
                "completed_tasks": completed,
                "failed_tasks": failed,
                "success_rate": completed / total if total else None,
                "failure_rate": failed / total if total else None,
            }
        )
        retry_count = statistic(metrics, "retry_count") or 0
        retries.append(
            {
                **key,
                "retry_count": retry_count,
                "retry_frequency": retry_count / total if total else None,
            }
        )
        recovery.append(
            {**key, "average_failure_recovery_ms": statistic(metrics, "average_failure_recovery_ms")}
        )
        for worker_id, values in metrics.get("worker_utilization_percent", {}).items():
            utilization.append(
                {
                    **key,
                    "worker_id": worker_id,
                    "workload_percent": values.get("mean")
                    if isinstance(values, dict)
                    else values,
                }
            )
    return {
        "execution_time": execution,
        "algorithm_comparison": algorithms,
        "worker_distribution": utilization,
        "task_outcomes": outcomes,
        "retries": retries,
        "failure_recovery": recovery,
    }


class MetricsService:
    def __init__(self, db: Database, worker_timeout_seconds: int = 15):
        self.db = db
        self.worker_timeout_seconds = worker_timeout_seconds
        self.history = MetricsRepository(db)

    def snapshot(self, window_seconds: int = 60) -> SystemMetrics:
        now = utc_now()
        cutoff = now - timedelta(seconds=self.worker_timeout_seconds)
        counts = {state.value: 0 for state in TaskStatus}
        for row in self.db.tasks.aggregate(
            [{"$group": {"_id": "$status", "count": {"$sum": 1}}}]
        ):
            if row["_id"] in counts:
                counts[row["_id"]] = row["count"]

        task_counts: dict[TaskStatus, int] = {
            TaskStatus(key): value for key, value in counts.items()
        }
        workers = list(self.db.workers.find({}, {"status": 1, "last_heartbeat": 1}))
        worker_counts = {state.value: 0 for state in WorkerStatus}
        online = 0
        for worker in workers:
            status = worker.get("status", WorkerStatus.OFFLINE.value)
            last = worker.get("last_heartbeat")
            healthy = (
                last is not None
                and last >= cutoff
                and status != WorkerStatus.OFFLINE.value
            )
            if healthy:
                online += 1
                worker_counts[status] = worker_counts.get(status, 0) + 1
            else:
                worker_counts[WorkerStatus.OFFLINE.value] += 1

        recent = list(
            self.db.tasks.find(
                {
                    "status": TaskStatus.COMPLETED.value,
                    "completed_at": {"$gte": now - timedelta(seconds=window_seconds)},
                },
                {"execution_time_ms": 1, "waiting_time_ms": 1},
            ).limit(COMPLETED_SAMPLE_LIMIT)
        )
        completed_recent = self.db.tasks.count_documents(
            {
                "status": TaskStatus.COMPLETED.value,
                "completed_at": {"$gte": now - timedelta(seconds=window_seconds)},
            }
        )
        execution = [
            row["execution_time_ms"]
            for row in recent
            if row.get("execution_time_ms") is not None
        ]
        waiting = [
            row["waiting_time_ms"]
            for row in recent
            if row.get("waiting_time_ms") is not None
        ]
        total = sum(counts.values())
        retry_count = 0
        retried_tasks = 0
        for row in self.db.tasks.aggregate(
            [
                {
                    "$group": {
                        "_id": None,
                        "retries": {"$sum": {"$ifNull": ["$retry_count", 0]}},
                        "retried": {
                            "$sum": {
                                "$cond": [
                                    {"$gt": [{"$ifNull": ["$retry_count", 0]}, 0]},
                                    1,
                                    0,
                                ]
                            }
                        },
                    }
                }
            ]
        ):
            retry_count, retried_tasks = row["retries"], row["retried"]

        completed = counts[TaskStatus.COMPLETED.value]
        snapshot = SystemMetrics(
            created_at=now,
            window_seconds=window_seconds,
            task_counts=task_counts,
            worker_counts={
                WorkerStatus(key): value for key, value in worker_counts.items()
            },
            completed_per_second=completed_recent / window_seconds,
            average_waiting_ms=sum(waiting) / len(waiting) if waiting else None,
            average_execution_ms=sum(execution) / len(execution) if execution else None,
            total_tasks=total,
            pending_tasks=counts[TaskStatus.PENDING.value],
            queued_tasks=counts[TaskStatus.QUEUED.value],
            running_tasks=counts[TaskStatus.RUNNING.value],
            completed_tasks=completed,
            failed_tasks=counts[TaskStatus.FAILED.value],
            retrying_tasks=counts[TaskStatus.RETRYING.value],
            online_workers=online,
            offline_workers=len(workers) - online,
            queue_depth=counts[TaskStatus.PENDING.value]
            + counts[TaskStatus.QUEUED.value]
            + counts[TaskStatus.RETRYING.value],
            retry_count=retry_count,
            retried_tasks=retried_tasks,
        )
        return snapshot

    def record_snapshot(self, window_seconds: int = 60) -> SystemMetrics:
        snapshot = self.snapshot(window_seconds)
        self.history.append(snapshot)
        return snapshot

    def tasks(self) -> TaskMetrics:
        snapshot = self.snapshot()
        counts = snapshot.task_counts
        return TaskMetrics(
            total=snapshot.total_tasks,
            pending=snapshot.pending_tasks,
            queued=snapshot.queued_tasks,
            running=snapshot.running_tasks,
            completed=snapshot.completed_tasks,
            failed=snapshot.failed_tasks,
            retrying=snapshot.retrying_tasks,
            cancelled=counts.get(TaskStatus.CANCELLED, 0),
            retry_count=snapshot.retry_count,
            retried_tasks=snapshot.retried_tasks,
            queue_depth=snapshot.queue_depth,
        )

    def workers(self) -> WorkerMetrics:
        now = utc_now()
        cutoff = now - timedelta(seconds=self.worker_timeout_seconds)
        result = []
        online = offline = 0
        rows = self.db.workers.find({}).sort("worker_id", 1).limit(10_000)
        for row in rows:
            healthy = (
                row.get("last_heartbeat") is not None
                and row["last_heartbeat"] >= cutoff
                and row.get("status") != WorkerStatus.OFFLINE.value
            )
            status = (
                WorkerStatus(row.get("status", WorkerStatus.OFFLINE.value))
                if healthy
                else WorkerStatus.OFFLINE
            )
            online += healthy
            offline += not healthy
            result.append(
                WorkerMetric(
                    worker_id=row["worker_id"],
                    instance_id=str(row.get("instance_id", "")),
                    status=status,
                    active_tasks=row.get("active_tasks", 0),
                    queued_tasks=row.get("queued_tasks"),
                    concurrency=row.get("concurrency", 1),
                    cpu_usage=row.get("cpu_usage") if healthy else None,
                    memory_usage=row.get("memory_usage") if healthy else None,
                    memory_rss_bytes=row.get("memory_rss_bytes") if healthy else None,
                    memory_limit_bytes=row.get("memory_limit_bytes")
                    if healthy
                    else None,
                    last_heartbeat=row.get("last_heartbeat", now),
                )
            )
        return WorkerMetrics(
            workers=result, online=online, offline=offline, sampled_at=now
        )

    def throughput(self, window_seconds: int = 60) -> ThroughputMetrics:
        snapshot = self.snapshot(window_seconds)
        now = snapshot.created_at
        recent_count = self.db.tasks.count_documents(
            {
                "status": TaskStatus.COMPLETED.value,
                "completed_at": {"$gte": now - timedelta(seconds=window_seconds)},
            }
        )
        return ThroughputMetrics(
            created_at=now,
            window_seconds=window_seconds,
            completed_tasks=recent_count,
            completed_per_second=recent_count / window_seconds,
            average_execution_ms=snapshot.average_execution_ms,
            average_waiting_ms=snapshot.average_waiting_ms,
        )

    def history_page(self, limit: int) -> list[SystemMetrics]:
        rows = (
            self.history.records.find({}, {"_id": False})
            .sort([("created_at", -1), ("_id", -1)])
            .limit(min(max(limit, 1), 1000))
        )
        return [SystemMetrics.model_validate(row) for row in rows]

    @staticmethod
    def benchmark_records(records: list[dict]) -> dict:
        """Summarize actual stored benchmark runs without fabricating empty values."""
        from .benchmark import report

        result = report(records)
        result["charts"] = benchmark_charts(result)
        return result

    def benchmark_analysis(self, experiment_id: str, *, limit: int = 10_000) -> dict:
        records = list(
            self.db.benchmarks.find({"experiment_id": experiment_id}, {"_id": False})
            .sort([("started_at", 1), ("benchmark_id", 1)])
            .limit(min(max(limit, 1), 10_000))
        )
        return self.benchmark_records(records)
