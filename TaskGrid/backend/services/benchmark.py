"""Reproducible batch benchmarks against an isolated TaskGrid deployment."""

import argparse
import csv
import json
import platform
from collections import defaultdict
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from random import Random
from statistics import fmean, median, stdev
from time import monotonic, sleep
from uuid import UUID, uuid4

from pymongo.database import Database

from ..config import Settings, get_settings
from ..constants import TaskOrder, TaskStatus, TaskType, WorkerSelection, WorkerStatus
from ..database import create_client, ensure_indexes
from ..models.benchmark import Experiment, Hardware, Policy, Workload
from ..models.task import TaskRecord, TaskSubmission
from ..repositories.benchmark_repository import BenchmarkRepository
from ..utils.datetime_utils import utc_now
from .event_service import emit_dashboard_event

TERMINAL = [
    TaskStatus.COMPLETED.value,
    TaskStatus.FAILED.value,
    TaskStatus.CANCELLED.value,
]
KINDS = (TaskType.PRIME_COUNT, TaskType.MATRIX_MULTIPLY, TaskType.ARRAY_SORT)
POLICIES = tuple(
    Policy(selection=selection, order=order)
    for order in TaskOrder
    for selection in WorkerSelection
)


def generate_workload(config: Workload) -> list[TaskSubmission]:
    """Return the same ordered inputs and priorities for a given configuration."""
    rng = Random(config.seed)

    def payload(kind: TaskType, scale: int) -> dict:
        if kind == TaskType.PRIME_COUNT:
            return {"limit": scale * 25_000}
        if kind == TaskType.ARRAY_SORT:
            return {"values": [rng.randint(-1000, 1000) for _ in range(scale * 128)]}
        return {
            key: [[rng.randint(-10, 10) for _ in range(scale)] for _ in range(scale)]
            for key in ("left", "right")
        }

    if config.profile == "uniform":
        kind = TaskType(config.uniform_task)
        common = payload(kind, 32)
        return [
            TaskSubmission(task_type=kind, payload=common, priority=index % 5 + 1)
            for index in range(config.task_count)
        ]

    tasks = []
    for index in range(config.task_count):
        kind = KINDS[index % len(KINDS)]
        scale = rng.choice((4, 12, 32))
        tasks.append(
            TaskSubmission(
                task_type=kind, payload=payload(kind, scale), priority=index % 5 + 1
            )
        )
    rng.shuffle(tasks)
    return tasks


def workload_digest(tasks: Iterable[TaskSubmission]) -> str:
    digest = sha256()
    for task in tasks:
        digest.update(
            json.dumps(
                task.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
            ).encode()
        )
        digest.update(b"\n")
    return digest.hexdigest()


def _mean(values: list[float]) -> float | None:
    return fmean(values) if values else None


def measure(
    tasks: list[dict],
    workers: list[dict],
    elapsed: float,
    expected_count: int,
) -> dict:
    """Compute timing on one MongoDB clock and utilization from worker monotonic durations."""
    waits, durations, recoveries = [], [], []
    starts, finishes = [], []
    busy_ms: dict[str, float] = defaultdict(float)
    for task in tasks:
        timing = task.get("benchmark_timing", {})
        attempts = timing.get("attempts", {}).values()
        task_starts = sorted(
            attempt["started_at"] for attempt in attempts if "started_at" in attempt
        )
        task_finished = next(
            (
                attempt["terminal_at"]
                for attempt in attempts
                if "terminal_at" in attempt
            ),
            None,
        )
        if task_starts:
            starts.append(task_starts[0])
            waits.append(
                max(0, (task_starts[0] - timing["enqueued_at"]).total_seconds() * 1000)
            )
        if task_finished is not None:
            finishes.append(task_finished)
        for recovery in sorted(
            attempt["recovery_at"] for attempt in attempts if "recovery_at" in attempt
        ):
            next_start = next(
                (start for start in task_starts if start > recovery), None
            )
            if next_start is not None:
                recoveries.append((next_start - recovery).total_seconds() * 1000)
        if (
            task["status"] == TaskStatus.COMPLETED
            and task.get("execution_time_ms") is not None
        ):
            durations.append(task["execution_time_ms"])
        for event in task.get("execution_events", []):
            busy_ms[event["worker_id"]] += event["execution_time_ms"]

    completed = sum(task["status"] == TaskStatus.COMPLETED for task in tasks)
    failed = sum(task["status"] == TaskStatus.FAILED for task in tasks)
    cancelled = sum(task["status"] == TaskStatus.CANCELLED for task in tasks)
    return {
        "elapsed_seconds": elapsed,
        "makespan_seconds": (
            (max(finishes) - min(starts)).total_seconds()
            if starts and len(finishes) == expected_count
            else None
        ),
        "average_wait_ms": _mean(waits),
        "average_execution_ms": _mean(durations),
        "throughput_tasks_per_second": completed / elapsed if elapsed > 0 else None,
        "worker_utilization_percent": {
            worker["worker_id"]: (
                100
                * busy_ms[worker["worker_id"]]
                / (elapsed * 1000 * worker["concurrency"])
                if elapsed > 0
                else None
            )
            for worker in workers
        },
        "completed_tasks": completed,
        "failed_tasks": failed,
        "cancelled_tasks": cancelled,
        "retry_count": sum(task.get("retry_count", 0) for task in tasks),
        "average_failure_recovery_ms": _mean(recoveries),
        "recovery_samples": len(recoveries),
    }


class BenchmarkRunner:
    def __init__(
        self, database: Database, settings: Settings, *, shared_database: bool = False
    ) -> None:
        if not shared_database and not database.name.startswith("taskgrid_benchmark_"):
            raise ValueError("Use an isolated database named taskgrid_benchmark_<name>")
        self.db = database
        self.settings = settings
        self.repository = BenchmarkRepository(database)

    def _workers(self) -> list[dict]:
        cutoff = utc_now() - timedelta(seconds=self.settings.worker_timeout_seconds)
        query = {
            "status": {"$in": [WorkerStatus.ONLINE.value, WorkerStatus.BUSY.value]},
            "last_heartbeat": {"$gte": cutoff},
        }
        return list(self.db.workers.find(query, {"_id": False}).sort("worker_id", 1))

    @staticmethod
    def _identity(workers: list[dict]) -> list[tuple]:
        return [
            (
                row["worker_id"],
                row["instance_id"],
                row["queue_name"],
                row["concurrency"],
            )
            for row in workers
        ]

    def _idle_workers(self, experiment: Experiment) -> list[dict]:
        expected = sorted(experiment.worker_ids)
        deadline = monotonic() + min(30.0, experiment.timeout_seconds)
        while monotonic() < deadline:
            active = self._workers()
            if [worker["worker_id"] for worker in active] == expected and all(
                not (row["active_tasks"] or row["queued_tasks"]) for row in active
            ):
                return active
            sleep(experiment.poll_seconds)
        raise RuntimeError(
            "Expected worker IDs did not become the only healthy, idle workers"
        )

    def run_suite(
        self,
        experiment: Experiment,
        workloads: Iterable[Workload],
        policies: Iterable[Policy] = POLICIES,
        *,
        lock_owner: str | None = None,
        on_run_start: Callable[[str, dict], None] | None = None,
    ) -> list[str]:
        worker_set = set(experiment.worker_ids)
        if len(worker_set) != len(experiment.worker_ids) or worker_set != set(
            experiment.hardware
        ):
            raise ValueError("Provide one hardware profile for each distinct worker ID")
        plans = [(workload, generate_workload(workload)) for workload in workloads]
        policies = tuple(policies)
        if not plans or not policies:
            raise ValueError("Select at least one workload and scheduling policy")
        results = []
        configs = self.db.scheduler_config
        with self.repository.exclusive(owner=lock_owner):
            if self.repository.has_task_admissions() or self.db.tasks.find_one(
                {"status": {"$nin": TERMINAL}}, {"_id": 1}
            ):
                raise RuntimeError(
                    "Dedicated benchmark queue must be idle before a suite"
                )
            original = configs.find_one({"config_id": "default"}, {"_id": False})
            last_policy = None
            try:
                for workload, tasks in plans:
                    for policy in policies:
                        for index in range(experiment.warmups + experiment.repetitions):
                            active = self._idle_workers(experiment)
                            # Let the scheduler pick up the policy it will use on the next tick.
                            last_policy = {
                                "task_order": policy.order.value,
                                "worker_selection": policy.selection.value,
                                "updated_at": utc_now(),
                            }
                            configs.update_one(
                                {"config_id": "default"},
                                {"$set": last_policy},
                                upsert=True,
                            )
                            results.append(
                                self._run(
                                    experiment,
                                    workload,
                                    tasks,
                                    policy,
                                    active,
                                    warmup=index < experiment.warmups,
                                    repetition=index + 1,
                                    on_run_start=on_run_start,
                                )
                            )
            finally:
                # Only restore settings if our last write is still current.
                if last_policy is not None:
                    match = {"config_id": "default", **last_policy}
                    if original is None:
                        configs.delete_one(match)
                    else:
                        configs.replace_one(match, original)
        return results

    def _run(
        self,
        experiment: Experiment,
        workload: Workload,
        tasks: list[TaskSubmission],
        policy: Policy,
        active: list[dict],
        *,
        warmup: bool,
        repetition: int,
        on_run_start: Callable[[str, dict], None] | None = None,
    ) -> str:
        benchmark_id = str(uuid4())
        if on_run_start is not None:
            on_run_start(
                benchmark_id,
                {
                    "task_order": policy.order.value,
                    "worker_selection": policy.selection.value,
                },
            )
        workers = [
            {
                "worker_id": row["worker_id"],
                "queue_name": row["queue_name"],
                "instance_id": row["instance_id"],
                "concurrency": row["concurrency"],
                "hostname": row["hostname"],
                "hardware": experiment.hardware[row["worker_id"]].model_dump(),
            }
            for row in active
        ]
        configuration = policy.model_dump(mode="json")
        record = {
            "benchmark_id": benchmark_id,
            "batch_id": benchmark_id,
            "experiment_id": experiment.experiment_id,
            "workload": workload.model_dump(mode="json"),
            "workload_digest": workload_digest(tasks),
            "algorithm": configuration,
            "worker_count": len(workers),
            "workers": workers,
            "warmup": warmup,
            "repetition": repetition,
            "started_at": utc_now(),
            "status": "running",
            "poll_seconds": experiment.poll_seconds,
            "scheduler_interval_seconds": self.settings.scheduler_interval_seconds,
            "runner": {"os": platform.platform(), "python": platform.python_version()},
        }

        query = {"batch_id": benchmark_id}
        identity = self._identity(active)
        inputs = []
        id_prefix = UUID(benchmark_id).int & ~0xFFFF
        for index, task in enumerate(tasks):
            document = TaskRecord(
                **task.model_dump(),
                task_id=UUID(int=id_prefix | index),
                batch_id=benchmark_id,
                max_retries=self.settings.max_task_retries,
            ).model_dump(mode="json")
            inputs.append(document)
        foreign = {"batch_id": {"$ne": benchmark_id}}
        baseline_count = self.db.tasks.count_documents(foreign)
        enqueued = self.db.command("hello", codec_options=self.db.codec_options)[
            "localTime"
        ]
        for document in inputs:
            document.update(
                created_at=enqueued,
                updated_at=enqueued,
                benchmark_timing={"enqueued_at": enqueued},
                benchmark_policy=configuration,
            )
        self.repository.create(record)
        started = monotonic()
        observed = []
        try:
            self.db.tasks.insert_many(inputs)
            while True:
                observed = list(
                    self.db.tasks.find(
                        query,
                        {
                            "task_type": False,
                            "payload": False,
                            "result": False,
                            "dispatch": False,
                        },
                    )
                )
                elapsed = monotonic() - started
                if self._identity(self._workers()) != identity:
                    raise RuntimeError(
                        "Healthy worker topology changed during benchmark"
                    )
                if self.db.tasks.count_documents(
                    foreign
                ) != baseline_count or self.db.tasks.find_one(
                    {**foreign, "status": {"$nin": TERMINAL}}, {"_id": 1}
                ):
                    raise RuntimeError("Unrelated work contaminated benchmark")
                if not self.db.scheduler_config.find_one(
                    {
                        "config_id": "default",
                        "task_order": configuration["order"],
                        "worker_selection": configuration["selection"],
                    },
                    {"_id": 1},
                ):
                    raise RuntimeError("Scheduling policy changed during benchmark")
                if len(observed) == len(tasks) and all(
                    row["status"] in TERMINAL for row in observed
                ):
                    break
                if elapsed >= experiment.timeout_seconds:
                    raise TimeoutError(
                        "Benchmark batch did not finish within its timeout"
                    )
                sleep(
                    min(
                        experiment.poll_seconds,
                        max(0, experiment.timeout_seconds - elapsed),
                    )
                )
        except (Exception, KeyboardInterrupt) as exc:
            self.repository.finish(
                benchmark_id,
                {
                    "status": "failed",
                    "finished_at": utc_now(),
                    "error": {"type": type(exc).__name__, "message": str(exc)},
                    "metrics": measure(
                        observed, workers, monotonic() - started, len(tasks)
                    ),
                },
            )
            # Stop new work for this invalid run. Allow already running work to drain
            # under the restored scheduler policy if it later needs a retry.
            self.db.tasks.update_many(
                {**query, "status": {"$in": ["pending", "retrying", "queued"]}},
                {
                    "$set": {
                        "status": "cancelled",
                        "assigned_worker": None,
                        "attempt_id": None,
                        "lease_expires_at": None,
                    },
                    "$unset": {"dispatch": "", "benchmark_policy": ""},
                    "$currentDate": {"completed_at": True, "updated_at": True},
                },
            )
            self.db.tasks.update_many(
                {**query, "status": "running"}, {"$unset": {"benchmark_policy": ""}}
            )
            raise
        self.repository.finish(
            benchmark_id,
            {
                "status": "completed",
                "finished_at": utc_now(),
                "error": None,
                "metrics": measure(observed, workers, elapsed, len(tasks)),
            },
        )
        emit_dashboard_event(
            self.db,
            self.settings.redis_url,
            "benchmark.completed",
            {
                "benchmark_id": benchmark_id,
                "experiment_id": experiment.experiment_id,
                "batch_id": benchmark_id,
                "metrics": measure(observed, workers, elapsed, len(tasks)),
            },
        )
        return benchmark_id


def _summary(values: list[float]) -> dict | None:
    if not values:
        return None
    return {
        "count": len(values),
        "mean": fmean(values),
        "median": median(values),
        "sample_stddev": stdev(values) if len(values) > 1 else None,
        "min": min(values),
        "max": max(values),
    }


def report(records: list[dict]) -> dict:
    """Pair comparable measured cohorts and derive speedup when a baseline exists."""

    def hardware_key(worker: dict) -> tuple:
        return (
            worker["worker_id"],
            worker["concurrency"],
            json.dumps(worker.get("hardware"), sort_keys=True),
        )

    def key(row: dict) -> tuple:
        slots = {worker["concurrency"] for worker in row["workers"]}
        selection = row["algorithm"]["selection"]
        ordering = row["algorithm"]["order"]
        return (
            row["experiment_id"],
            row["workload_digest"],
            selection,
            ordering,
            next(iter(slots)) if len(slots) == 1 else None,
            min(hardware_key(worker) for worker in row["workers"]),
            row.get("scheduler_interval_seconds"),
            row.get("poll_seconds"),
        )

    def usable(row: dict) -> bool:
        return (
            row["status"] == "completed"
            and not row["warmup"]
            and row["metrics"]["completed_tasks"] == row["workload"]["task_count"]
            and row["metrics"]["elapsed_seconds"] > 0
        )

    baselines = defaultdict(list)
    for row in records:
        if usable(row) and row["worker_count"] == 1:
            baselines[key(row)].append(row["metrics"]["elapsed_seconds"])
    baselines = {match: fmean(values) for match, values in baselines.items()}
    groups = defaultdict(list)
    output = []
    for row in records:
        metrics = dict(row.get("metrics") or {})
        metric_key = key(row)
        baseline = baselines.get(metric_key)
        comparable = usable(row)
        speedup = None
        if comparable and baseline is not None:
            speedup = (
                1.0
                if row["worker_count"] == 1
                else baseline / metrics["elapsed_seconds"]
            )
        metrics.update(
            speedup=speedup,
            efficiency_percent=100 * speedup / row["worker_count"]
            if speedup is not None
            else None,
        )
        entry = {**row, "metrics": metrics, "comparable": comparable}
        output.append(entry)
        if row["status"] == "completed" and not row["warmup"]:
            # Never pool different worker rosters/capacities or failed workloads with clean results.
            roster = tuple(sorted(hardware_key(worker) for worker in row["workers"]))
            groups[metric_key, roster, comparable].append(entry)

    summaries = []
    for (_match, _roster, comparable), group in groups.items():
        sample = group[0]
        fields = {}
        for field in sample["metrics"]:
            if field != "worker_utilization_percent":
                fields[field] = _summary(
                    [
                        row["metrics"][field]
                        for row in group
                        if row["metrics"].get(field) is not None
                    ]
                )
        fields["worker_utilization_percent"] = {
            worker["worker_id"]: _summary(
                [
                    value
                    for row in group
                    if (
                        value := row["metrics"]["worker_utilization_percent"].get(
                            worker["worker_id"]
                        )
                    )
                    is not None
                ]
            )
            for worker in sample["workers"]
        }
        summaries.append(
            {
                "experiment_id": sample["experiment_id"],
                "workload": sample["workload"],
                "workload_digest": sample["workload_digest"],
                "algorithm": sample["algorithm"],
                "worker_count": sample["worker_count"],
                "workers": sample["workers"],
                "measured_runs": len(group),
                "comparable": comparable,
                "metrics": fields,
            }
        )
    return {"runs": output, "summaries": summaries}


def export_report(data: dict, destination: Path, format_name: str) -> None:
    if format_name == "json":
        destination.write_text(
            json.dumps(data, default=_json_value, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        return

    def flatten(row: dict) -> dict:
        columns = {
            k: v
            for k, v in row.items()
            if k not in {"metrics", "workload", "algorithm"}
        }
        columns.update(row["workload"], **row["algorithm"])
        columns.update(row["metrics"])
        return {
            field: json.dumps(value, default=_json_value, allow_nan=False)
            if isinstance(value, (dict, list))
            else _json_value(value)
            if isinstance(value, datetime)
            else value
            for field, value in columns.items()
        }

    if format_name != "csv":
        raise ValueError("Unsupported export format")
    for section, path in (
        ("runs", destination),
        ("summaries", destination.with_name(f"{destination.stem}.summary.csv")),
    ):
        rows = [flatten(row) for row in data[section]]
        fields = list(dict.fromkeys(key for row in rows for key in row))
        with path.open("w", encoding="utf-8", newline="") as handle:
            if fields:
                writer = csv.DictWriter(handle, fieldnames=fields)
                writer.writeheader()
                writer.writerows(rows)


def _json_value(value: object) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Unsupported benchmark value: {type(value).__name__}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("--experiment", required=True)
    run.add_argument("--worker-ids", nargs="+", required=True)
    run.add_argument("--hardware-file", type=Path, required=True)
    run.add_argument(
        "--task-counts", nargs="+", type=int, choices=(10, 50, 100, 500), default=[100]
    )
    run.add_argument(
        "--profiles",
        nargs="+",
        choices=("uniform", "mixed"),
        default=["uniform", "mixed"],
    )
    run.add_argument(
        "--uniform-task", choices=[kind.value for kind in KINDS], default="prime_count"
    )
    run.add_argument("--seed", type=int, default=42)
    run.add_argument("--warmups", type=int, default=1)
    run.add_argument("--repetitions", type=int, default=3)
    run.add_argument("--timeout-seconds", type=float, default=600)
    run.add_argument("--poll-seconds", type=float, default=0.1)
    export = sub.add_parser("export")
    export.add_argument("--experiment", required=True)
    export.add_argument("--format", choices=("json", "csv"), default="json")
    export.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    settings = get_settings()
    with create_client(settings) as client:
        runner = BenchmarkRunner(client[settings.mongo_db_name], settings)
        if args.command == "export":
            records = runner.repository.list_experiment(args.experiment)
            if not records:
                parser.error("No runs match that experiment")
            export_report(report(records), args.output, args.format)
            return

        worker_ids = args.worker_ids
        hardware = json.loads(args.hardware_file.read_text(encoding="utf-8-sig"))
        experiment = Experiment(
            experiment_id=args.experiment,
            worker_ids=worker_ids,
            hardware={
                worker: Hardware.model_validate(hardware[worker])
                for worker in worker_ids
            },
            warmups=args.warmups,
            repetitions=args.repetitions,
            timeout_seconds=args.timeout_seconds,
            poll_seconds=args.poll_seconds,
        )
        workloads = [
            Workload(
                task_count=count,
                profile=profile,
                seed=args.seed,
                uniform_task=args.uniform_task,
            )
            for count in args.task_counts
            for profile in args.profiles
        ]
        ensure_indexes(runner.db)
        runs = runner.run_suite(experiment, workloads)
        print(f"Stored {len(runs)} benchmark runs for {args.experiment}")


if __name__ == "__main__":
    main()
