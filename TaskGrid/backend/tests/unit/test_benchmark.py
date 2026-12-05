"""Workload reproducibility, benchmark clocks, reporting and run isolation."""

import json
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta

import mongomock
import pytest

from backend.config import Settings
from backend.constants import TaskType
from backend.models.benchmark import Experiment, Policy, Workload
from backend.repositories.benchmark_repository import BenchmarkRepository
from backend.scheduler.base import runnable_tasks
from backend.services.benchmark import (
    BenchmarkRunner,
    export_report,
    generate_workload,
    measure,
    report,
    workload_digest,
)
from backend.services.benchmark_jobs import BenchmarkJobProcessor
from backend.services.fault_tolerance import benchmark_timestamp
from backend.services.metrics_service import benchmark_charts


def test_benchmark_lock_recovery_preserves_recent_and_queued_locks():
    db = mongomock.MongoClient(tz_aware=True).test
    repository = BenchmarkRepository(db)
    repository.acquire_lock("owner", job_id="job")
    assert not repository.recover_stale_job_lock()
    db.benchmark_control.update_one(
        {}, {"$set": {"heartbeat_at": datetime(2000, 1, 1, tzinfo=UTC)}}
    )
    db.benchmark_jobs.insert_one({"job_id": "job", "status": "queued"})
    assert not repository.recover_stale_job_lock()
    db.benchmark_jobs.delete_one({"job_id": "job"})
    assert repository.recover_stale_job_lock()
    assert repository.lock() is None


def test_failed_benchmark_future_is_consumed_once():
    db = mongomock.MongoClient(tz_aware=True).test
    processor = BenchmarkJobProcessor(db, Settings(_env_file=None))
    try:
        processor.future = Future()
        processor.future.set_exception(RuntimeError("job finalization failed"))
        processor.tick()
        assert processor.future is None
        processor.tick()
    finally:
        processor.close()


def test_benchmark_chart_uses_elapsed_median():
    summary = {
        "worker_count": 1,
        "algorithm": {"selection": "round_robin", "order": "fifo"},
        "workload": {"task_count": 10, "profile": "mixed"},
        "comparable": True,
        "metrics": {"elapsed_seconds": {"mean": 12, "median": 9}},
    }
    row = benchmark_charts({"summaries": [summary]})["execution_time"][0]
    assert row["mean_seconds"] == 12
    assert row["median_seconds"] == 9


NOW = datetime(2026, 1, 1, tzinfo=UTC)
POLICY = Policy(selection="round_robin", order="fifo")


@pytest.mark.parametrize("count", [10, 50, 100, 500])
def test_workloads_reproduce_same_inputs_and_priorities(count):
    workload = Workload(task_count=count, seed=123)
    tasks = generate_workload(workload)
    assert len(tasks) == count
    assert {task.task_type for task in tasks} == {
        "prime_count",
        "matrix_multiply",
        "array_sort",
    }
    assert len({task.priority for task in tasks}) == 5
    assert workload_digest(tasks) == workload_digest(generate_workload(workload))
    assert workload_digest(tasks) != workload_digest(
        generate_workload(workload.model_copy(update={"seed": 124}))
    )


@pytest.mark.parametrize("kind", ["prime_count", "matrix_multiply", "array_sort"])
def test_uniform_batch_reuses_one_payload(kind):
    tasks = generate_workload(
        Workload(task_count=10, profile="uniform", uniform_task=kind)
    )
    assert all(
        task.task_type == kind and task.payload == tasks[0].payload for task in tasks
    )


def test_metrics_mix_server_timestamps_with_worker_durations():
    before = NOW - timedelta(seconds=1)
    rows = [
        {
            "status": "completed",
            "completed_at": NOW - timedelta(days=1),
            "execution_time_ms": 2000,
            "retry_count": 1,
            "benchmark_timing": {
                "enqueued_at": before,
                "attempts": {
                    "old": {
                        "started_at": NOW,
                        "recovery_at": NOW + timedelta(seconds=1),
                    },
                    "new": {
                        "started_at": NOW + timedelta(seconds=3),
                        "terminal_at": NOW + timedelta(seconds=5),
                    },
                },
            },
            "execution_events": [
                {"worker_id": "worker1", "execution_time_ms": 1000},
                {"worker_id": "worker2", "execution_time_ms": 2000},
            ],
        },
        {
            "status": "failed",
            "retry_count": 0,
            "benchmark_timing": {
                "enqueued_at": before,
                "attempts": {
                    "only": {
                        "started_at": NOW + timedelta(seconds=1),
                        "terminal_at": NOW + timedelta(seconds=2),
                    },
                },
            },
            "execution_events": [{"worker_id": "worker1", "execution_time_ms": 1000}],
        },
    ]
    workers = [
        {"worker_id": "worker1", "concurrency": 1},
        {"worker_id": "worker2", "concurrency": 2},
    ]
    metrics = measure(rows, workers, 10, 2)
    assert metrics["makespan_seconds"] == 5
    assert metrics["average_wait_ms"] == 1500
    assert metrics["average_execution_ms"] == 2000
    assert metrics["average_failure_recovery_ms"] == 2000
    assert metrics["throughput_tasks_per_second"] == 0.1
    assert metrics["worker_utilization_percent"] == {"worker1": 20, "worker2": 10}
    assert (
        metrics["completed_tasks"],
        metrics["failed_tasks"],
        metrics["retry_count"],
    ) == (1, 1, 1)
    assert measure(rows[:1], workers, 10, 2)["makespan_seconds"] is None


def result(
    identifier,
    workers,
    elapsed,
    *,
    warmup=False,
    digest="abc",
    failed=False,
    concurrency=1,
):
    return {
        "benchmark_id": identifier,
        "experiment_id": "demo",
        "workload_digest": digest,
        "status": "completed",
        "warmup": warmup,
        "started_at": NOW,
        "algorithm": {"order": "fifo", "selection": "round_robin"},
        "workload": {"task_count": 10},
        "worker_count": workers,
        "workers": [
            {"worker_id": str(index), "concurrency": concurrency}
            for index in range(workers)
        ],
        "metrics": {
            "completed_tasks": 9 if failed else 10,
            "elapsed_seconds": elapsed,
            "worker_utilization_percent": {},
        },
    }


def test_reports_pair_valid_mean_baseline_and_export(tmp_path):
    data = report(
        [
            result("baseline1", 1, 10),
            result("baseline2", 1, 14),
            result("warmup", 1, 999, warmup=True),
            result("failure", 1, 2, failed=True),
            result("two", 2, 8),
            result("three", 3, 15),
            result("other-seed", 2, 20, digest="other"),
            result("other-concurrency", 2, 20, concurrency=2),
        ]
    )
    by_id = {row["benchmark_id"]: row for row in data["runs"]}
    assert by_id["two"]["metrics"]["speedup"] == 1.5
    assert by_id["two"]["metrics"]["efficiency_percent"] == 75
    assert by_id["three"]["metrics"]["speedup"] == 0.8
    assert by_id["other-seed"]["metrics"]["speedup"] is None
    assert by_id["other-concurrency"]["metrics"]["speedup"] is None
    assert by_id["failure"]["metrics"]["speedup"] is None
    baseline = next(
        row
        for row in data["summaries"]
        if row["worker_count"] == 1 and row["comparable"]
    )
    spread = baseline["metrics"]["elapsed_seconds"]
    assert spread["count"] == 2 and spread["mean"] == spread["median"] == 12
    assert spread["sample_stddev"] == pytest.approx(2.828, abs=0.001)
    export_report(data, tmp_path / "report.json", "json")
    export_report(data, tmp_path / "report.csv", "csv")
    assert len(json.loads((tmp_path / "report.json").read_text())["runs"]) == 8
    assert "efficiency_percent" in (tmp_path / "report.csv").read_text()
    assert "sample_stddev" in (tmp_path / "report.summary.csv").read_text()


def test_timing_markers_only_written_for_benchmark_tasks():
    assert benchmark_timestamp({}, "abc", "terminal_at") == {}
    assert benchmark_timestamp({"benchmark_timing": {}}, "abc", "terminal_at") == {
        "$currentDate": {"benchmark_timing.attempts.abc.terminal_at": True},
    }


def experiment():
    return Experiment(
        experiment_id="suite",
        worker_ids=["worker1"],
        hardware={
            "worker1": {
                "machine": "test",
                "cpu": "test CPU",
                "logical_cpus": 4,
                "ram_gib": 8,
            }
        },
        repetitions=2,
        warmups=1,
    )


def test_dedicated_database_and_exclusive_lock():
    client = mongomock.MongoClient()
    settings = Settings(_env_file=None)
    with pytest.raises(ValueError, match="isolated"):
        BenchmarkRunner(client.taskgrid, settings)
    runner = BenchmarkRunner(client.taskgrid_benchmark_test, settings)
    with (
        runner.repository.exclusive(),
        pytest.raises(RuntimeError, match="runner lock"),
        runner.repository.exclusive(),
    ):
        pytest.fail("A second benchmark runner acquired the lock")


def test_only_matching_scheduler_policy_can_read_pending_benchmark_tasks():
    db = mongomock.MongoClient(tz_aware=True).taskgrid_benchmark_test
    for index, order in enumerate(["fifo", "priority"], start=1):
        db.tasks.insert_one(
            {
                "task_id": f"00000000-0000-0000-0000-{index:012d}",
                "task_type": "prime_count",
                "status": "pending",
                "priority": 3,
                "created_at": NOW,
                "benchmark_policy": {"order": order, "selection": "round_robin"},
            }
        )
    visible = list(
        runnable_tasks(
            db.tasks,
            now=NOW,
            benchmark_policy={"order": "fifo", "selection": "round_robin"},
        )
    )
    assert [candidate.task_id.int for candidate in visible] == [1]
    db.tasks.update_one(
        {"task_id": str(visible[0].task_id)}, {"$set": {"task_type": "delay"}}
    )
    fifo = list(runnable_tasks(db.tasks, now=NOW, fifo_types={TaskType.PRIME_COUNT}))
    assert [candidate.task_id.int for candidate in fifo] == [2]


def test_runner_persists_warmups_and_measured_repeats(monkeypatch):
    db = mongomock.MongoClient(tz_aware=True).taskgrid_benchmark_test
    db.scheduler_config.insert_one(
        {
            "config_id": "default",
            "task_order": "priority",
            "worker_selection": "least_loaded",
            "updated_at": NOW,
        }
    )
    runner = BenchmarkRunner(db, Settings(_env_file=None))
    active = [
        {
            "worker_id": "worker1",
            "instance_id": "instance",
            "queue_name": "worker1",
            "hostname": "local",
            "concurrency": 1,
            "active_tasks": 0,
            "queued_tasks": 0,
        }
    ]
    monkeypatch.setattr(runner, "_workers", lambda: active)
    monkeypatch.setattr(db, "command", lambda *_args, **_kwargs: {"localTime": NOW})
    insert = db.tasks.insert_many

    def finish_batch(documents):
        assert [row["task_id"] for row in documents] == sorted(
            row["task_id"] for row in documents
        )
        for row in documents:
            row.update(status="completed", execution_time_ms=2.0)
            row["benchmark_timing"]["attempts"] = {
                "execution": {
                    "started_at": NOW,
                    "terminal_at": NOW + timedelta(milliseconds=2),
                }
            }
        return insert(documents)

    monkeypatch.setattr(db.tasks, "insert_many", finish_batch)
    ids = runner.run_suite(experiment(), [Workload(task_count=10)], [POLICY])
    rows = [runner.repository.get(value) for value in ids]
    assert [row["warmup"] for row in rows] == [True, False, False]
    assert len({row["workload_digest"] for row in rows}) == 1
    assert all(row["metrics"]["completed_tasks"] == 10 for row in rows)
    assert db.scheduler_config.find_one()["task_order"] == "priority"


def test_contaminated_run_keeps_failed_record_and_cancels_its_pending_work(monkeypatch):
    db = mongomock.MongoClient(tz_aware=True).taskgrid_benchmark_test
    runner = BenchmarkRunner(db, Settings(_env_file=None))
    active = [
        {
            "worker_id": "worker1",
            "instance_id": "instance",
            "queue_name": "worker1",
            "hostname": "local",
            "concurrency": 1,
            "active_tasks": 0,
            "queued_tasks": 0,
        }
    ]
    monkeypatch.setattr(runner, "_workers", lambda: active)
    monkeypatch.setattr(db, "command", lambda *_args, **_kwargs: {"localTime": NOW})
    insert = db.tasks.insert_many

    def contaminate(documents):
        result = insert(documents)
        db.tasks.insert_one({"task_id": "foreign", "status": "completed"})
        return result

    monkeypatch.setattr(db.tasks, "insert_many", contaminate)
    with pytest.raises(RuntimeError, match="Unrelated work contaminated"):
        runner.run_suite(experiment(), [Workload(task_count=10)], [POLICY])
    run = runner.repository.list_experiment("suite")[0]
    assert run["status"] == "failed"
    assert run["error"]["type"] == "RuntimeError"
    assert (
        db.tasks.count_documents({"batch_id": run["batch_id"], "status": "cancelled"})
        == 10
    )
    assert db.tasks.find_one({"task_id": "foreign"})["status"] == "completed"
