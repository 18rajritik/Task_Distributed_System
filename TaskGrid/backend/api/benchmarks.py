"""Durable benchmark job submission, analytics, comparison and export APIs."""

import csv
import json
from io import StringIO
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pydantic import BaseModel

from ..dependencies import DatabaseDependency, require_production_key
from ..exceptions import NotFound
from ..models.benchmark import (
    BenchmarkJob,
    BenchmarkJobRequest,
    BenchmarkRun,
    ExperimentID,
)
from ..repositories.benchmark_repository import BenchmarkRepository
from ..services.benchmark import report
from ..services.benchmark_job_service import BenchmarkJobService
from ..services.metrics_service import benchmark_charts

router = APIRouter(prefix="/api/benchmarks", tags=["benchmarks"])
MAX_ANALYTICS_RUNS = 10_000
MAX_EXPORT_BYTES = 5 * 1024 * 1024


class BenchmarkIndex(BaseModel):
    items: list[BenchmarkRun]
    jobs: list[BenchmarkJob]
    next_cursor: str | None = None


class BenchmarkResults(BaseModel):
    benchmark_id: str
    experiment_id: str | None = None
    status: str
    runs: list[dict]
    summaries: list[dict]
    charts: dict[str, list[dict]]


class BenchmarkComparison(BaseModel):
    experiment_id: str
    runs: list[dict]
    summaries: list[dict]
    charts: dict[str, list[dict]]


def _public_run(row: dict) -> BenchmarkRun:
    """Expose analytics fields while omitting hostnames, instance IDs and runner internals."""
    safe = {
        "benchmark_id": row["benchmark_id"],
        "batch_id": row["batch_id"],
        "experiment_id": row["experiment_id"],
        "workload": row["workload"],
        "workload_digest": row["workload_digest"],
        "algorithm": row["algorithm"],
        "worker_count": row["worker_count"],
        "workers": [
            {
                "worker_id": worker.get("worker_id"),
                "concurrency": worker.get("concurrency"),
                "hardware": worker.get("hardware"),
            }
            for worker in row.get("workers", [])
        ],
        "warmup": row["warmup"],
        "repetition": row["repetition"],
        "status": row["status"],
        "started_at": row["started_at"],
        "finished_at": row.get("finished_at"),
        "metrics": row.get("metrics"),
        "error": (
            {
                "type": row.get("error", {}).get("type", "Error"),
                "message": "Benchmark run failed",
            }
            if row.get("error")
            else None
        ),
    }
    return BenchmarkRun.model_validate(safe)


def _analytics(records: list[dict]) -> dict:
    result = report(records)
    return {
        "runs": [_public_run(row).model_dump(mode="json") for row in result["runs"]],
        "summaries": result["summaries"],
        "charts": benchmark_charts(result),
    }


def _job_or_run(repository: BenchmarkRepository, identifier: str):
    job = repository.get_job(identifier)
    if job is not None:
        return "job", BenchmarkJob.model_validate(job)
    record = repository.get(identifier)
    if record is not None:
        return "run", _public_run(record)
    raise NotFound("Benchmark job or run not found")


def _resolve_runs(
    repository: BenchmarkRepository, identifier: str
) -> tuple[list[dict], str | None, str]:
    kind, item = _job_or_run(repository, identifier)
    if kind == "job":
        rows = repository.runs_by_ids([str(value) for value in item.run_ids])
        return rows, item.experiment_id, item.status
    return [repository.get(str(item.benchmark_id))], item.experiment_id, item.status


@router.post(
    "/run",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=BenchmarkJob,
    dependencies=[Depends(require_production_key)],
)
def start_benchmark(
    request: BenchmarkJobRequest, db: DatabaseDependency
) -> BenchmarkJob:
    return BenchmarkJobService(db).start(request)


@router.get("/compare", response_model=BenchmarkComparison)
def compare_benchmarks(
    db: DatabaseDependency,
    experiment_id: Annotated[ExperimentID, Query()],
) -> BenchmarkComparison:
    repository = BenchmarkRepository(db)
    rows = repository.list_experiment(experiment_id, limit=MAX_ANALYTICS_RUNS)
    data = _analytics(rows)
    return BenchmarkComparison(
        experiment_id=experiment_id,
        runs=data["runs"],
        summaries=data["summaries"],
        charts=data["charts"],
    )


@router.get("", response_model=BenchmarkIndex)
def list_benchmarks(
    db: DatabaseDependency,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(min_length=1, max_length=512)] = None,
    experiment_id: Annotated[ExperimentID | None, Query()] = None,
    status_filter: Annotated[
        Literal["running", "completed", "failed"] | None, Query(alias="status")
    ] = None,
    warmup: bool | None = None,
) -> BenchmarkIndex:
    repository = BenchmarkRepository(db)
    rows, next_cursor = repository.list_runs(
        limit=limit,
        cursor=cursor,
        experiment_id=experiment_id,
        status=status_filter,
        warmup=warmup,
    )
    jobs = repository.list_jobs(experiment_id=experiment_id, limit=min(limit, 100))
    return BenchmarkIndex(
        items=[_public_run(row) for row in rows], jobs=jobs, next_cursor=next_cursor
    )


@router.get("/{benchmark_id}/results", response_model=BenchmarkResults)
def benchmark_results(benchmark_id: UUID, db: DatabaseDependency) -> BenchmarkResults:
    repository = BenchmarkRepository(db)
    rows, experiment_id, run_status = _resolve_runs(repository, str(benchmark_id))
    data = _analytics(rows)
    return BenchmarkResults(
        benchmark_id=str(benchmark_id),
        experiment_id=experiment_id,
        status=run_status,
        runs=data["runs"],
        summaries=data["summaries"],
        charts=data["charts"],
    )


@router.get("/{benchmark_id}/export")
def export_benchmark(
    benchmark_id: UUID,
    db: DatabaseDependency,
    format: Annotated[Literal["json", "csv"], Query()] = "json",
) -> Response:
    repository = BenchmarkRepository(db)
    rows, _experiment_id, _state = _resolve_runs(repository, str(benchmark_id))
    if len(rows) > 5000:
        raise HTTPException(
            413, "Export exceeds 5000 runs; export a smaller benchmark job"
        )
    data = _analytics(rows)
    if format == "json":
        content = json.dumps(data, separators=(",", ":"), ensure_ascii=False)
        media_type, filename = "application/json", "taskgrid-benchmark.json"
    else:
        buffer = StringIO(newline="")
        fields = [
            "benchmark_id",
            "experiment_id",
            "worker_count",
            "selection",
            "order",
            "task_count",
            "profile",
            "warmup",
            "repetition",
            "status",
            "metrics",
        ]
        writer = csv.DictWriter(buffer, fieldnames=fields)
        writer.writeheader()
        for run in data["runs"]:
            writer.writerow(
                {
                    "benchmark_id": run["benchmark_id"],
                    "experiment_id": run["experiment_id"],
                    "worker_count": run["worker_count"],
                    "selection": run["algorithm"]["selection"],
                    "order": run["algorithm"]["order"],
                    "task_count": run["workload"]["task_count"],
                    "profile": run["workload"]["profile"],
                    "warmup": run["warmup"],
                    "repetition": run["repetition"],
                    "status": run["status"],
                    "metrics": json.dumps(run.get("metrics"), ensure_ascii=False),
                }
            )
        content = buffer.getvalue()
        media_type, filename = "text/csv", "taskgrid-benchmark.csv"
    if len(content.encode("utf-8")) > MAX_EXPORT_BYTES:
        raise HTTPException(413, "Export exceeds 5 MiB; request a narrower benchmark")
    return Response(
        content,
        media_type=media_type,
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/{benchmark_id}")
def get_benchmark(
    benchmark_id: UUID, db: DatabaseDependency
) -> BenchmarkJob | BenchmarkRun:
    _kind, item = _job_or_run(BenchmarkRepository(db), str(benchmark_id))
    return item
