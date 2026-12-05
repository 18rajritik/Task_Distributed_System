"""MongoDB persistence boundary for benchmark records."""

from contextlib import contextmanager
from datetime import datetime, timedelta
from uuid import uuid4

from pymongo import ReturnDocument
from pymongo.database import Database
from pymongo.errors import DuplicateKeyError

from ..exceptions import Conflict
from ..models.benchmark import BenchmarkJob, BenchmarkJobRequest, BenchmarkRun
from ..models.pagination import Cursor
from ..utils.datetime_utils import utc_now


class BenchmarkRepository:
    def __init__(self, database: Database) -> None:
        self.database = database
        self.records = database.benchmarks

    def create(self, record: dict) -> None:
        stored = record.copy()
        stored.setdefault("_id", stored["benchmark_id"])
        self.records.insert_one(stored)

    def finish(self, benchmark_id: str, fields: dict) -> None:
        update = self.records.update_one(
            {"benchmark_id": benchmark_id, "status": "running"}, {"$set": fields}
        )
        if not update.matched_count:
            raise RuntimeError("Benchmark run is no longer marked running")

    def get(self, benchmark_id: str) -> dict | None:
        return self.records.find_one({"benchmark_id": benchmark_id}, {"_id": False})

    def get_run(self, benchmark_id: str) -> BenchmarkRun | None:
        record = self.get(benchmark_id)
        return BenchmarkRun.model_validate(record) if record is not None else None

    def list_experiment(self, experiment_id: str, *, limit: int = 10_000) -> list[dict]:
        return list(
            self.records.find({"experiment_id": experiment_id}, {"_id": False})
            .sort([("started_at", 1), ("benchmark_id", 1)])
            .limit(limit)
        )

    def list_runs(
        self,
        *,
        limit: int = 50,
        cursor: str | None = None,
        experiment_id: str | None = None,
        status: str | None = None,
        warmup: bool | None = None,
    ) -> tuple[list[dict], str | None]:
        query: dict = {}
        if experiment_id is not None:
            query["experiment_id"] = experiment_id
        if status is not None:
            query["status"] = status
        if warmup is not None:
            query["warmup"] = warmup
        if cursor is not None:
            after = Cursor.decode(cursor)
            query["$or"] = [
                {"started_at": {"$lt": after.created_at}},
                {
                    "started_at": after.created_at,
                    "benchmark_id": {"$lt": after.identifier},
                },
            ]
        rows = list(
            self.records.find(query, {"_id": False})
            .sort([("started_at", -1), ("benchmark_id", -1)])
            .limit(min(max(limit, 1), 100) + 1)
        )
        next_cursor = None
        if len(rows) > min(max(limit, 1), 100):
            rows = rows[: min(max(limit, 1), 100)]
            last = rows[-1]
            next_cursor = Cursor(
                created_at=last["started_at"], identifier=last["benchmark_id"]
            ).encode()
        return rows, next_cursor

    def runs_by_ids(self, identifiers: list[str]) -> list[dict]:
        if not identifiers:
            return []
        rows = list(
            self.records.find({"benchmark_id": {"$in": identifiers}}, {"_id": False})
        )
        positions = {identifier: index for index, identifier in enumerate(identifiers)}
        return sorted(rows, key=lambda row: positions[row["benchmark_id"]])

    def get_job(self, job_id: str) -> dict | None:
        return self.database.benchmark_jobs.find_one({"job_id": job_id}, {"_id": False})

    def list_jobs(
        self, *, experiment_id: str | None = None, limit: int = 50
    ) -> list[BenchmarkJob]:
        query = {"experiment_id": experiment_id} if experiment_id else {}
        rows = (
            self.database.benchmark_jobs.find(query, {"_id": False})
            .sort([("created_at", -1), ("job_id", -1)])
            .limit(min(max(limit, 1), 100))
        )
        return [BenchmarkJob.model_validate(row) for row in rows]

    def create_job(
        self,
        job_id: str,
        request: BenchmarkJobRequest,
        *,
        lock_owner: str,
        original_scheduler_config: dict | None,
        now: datetime | None = None,
    ) -> BenchmarkJob:
        now = now or utc_now()
        record = {
            "job_id": job_id,
            "experiment_id": request.experiment.experiment_id,
            "status": "queued",
            "created_at": now,
            "updated_at": now,
            "started_at": None,
            "finished_at": None,
            "run_ids": [],
            "error": None,
            "lock_owner": lock_owner,
            "request": request.model_dump(mode="json"),
            "original_scheduler_config": original_scheduler_config,
        }
        self.database.benchmark_jobs.insert_one({**record, "_id": job_id})
        return BenchmarkJob.model_validate(record)

    def claim_next_job(self, *, now: datetime | None = None) -> dict | None:
        now = now or utc_now()
        return self.database.benchmark_jobs.find_one_and_update(
            {"status": "queued"},
            {
                "$set": {
                    "status": "running",
                    "started_at": now,
                    "updated_at": now,
                    "heartbeat_at": now,
                }
            },
            sort=[("created_at", 1), ("job_id", 1)],
            return_document=ReturnDocument.AFTER,
            projection={"_id": False},
        )

    def heartbeat_job(
        self, job_id: str, lock_owner: str, *, now: datetime | None = None
    ) -> None:
        now = now or utc_now()
        self.database.benchmark_jobs.update_one(
            {"job_id": job_id, "lock_owner": lock_owner, "status": "running"},
            {"$set": {"heartbeat_at": now, "updated_at": now}},
        )
        self.database.benchmark_control.update_one(
            {"_id": "runner", "owner": lock_owner},
            {"$set": {"heartbeat_at": now}},
        )

    def progress_job(
        self, job_id: str, lock_owner: str, run_id: str, *, policy: dict | None = None
    ) -> None:
        self.database.benchmark_jobs.update_one(
            {"job_id": job_id, "lock_owner": lock_owner, "status": "running"},
            {
                "$set": {
                    "active_run_id": run_id,
                    "active_policy": policy,
                    "updated_at": utc_now(),
                },
                "$addToSet": {"run_ids": run_id},
            },
        )

    def finish_job(
        self,
        job_id: str,
        lock_owner: str,
        *,
        run_ids: list[str],
        error: str | None = None,
    ) -> bool:
        now = utc_now()
        state = "failed" if error else "completed"
        result = self.database.benchmark_jobs.update_one(
            {"job_id": job_id, "lock_owner": lock_owner, "status": "running"},
            {
                "$set": {
                    "status": state,
                    "run_ids": run_ids,
                    "error": error,
                    "finished_at": now,
                    "updated_at": now,
                }
            },
        )
        return bool(result.modified_count)

    def acquire_lock(self, owner: str, *, job_id: str | None = None) -> None:
        self.database.benchmark_control.insert_one(
            {
                "_id": "runner",
                "owner": owner,
                "job_id": job_id,
                "heartbeat_at": utc_now(),
            }
        )

    def release_lock(self, owner: str) -> None:
        self.database.benchmark_control.delete_one({"_id": "runner", "owner": owner})

    def lock(self) -> dict | None:
        return self.database.benchmark_control.find_one(
            {"_id": "runner"}, {"_id": False}
        )

    @contextmanager
    def task_admission(self):
        admissions = self.database.task_admissions
        identifier = str(uuid4())
        admissions.insert_one(
            {
                "_id": identifier,
                "expires_at": utc_now() + timedelta(minutes=2),
            }
        )
        try:
            if self.lock() is not None:
                raise Conflict("Task submissions are paused during benchmarking")
            yield
        finally:
            admissions.delete_one({"_id": identifier})

    def has_task_admissions(self) -> bool:
        return (
            self.database.task_admissions.find_one(
                {"expires_at": {"$gt": utc_now()}}, {"_id": 1}
            )
            is not None
        )

    def recover_stale_job_lock(self) -> bool:
        lock = self.lock()
        if not lock or not lock.get("job_id"):
            return False
        cutoff = utc_now() - timedelta(minutes=2)
        job = self.get_job(lock["job_id"])
        if job and job["status"] in {"queued", "running"}:
            return False
        return bool(
            self.database.benchmark_control.delete_one(
                {
                    "_id": "runner",
                    "owner": lock["owner"],
                    "job_id": lock["job_id"],
                    "heartbeat_at": {"$lt": cutoff},
                }
            ).deleted_count
        )

    @contextmanager
    def exclusive(self, owner: str | None = None):
        """Serialize benchmark runs without locking the live scheduler process."""
        acquired_here = owner is None
        owner = owner or str(uuid4())
        locks = self.database.benchmark_control
        if acquired_here:
            try:
                self.acquire_lock(owner)
            except DuplicateKeyError as exc:
                raise RuntimeError(
                    "Another benchmark suite already owns the runner lock"
                ) from exc
        elif locks.find_one({"_id": "runner", "owner": owner}) is None:
            raise RuntimeError("Benchmark job no longer owns the runner lock")
        try:
            yield
        finally:
            if acquired_here:
                self.release_lock(owner)
