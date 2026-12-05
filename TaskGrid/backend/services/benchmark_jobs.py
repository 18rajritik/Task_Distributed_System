"""Scheduler-owned durable benchmark job queue and restart reconciliation."""

import logging
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event, Lock, Thread

from pymongo.database import Database

from ..config import Settings
from ..models.benchmark import BenchmarkJobRequest
from ..repositories.benchmark_repository import BenchmarkRepository
from ..services.benchmark import BenchmarkRunner
from ..utils.datetime_utils import utc_now

logger = logging.getLogger(__name__)


class BenchmarkJobProcessor:
    """Claim jobs in the scheduler process while leaving its dispatch loop responsive."""

    def __init__(self, db: Database, settings: Settings) -> None:
        self.db = db
        self.settings = settings
        self.repository = BenchmarkRepository(db)
        self.executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="taskgrid-benchmark"
        )
        self.future: Future | None = None
        self._reconcile_failed_job = False
        self._lock = Lock()

    def tick(self) -> None:
        """Claim at most one durable job and run it outside the scheduler tick thread."""
        with self._lock:
            if self.future is not None:
                if not self.future.done():
                    return
                finished = self.future
                self.future = None
                try:
                    finished.result()
                except Exception:
                    logger.exception("Benchmark job finalization failed")
                    self._reconcile_failed_job = True
            if self._reconcile_failed_job:
                self.recover_interrupted()
                self._reconcile_failed_job = False
            self.repository.recover_stale_job_lock()
            job = self.repository.claim_next_job()
            if job is not None:
                self.future = self.executor.submit(self._execute, job)

    @property
    def busy(self) -> bool:
        return self.future is not None and not self.future.done()

    def _heartbeat(self, stop: Event, job_id: str, lock_owner: str) -> None:
        while not stop.wait(5):
            try:
                self.repository.heartbeat_job(job_id, lock_owner)
            except Exception:
                logger.warning("Benchmark job heartbeat failed", exc_info=True)

    def _execute(self, job: dict) -> None:
        job_id = job["job_id"]
        owner = job["lock_owner"]
        stop_heartbeat = Event()
        heartbeat = Thread(
            target=self._heartbeat,
            args=(stop_heartbeat, job_id, owner),
            name=f"benchmark-heartbeat-{job_id[:8]}",
            daemon=True,
        )
        heartbeat.start()
        try:
            request = BenchmarkJobRequest.model_validate(job["request"])
            runner = BenchmarkRunner(self.db, self.settings, shared_database=True)
            run_ids = runner.run_suite(
                request.experiment,
                request.workloads,
                request.policies,
                lock_owner=owner,
                on_run_start=lambda run_id, policy: self.repository.progress_job(
                    job_id, owner, run_id, policy=policy
                ),
            )
            self.repository.finish_job(job_id, owner, run_ids=run_ids)
            logger.info("Benchmark job %s completed with %s runs", job_id, len(run_ids))
        except Exception as exc:
            logger.exception("Benchmark job %s failed (%s)", job_id, type(exc).__name__)
            latest = self.repository.get_job(job_id) or job
            self.repository.finish_job(
                job_id,
                owner,
                run_ids=latest.get("run_ids", []),
                error=f"Benchmark execution failed ({type(exc).__name__})",
            )
        finally:
            stop_heartbeat.set()
            heartbeat.join(timeout=2)
            self.repository.release_lock(owner)

    def recover_interrupted(self) -> int:
        """Mark jobs left running by a scheduler restart and release their stale lock."""
        now = utc_now()
        recovered = 0
        for job in self.db.benchmark_jobs.find({"status": "running"}):
            owner = job["lock_owner"]
            run_id = job.get("active_run_id")
            if run_id:
                self.db.benchmarks.update_one(
                    {"benchmark_id": run_id, "status": "running"},
                    {
                        "$set": {
                            "status": "failed",
                            "finished_at": now,
                            "error": {
                                "type": "SchedulerRestart",
                                "message": "Benchmark run was interrupted by scheduler restart",
                            },
                        }
                    },
                )
                self.db.tasks.update_many(
                    {
                        "batch_id": run_id,
                        "status": {"$in": ["pending", "retrying", "queued"]},
                    },
                    {
                        "$set": {
                            "status": "cancelled",
                            "attempt_id": None,
                            "assigned_worker": None,
                            "lease_expires_at": None,
                            "completed_at": now,
                            "updated_at": now,
                        },
                        "$unset": {"dispatch": "", "benchmark_policy": ""},
                    },
                )
                self.db.tasks.update_many(
                    {"batch_id": run_id, "status": "running"},
                    {"$unset": {"benchmark_policy": ""}},
                )
            original = job.get("original_scheduler_config")
            if original is None:
                self.db.scheduler_config.delete_one({"config_id": "default"})
            else:
                self.db.scheduler_config.replace_one(
                    {"config_id": "default"}, original, upsert=True
                )
            self.db.benchmark_jobs.update_one(
                {"job_id": job["job_id"], "status": "running", "lock_owner": owner},
                {
                    "$set": {
                        "status": "failed",
                        "finished_at": now,
                        "updated_at": now,
                        "error": "Benchmark execution interrupted by scheduler restart",
                    }
                },
            )
            self.repository.release_lock(owner)
            recovered += 1
        return recovered

    def close(self) -> None:
        self.executor.shutdown(wait=True, cancel_futures=False)
