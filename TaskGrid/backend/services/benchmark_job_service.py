"""Validation and submission of durable benchmark jobs to the scheduler process."""

from uuid import uuid4

from pymongo.database import Database
from pymongo.errors import DuplicateKeyError

from ..constants import TaskStatus
from ..exceptions import Conflict
from ..models.benchmark import BenchmarkJob, BenchmarkJobRequest
from ..repositories.benchmark_repository import BenchmarkRepository
from ..utils.datetime_utils import utc_now

NONTERMINAL = [
    TaskStatus.PENDING.value,
    TaskStatus.QUEUED.value,
    TaskStatus.RUNNING.value,
    TaskStatus.RETRYING.value,
]


class BenchmarkJobService:
    def __init__(self, db: Database) -> None:
        self.db = db
        self.repository = BenchmarkRepository(db)

    def start(self, request: BenchmarkJobRequest) -> BenchmarkJob:
        job_id = str(uuid4())
        owner = job_id
        self.repository.recover_stale_job_lock()
        try:
            self.repository.acquire_lock(owner, job_id=job_id)
        except DuplicateKeyError as exc:
            raise Conflict("A benchmark suite is already queued or running") from exc
        try:
            if self.repository.has_task_admissions() or self.db.tasks.find_one(
                {"status": {"$in": NONTERMINAL}}, {"_id": 1}
            ):
                raise Conflict(
                    "Benchmarking requires an idle task queue; wait for active tasks to finish"
                )
            original = self.db.scheduler_config.find_one(
                {"config_id": "default"}, {"_id": False}
            )
            return self.repository.create_job(
                job_id,
                request,
                lock_owner=owner,
                original_scheduler_config=original,
                now=utc_now(),
            )
        except Exception:
            self.repository.release_lock(owner)
            raise

    def get_job(self, job_id: str) -> BenchmarkJob | None:
        record = self.repository.get_job(job_id)
        return BenchmarkJob.model_validate(record) if record is not None else None
