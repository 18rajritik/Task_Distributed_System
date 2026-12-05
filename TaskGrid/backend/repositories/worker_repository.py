"""Worker registry and heartbeat persistence."""

import logging
from collections.abc import Callable
from datetime import datetime, timedelta

from pydantic import ValidationError
from pymongo import ReturnDocument
from pymongo.database import Database
from pymongo.errors import DuplicateKeyError

from ..constants import TaskStatus, WorkerStatus
from ..exceptions import ApiError, Conflict
from ..models.heartbeat import Heartbeat, WorkerIdentity, WorkerRegistration
from ..models.pagination import Cursor
from ..models.worker import WorkerQuery, WorkerRecord
from ..services.fault_tolerance import HEARTBEAT_TIMEOUT, worker_event
from ..utils.datetime_utils import utc_now

logger = logging.getLogger(__name__)


class WorkerRegistryError(ApiError):
    def __init__(self, status: int, message: str) -> None:
        code = {
            409: "worker_conflict",
            422: "validation_error",
            423: "worker_locked",
            503: "worker_registry_unavailable",
        }[status]
        super().__init__(status, code, message)


class WorkerRepository:
    def __init__(
        self, db: Database, *, clock: Callable[[], datetime] = utc_now
    ) -> None:
        self.db = db
        self.clock = clock

    def ensure_identity_indexes(self) -> None:
        self.db.workers.create_index("worker_id", unique=True)
        self.db.workers.create_index("queue_name", unique=True)
        self.db.workers.create_index("instance_id", unique=True, sparse=True)

    def get(self, worker_id: str) -> WorkerRecord | None:
        row = self.db.workers.find_one({"worker_id": worker_id}, {"_id": False})
        return WorkerRecord.model_validate(row) if row is not None else None

    def list(self, page: WorkerQuery) -> tuple[list[WorkerRecord], str | None]:
        query = {}
        if page.status is not None:
            query["status"] = page.status.value
        if page.cursor is not None:
            cursor = Cursor.decode(page.cursor)
            query["worker_id"] = {"$gt": cursor.identifier}
        rows = list(
            self.db.workers.find(query, {"_id": False})
            .sort("worker_id", 1)
            .limit(page.limit + 1)
        )
        items = [WorkerRecord.model_validate(row) for row in rows[: page.limit]]
        if len(rows) <= page.limit:
            return items, None
        last = items[-1]
        return items, Cursor(
            created_at=last.registered_at, identifier=last.worker_id
        ).encode()

    def healthy(self, *, cutoff: datetime) -> dict[str, WorkerRecord]:
        query = {
            "last_heartbeat": {"$gte": cutoff},
            "status": {"$in": [WorkerStatus.ONLINE.value, WorkerStatus.BUSY.value]},
        }
        workers = {}
        with self.db.workers.find(query, {"_id": False}) as rows:
            for row in rows:
                try:
                    worker = WorkerRecord.model_validate(row)
                except ValidationError:
                    logger.warning(
                        "Skipping invalid worker record %s", row.get("worker_id")
                    )
                    continue
                workers[worker.worker_id] = worker
        return workers

    def register(self, request: WorkerRegistration, worker_timeout: int = 15) -> None:
        now = self.clock()
        if request.started_at > now + timedelta(seconds=30):
            raise WorkerRegistryError(
                422, "Worker startup time is too far in the future"
            )
        owner = {
            "worker_id": request.worker_id,
            "instance_id": str(request.instance_id),
        }
        cutoff = now - timedelta(seconds=worker_timeout)
        current = self.db.workers.find_one({"worker_id": request.worker_id})
        if current is not None and current["instance_id"] != owner["instance_id"]:
            started = current.get("instance_started_at")
            if started is not None and started >= request.started_at:
                raise WorkerRegistryError(409, "Registration superseded")
            if (
                current["status"] != WorkerStatus.OFFLINE.value
                and current["last_heartbeat"] >= cutoff
            ):
                raise WorkerRegistryError(
                    423, "Worker ID is already held by a healthy instance"
                )
        if self.db.workers.find_one(owner, {"_id": 1}):
            return  # A lost response must not reset counters or revive an offline instance.
        fields = request.model_dump(mode="json", exclude={"started_at"})
        events = {}
        if current is not None:
            events["$push"] = {
                "health_events": {
                    "$each": [
                        worker_event("worker_reconnected", owner["instance_id"], now)
                    ],
                    "$slice": -32,
                }
            }
        try:
            self.db.workers.update_one(
                {
                    "worker_id": request.worker_id,
                    "$and": [
                        {
                            "$or": [
                                {"instance_started_at": {"$lt": request.started_at}},
                                {"instance_started_at": {"$exists": False}},
                            ]
                        },
                        {
                            "$or": [
                                {"status": WorkerStatus.OFFLINE.value},
                                {"last_heartbeat": {"$lt": cutoff}},
                            ]
                        },
                    ],
                },
                {
                    "$set": {
                        **fields,
                        "instance_started_at": request.started_at,
                        "registered_at": now,
                        "last_heartbeat": now,
                        "status": WorkerStatus.ONLINE.value,
                        "offline_reason": None,
                        "offline_previous_status": None,
                        "active_tasks": 0,
                        "queued_tasks": 0,
                        "completed_tasks": 0,
                        "failed_tasks": 0,
                        "cpu_usage": None,
                        "memory_usage": None,
                        "memory_rss_bytes": None,
                        "memory_limit_bytes": None,
                        "uptime_seconds": 0,
                        "active_attempts": [],
                    },
                    **events,
                },
                upsert=True,
            )
        except DuplicateKeyError as exc:
            if self.db.workers.find_one(owner, {"_id": 1}):
                return
            latest = self.db.workers.find_one({"worker_id": request.worker_id})
            if (
                latest
                and latest["status"] != WorkerStatus.OFFLINE.value
                and latest["last_heartbeat"] >= cutoff
                and latest.get("instance_started_at", request.started_at)
                < request.started_at
            ):
                raise WorkerRegistryError(
                    423, "Worker ID is already held by a healthy instance"
                ) from exc
            raise WorkerRegistryError(
                409, "Registration superseded or queue already owned"
            ) from exc

    def heartbeat(self, request: Heartbeat, lease_seconds: int) -> None:
        now = self.clock()
        owner = request.model_dump(mode="json", include={"worker_id", "instance_id"})
        worker = self.db.workers.find_one(
            owner,
            {
                "status": 1,
                "concurrency": 1,
                "offline_reason": 1,
                "offline_previous_status": 1,
            },
        )
        if worker is None or (
            worker["status"] == WorkerStatus.OFFLINE.value
            and worker.get("offline_reason") != HEARTBEAT_TIMEOUT
        ):
            raise WorkerRegistryError(409, "Worker instance is no longer registered")
        if len(request.active_attempts) > worker["concurrency"]:
            raise WorkerRegistryError(
                422, "Active attempt count exceeds worker concurrency"
            )
        fields = request.model_dump(mode="json", exclude={"worker_id", "instance_id"})
        load = request.active_tasks + (request.queued_tasks or 0)
        current_status = WorkerStatus.BUSY.value if load else WorkerStatus.ONLINE.value
        if worker["status"] != WorkerStatus.DRAINING.value:
            fields["status"] = current_status
        update = {"$set": {**fields, "last_heartbeat": now}}
        if worker["status"] == WorkerStatus.OFFLINE.value:
            update["$set"].update(
                status=(
                    WorkerStatus.DRAINING.value
                    if worker.get("offline_previous_status")
                    == WorkerStatus.DRAINING.value
                    else current_status
                ),
                offline_reason=None,
                offline_previous_status=None,
            )
            update["$push"] = {
                "health_events": {
                    "$each": [
                        worker_event("worker_reconnected", owner["instance_id"], now)
                    ],
                    "$slice": -32,
                }
            }
        if not self.db.workers.update_one(
            {
                **owner,
                "status": worker["status"],
                "offline_reason": worker.get("offline_reason"),
                "last_heartbeat": {"$lte": now},
            },
            update,
        ).matched_count:
            if self.db.workers.find_one(owner, {"_id": 1}):
                raise WorkerRegistryError(503, "Worker status changed; retry heartbeat")
            raise WorkerRegistryError(409, "Worker instance is no longer registered")

        # A delayed heartbeat can restore eligibility, but cannot extend an already expired lease.
        # Each write matches the execution owner as well as its attempt ID.
        for attempt in request.active_attempts:
            self.db.tasks.update_one(
                {
                    "task_id": str(attempt.task_id),
                    "attempt_id": str(attempt.attempt_id),
                    "assigned_worker": request.worker_id,
                    "dispatch.instance_id": owner["instance_id"],
                    "status": TaskStatus.RUNNING.value,
                    "lease_expires_at": {"$gt": now},
                },
                {"$max": {"lease_expires_at": now + timedelta(seconds=lease_seconds)}},
            )

    def drain(self, request: WorkerIdentity) -> WorkerRecord:
        identity = request.model_dump(mode="json")
        row = self.db.workers.find_one_and_update(
            {
                **identity,
                "status": {
                    "$in": [
                        WorkerStatus.ONLINE.value,
                        WorkerStatus.BUSY.value,
                        WorkerStatus.DRAINING.value,
                    ]
                },
            },
            {"$set": {"status": WorkerStatus.DRAINING.value}},
            projection={"_id": False},
            return_document=ReturnDocument.AFTER,
        )
        if row is None:
            raise Conflict("Worker instance is offline or superseded")
        self.db.tasks.update_many(
            {
                "status": TaskStatus.QUEUED.value,
                "assigned_worker": request.worker_id,
                "dispatch.instance_id": identity["instance_id"],
            },
            {
                "$set": {
                    "status": TaskStatus.RETRYING.value,
                    "assigned_worker": None,
                    "attempt_id": None,
                    "queued_at": None,
                    "lease_expires_at": None,
                    "updated_at": self.clock(),
                    "retry_not_before": None,
                },
                "$unset": {"dispatch": ""},
            },
        )
        return WorkerRecord.model_validate(row)

    def offline(self, request: WorkerIdentity) -> None:
        self.db.workers.update_one(
            request.model_dump(mode="json"),
            {
                "$set": {
                    "status": WorkerStatus.OFFLINE.value,
                    "offline_reason": "shutdown",
                    "active_tasks": 0,
                    "queued_tasks": 0,
                    "active_attempts": [],
                }
            },
        )
