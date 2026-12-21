"""MongoDB indexes and process-scoped API connection pools."""

import logging
from threading import Lock

from pymongo import ASCENDING, DESCENDING, MongoClient, timeout
from pymongo.database import Database
from pymongo.errors import PyMongoError
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

from .config import Settings

logger = logging.getLogger(__name__)


def create_client(settings: Settings) -> MongoClient:
    return MongoClient(
        settings.mongo_uri,
        tz_aware=True,
        connect=False,
        serverSelectionTimeoutMS=3000,
    )


def ensure_indexes(db: Database) -> None:
    db.task_admissions.create_index("expires_at", expireAfterSeconds=0)
    """Create collections through their indexes, preserving scheduler query contracts."""
    db.team_sessions.create_index("expires_at", expireAfterSeconds=0)
    db.team_projects.create_index("members.user_id")
    db.team_projects.create_index("invites.user_id")
    db.team_comments.create_index([("project_id", ASCENDING), ("task_id", ASCENDING), ("created_at", ASCENDING)])
    db.team_events.create_index([("project_id", ASCENDING), ("at", DESCENDING)])
    db.team_events.create_index("event_id", unique=True)
    db.team_event_outbox.create_index([("published", ASCENDING), ("created_at", ASCENDING)])
    db.team_event_sequences.create_index("project_id", unique=True)
    db.team_replay_baselines.create_index("baseline_at")
    db.team_template_requests.create_index("created_at")
    db.team_system_audit.create_index([("at", DESCENDING), ("actor", ASCENDING)])
    db.demo_faults.create_index("expires_at", expireAfterSeconds=0)
    db.demo_faults.create_index([("type", ASCENDING), ("target", ASCENDING)], unique=True)
    db.team_notifications.create_index([("recipient", ASCENDING), ("event_id", ASCENDING)], unique=True)
    db.team_notifications.create_index([("recipient", ASCENDING), ("read_at", ASCENDING), ("created_at", DESCENDING)])
    db.team_notifications.create_index([("status", ASCENDING), ("next_attempt_at", ASCENDING)])
    db.tasks.create_index("task_id", unique=True)
    db.tasks.create_index(
        [("status", ASCENDING), ("created_at", ASCENDING), ("task_id", ASCENDING)]
    )
    db.tasks.create_index(
        [
            ("status", ASCENDING),
            ("priority", DESCENDING),
            ("created_at", ASCENDING),
            ("task_id", ASCENDING),
        ]
    )
    db.tasks.create_index([("assigned_worker", ASCENDING), ("status", ASCENDING)])
    db.tasks.create_index([("status", ASCENDING), ("lease_expires_at", ASCENDING)])
    db.tasks.create_index([("batch_id", ASCENDING), ("status", ASCENDING)])
    db.workers.create_index("worker_id", unique=True)
    db.workers.create_index("queue_name", unique=True)
    db.workers.create_index("instance_id", unique=True, sparse=True)
    db.workers.create_index([("status", ASCENDING), ("last_heartbeat", ASCENDING)])
    db.workers.create_index("last_heartbeat")
    db.scheduler_config.create_index("config_id", unique=True)
    db.scheduler_leader.create_index("leader_id")
    db.scheduler_leader.create_index("lease_expires_at")
    db.benchmarks.create_index("batch_id", unique=True)
    db.benchmarks.create_index("benchmark_id", unique=True)
    db.benchmarks.create_index(
        [("experiment_id", ASCENDING), ("started_at", ASCENDING)]
    )
    db.benchmarks.create_index(
        [
            ("experiment_id", ASCENDING),
            ("status", ASCENDING),
            ("started_at", DESCENDING),
        ]
    )
    db.benchmark_jobs.create_index("job_id", unique=True)
    db.benchmark_jobs.create_index(
        [("status", ASCENDING), ("created_at", ASCENDING), ("job_id", ASCENDING)]
    )
    db.benchmark_jobs.create_index(
        [("experiment_id", ASCENDING), ("created_at", DESCENDING)]
    )
    db.benchmark_control.create_index("owner")
    db.execution_logs.create_index([("created_at", DESCENDING), ("_id", DESCENDING)])
    db.execution_logs.create_index("event_id", unique=True, sparse=True)
    db.execution_logs.create_index(
        [("task_id", ASCENDING), ("created_at", DESCENDING), ("_id", DESCENDING)]
    )
    db.execution_logs.create_index(
        [("worker_id", ASCENDING), ("created_at", DESCENDING), ("_id", DESCENDING)]
    )
    db.execution_logs.create_index(
        [("level", ASCENDING), ("event", ASCENDING), ("created_at", DESCENDING)]
    )
    db.system_metrics.create_index([("created_at", DESCENDING), ("_id", DESCENDING)])
    db.system_metrics.create_index("created_at", expireAfterSeconds=30 * 24 * 60 * 60)
    db.dashboard_events.create_index(
        [("timestamp", ASCENDING), ("event_id", ASCENDING)]
    )
    db.dashboard_events.create_index("timestamp", expireAfterSeconds=7 * 24 * 60 * 60)


class DatabaseResources:
    """Lifespan-owned clients shared by the API's synchronous request handlers."""

    def __init__(self, settings: Settings) -> None:
        self.mongo = create_client(settings)
        self.database = self.mongo[settings.mongo_db_name]
        try:
            self.redis = Redis.from_url(
                settings.redis_url,
                socket_connect_timeout=2,
                socket_timeout=2,
                retry=Retry(NoBackoff(), 0),
            )
        except (ValueError, RedisError):
            self.mongo.close()
            raise
        self._initialized = False
        self._lock = Lock()

    def initialize(self) -> None:
        with self._lock:
            if not self._initialized:
                ensure_indexes(self.database)
                self._initialized = True

    def check_mongodb(self) -> bool:
        try:
            with timeout(3):
                self.database.command("ping")
            self.initialize()
        except PyMongoError as exc:
            logger.warning("MongoDB readiness check failed (%s)", type(exc).__name__)
            return False
        return True

    def check_redis(self) -> bool:
        try:
            return bool(self.redis.ping())
        except (RedisError, OSError) as exc:
            logger.warning("Redis readiness check failed (%s)", type(exc).__name__)
            return False

    def close(self) -> None:
        try:
            self.redis.close()
        finally:
            self.mongo.close()
