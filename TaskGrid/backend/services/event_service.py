"""Mongo-backed dashboard events with Redis Pub/Sub cross-process delivery."""

import logging
from datetime import datetime
from typing import Any

from pymongo.database import Database
from redis import Redis
from redis.exceptions import RedisError

from ..models.event import DashboardEvent, EventType, ExecutionLog
from ..repositories.log_repository import LogRepository
from ..utils.datetime_utils import UtcDatetime, utc_now

logger = logging.getLogger(__name__)
EVENT_CHANNEL = "taskgrid:dashboard:v1"
EVENT_HISTORY_LIMIT = 1000


class EventService:
    """Persist envelopes before publishing; Pub/Sub itself remains transient."""

    def __init__(self, db: Database, redis: Redis, *, channel: str = EVENT_CHANNEL):
        self.db = db
        self.redis = redis
        self.channel = channel

    def emit(
        self,
        event_type: EventType,
        data: dict[str, Any],
        *,
        timestamp: datetime | None = None,
        throttle_key: str | None = None,
        throttle_seconds: int = 0,
        persist: bool = True,
    ) -> DashboardEvent | None:
        """Persist an event and publish it; Redis outages never undo committed work."""
        if throttle_key and throttle_seconds:
            try:
                allowed = self.redis.set(
                    f"taskgrid:event-throttle:{throttle_key}",
                    "1",
                    nx=True,
                    ex=throttle_seconds,
                )
                if not allowed:
                    return None
            except RedisError:
                # A failed throttle check should not suppress a useful monitoring update.
                logger.warning("Dashboard event throttle unavailable", exc_info=True)

        occurred_at = timestamp or utc_now()
        occurred_at = occurred_at.replace(
            microsecond=(occurred_at.microsecond // 1000) * 1000
        )
        event = DashboardEvent(event_type=event_type, timestamp=occurred_at, data=data)
        if persist:
            severity = (
                "ERROR"
                if event_type in {"task.failed"}
                else "WARNING"
                if event_type in {"worker.offline", "task.retrying", "task.reassigned"}
                else "INFO"
            )
            try:
                LogRepository(self.db).append(
                    ExecutionLog(
                        event_id=event.event_id,
                        timestamp=event.timestamp,
                        severity=severity,
                        source=event_type.split(".", 1)[0],
                        event_type=event_type,
                        message=event_type.replace(".", " "),
                        task_id=data.get("task_id"),
                        worker_id=data.get("worker_id"),
                        attempt_id=data.get("attempt_id"),
                        batch_id=data.get("batch_id"),
                        metadata=data,
                    )
                )
            except Exception:
                logger.exception(
                    "Could not persist structured log for %s", event.event_id
                )
            document = event.model_dump(mode="json")
            document["timestamp"] = event.timestamp
            document["_id"] = str(event.event_id)
            try:
                self.db.dashboard_events.insert_one(document)
            except Exception:
                logger.exception("Could not persist dashboard event %s", event.event_id)
        try:
            self.redis.publish(
                self.channel,
                event.model_dump_json(),
            )
        except RedisError:
            logger.warning(
                "Dashboard event %s saved but Redis publish failed",
                event.event_id,
                exc_info=True,
            )
        return event

    def since(
        self, timestamp: UtcDatetime, *, limit: int = EVENT_HISTORY_LIMIT
    ) -> list[DashboardEvent]:
        rows = (
            self.db.dashboard_events.find(
                {"timestamp": {"$gte": timestamp}}, {"_id": False}
            )
            .sort([("timestamp", 1), ("event_id", 1)])
            .limit(min(max(limit, 1), EVENT_HISTORY_LIMIT))
        )
        return [DashboardEvent.model_validate(row) for row in rows]

    def latest(self, *, limit: int = 100) -> list[DashboardEvent]:
        rows = (
            self.db.dashboard_events.find({}, {"_id": False})
            .sort([("timestamp", -1), ("event_id", -1)])
            .limit(min(max(limit, 1), EVENT_HISTORY_LIMIT))
        )
        return [DashboardEvent.model_validate(row) for row in reversed(list(rows))]


def emit_dashboard_event(
    db: Database,
    redis_url: str,
    event_type: EventType,
    data: dict[str, Any],
    *,
    timestamp: datetime | None = None,
) -> DashboardEvent | None:
    """Convenience for scheduler/worker processes with their own Redis client."""
    client = Redis.from_url(redis_url, socket_connect_timeout=1, socket_timeout=1)
    try:
        return EventService(db, client).emit(event_type, data, timestamp=timestamp)
    except (RedisError, OSError, ValueError):
        logger.warning("Dashboard event transport unavailable", exc_info=True)
        return None
    finally:
        client.close()
