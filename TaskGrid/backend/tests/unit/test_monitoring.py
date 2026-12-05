"""REST metrics, durable event history and Redis-backed websocket fanout."""

from datetime import timedelta
from queue import Empty, Queue
from threading import Lock
from uuid import uuid4

import mongomock
import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError
from starlette.websockets import WebSocketDisconnect

from backend import database
from backend.config import Settings
from backend.main import create_app
from backend.models.event import DashboardEvent
from backend.services.event_service import EventService
from backend.services.fault_tolerance import suspect_workers
from backend.utils.datetime_utils import utc_now


class FakeRedis:
    def __init__(self):
        self.subscribers = set()
        self.lock = Lock()
        self.fail_publish = False
        self.interrupt_next_read = False

    def pubsub(self, **_kwargs):
        return FakePubSub(self)

    def publish(self, channel, data):
        if self.fail_publish:
            raise RedisConnectionError("Redis interrupted")
        with self.lock:
            for subscriber in tuple(self.subscribers):
                if channel in subscriber.channels:
                    subscriber.messages.put({"type": "message", "data": data.encode()})
        return len(self.subscribers)

    def set(self, *_args, **_kwargs):
        return True

    def ping(self):
        return True

    def close(self):
        return None


class FakePubSub:
    def __init__(self, redis):
        self.redis = redis
        self.channels = set()
        self.messages = Queue()

    def subscribe(self, *channels):
        self.channels.update(channels)
        with self.redis.lock:
            self.redis.subscribers.add(self)

    def get_message(self, timeout=0, **_kwargs):
        if self.redis.interrupt_next_read:
            self.redis.interrupt_next_read = False
            raise RedisConnectionError("Redis subscriber interrupted")
        try:
            return self.messages.get(timeout=timeout)
        except Empty:
            return None

    def close(self):
        with self.redis.lock:
            self.redis.subscribers.discard(self)


@pytest.fixture
def monitoring(monkeypatch):
    mongo = mongomock.MongoClient(tz_aware=True)
    broker = FakeRedis()
    settings = Settings(_env_file=None, monitoring_interval_seconds=3600)
    monkeypatch.setattr(database, "create_client", lambda _settings: mongo)
    monkeypatch.setattr(database.Redis, "from_url", lambda *_args, **_kwargs: broker)
    with TestClient(create_app(settings)) as client:
        yield client, mongo[settings.mongo_db_name], broker, settings


def test_rest_metrics_cover_task_states_workers_retries_and_history(monitoring):
    client, db, _broker, _settings = monitoring
    now = utc_now()
    db.tasks.insert_many(
        [
            {
                "task_id": str(uuid4()),
                "status": "completed",
                "completed_at": now,
                "execution_time_ms": 200,
                "waiting_time_ms": 50,
                "retry_count": 1,
            },
            {"task_id": str(uuid4()), "status": "pending", "retry_count": 0},
            {"task_id": str(uuid4()), "status": "queued", "retry_count": 2},
            {"task_id": str(uuid4()), "status": "running", "retry_count": 0},
            {"task_id": str(uuid4()), "status": "failed", "retry_count": 3},
            {"task_id": str(uuid4()), "status": "retrying", "retry_count": 1},
            {"task_id": str(uuid4()), "status": "cancelled", "retry_count": 0},
        ]
    )
    db.workers.insert_many(
        [
            {
                "worker_id": "live",
                "instance_id": str(uuid4()),
                "queue_name": "live",
                "status": "busy",
                "last_heartbeat": now,
                "concurrency": 2,
                "active_tasks": 1,
                "queued_tasks": 0,
                "cpu_usage": 30,
                "memory_usage": 40,
                "memory_rss_bytes": 100,
                "memory_limit_bytes": 1000,
            },
            {
                "worker_id": "stale",
                "instance_id": str(uuid4()),
                "queue_name": "stale",
                "status": "online",
                "last_heartbeat": now - timedelta(seconds=60),
                "concurrency": 1,
                "active_tasks": 0,
            },
        ]
    )
    totals = client.get("/api/metrics?window_seconds=60").json()
    assert totals["total_tasks"] == 7
    assert (
        totals["pending_tasks"],
        totals["queued_tasks"],
        totals["running_tasks"],
    ) == (1, 1, 1)
    assert (
        totals["completed_tasks"],
        totals["failed_tasks"],
        totals["retrying_tasks"],
    ) == (1, 1, 1)
    assert totals["queue_depth"] == 3 and totals["retry_count"] == 7
    assert totals["online_workers"] == 1 and totals["offline_workers"] == 1
    assert client.get("/api/metrics/workers").json()["workers"][0]["cpu_usage"] == 30
    assert client.get("/api/metrics/tasks").json()["cancelled"] == 1
    assert (
        client.get("/api/metrics/throughput?window_seconds=60").json()[
            "completed_tasks"
        ]
        == 1
    )
    assert client.get("/api/metrics/history").json() == []


def test_event_is_durable_when_redis_publish_is_interrupted(monitoring):
    _client, db, broker, _settings = monitoring
    broker.fail_publish = True
    event = EventService(db, broker).emit(
        "worker.offline", {"worker_id": "worker2", "reason": "heartbeat_timeout"}
    )
    assert event is not None
    stored = db.dashboard_events.find_one({"event_id": str(event.event_id)})
    assert stored["event_type"] == "worker.offline"
    restored = DashboardEvent.model_validate(
        {key: val for key, val in stored.items() if key != "_id"}
    )
    assert restored.event_id == event.event_id
    assert restored.timestamp == event.timestamp
    assert restored.data == event.data


def test_suspected_worker_failure_emits_dashboard_offline_event(monitoring):
    _client, db, broker, _settings = monitoring
    now = utc_now()
    db.workers.insert_one(
        {
            "worker_id": "worker2",
            "instance_id": str(uuid4()),
            "status": "busy",
            "last_heartbeat": now - timedelta(seconds=30),
        }
    )
    events = EventService(db, broker)
    suspect_workers(
        db,
        now=now,
        cutoff=now - timedelta(seconds=15),
        limit=10,
        on_event=lambda kind, data, stamp: events.emit(kind, data, timestamp=stamp),
    )
    stored = db.dashboard_events.find_one({"event_type": "worker.offline"})
    assert stored["data"]["worker_id"] == "worker2"
    assert db.workers.find_one({"worker_id": "worker2"})["status"] == "offline"


def test_multiple_clients_receive_events_and_reconnect_replays_since_cursor(monitoring):
    client, db, broker, _settings = monitoring
    stamp = utc_now()
    with client.websocket_connect("/ws/monitor") as first:
        assert first.receive_json()["event_type"] == "metrics.updated"
        with client.websocket_connect("/ws/monitor") as second:
            assert second.receive_json()["event_type"] == "metrics.updated"
            event = EventService(db, broker).emit(
                "task.completed", {"task_id": str(uuid4()), "status": "completed"}
            )
            assert first.receive_json()["event_id"] == str(event.event_id)
            assert second.receive_json()["event_id"] == str(event.event_id)
        with client.websocket_connect(
            f"/ws/monitor?since={(stamp - timedelta(seconds=1)).isoformat()}"
        ) as reconnected:
            replay = reconnected.receive_json()
            snapshot = reconnected.receive_json()
            assert replay["event_id"] == str(event.event_id)
            assert (
                snapshot["event_type"] == "metrics.updated"
                and snapshot["data"]["resync"] is True
            )


def test_websocket_reports_replay_overflow(monitoring, monkeypatch):
    client, db, broker, _settings = monitoring
    monkeypatch.setattr("backend.api.websocket.CLIENT_QUEUE_SIZE", 2)
    stamp = utc_now()
    for _ in range(2):
        EventService(db, broker).emit(
            "task.completed", {"task_id": str(uuid4()), "status": "completed"}
        )
    with client.websocket_connect(
        f"/ws/monitor?since={(stamp - timedelta(seconds=1)).isoformat()}"
    ) as socket:
        snapshot = socket.receive_json()
    assert snapshot["event_type"] == "metrics.updated"
    assert snapshot["data"]["replay_truncated"] is True


def test_websocket_resynchronizes_after_redis_subscription_interruption(monitoring):
    client, _db, broker, _settings = monitoring
    broker.interrupt_next_read = True
    with client.websocket_connect("/ws/monitor") as socket:
        assert socket.receive_json()["event_type"] == "metrics.updated"
        repaired = socket.receive_json()
        assert repaired["event_type"] == "metrics.updated"
        assert repaired["data"]["resync"] is True


def test_websocket_authentication_can_be_required(monkeypatch):
    mongo = mongomock.MongoClient(tz_aware=True)
    broker = FakeRedis()
    settings = Settings(_env_file=None, websocket_auth_token="dashboard-secret")
    monkeypatch.setattr(database, "create_client", lambda _settings: mongo)
    monkeypatch.setattr(database.Redis, "from_url", lambda *_args, **_kwargs: broker)
    with TestClient(create_app(settings)) as client:
        with (
            pytest.raises(WebSocketDisconnect),
            client.websocket_connect("/ws/monitor"),
        ):
            pass
        with client.websocket_connect("/ws/monitor?token=dashboard-secret") as socket:
            assert socket.receive_json()["event_type"] == "metrics.updated"
