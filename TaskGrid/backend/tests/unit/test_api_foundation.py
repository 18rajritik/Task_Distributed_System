"""API lifecycle, indexes and shared MongoDB repository contracts."""

import os
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import uuid4

import mongomock
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from pymongo.errors import DuplicateKeyError, ServerSelectionTimeoutError
from redis.exceptions import ConnectionError as BrokerConnectionError

from backend import database
from backend.config import Settings
from backend.constants import TaskStatus
from backend.dependencies import DatabaseDependency
from backend.exceptions import Conflict, InvalidInput
from backend.main import create_app
from backend.models.event import ExecutionLog
from backend.models.metrics import SystemMetrics
from backend.models.pagination import PageParams
from backend.models.scheduler import SchedulerPolicy
from backend.models.task import TaskQuery, TaskSubmission
from backend.models.worker import WorkerRecord
from backend.repositories.benchmark_repository import BenchmarkRepository
from backend.repositories.log_repository import LogRepository
from backend.repositories.metrics_repository import MetricsRepository
from backend.repositories.scheduler_repository import SchedulerRepository
from backend.repositories.task_repository import AttemptOwner, TaskRepository

NOW = datetime(2026, 12, 5, tzinfo=UTC)


def settings():
    return Settings(_env_file=None, mongo_db_name="test_foundation")


@pytest.mark.parametrize(
    "overrides",
    [
        {"cors_origins": "http://localhost:5173/api"},
        {"heartbeat_interval_seconds": 15, "worker_timeout_seconds": 15},
        {"max_task_retries": 4},
        {"app_env": "production", "internal_api_key": "replace-with-local-secret"},
    ],
)
def test_invalid_environment_configuration(overrides):
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **overrides)


@pytest.fixture
def client_resources(monkeypatch):
    mongo = mongomock.MongoClient(tz_aware=True)
    closed = Mock(wraps=mongo.close)
    monkeypatch.setattr(mongo, "close", closed)
    broker = Mock()
    broker.ping.return_value = True
    create = Mock(return_value=mongo)
    connect_redis = Mock(return_value=broker)
    monkeypatch.setattr(database, "create_client", create)
    monkeypatch.setattr(database.Redis, "from_url", connect_redis)
    return mongo, broker, closed, create, connect_redis


def test_lifespan_pools_readiness_openapi_and_cors(client_resources):
    mongo, broker, closed, create, connect_redis = client_resources
    app = create_app(settings())

    @app.get("/test-db-identity")
    def db_identity(db: DatabaseDependency):
        return {"shared": db is app.state.resources.database}

    with TestClient(app) as client:
        ready = client.get("/health")
        assert ready.status_code == 200
        assert ready.json() == {
            "status": "healthy",
            "dependencies": {"mongodb": "up", "redis": "up"},
        }
        assert client.get("/health/ready").status_code == 200
        assert client.get("/test-db-identity").json() == {"shared": True}
        create.assert_called_once()
        connect_redis.assert_called_once()
        assert mongo[settings().mongo_db_name].tasks.index_information()["task_id_1"][
            "unique"
        ]
        spec = client.get("/openapi.json").json()["paths"]
        assert "/health/live" in spec and "/internal/v1/workers/heartbeat" in spec
        origin = "http://localhost:5173"
        response = client.get("/health/live", headers={"Origin": origin})
        assert response.json() == {"status": "ok"}
        assert response.headers["access-control-allow-origin"] == origin
        assert response.headers.get("x-request-id")
        closed.assert_not_called()
    closed.assert_called_once()
    broker.close.assert_called_once()


def test_readiness_reports_failures_and_recovers_in_same_process(
    client_resources, monkeypatch
):
    mongo, broker, *_ = client_resources
    db = mongo[settings().mongo_db_name]
    original_ping = db.command
    ping = Mock(side_effect=ServerSelectionTimeoutError("private mongo host"))
    monkeypatch.setattr(db, "command", ping)
    broker.ping.side_effect = BrokerConnectionError("private redis host")
    with TestClient(create_app(settings())) as client:
        assert client.get("/health/live").json() == {"status": "ok"}
        degraded = client.get("/health/ready")
        assert degraded.status_code == 503
        assert degraded.json()["dependencies"] == {"mongodb": "down", "redis": "down"}
        assert "private" not in degraded.text
        ping.side_effect = original_ping
        broker.ping.side_effect = None
        assert client.get("/health/ready").status_code == 200


def test_validation_and_http_errors_have_stable_json_and_headers(client_resources):
    with TestClient(create_app(settings())) as client:
        missing = client.get("/missing")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "not_found"
        unauthorized = client.post("/internal/v1/workers/register", json={})
        assert unauthorized.status_code == 401
        assert unauthorized.headers["www-authenticate"] == "Bearer"
        key = settings().internal_api_key.get_secret_value()
        invalid = client.post(
            "/internal/v1/workers/register",
            headers={"Authorization": f"Bearer {key}"},
            json={"worker_id": "do not include this invalid value in the response"},
        )
        assert invalid.status_code == 422
        assert invalid.json()["error"]["issues"]
        assert "do not include" not in invalid.text
        assert key not in invalid.text


def test_domain_and_unexpected_errors_are_consistent(client_resources):
    app = create_app(settings())

    @app.get("/test-error/{choice}")
    def fail(choice: str):
        match choice:
            case "conflict":
                raise Conflict("Already assigned")
            case "mongo":
                raise ServerSelectionTimeoutError("private hostname")
            case _:
                raise RuntimeError("private detail")

    with TestClient(app, raise_server_exceptions=False) as client:
        for choice, status, code in [
            ("conflict", 409, "conflict"),
            ("mongo", 503, "database_unavailable"),
            ("other", 500, "internal_error"),
        ]:
            response = client.get(f"/test-error/{choice}")
            assert response.status_code == status
            assert response.json()["error"]["code"] == code
            assert "private" not in response.text


def test_indexes_materialize_collections_and_are_idempotent():
    db = mongomock.MongoClient().test_foundation
    database.ensure_indexes(db)
    database.ensure_indexes(db)
    assert set(db.list_collection_names()) == {
        "tasks",
        "workers",
        "execution_logs",
        "scheduler_config",
        "system_metrics",
        "benchmarks",
        "dashboard_events",
        "benchmark_jobs",
        "benchmark_control",
        "task_admissions",
        "team_sessions",
        "team_projects",
        "team_comments",
        "team_events",
        "team_event_outbox",
        "team_event_sequences",
        "team_notifications",
        "team_replay_baselines",
        "team_template_requests",
        "team_system_audit",
        "scheduler_leader",
        "demo_faults",
    }
    assert db.team_sessions.index_information()["expires_at_1"]["expireAfterSeconds"] == 0
    assert db.tasks.index_information()["task_id_1"]["unique"]
    assert db.workers.index_information()["worker_id_1"]["unique"]
    assert db.benchmarks.index_information()["benchmark_id_1"]["unique"]
    keys = [entry["key"] for entry in db.tasks.index_information().values()]
    assert [("assigned_worker", 1), ("status", 1)] in keys
    assert [("status", 1), ("lease_expires_at", 1)] in keys
    assert all(
        "expireAfterSeconds" not in entry
        for entry in db.tasks.index_information().values()
    )
    for name in ("workers", "execution_logs"):
        assert any(
            index["key"][0][0] in {"last_heartbeat", "created_at"}
            for index in db[name].index_information().values()
        )


def test_task_repo_validates_pagination_and_cancels_atomically():
    client = mongomock.MongoClient(tz_aware=True)
    tasks = client.test_foundation.tasks
    repo = TaskRepository(tasks)
    with pytest.raises(ValidationError):
        TaskQuery(limit=101)
    with pytest.raises(ValidationError):
        TaskSubmission(task_type="factorial", priority=6, payload={"n": 1})
    with pytest.raises(InvalidInput):
        repo.list(TaskQuery(cursor="!"))
    first, second = [
        repo.create(TaskSubmission(task_type="fibonacci", payload={"n": n}))
        for n in (4, 5)
    ]
    assert (
        tasks.find_one({"task_id": str(first.task_id)})["created_at"].tzinfo is not None
    )
    page, cursor = repo.list(TaskQuery(limit=1))
    next_page, end = repo.list(TaskQuery(limit=1, cursor=cursor))
    assert len(page) == len(next_page) == 1
    assert page[0].task_id != next_page[0].task_id and end is None

    candidate = next(
        candidate
        for candidate in repo.pending(now=NOW)
        if candidate.task_id == second.task_id
    )
    worker = WorkerRecord(
        worker_id="w1",
        hostname="w1",
        queue_name="w1",
        instance_id=uuid4(),
        concurrency=1,
        supported_task_types=["fibonacci"],
    )
    reserved = repo.reserve(candidate, worker, now=NOW, lease=timedelta(seconds=60))
    assert reserved["assigned_worker"] == "w1"
    assert repo.reserve(candidate, worker, now=NOW, lease=timedelta(seconds=60)) is None
    cancelled = repo.cancel(second.task_id, now=NOW)
    assert (
        cancelled.status == TaskStatus.CANCELLED and cancelled.lease_expires_at is None
    )
    assert repo.cancel(second.task_id, now=NOW).status == TaskStatus.CANCELLED


def test_completion_write_requires_current_status_live_lease_and_instance():
    collection = Mock()
    collection.update_one.return_value.modified_count = 0
    repo = TaskRepository(collection)
    owner = AttemptOwner(uuid4(), uuid4(), "worker1", uuid4())
    fields = {"status": "completed", "result": 55}
    event = {"created_at": NOW}
    assert not repo.complete_attempt(
        owner, fields, event=event, benchmark_record={}, retryable=False
    )
    query, update = collection.update_one.call_args.args
    assert query == {
        "task_id": str(owner.task_id),
        "attempt_id": str(owner.attempt_id),
        "assigned_worker": owner.worker_id,
        "dispatch.instance_id": str(owner.instance_id),
        "status": "running",
        "$expr": {"$gt": ["$lease_expires_at", "$$NOW"]},
    }
    assert update["$set"] == fields


def test_log_pagination_serializes_object_ids_and_reads_legacy_entries():
    db = mongomock.MongoClient(tz_aware=True).test_foundation
    repo = LogRepository(db)
    task_id = uuid4()
    current_id = repo.append(
        ExecutionLog(
            created_at=NOW,
            level="INFO",
            source="scheduler",
            message="reserved",
            task_id=task_id,
        )
    )
    legacy_id = db.logs.insert_one(
        {
            "created_at": NOW - timedelta(seconds=1),
            "level": "WARNING",
            "source": "worker",
            "message": "expired",
            "task_id": str(task_id),
        }
    ).inserted_id
    page, cursor = repo.list(PageParams(limit=1), task_id=task_id)
    assert page[0].model_dump(mode="json")["id"] == current_id
    legacy, end = repo.list(PageParams(cursor=cursor), task_id=task_id)
    assert legacy[0].id == str(legacy_id) and end is None


def test_config_metrics_and_benchmark_repositories():
    db = mongomock.MongoClient(tz_aware=True).test_foundation
    database.ensure_indexes(db)
    policy = SchedulerRepository(db)
    policy.get_or_seed(settings())
    updated = policy.set(
        SchedulerPolicy(worker_selection="least_loaded", task_order="priority")
    )
    assert policy.get_or_seed(settings()).task_order == updated.task_order
    metrics = MetricsRepository(db)
    metrics.append(SystemMetrics(created_at=NOW, task_counts={"pending": 2}))
    assert metrics.latest().task_counts == {"pending": 2}
    benchmarks = BenchmarkRepository(db)
    key = str(uuid4())
    benchmarks.create(
        {
            "benchmark_id": key,
            "batch_id": key,
            "experiment_id": "test",
            "status": "running",
        }
    )
    with pytest.raises(DuplicateKeyError):
        benchmarks.create({"benchmark_id": key, "batch_id": str(uuid4())})
    benchmarks.finish(key, {"status": "completed"})
    assert benchmarks.get(key)["status"] == "completed"


@pytest.mark.skipif(
    not (os.getenv("TASKGRID_TEST_MONGO_URI") and os.getenv("TASKGRID_TEST_REDIS_URL")),
    reason="requires live test MongoDB and Redis URLs",
)
def test_live_lifespan_connectivity_and_indexes():
    config = Settings(
        _env_file=None,
        mongo_uri=os.environ["TASKGRID_TEST_MONGO_URI"],
        redis_url=os.environ["TASKGRID_TEST_REDIS_URL"],
        mongo_db_name=f"taskgrid_test_{uuid4().hex}",
    )
    try:
        with TestClient(create_app(config)) as client:
            assert client.get("/health/ready").status_code == 200
            db = client.app.state.resources.database
            assert db.tasks.index_information()["task_id_1"]["unique"]
    finally:
        with database.create_client(config) as mongo:
            mongo.drop_database(config.mongo_db_name)
