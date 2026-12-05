"""REST management contracts, idempotency and shared transitions."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import uuid4

import mongomock
import pytest
from fastapi.testclient import TestClient
from pymongo.errors import ServerSelectionTimeoutError

from backend import database
from backend.config import Settings
from backend.exceptions import Conflict
from backend.main import create_app
from backend.models.benchmark import BenchmarkJobRequest
from backend.models.event import ExecutionLog
from backend.models.scheduler import SchedulerProcessState
from backend.repositories.benchmark_repository import BenchmarkRepository
from backend.repositories.log_repository import LogRepository
from backend.repositories.scheduler_repository import SchedulerRepository
from backend.services.benchmark_job_service import BenchmarkJobService
from backend.utils.datetime_utils import utc_now

PRIME = {"task_type": "prime_calculation", "priority": 5, "payload": {"limit": 1000}}
FIBONACCI = {"task_type": "fibonacci", "payload": {"n": 8}}


@pytest.fixture
def api(monkeypatch):
    mongo = mongomock.MongoClient(tz_aware=True)
    config = Settings(_env_file=None, max_batch_size=2)
    monkeypatch.setattr(database, "create_client", lambda _: mongo)
    monkeypatch.setattr(database.Redis, "from_url", lambda *_args, **_kwargs: Mock())
    headers = {"Authorization": f"Bearer {config.internal_api_key.get_secret_value()}"}
    with TestClient(create_app(config)) as client:
        yield client, mongo[config.mongo_db_name], headers


def test_single_submission_alias_and_concurrent_idempotency(api):
    client, mongo, _ = api
    headers = {"Idempotency-Key": "prime-request"}
    with ThreadPoolExecutor(max_workers=4) as executor:
        responses = list(
            executor.map(
                lambda _: client.post("/api/tasks", json=PRIME, headers=headers),
                range(4),
            )
        )
    assert sorted(response.status_code for response in responses) == [
        200,
        200,
        200,
        201,
    ]
    assert len({response.json()["task_id"] for response in responses}) == 1
    result = responses[0].json()
    assert result["task_type"] == "prime_count" and result["status"] == "pending"
    assert mongo.tasks.count_documents({}) == 1
    assert mongo.tasks.find_one()["attempt_id"] is None
    assert "dispatch" not in result
    same_alias = client.post(
        "/api/tasks", json={**PRIME, "task_type": "prime_count"}, headers=headers
    )
    assert (
        same_alias.status_code == 200
        and same_alias.headers["Idempotency-Replayed"] == "true"
    )
    conflict = client.post("/api/tasks", json={**PRIME, "priority": 2}, headers=headers)
    assert conflict.status_code == 409


def test_production_write_routes_require_credentials(api):
    client, _, _ = api
    secret = "taskgrid-test-production-credential-1234"
    client.app.state.settings = Settings(
        _env_file=None, app_env="production", internal_api_key=secret
    )
    assert client.post("/api/tasks", json=PRIME).status_code == 401
    assert client.post("/api/benchmarks/run", json={}).status_code == 401
    assert (
        client.post(
            "/api/tasks", json=PRIME, headers={"Authorization": f"Bearer {secret}"}
        ).status_code
        == 201
    )


def test_benchmark_rejects_inflight_task_admission(api):
    _, db, _ = api
    repository = BenchmarkRepository(db)
    service = BenchmarkJobService(db)
    with repository.task_admission(), pytest.raises(Conflict, match="idle task queue"):
        service.start(BenchmarkJobRequest.model_construct())
    assert repository.lock() is None


def test_batches_validate_and_resume_a_partial_write(api, monkeypatch):
    client, db, _ = api
    body = {"tasks": [PRIME, FIBONACCI]}
    invalid = client.post(
        "/api/tasks/batch", json={"tasks": [PRIME, {**FIBONACCI, "payload": {"n": -1}}]}
    )
    assert invalid.status_code == 422
    assert (
        client.post("/api/tasks/batch", json={"tasks": [PRIME] * 3}).status_code == 422
    )
    assert db.tasks.count_documents({}) == 0
    collection = db.tasks
    write = collection.update_one
    count = [0]

    def interrupted(*args, **kwargs):
        count[0] += 1
        if count[0] == 2:
            raise ServerSelectionTimeoutError("temporary failure")
        return write(*args, **kwargs)

    headers = {"Idempotency-Key": "batch-1"}
    with monkeypatch.context() as patch:
        patch.setattr(collection, "update_one", interrupted)
        assert (
            client.post("/api/tasks/batch", json=body, headers=headers).status_code
            == 503
        )
    first = db.tasks.find_one()
    retried = client.post("/api/tasks/batch", json=body, headers=headers)
    assert retried.status_code == 200
    assert retried.json()["batch_id"] == first["batch_id"]
    assert retried.json()["tasks"][0]["task_id"] == first["task_id"]
    assert db.tasks.count_documents({"batch_id": first["batch_id"]}) == 2


def test_task_filters_pagination_and_history(api):
    client, db, _ = api
    batch = client.post("/api/tasks/batch", json={"tasks": [PRIME, FIBONACCI]}).json()
    prime_id = batch["tasks"][0]["task_id"]
    stamp = datetime(2026, 1, 2, tzinfo=UTC)
    db.tasks.update_one(
        {"task_id": prime_id},
        {
            "$set": {
                "status": "queued",
                "assigned_worker": "worker4",
                "created_at": stamp,
            }
        },
    )
    filters = {
        "status": "queued",
        "task_type": "prime_count",
        "priority": 5,
        "assigned_worker": "worker4",
        "batch_id": batch["batch_id"],
        "created_from": "2026-01-02T00:00:00Z",
        "created_to": "2026-01-03T00:00:00Z",
    }
    result = client.get("/api/tasks", params=filters).json()
    assert [row["task_id"] for row in result["items"]] == [prime_id]
    assert (
        client.get("/api/tasks", params={"created_from": "2026-01-02"}).status_code
        == 422
    )
    assert (
        client.get(
            "/api/tasks",
            params={
                "created_from": filters["created_to"],
                "created_to": filters["created_from"],
            },
        ).status_code
        == 422
    )
    page = client.get("/api/tasks", params={"limit": 1}).json()
    next_page = client.get(
        "/api/tasks", params={"limit": 1, "cursor": page["next_cursor"]}
    ).json()
    assert page["items"][0]["task_id"] != next_page["items"][0]["task_id"]
    assert next_page["next_cursor"] is None
    LogRepository(db).append(
        ExecutionLog(
            level="INFO",
            source="worker",
            message="attempt inspected",
            task_id=prime_id,
        )
    )
    history = client.get(f"/api/tasks/{prime_id}/logs").json()
    assert history["items"][0]["message"] == "attempt inspected"
    assert history["execution_events"] == []
    assert client.get(f"/api/tasks/{uuid4()}").status_code == 404


def test_cancel_invalidates_queued_attempt_and_preserves_running_task(api):
    client, db, _ = api
    task_id = client.post("/api/tasks", json=FIBONACCI).json()["task_id"]
    attempt_id = str(uuid4())
    db.tasks.update_one(
        {"task_id": task_id},
        {
            "$set": {
                "status": "queued",
                "attempt_id": attempt_id,
                "assigned_worker": "worker1",
                "lease_expires_at": utc_now() + timedelta(seconds=30),
                "dispatch": {
                    "state": "pending",
                    "instance_id": str(uuid4()),
                    "queue": "worker1",
                },
            }
        },
    )
    assert client.post(f"/api/tasks/{task_id}/cancel").json()["status"] == "cancelled"
    original = db.tasks.find_one({"task_id": task_id})
    assert original["attempt_id"] is None and original["lease_expires_at"] is None
    assert "dispatch" not in original
    running = client.post("/api/tasks", json=FIBONACCI).json()["task_id"]
    db.tasks.update_one({"task_id": running}, {"$set": {"status": "running"}})
    assert client.post(f"/api/tasks/{running}/cancel").status_code == 409
    assert client.get(f"/api/tasks/{running}").json()["status"] == "running"


def test_manual_retry_creates_one_new_task_for_a_transient_failure(api):
    client, db, _ = api
    source = client.post("/api/tasks", json=FIBONACCI).json()["task_id"]
    assert client.post(f"/api/tasks/{source}/retry").status_code == 409
    db.tasks.update_one(
        {"task_id": source},
        {
            "$set": {
                "status": "failed",
                "retry_count": 3,
                "failure_retryable": False,
            }
        },
    )
    assert client.post(f"/api/tasks/{source}/retry").status_code == 409
    db.tasks.update_one({"task_id": source}, {"$set": {"failure_retryable": True}})
    response = client.post(f"/api/tasks/{source}/retry")
    replay = client.post(f"/api/tasks/{source}/retry")
    assert response.status_code == 201 and replay.status_code == 200
    child = response.json()
    assert (
        child["retry_of"] == source
        and child["retry_count"] == 0
        and child["status"] == "pending"
    )
    assert replay.json()["task_id"] == child["task_id"]
    assert client.get(f"/api/tasks/{source}").json()["retry_count"] == 3
    assert db.tasks.count_documents({}) == 2


def test_worker_auth_stale_updates_pagination_and_drain(api):
    client, db, headers = api
    worker = {
        "worker_id": "worker4",
        "instance_id": str(uuid4()),
        "hostname": "host4",
        "queue_name": "worker4",
        "concurrency": 1,
        "supported_task_types": ["fibonacci"],
        "started_at": (utc_now() - timedelta(minutes=1)).isoformat(),
    }
    route = "/api/workers"
    assert client.post(f"{route}/register", json=worker).status_code == 401
    assert (
        client.post(f"{route}/register", json=worker, headers=headers).status_code
        == 204
    )
    next_worker = {
        **worker,
        "worker_id": "worker5",
        "queue_name": "worker5",
        "instance_id": str(uuid4()),
    }
    assert (
        client.post(f"{route}/register", json=next_worker, headers=headers).status_code
        == 204
    )
    first = client.get(route, params={"limit": 1}).json()
    second = client.get(route, params={"cursor": first["next_cursor"]}).json()
    assert (
        first["items"][0]["worker_id"] == "worker4"
        and second["items"][0]["worker_id"] == "worker5"
    )
    pulse = {
        "worker_id": "worker4",
        "instance_id": worker["instance_id"],
        "active_tasks": 0,
        "completed_tasks": 0,
        "failed_tasks": 0,
        "uptime_seconds": 1,
        "active_attempts": [],
    }
    assert client.post(f"{route}/heartbeat", json=pulse).status_code == 401
    assert (
        client.post(f"{route}/heartbeat", json=pulse, headers=headers).status_code
        == 204
    )
    assert (
        client.post(
            f"{route}/heartbeat",
            json={**pulse, "instance_id": str(uuid4())},
            headers=headers,
        ).status_code
        == 409
    )
    task_id = client.post("/api/tasks", json=FIBONACCI).json()["task_id"]
    db.tasks.update_one({"task_id": task_id}, {"$set": {"assigned_worker": "worker4"}})
    assert client.get(f"{route}/worker4/tasks").json()["items"][0]["task_id"] == task_id
    body = {"instance_id": worker["instance_id"]}
    assert client.post(f"{route}/worker4/drain", json=body).status_code == 401
    assert (
        client.post(
            f"{route}/worker4/drain",
            json={"instance_id": str(uuid4())},
            headers=headers,
        ).status_code
        == 409
    )
    assert (
        client.post(f"{route}/worker4/drain", json=body, headers=headers).json()[
            "status"
        ]
        == "draining"
    )
    assert client.get(f"{route}/missing").status_code == 404


def test_scheduler_settings_status_and_queue(api):
    client, db, headers = api
    base = "/api/scheduler"
    assert client.get(f"{base}/algorithm").json()["task_order"] == "fifo"
    assert client.get(f"{base}/status").json()["status"] == "unknown"
    body = {"worker_selection": "least_loaded", "task_order": "priority"}
    assert client.put(f"{base}/algorithm", json=body).status_code == 401
    assert (
        client.put(
            f"{base}/algorithm", json={**body, "task_order": "random"}, headers=headers
        ).status_code
        == 422
    )
    running = client.post("/api/tasks", json=FIBONACCI).json()["task_id"]
    pending = client.post("/api/tasks", json=FIBONACCI).json()["task_id"]
    db.tasks.update_one({"task_id": running}, {"$set": {"status": "running"}})
    assert (
        client.put(f"{base}/algorithm", json=body, headers=headers).json()["task_order"]
        == "priority"
    )
    assert client.get(f"/api/tasks/{running}").json()["status"] == "running"
    queue = client.get(f"{base}/queue").json()
    assert [row["task_id"] for row in queue["items"]] == [pending]
    assert (
        client.get(f"{base}/queue", params={"status": "running"}).json()["items"] == []
    )
    repo = SchedulerRepository(db)
    repo.report_process(SchedulerProcessState(status="running", last_tick_at=utc_now()))
    scheduler_status = client.get(f"{base}/status").json()
    assert scheduler_status["status"] == "running" and scheduler_status["running"] == 1
    assert scheduler_status["waiting"] == 1
    repo.report_process(
        SchedulerProcessState(
            status="running", last_tick_at=utc_now() - timedelta(minutes=1)
        )
    )
    assert client.get(f"{base}/status").json()["status"] == "stale"
