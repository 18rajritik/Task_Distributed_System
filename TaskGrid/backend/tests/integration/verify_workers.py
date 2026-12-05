"""Seed and verify one real MongoDB-backed attempt on each default worker."""

from time import monotonic, sleep
from uuid import uuid4

from pymongo import timeout

from backend.config import get_settings
from backend.database import create_client
from backend.models.task import TaskSubmission
from backend.workers.celery_app import app

settings = get_settings()
workloads = (
    ("worker1", "prime_count", {"limit": 10}, 4),
    ("worker2", "factorial", {"n": 6}, "720"),
    ("worker3", "matrix_multiply", {"left": [[2, 3]], "right": [[4], [5]]}, [[23]]),
)


def verify() -> None:
    with create_client(settings) as client:
        tasks = client[settings.mongo_db_name].tasks
        expected = {}
        try:
            for worker, kind, payload, result in workloads:
                submitted = TaskSubmission(task_type=kind, payload=payload)
                task_id, attempt_id = str(uuid4()), str(uuid4())
                with timeout(5):
                    registered = client[settings.mongo_db_name].workers.find_one(
                        {"worker_id": worker, "status": "online"}
                    )
                    if registered is None:
                        raise RuntimeError(
                            f"{worker} has not registered with the internal API"
                        )
                    tasks.update_one(
                        {"task_id": task_id},
                        [
                            {
                                "$set": {
                                    **submitted.model_dump(mode="json"),
                                    "task_id": task_id,
                                    "attempt_id": attempt_id,
                                    "assigned_worker": worker,
                                    "status": "queued",
                                    "dispatch": {
                                        "state": "published",
                                        "queue": worker,
                                        "instance_id": registered["instance_id"],
                                    },
                                    "created_at": "$$NOW",
                                    "queued_at": "$$NOW",
                                    "updated_at": "$$NOW",
                                    "lease_expires_at": {"$add": ["$$NOW", 120_000]},
                                    "retry_count": 0,
                                    "max_retries": 0,
                                }
                            },
                        ],
                        upsert=True,
                    )
                expected[task_id] = (worker, result)
                app.send_task(
                    "taskgrid.execute_attempt",
                    args=[task_id, attempt_id, worker, kind, payload],
                    queue=worker,
                )

            waiting = set(expected)
            deadline = monotonic() + 45
            while waiting and monotonic() < deadline:
                with timeout(5):
                    records = list(tasks.find({"task_id": {"$in": list(waiting)}}))
                for record in records:
                    task_id = record["task_id"]
                    if record["status"] == "failed":
                        raise RuntimeError(record["error_message"])
                    if record["status"] == "completed":
                        worker, result = expected[task_id]
                        event = record["execution_events"][-1]
                        if event["worker_id"] != worker or record["result"] != result:
                            raise RuntimeError(
                                f"Unexpected persisted result for {worker}"
                            )
                        print(
                            f"{worker} completed {record['task_type']}: {record['result']}"
                        )
                        waiting.remove(task_id)
                if waiting:
                    sleep(0.25)
            if waiting:
                raise TimeoutError(f"Tasks still waiting: {sorted(waiting)}")
        finally:
            if expected:
                with timeout(5):
                    tasks.delete_many({"task_id": {"$in": list(expected)}})


if __name__ == "__main__":
    verify()
