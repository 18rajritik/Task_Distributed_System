# TaskGrid

FastAPI accepts tasks and stores them in MongoDB. A separate scheduler reserves attempts and publishes them to named Celery queues through Redis. Workers register with FastAPI and commit authorized results to MongoDB. The monitoring API and WebSocket expose task and worker updates.

## Complete backend on Windows

Use Windows with hardware virtualization enabled. In an elevated PowerShell, run `wsl --install` and restart Windows if prompted. Run `wsl --update`, then install and start Docker Desktop with its WSL 2 engine and Linux containers. See the [WSL installation guide](https://learn.microsoft.com/windows/wsl/install) and [Docker Desktop Windows guide](https://docs.docker.com/desktop/setup/install/windows-install/).

From the TaskGrid directory:

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose logs -f backend
docker compose logs -f scheduler
docker compose logs -f worker1
docker stats
docker compose down
```

Run the log and stats commands in separate terminals. FastAPI is published at [loopback port 8000](http://127.0.0.1:8000/docs) by default. MongoDB and Redis stay on the Compose network and their named volumes survive `docker compose down`. Change `BACKEND_HOST_PORT` if the port is already in use. Set application CPU and memory limits in `.env`. Keep worker IDs and queue names distinct. The React scaffold has an empty package manifest and Dockerfile, so the backend stack does not start a frontend service.

Use [Swagger UI](http://127.0.0.1:8000/docs) to inspect schemas. For verification, call `GET /health/ready` and confirm that MongoDB and Redis are both up. Confirm three fresh worker registrations via `GET /api/workers`. Connect to `ws://127.0.0.1:8000/ws/monitor` before submitting a `prime_calculation` task with payload `{"limit":100000}` through `POST /api/tasks`. Check the scheduler and assigned worker logs, poll `GET /api/tasks/{task_id}` until it shows a completed result, then inspect `GET /api/metrics` and the matching `task.completed` WebSocket event.

If the stack fails to start, check `docker compose ps -a` and `docker compose logs --tail 100 backend scheduler redis mongo`. Check that Redis credentials match both Redis URLs and that MongoDB and Redis URLs use service hostnames from inside containers. For optional workers, draining, and authenticated cross-laptop deployment see [worker scaling](docs/worker-scaling.md).

## Setup on Windows

Run from this directory with Python 3.12:

~~~powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r backend/requirements-dev.txt
Copy-Item .env.example .env
.\.venv\Scripts\python.exe -m uvicorn backend.main:create_app --factory --reload
~~~

Open http://127.0.0.1:8000/docs. The sample Redis endpoint uses the Compose hostname. The execution task also needs a reachable MongoDB endpoint. The API lifespan manages the MongoDB and Redis connection pools. Set reachable URLs before running future integration tests. CORS origins are comma-separated. In production inject a unique key generated with Python's secrets.token_urlsafe(32).

### Render deployment

Configure the service to deploy the branch that contains the intended release (currently `taskgrid-v2`). Set `APP_ENV=production`, `MONGO_URI` to the private MongoDB connection string, and both `REDIS_URL` and `CELERY_RESULT_BACKEND` to the real private Redis URLs supplied by the Render Key Value/Redis service. Do not paste the placeholder `<render_key_value_internal_host>` into an environment variable. The API exposes `GET /health/live` for liveness and `GET /health/ready` for readiness; the latter reports Redis as unavailable until the Redis URL is reachable. Keep the backend's public port behind the platform proxy and use `/health/live` as the platform health-check path.

~~~powershell
.\.venv\Scripts\python.exe -m pytest backend/tests
.\.venv\Scripts\python.exe -m ruff check --target-version py312 backend
~~~

## Files and ownership

- Shared through coordinated pull requests. .env.example supplies local defaults, .gitignore excludes secrets and generated files, backend/config.py validates settings, backend/constants.py defines enums and legal transitions, and the requirements files define runtime and development dependencies. backend/utils/datetime_utils.py supplies UTC handling, validators.py validates CORS origins, and logger.py reserves logging configuration. Package initializers establish Python packages. The test directories hold contract checks and reserve integration coverage. The three docs cover process topology, API interfaces and MongoDB persistence.
- Member 2 owns backend/main.py (app factory), database.py (client and index setup), dependencies.py (future API dependencies), exceptions.py (future domain errors), and the models for tasks, workers, scheduler policy, benchmarks, metrics and events. The API modules reserve task, worker, scheduler, metrics, benchmark, log, health and WebSocket routes. The repositories reserve task, worker, benchmark and log persistence. task_service.py, worker_service.py, metrics_service.py and event_service.py reserve application logic for those domains.
- Member 1 owns backend/scheduler/ (policy interface, loop, round robin, least loaded, priority order and dispatch), backend/workers/ (Celery setup, execution entry point, registration, heartbeat, resource sampling and allowlisted execution), and services/fault_tolerance.py and benchmark.py (recovery and batch execution). Member 1 owns Docker and Redis integration. backend/.dockerignore specifies build exclusions.
- The React scaffold and frontend Dockerfile are placeholders. Monitoring REST endpoints and the cross-process WebSocket backend are implemented; frontend integration uses the contract in [docs/monitoring.md](docs/monitoring.md).

## Next development steps

1. Member 2 implements conditional repository writes, index bootstrap and core API routes, with MongoDB integration tests.
2. Member 1 extends worker telemetry and benchmarks the scheduler under Redis and worker failures.
3. Both members verify concurrency, duplicate delivery, scheduler crashes before publication, worker loss and stale attempts.
4. Connect the React dashboard to the live metrics and WebSocket contract. Compare scheduling policies across worker counts and workloads.

## Docker worker demo

From this directory, use Docker Desktop with Linux containers and the WSL 2 engine. Run these commands in PowerShell:

~~~powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose logs -f worker1
docker compose logs -f worker2
docker compose logs -f worker3
docker stats
~~~

Follow logs in separate terminals or press Ctrl+C before the next command. Redis and the three workers should report healthy. Each worker runs a separate Linux prefork pool with one child by default.

~~~powershell
docker compose exec redis sh -c 'if [ -n "$REDIS_PASSWORD" ]; then export REDISCLI_AUTH="$REDIS_PASSWORD"; fi; redis-cli ping'
docker compose exec worker1 python -m celery -A backend.workers.celery_app:app inspect registered
docker compose exec worker1 python -m celery -A backend.workers.celery_app:app inspect active_queues
docker compose exec worker1 python -c 'from backend.workers.celery_app import DEMO_TASK, app, get_worker_settings; jobs = [(q, app.send_task(DEMO_TASK, queue=q)) for q in get_worker_settings().queues]; print([(q, job.get(timeout=20)) for q, job in jobs])'
~~~

Expect PONG, three worker replies listing taskgrid.worker_probe and taskgrid.execute_attempt, and one distinct queue per worker. The final command sends a probe to each queue. Compare each result's worker ID and queue, and confirm distinct container hostnames. Each worker also logs its probe. Worker IDs and queue names must be unique. Override WORKER1_ID, WORKER1_QUEUE and WORKER1_CONCURRENCY in .env, or their equivalents for workers 2 and 3.

~~~powershell
docker compose up --build -d --no-deps worker2
docker compose restart worker2
~~~

### Redis authentication

The bundled Redis stores append-only data on a named volume and has no published host port. To enable authentication, set REDIS_PASSWORD and set REDIS_URL and CELERY_RESULT_BACKEND with matching credentials, using percent encoding for any reserved URL characters. Example URL shapes are redis://:PASSWORD@redis:6379/0 and redis://:PASSWORD@redis:6379/1. For multiple machines, use a private, authenticated Redis endpoint with rediss:// URLs and certificate verification. Configure both URLs consistently on workers and producers. The Compose bridge spans a single host.

### Scheduler handoff

The probe needs only Redis. To run taskgrid.execute_attempt, set MONGO_URI to a MongoDB server reachable by the worker containers. The scheduler publishes task_id, attempt_id, worker_id, task_type and payload to the assigned worker's queue after persisting the queued attempt. The worker claims it with a conditional MongoDB update and saves its result only if that same worker and attempt still own a running task with an unexpired lease. The seven bounded workloads share payload validation. See the [worker execution contract](docs/worker-execution.md) for schemas and a MongoDB-backed test across all three workers.

Late acknowledgement keeps a message outstanding while it executes. The worker records caught execution errors and applies the retry budget atomically. The scheduler assigns retrying tasks and handles lease expiry after hard timeouts or worker loss. Avoid Celery autoretry for scheduler-owned work. Broker redelivery can occur after connection loss, and MongoDB's status, attempt and lease checks fence duplicate commits. Redis expires diagnostic results after one hour by default. Set the visibility timeout and worker shutdown grace period above the hard time limit. [Celery Redis transport](https://docs.celeryq.dev/en/latest/getting-started/backends-and-brokers/redis.html)

## Start the central scheduler

From TaskGrid on Docker Desktop with Linux containers:

~~~powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose logs -f scheduler
~~~

Compose starts MongoDB, Redis, the internal API, three Celery workers, and one scheduler. MongoDB and Redis are accessible on the internal network. Run only one scheduler per database. There is no leader election. Workers register and refresh their presence in MongoDB. SIGTERM asks the scheduler to stop between operations, and any saved reservation that was interrupted remains in MongoDB.

The scheduler reads its MongoDB policy each tick. DEFAULT_TASK_ORDER and DEFAULT_WORKER_SELECTION seed a new database. To switch the running stack to priority ordering and least-loaded selection:

~~~powershell
docker compose exec mongo mongosh --quiet taskgrid --eval 'db.scheduler_config.updateOne({config_id:"default"},{$set:{task_order:"priority",worker_selection:"least_loaded",updated_at:new Date()}})'
~~~

Use your configured database name in place of taskgrid if it differs. SCHEDULER_INTERVAL_SECONDS controls polling, WORKER_TIMEOUT_SECONDS controls heartbeat freshness, and TASK_LEASE_SECONDS must exceed CELERY_TIME_LIMIT. Configure workers and scheduler with the same MongoDB and Redis endpoints.

### Submit and verify a batch without the API

This smoke test inserts three independently schedulable records linked by batch_id, waits for results and prints each assignment. It uses the default Compose configuration and leaves records available for inspection.

~~~powershell
@'
from time import monotonic, sleep
from uuid import uuid4
from backend.config import get_settings
from backend.database import create_client
from backend.models.task import TaskRecord

settings = get_settings()
batch = uuid4()
with create_client(settings) as client:
    tasks = client[settings.mongo_db_name].tasks
    for n in (8, 9, 10):
        task = TaskRecord(task_id=uuid4(), task_type="fibonacci", payload={"n": n}, batch_id=batch)
        document = task.model_dump(mode="json")
        document.update(created_at=task.created_at, updated_at=task.updated_at)
        tasks.insert_one(document)
    deadline = monotonic() + 30
    while monotonic() < deadline:
        records = list(tasks.find({"batch_id": str(batch)}).sort("payload.n", 1))
        if all(record["status"] == "completed" for record in records):
            results = [record["result"] for record in records]
            if results != [21, 34, 55]:
                raise RuntimeError(results)
            print([(record["assigned_worker"], record["result"]) for record in records])
            break
        sleep(0.5)
    else:
        raise SystemExit("Batch did not complete. Check scheduler and worker logs.")
'@ | docker compose exec -T scheduler python -
~~~

The API can submit the same document shape by persisting pending tasks. The scheduler handles batch members as ordinary tasks and preserves batch_id for progress queries.

### Test recovery

~~~powershell
python -m pytest -q backend/tests/integration/test_dispatcher.py
~~~

The suite defaults to mongomock with injected broker failures. To exercise MongoDB's real atomic writes and invoke the worker twice on duplicate messages, set TASKGRID_TEST_MONGO_URI to a reachable test MongoDB instance before running the same command. The suite creates and drops its own isolated test databases.

## Worker heartbeat lifecycle

The Celery parent creates a new instance ID before starting the prefork pool. When the worker becomes ready, a background thread registers with the internal FastAPI service and reports activity independently of computational tasks. The backend timestamps receipt in UTC. It rejects an older startup or any heartbeat from a superseded instance. Startup ordering compares worker startup timestamps, so keep worker clocks synchronized. A graceful shutdown attempts to mark only its own instance offline.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| HEARTBEAT_INTERVAL_SECONDS | 5 | Interval between successful heartbeat sends. |
| WORKER_TIMEOUT_SECONDS | 15 | Scheduler freshness limit for the last server receipt. |
| MONITORING_INTERVAL_SECONDS | 5 | Process-tree resource sampling interval. |
| WORKER_REGISTRY_URL | http://api:8000 | Internal API base URL. Use HTTPS across hosts. |
| INTERNAL_API_KEY | Local development placeholder | Shared bearer credential. Use a unique secret for production. |

The private API exposes POST /internal/v1/workers/register, /heartbeat and /offline. No host port is published for the Compose API. The client uses bounded HTTP timeouts and exponential backoff for temporary requests. A worker with an expired heartbeat is unavailable to the scheduler. A late heartbeat from the current instance can restore eligibility. The timeout indicates suspected failure. Active attempts renew only while their MongoDB task is running, its lease is live, and the worker and instance own the matching attempt. An expired lease remains subject to scheduler reconciliation.

The heartbeat reports Celery's active executions and locally reserved work. Local reservations exclude messages still in Redis, so the scheduler also counts MongoDB leases. Completed and failed counts are per-instance attempt outcomes recorded after a successful MongoDB commit. An attempt that fails and is retried counts as a failed attempt on that instance.

Resource metrics describe the Celery parent and its child processes. CPU percentage is normalized by the effective CPU count from affinity and a finite cgroup quota when available. Memory reports summed process RSS, which can count shared pages more than once. Memory percentage is relative to a finite cgroup memory limit when discoverable, and is null otherwise. The initial CPU sample is also null until an interval has been measured. Host-wide memory usage is excluded. [psutil process metrics](https://psutil.readthedocs.io/en/latest/), [Linux cgroup v2 limits](https://docs.kernel.org/admin-guide/cgroup-v2.html)

Inspect registrations and receipt times from the default Compose database:

~~~powershell
docker compose up --build -d
docker compose logs -f backend
docker compose exec mongo mongosh --quiet taskgrid --eval 'db.workers.find({}, {_id:0,worker_id:1,instance_id:1,last_heartbeat:1,status:1,cpu_usage:1,memory_rss_bytes:1,active_attempts:1}).toArray()'
python -m pytest -q backend/tests/unit/test_heartbeat.py
~~~

## Fault tolerance and recovery

A missed heartbeat makes the scheduler mark the worker suspected offline and stop assigning it new work. The same registered instance can reconnect with a fresh heartbeat. Queued or running attempts keep their leases until expiration. Only an authenticated heartbeat for a matching running task, worker, instance and attempt can renew a live lease. TaskGrid uses backend UTC clocks for timestamps and MongoDB's clock to check execution ownership. Keep infrastructure clocks synchronized.

The scheduler checks expired attempts on each tick. A conditional MongoDB write matches the task, attempt, worker, status and observed lease before releasing ownership. Recoverable tasks enter retrying and return to the runnable queue after a delay of 2, 4 or 8 seconds. A new assignment always receives a fresh attempt ID. Task settings can use a smaller retry budget, with a maximum of three automatic retries. Timeouts and transient connection failures can be retried. A persisted payload validation failure is terminal. A manual retry is a fresh task submission with a new task ID and does not reset the failed record or share its automatic retry counter.

Worker health history contains suspected-offline and reconnected events. Task scheduling history contains lease expiry, recovery, reassignment and retry exhaustion events. Rejected stale result writes are audited in MongoDB logs and worker logs. Redis publication uses the existing MongoDB outbox, so an unconfirmed publish can resend the same attempt. Computation can run more than once after a failure. Only the currently authorized attempt can commit its result.

### Crash demonstration

Run from TaskGrid. This starts an isolated Compose project, sends a 20-second calculation to worker2, kills worker2 after it starts, waits for a successful result on another worker, restarts worker2 and sends duplicate deliveries. The test removes its own stack and volumes afterward.

~~~powershell
$env:TASKGRID_LIVE_TEST = '1'
python -m pytest -q -s backend/tests/integration/test_fault_tolerance.py -k compose
Remove-Item Env:TASKGRID_LIVE_TEST
~~~

On an existing development stack, wait for a queued or running task assigned to worker2, then run:

~~~powershell
docker compose kill worker2
docker compose logs -f scheduler
# After lease expiry and reassignment are logged, press Ctrl+C.
docker compose start worker2
~~~

Delayed or missed heartbeats trigger suspicion before recovery. Wait for the task's lease to expire plus the retry delay and one scheduling interval. The task and worker histories show the original attempt, replacement and reconnection.

## Add and drain workers

See the [worker scaling guide](docs/worker-scaling.md) for optional worker4 and worker5 services, graceful drain commands, and a TLS-authenticated second-laptop setup.

## Benchmark scheduling performance

The [benchmarking guide](docs/benchmarking.md) covers isolated one-, two- and three-worker experiments, stored metrics and JSON/CSV export.

## Verify the API foundation

The [API foundation guide](docs/api-foundation.md) covers local and Docker startup, probes, index inspection, repositories and live connectivity tests.

## Management REST APIs

See the [management API guide](docs/management-api.md) and [importable Postman collection](docs/TaskGrid.postman_collection.json) for task, worker and scheduler requests.
