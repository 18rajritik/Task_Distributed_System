# FastAPI and MongoDB foundation

The application opens one PyMongo client and one Redis client per API process, shares them with synchronous request handlers, and closes both on shutdown. Index bootstrap runs off the event loop. If MongoDB is temporarily unreachable at startup, the process serves liveness and retries bootstrap on readiness or database access. The scheduler remains a separate process and continues to own dispatch. [PyMongo client pooling](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/connect/mongoclient/)

## Start locally

From TaskGrid in PowerShell, with Python 3.12 and reachable MongoDB and Redis instances:

~~~powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r backend/requirements-dev.txt
if (!(Test-Path .env)) { Copy-Item .env.example .env }
$env:MONGO_URI = 'mongodb://127.0.0.1:27017'
$env:REDIS_URL = 'redis://127.0.0.1:6379/0'
.\.venv\Scripts\python.exe -m uvicorn backend.main:create_app --factory --host 127.0.0.1 --port 8000
~~~

Set the URLs to the actual endpoints when the services are on different addresses or require credentials. The default .env uses internal Docker service names. CORS accepts a comma-separated CORS_ORIGINS value. Use INTERNAL_API_KEY for authenticated worker registration, heartbeat, drain and offline requests.

In another PowerShell terminal:

~~~powershell
Invoke-RestMethod http://127.0.0.1:8000/health/live
Invoke-RestMethod http://127.0.0.1:8000/health/ready
Invoke-RestMethod http://127.0.0.1:8000/health
Start-Process http://127.0.0.1:8000/docs
~~~

Liveness reports process availability without contacting MongoDB or Redis. Readiness and its /health alias report both dependencies and return HTTP 503 if either is unavailable. Readiness checks MongoDB ping and index bootstrap and Redis broker ping. /openapi.json serves the machine-readable API schema. The API logs request ID, method, route template, status and elapsed milliseconds as JSON. Error responses use an error object with code, message and issues.

## Start with Docker Compose

~~~powershell
docker compose up -d --build --wait api
docker compose ps
docker compose logs api
docker compose exec api python -c 'from urllib.request import urlopen; print(urlopen("http://127.0.0.1:8000/health/ready").read().decode())'
docker compose exec mongo mongosh --quiet taskgrid --eval 'printjson(db.getCollectionNames()); printjson(db.tasks.getIndexes()); printjson(db.workers.getIndexes()); printjson(db.benchmarks.getIndexes()); printjson(db.execution_logs.getIndexes())'
~~~

The base stack keeps the API, MongoDB and Redis on the internal Docker network. The API service starts MongoDB and Redis through Compose dependencies. Use docker compose up -d --build for the full stack with the scheduler and workers. For a host-side OpenAPI browser, use the documented loopback gateway override in the [worker scaling guide](worker-scaling.md).

## Persistence and verification

- TaskRepository creates and fetches validated tasks, pages results, cancels eligible states, and provides the shared reservation, start and result-commit writes used by the scheduler and Celery workers. Recovery delegates to the existing lease reconciler. Capacity selection and Redis publication stay in the scheduler. Computation stays in the worker.
- WorkerRepository owns registration, heartbeat, lease renewal, drain and deregistration persistence and supplies healthy worker records to the scheduler. SchedulerRepository seeds defaults on first use and supports validated policy updates. BenchmarkRepository preserves the runner's interface and adds typed results for future API routes.
- LogRepository writes execution_logs and reads previous entries from the legacy logs collection as part of the same paginated stream. ObjectId values become strings at the response boundary. MetricsRepository stores and retrieves validated system_metrics snapshots.
- The database contracts in [database-schema.md](database-schema.md) describe the BSON representation, indexes and legal transitions. The running API exposes health and internal-worker routes. The public task, worker and scheduler routes are in the [management API guide](management-api.md). Public metrics and benchmark routes are planned.
- Unit and repository tests use a MongoDB test double and injected Redis failures. To exercise real connection pools and index initialization, set TASKGRID_TEST_MONGO_URI and TASKGRID_TEST_REDIS_URL to dedicated test services. The live test creates and removes a uniquely named test database.

~~~powershell
.\.venv\Scripts\python.exe -m pytest -q backend/tests
.\.venv\Scripts\python.exe -m pytest -q backend/tests/unit/test_api_foundation.py -k live_lifespan
.\.venv\Scripts\python.exe -m ruff check --target-version py312 backend
~~~
