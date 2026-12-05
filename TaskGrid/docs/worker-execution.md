# Worker execution contract

Send a JSON Celery message named taskgrid.execute_attempt to the assigned worker's queue. The arguments are task_id, attempt_id, worker_id, task_type and payload. Both IDs are UUID strings. The queued MongoDB record must hold the same values and a live lease. A malformed delivery, mismatched payload, wrong worker or stale attempt leaves the record untouched.

All payloads reject unknown fields. Integer inputs reject booleans, strings and floats.

| Task type | Payload | Result |
| --- | --- | --- |
| prime_count | limit, integer 2–1,000,000 inclusive | Count of primes up to and including limit. |
| fibonacci | n, integer 0–78 | F(n), with F(0)=0 and F(1)=1, as a JSON integer. Values outside JavaScript's safe integer range are encoded as decimal strings. |
| factorial | n, integer 0–1000 | Decimal string containing n!. |
| array_sort | values, 0–4096 integers, each in −1,000,000 to 1,000,000 | Ascending array preserving duplicates. |
| matrix_multiply | left and right, rectangular integer matrices with 1–32 rows and columns each, entries in −1000 to 1000, and compatible inner dimensions | Integer matrix of the product, at most 32×32. |
| sha256 | text, a string of at most 65,536 UTF-8 bytes | Lowercase hexadecimal SHA-256 digest. |
| delay | milliseconds, integer 0–20,000 | Object with the requested milliseconds. |

The worker uses a conditional queued-to-running write, then a second conditional write matching the running task, worker, attempt and lease to persist the result and an execution event together. The task retains its latest 32 events, each with attempt ID, worker ID, outcome, UTC time, duration and optional sanitized error. The worker derives runtime duration from a monotonic clock. Failure moves the task to retrying, increments retry_count and clears ownership if retries remain. Once the budget is exhausted it sets failed. A hard kill or database outage can leave the attempt running until its lease expires. The scheduler remains responsible for recovering expired leases and assigning retries with fresh attempt IDs.

A Celery child returns its execution slot when the delivery ends. For scheduler capacity, count live queued and running attempts assigned to the worker from MongoDB. An attempt ceases to consume capacity at its terminal transition, retry transition or lease expiry. Worker heartbeat counters are telemetry and can lag. Use the same atomic guards when Member 2 moves these operations into the task repository. This worker uses the existing MongoDB connection helper and leaves the reserved repository and shared validators module untouched.

### Verify all three workers

Run from TaskGrid in PowerShell with Docker Desktop running Linux containers. Use the default worker IDs and queue names and the local Compose Redis URLs. Run the demo against a dedicated database.

~~~powershell
$env:MONGO_URI = 'mongodb://taskgrid-demo-mongo:27017'
$env:MONGO_DB_NAME = 'taskgrid_demo'
docker compose -p taskgrid up --build -d
docker run -d --rm --name taskgrid-demo-mongo --network taskgrid_taskgrid mongo:7
docker compose -p taskgrid ps
docker exec taskgrid-demo-mongo mongosh --quiet --eval 'db.adminCommand({ping: 1})'
Get-Content -Raw backend/tests/integration/verify_workers.py | docker compose -p taskgrid exec -T worker1 python -
docker stop taskgrid-demo-mongo
~~~

Wait for all workers to be healthy and for the MongoDB ping to return ok before running the verification script. It submits one execution to each worker and checks the stored result and worker ID in MongoDB. Expected output:

~~~text
worker1 completed prime_count: 4
worker2 completed factorial: 720
worker3 completed matrix_multiply: [[23]]
~~~

Result lines can appear in any order. The script removes only the records it created. For unit tests, run python -m pytest -q backend/tests from TaskGrid with the development dependencies installed.
