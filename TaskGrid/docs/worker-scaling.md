# Dynamic worker registration and scaling

TaskGrid discovers workers from MongoDB on each scheduler tick. The supported worker launcher acquires a registry identity before starting its Celery consumer. Workers declare their named queues, and the scheduler publishes to the queue in the registration record. Deploy this code to the central API and scheduler once. Adding workers afterward requires no central service restart.

## Add local workers

From TaskGrid on the central laptop, start or update the base stack:

~~~powershell
docker compose up -d --build
docker compose up -d --no-deps worker4
docker compose up -d --no-deps worker5
docker compose ps
docker compose logs -f worker4 worker5
~~~

The two optional services use the extra-workers profile. Explicitly naming either service starts it without enabling the entire profile. To set a different identity or capacity, use WORKER4_ID, WORKER4_QUEUE and WORKER4_CONCURRENCY in .env, or their WORKER5 equivalents. Every active worker needs a distinct ID and queue. [Docker Compose profiles](https://docs.docker.com/compose/how-tos/profiles/)

Use the central database to check registrations and pending assignments:

~~~powershell
docker compose exec mongo mongosh --quiet taskgrid --eval 'db.workers.find({}, {_id:0,worker_id:1,instance_id:1,queue_name:1,status:1,last_heartbeat:1}).toArray()'
docker compose logs -f scheduler
~~~

## Drain or replace a worker

The lifecycle is online when idle, busy when executing or holding locally reserved work, draining on operator request, and offline after graceful deregistration or heartbeat timeout.

On the central laptop, this command enters draining mode for the currently registered worker4. Run it from TaskGrid after worker4 registers. It uses the internal API key already configured inside the scheduler container.

~~~powershell
@'
import httpx

from backend.config import get_settings
from backend.database import create_client

settings = get_settings()
with create_client(settings) as mongo:
    worker = mongo[settings.mongo_db_name].workers.find_one({"worker_id": "worker4"})
    if worker is None:
        raise SystemExit("worker4 is not registered")
    response = httpx.post(
        settings.worker_registry_url.rstrip("/") + "/internal/v1/workers/drain",
        json={"worker_id": worker["worker_id"], "instance_id": worker["instance_id"]},
        headers={"Authorization": "Bearer " + settings.internal_api_key.get_secret_value()},
        timeout=5,
    )
    response.raise_for_status()
'@ | docker compose exec -T scheduler python -
~~~

Draining blocks new scheduling and returns queued work for reassignment without charging a retry. An already running attempt retains its authorization and lease renewal. Wait for active work to finish before running docker compose stop worker4. That starts Celery's warm shutdown, then attempts to deregister this instance. Restart with docker compose start worker4 to get a fresh instance ID.

A healthy instance retains its worker ID. A newer process waits before consuming if that ID is still held. After graceful shutdown or heartbeat expiry, a newer registration can take ownership. Older startup registrations are rejected. Queue and instance IDs have MongoDB uniqueness constraints. The same ID and queue can be reused for a replacement worker, while a different worker ID requires its own queue. Keep worker clocks synchronized.

## Use a second Windows laptop

1. Put both laptops on a private network or VPN. On laptop 1, provide private DNS names and trusted TLS certificates for the TaskGrid FastAPI gateway, Redis, and MongoDB. Restrict firewall or VPN ACL access to the worker hosts. Allow the API on TCP 443, Redis TLS on its configured port, and MongoDB TLS on its configured port. Keep public forwarding disabled. On Windows Firewall, create inbound TCP rules on the Private profile and restrict each rule’s remote address to laptop 2’s VPN IP. Bind the TLS listeners to laptop 1’s private address and use the ports configured for those listeners.
2. Route the private HTTPS gateway to the central FastAPI service. Use authenticated, TLS-enabled Redis and MongoDB endpoints reachable on the private network. The bundled database and broker are unpublished development services. Configure the central scheduler and API to use the same secured Redis and MongoDB endpoints and database as the remote worker. Use a MongoDB account scoped to the TaskGrid database and a Redis ACL user scoped to the TaskGrid broker and result backend. The remote worker needs MongoDB access to claim and commit computations. The scheduler and API can use separate credentials.
On laptop 1, place the CA certificate at certs/ca.pem and use the same TLS URI shapes as the remote example for REDIS_URL, CELERY_RESULT_BACKEND and MONGO_URI. Add this override when starting the central stack so the containers can read the CA and a host gateway can reach FastAPI:

~~~powershell
docker compose -f docker-compose.yml -f compose.gateway.yml up -d --build
~~~

Configure the HTTPS gateway on laptop 1 to listen on its private-network address and forward to http://127.0.0.1:8000. The override binds only the API loopback endpoint. Redis and MongoDB still require separate private TLS endpoints.

3. Set a unique INTERNAL_API_KEY on laptop 1 and use the same key on laptop 2. Copy only the issuing CA's public certificate to certs/ca.pem on laptop 2. Place the TaskGrid source on both machines. From TaskGrid on laptop 2, prepare and fill the worker settings file:

~~~powershell
Copy-Item .env.worker.example .env.worker
notepad .env.worker
docker compose -f compose.worker.yml -p taskgrid-worker5 config --quiet
docker compose -f compose.worker.yml -p taskgrid-worker5 up -d --build
docker compose -f compose.worker.yml -p taskgrid-worker5 logs -f worker
~~~

Replace the example DNS names and credentials. Use a distinct WORKER_ID and WORKER_QUEUE, such as laptop2-worker1, if a local worker5 is already running. URL-encode credentials as required. Use a separate Compose project and environment file for each additional worker. Set TASKGRID_WORKER_ENV_FILE and TASKGRID_CA_DIR before running Compose to override the file or certificate directory. Remote mode requires verified HTTPS, authenticated Redis TLS, and authenticated MongoDB TLS. [Celery Redis TLS configuration](https://docs.celeryq.dev/en/stable/userguide/configuration.html#broker-use-ssl)

This is dynamic discovery and registration. Operators still provision and stop worker processes. Replicating a Compose service copies its application identity and queue, so it is unsuitable for adding distinct workers.

## Verify

~~~powershell
python -m pytest -q backend/tests/integration/test_worker_scaling.py
~~~

For a live check, leave tasks pending with the local workers drained or unavailable, then start worker4 or the second laptop. Watch the scheduler logs for the new ID and verify that the same scheduler process assigns work to its queue.
