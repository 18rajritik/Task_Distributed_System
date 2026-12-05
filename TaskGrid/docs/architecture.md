# Architecture

React submits tasks to FastAPI, which stores them in MongoDB. A separate scheduler process reads pending work and the persisted policy, selects workers, claims tasks and publishes attempt messages through Redis. Linux Celery worker containers execute allowlisted workloads concurrently and save results in MongoDB. The dashboard reads a REST snapshot and receives WebSocket updates. On reconnect it fetches a fresh snapshot.

MongoDB owns task and worker states, execution results and scheduler settings. Redis is the broker and may also transport transient events. The scheduler is independent of API replicas. FIFO sorts by creation time and task ID. Priority uses descending effective priority after aging, then creation time and task ID. Round robin rotates across eligible workers. Least loaded minimizes (active + queued) / concurrency, breaking ties by worker ID. Eligibility requires a fresh heartbeat, compatible task type, available capacity and a state that accepts assignments.

Workers report queue depth, active tasks, CPU and memory. Expired heartbeats remove workers from selection. Expired task leases allow recovery after worker failure or a scheduler crash between MongoDB claim and Redis publication. Each execution message carries task_id, attempt_id, worker_id, task_type and payload. Conditional MongoDB updates fence stale or duplicate deliveries.

## Scheduling policies

Choose a task independently of selecting its worker. FIFO picks the oldest pending or retrying task. Priority ordering adds one effective priority level per 60 seconds of age by default, up to 5. Both use creation time and then task ID for ties. A priority-1 task reaches priority 5 after four intervals and then precedes newer tasks at priority 5. The ordering policies exclude running tasks. Aging is computed from the persisted creation time, so it survives a scheduler restart.

Round robin keeps the last selected worker ID in memory. It picks the next eligible ID in lexical order and wraps when needed. A lock serializes cursor updates within the scheduler process. Least loaded minimizes occupied slots divided by concurrency, with worker ID as the stable tie-breaker. Both exclude stale, offline, draining, incompatible and saturated workers. Effective occupancy is the greater of the heartbeat total and MongoDB's count of unexpired queued or running reservations. Taking the greater value prevents double-counting attempts already visible to both sources.

A dispatch loop should read pending candidates with runnable_tasks and live reservations with leased_occupancy, then choose a task and worker. The MongoDB snapshot is a read. Within the single scheduler process, serialize occupancy reads, worker selection and task claims, or update the current tick's occupancy after every successful claim. Persist the conditional queued claim before publishing through Redis. Failed claims require a fresh selection or a later scheduling tick. The round-robin cursor lock covers selection order. An active-active scheduler deployment would need shared reservation coordination. The scheduler loop uses these policies and serializes claims within the single active process.

| Policy | Time per selection | Policy working memory |
| --- | --- | --- |
| FIFO | O(T) candidates | O(1) |
| Priority with aging | O(T) candidates | O(1) |
| Round robin | O(W) workers | O(1), including cursor state |
| Least loaded | O(W) workers | O(1) |

T is the number of runnable task candidates and W is the number of worker records. The MongoDB cursor streams projected records in batches. The database occupancy aggregation groups live assignments by worker. Snapshot I/O and the resulting per-worker occupancy map are separate from policy working memory.

### Reservation and publication

The central scheduler reserves capacity by persisting the queued task, worker ID, attempt ID, lease expiry, and pending dispatch metadata in one atomic MongoDB update. The queued and running leases are the capacity reservations. A successful Redis publish marks the embedded outbox published, guarded by the same attempt ID. If publication fails or confirmation is lost, the next tick republishes the same attempt while its lease is live. Celery publication retries are disabled for this path so the persistent outbox drives retries. [Celery publication retry options](https://docs.celeryq.dev/en/main/userguide/calling.html)

The scheduler resumes pending outbox records after restart. Expired queued or running attempts are reconciled under the shared retry budget. Reassignment creates a fresh attempt ID, so a late message or result from the prior attempt cannot commit. Recent reservation, publication and lease-expiry events are embedded in each task document. The worker independently commits execution events with its result. The protocol uses single-document atomic writes and works with standalone MongoDB.
