# Management REST APIs

The FastAPI OpenAPI schema at /openapi.json and interactive docs at /docs describe the request and response shapes. The [Postman collection](TaskGrid.postman_collection.json) includes examples for each management route. Import it, set baseUrl, and set internalApiKey locally for authenticated requests. The template ships with an empty key. The task and batch examples reuse their generated idempotency keys on repeat sends. Clear a key variable before sending a new request with different content.

| Method and path | Request and result |
| --- | --- |
| POST /api/tasks | TaskSubmission → 201 pending TaskRecord. The prime_calculation alias becomes prime_count in stored records and responses. |
| POST /api/tasks/batch | Object with tasks, an array of TaskSubmission → 201 with batch_id and tasks. MAX_BATCH_SIZE defaults to 100, has a configuration ceiling of 500, and the encoded task data is capped at 4 MiB. |
| GET /api/tasks | Page of TaskRecord items. Filter by status, canonical task_type, priority, assigned_worker, batch_id, created_from (inclusive) and created_to (exclusive). Supply timezone-aware ISO timestamps. Results are newest first. |
| GET /api/tasks/{task_id} | TaskRecord with state, result, retry info and timing, or 404. Internal outbox metadata is excluded. |
| POST /api/tasks/{task_id}/retry | 201 with a new pending TaskRecord linked by retry_of. Eligible transient or exhausted automatic-retry failures start a fresh attempt budget. A permanent or unclassified failure and any other task state return 409. Repeating the operation returns the same replacement with 200. |
| POST /api/tasks/{task_id}/cancel | 200 cancelled TaskRecord. Pending, retrying and queued tasks can be cancelled. Queued attempts lose their assignment and lease. Running, failed and completed tasks return 409. Repeating a cancellation returns the cancelled task. |
| GET /api/tasks/{task_id}/logs | Paginated execution log items, plus the task's bounded execution_events and scheduling_events histories. Optional level filters the paginated items. |
| POST /api/workers/register | WorkerRegistration → 204. Requires internal Bearer authentication. |
| POST /api/workers/heartbeat | Heartbeat → 204. Requires internal Bearer authentication. Stale instances return 409. |
| GET /api/workers | Paginated WorkerRecord items in stable worker ID order. Optional status filter. |
| GET /api/workers/{worker_id} | WorkerRecord or 404. |
| GET /api/workers/{worker_id}/tasks | A paginated task view scoped to the worker's current assignments. |
| POST /api/workers/{worker_id}/drain | Body with instance_id → 200 WorkerRecord in draining state. Requires internal Bearer authentication. A stale instance returns 409. Running work can finish. |
| GET /api/scheduler/algorithm | Persisted SchedulerConfig. |
| PUT /api/scheduler/algorithm | SchedulerPolicy with worker_selection and task_order → 200 SchedulerConfig. Requires internal Bearer authentication. The new policy applies to future scheduling decisions. |
| GET /api/scheduler/status | Process status and last tick, waiting, queued and running task counts, and the healthy worker count. Status is unknown before the scheduler reports it. An old heartbeat is reported as stale. |
| GET /api/scheduler/queue | Read-only page of pending and retrying tasks, including retries still waiting for backoff. It uses task-list filters and lists newest first. Actual dispatch order is determined by the current policy and worker eligibility. |

Set Idempotency-Key on task or batch submission to make retries safe. A replay with the same normalized input returns 200 and an Idempotency-Replayed header. A different payload under the same key and endpoint returns 409. MongoDB stores a request manifest before the per-task upserts, so replay repairs a partial batch without creating duplicate tasks. The batch write is not a multi-document transaction. Use a high-entropy key for each new request. [MongoDB insert-only upsert fields](https://www.mongodb.com/docs/manual/reference/operator/update/setoninsert/)

Lists accept limit (1–100, default 50) and an opaque cursor. Follow next_cursor until null, using the same filters. Errors have the shared error object with code, message and issues. An invalid input returns 422 and missing resources return 404. Task submission persists records only. The separate scheduler dispatches them through Celery.

When trying registration in Postman, use a development stack or dedicate a test queue. A worker registered by Postman can appear healthy until its heartbeat expires even if no Celery process consumes its queue.
