# API contract

The application exposes health, internal worker, management, monitoring, benchmark, and log query APIs.

See the [management API guide](management-api.md) for implemented task, worker, and scheduler paths.

| Method and path | Request and result |
| --- | --- |
| GET /api/metrics and /api/metrics/* | Live task and worker counters, throughput, worker resource usage and persisted metric history. See the [monitoring guide](monitoring.md). |
| POST /api/benchmarks/run | Experiment, workload configurations and optional policies → 202 background job identifier |
| GET /api/benchmarks/{benchmark_id} | UUID → 200 persisted job or run, or 404 |
| GET /api/logs | Optional level and task_id filters → 200 paginated logs |
| GET /health/live | → 200 status ok |
| GET /health/ready or /health | → 200 healthy or 503 with dependency statuses |
| WS /ws/monitor | Redis-backed dashboard event envelopes with initial snapshot, bounded event replay, optional authentication and reconnect cursor. See the [React contract](monitoring.md#websocket-connection). |

Lists use limit (1–100, default 50) and opaque cursor. Responses contain items and next_cursor, which is null at the end. Invalid requests return 422. JSON IDs are UUID strings where specified and timestamps are ISO 8601 UTC. Empty timing aggregates are null.

See the [worker execution contract](worker-execution.md) for supported task types, input bounds and JSON results. Priority defaults to 3 and ranges from 1–5. Scheduler writes require the internal key as a Bearer token. In production, task creation, batch submission, retry, cancellation, and benchmark launch also require that credential. Missing or invalid credentials produce 401. Keep the key on a trusted server or gateway.

Batch acceptance can be partial if storage fails mid-request. Submit an `Idempotency-Key` and reuse it with the same body to resume an interrupted batch. Workers may begin tasks that were already persisted.

WebSocket reconnect responses signal `replay_truncated: true` when the replay exceeds the connection buffer. Refresh task and worker views from the API after that signal. Deduplicate replayed events by event ID.
