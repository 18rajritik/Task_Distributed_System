# Real-time monitoring and WebSocket contract

The API exposes live REST snapshots and `WS /ws/monitor`. Workers and the scheduler publish dashboard envelopes to Redis Pub/Sub channel `taskgrid:dashboard:v1`; the API subscribes to that channel for every connected browser. Execution, recovery, registration and policy events are also stored in MongoDB collection `dashboard_events` before Redis publication. High-frequency heartbeat and metrics notifications stay transient, while metric snapshots are stored separately in `system_metrics`. Redis Pub/Sub is transient, so the API sends an authoritative metrics snapshot on every connection and supports replay using a timestamp cursor.

## REST endpoints

| Method and path | Response |
| --- | --- |
| GET `/api/metrics?window_seconds=60` | Current task and worker status counts, queue depth, total retries, retried task count, completion throughput and recent average wait and execution times. `window_seconds` is 1–86400. |
| GET `/api/metrics/workers` | Worker CPU and memory measurements, active/queued task counts, capacity, heartbeat time, and online/offline totals. CPU and memory are worker process/container metrics reported by the worker, never host-wide values. Stale heartbeats are displayed as offline. |
| GET `/api/metrics/tasks` | Task counts by state and retry totals. |
| GET `/api/metrics/throughput?window_seconds=60` | Completion count and rate for the requested interval with recent average wait and execution durations. |
| GET `/api/metrics/history?limit=100` | Recent persisted snapshots, newest first, with `limit` from 1 to 1000. |

The API sampler persists a snapshot every `MONITORING_INTERVAL_SECONDS` (default 5). It retains snapshots for 30 days. Dashboard event history is retained for 7 days. These TTL policies apply only to monitoring data, never to task records or leases.

## WebSocket connection

Connect to `ws://<api-host>:8000/ws/monitor` in development or `wss://<api-host>/ws/monitor` behind TLS. The server first sends a `metrics.updated` envelope with `data.resync: true`. It then forwards cross-process events from Redis. Browser clients should retain the latest event timestamp and reconnect with an ISO timestamp cursor:

```text
wss://<api-host>/ws/monitor?since=2026-12-05T10%3A15%3A00Z
```

If a cursor is supplied, up to 1000 persisted events at or after that timestamp are replayed before the current snapshot. The inclusive boundary handles multiple events written within one BSON millisecond. A reconnect can receive duplicate live/replayed event IDs because the Pub/Sub subscription is established before replay. Deduplicate by `event_id`. If a client was disconnected long enough to exceed the replay window, the initial snapshot still reflects current authoritative task and worker state.

Every message follows this JSON shape:

```json
{
  "event_id": "0dd0cbf8-3e89-4a2f-a37b-66bf9b33ff78",
  "event_type": "task.completed",
  "timestamp": "2026-12-05T10:15:00Z",
  "data": {"task_id": "...", "status": "completed"}
}
```

Supported `event_type` values are `task.created`, `task.queued`, `task.started`, `task.completed`, `task.failed`, `task.retrying`, `task.reassigned`, `task.cancelled`, `worker.registered`, `worker.heartbeat`, `worker.offline`, `worker.recovered`, `worker.draining`, `scheduler.updated`, `metrics.updated`, and `benchmark.completed`. `data` contains identifiers and summary metadata. It does not contain submitted task payloads or computation results.

Worker heartbeats are throttled to the configured monitoring interval. WebSocket client queues are bounded to 100 messages; a slow client drops its oldest queued updates. Clients should use periodic `metrics.updated` snapshots and call the REST endpoints after reconnect to reconcile any gaps. Server keepalives are `metrics.updated` envelopes with `data.keepalive: true`.

## Optional authentication

When `WEBSOCKET_AUTH_TOKEN` is empty, the endpoint is unauthenticated and should be reachable only on a trusted network or behind an authenticated gateway. When configured, supply the secret as a `taskgrid_ws_token` cookie or `token` query parameter. Use TLS outside local development. Cookies are preferred for production because query strings can appear in intermediary access logs. The token is independent from the internal worker service key.

## React example

```tsx
const url = new URL("/ws/monitor", window.location.origin);
url.protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
if (lastTimestamp) url.searchParams.set("since", lastTimestamp);
const socket = new WebSocket(url);

socket.onmessage = ({ data }) => {
  const event = JSON.parse(data);
  if (seenEventIds.current.has(event.event_id)) return;
  seenEventIds.current.add(event.event_id);
  lastTimestamp = event.timestamp;
  if (event.event_type === "metrics.updated") setMetrics(event.data.snapshot);
  else setDashboard((current) => applyTaskGridEvent(current, event));
};
```

Keep a bounded set of recently seen event IDs, close the socket during component cleanup, and reconnect with exponential backoff. A REST refresh on `onopen` or after a reconnect provides state repair if the event history was pruned.

## Running locally

Start the Compose stack, then check the REST snapshot at `http://localhost:8000/api/metrics` and open the WebSocket from the frontend. With an optional `wscat` client:

```powershell
npx wscat -c ws://localhost:8000/ws/monitor
Invoke-RestMethod http://localhost:8000/api/metrics
Invoke-RestMethod http://localhost:8000/api/metrics/workers
Invoke-RestMethod http://localhost:8000/api/metrics/history
```

`wscat` is a temporary developer client, not a runtime dependency.
