# TaskGrid backend v2 progress

## Complete or substantially implemented

- Existing FastAPI, MongoDB, Redis, Celery and scheduler stack reviewed.
- Existing worker heartbeats, leases, retries, stale-result rejection and Redis dashboard events retained.
- Team task-to-compute linkage and execution routes present.
- Team task version field and stale-update conflict response present.
- Team chat and project membership authorization present.
- API contract written to `docs/team-v2-contract.md` before backend changes.

## Partial or blocked

- Three API replicas and Nginx need Docker runtime validation; Docker is not installed in the current environment.
- Scheduler process state exists, but renewable leader election and fencing are not integrated into scheduler writes.
- Existing `/ws/monitor` is authenticated and Redis-backed for compute monitoring; project collaboration WebSockets and presence are not implemented.
- Comments, notifications, historical event replay, templates, system health aggregation and demo fault hooks require new backend routes.
- Backend tests currently fail during collection with `SyntaxError: source code string cannot contain null bytes` in the local Python dependency environment.

## Safety decisions

- No hosted migrations were run.
- No data was deleted.
- No frontend files were changed by the backend work.
- Only allowlisted compute workloads remain accepted.

## Backend prompt reconciliation

- The existing branch includes member identity, capacity, dashboard, comments, notifications, compute linking, collaboration, replay, dependency graph, templates, system health and demo-flag slices.
- Added indexes for replay baselines, idempotent template requests and protected system audit records.
- Remaining partial work includes renewable scheduler leader election/fencing, three API replicas behind Nginx, complete Pub/Sub fanout, durable notification retry/DLQ processing, uniform event wrapping for every project/member mutation, and worker consumption of every demo fault flag.
- `python -m pytest -q backend/tests` was run but blocked during collection by the installed Python 3.14 dependency environment raising `SyntaxError: source code string cannot contain null bytes` in third-party imports.
