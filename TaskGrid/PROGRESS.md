# TaskGrid implementation progress

## Current run

This file tracks the implementation of the full distributed-systems roadmap. Existing changes are preserved and new work is kept buildable.

### Complete or substantially implemented

- Team chat with project membership authorization
- Duplicate membership protection and member-capacity editing
- Human, compute, and hybrid team task types
- Team-task to worker-job linking
- Compute run, execution, retry, and cancel endpoints
- Task version fields and stale-update rejection
- Board search, priority filters, drag-and-drop movement, and progress bar
- Existing worker heartbeats, task leases, retries, stale-result rejection, Redis dashboard events, and monitoring WebSocket

### Partial

- Execution state is linked to compute jobs but team-task status synchronization and a full execution timeline still need completion.
- Docker currently has one API service; replica/load-balancer deployment needs a dedicated Compose profile and Nginx configuration.
- Scheduler status is persisted, but leader election and fencing are not yet integrated into the scheduler loop.
- Team screens still use polling; authenticated project collaboration WebSockets and presence are not yet wired.

### Not yet implemented

- Durable notification queue and dead-letter processing
- Task comments and mentions
- Historical board replay
- Dependency graph and critical-path UI
- Project templates
- Full System Health page and demo fault controls
- Complete distributed failure test suite
- Final architecture/demo documentation

## Decisions

- Existing team tasks remain human tasks by default.
- MongoDB remains the source of truth; Redis Pub/Sub is transient transport.
- Compute workloads remain allowlisted and are never arbitrary user code.
- Existing project data is not deleted or rewritten destructively.

## Step 1: member identity and account merge

### Complete

- Added additive, repeat-safe `backend/migrations/team_member_ids.py`.
- New users receive a stable internal `member_id` while legacy email `user_id` remains compatible.
- Member responses include email and stable member ID where available.
- Added server-side merge preview and confirm routes.
- Both primary and secondary accounts require fresh email-code verification.
- Merge rejects self-merges and unknown secondary accounts.
- Merge preserves lead role when either account is a lead.
- Tasks, memberships, chat messages and activity actor ownership are rewritten to the primary account.
- Merge retries are safe through a stable resulting identity and an audit record in `team_merge_audit`.
- Frontend workload cards show member name and email and include the real merge preview/confirm flow.

### Validation

- Backend compilation: passed.
- Ruff: passed.
- Frontend production build: passed.
- Full backend pytest could not be run in the local Python environment because of the existing `source code string cannot contain null bytes` dependency error.

## Step 2: event log and task comments

### Complete

- Added `team_events` as an append-only collection with event ID, schema version, project/entity IDs, actor, type, timestamp and payload.
- Added indexes for project event history and unique event IDs.
- Added `team_comments` as a separate collection with task/project ownership, author, mentions, timestamps and soft deletion.
- Added comment list/create/edit/delete routes with project membership checks.
- Only comment authors or project leads can edit/delete comments.
- Server-side mention parsing resolves only members of the project to stable member IDs.
- Mention events are emitted only for newly added mentions during an edit.
- Added a safe plain-text comment renderer; user HTML is never injected into the DOM.
- Added task-detail comments with loading, empty and error states.

### Partial

- Event writes are performed before the associated comment mutation. MongoDB transaction wiring is not enabled in the current standalone/mongomock-compatible setup, so production replica-set transaction support remains a manual follow-up.
- @mention autocomplete is not yet implemented; the UI provides a server-validated `@name` input hint.

## Step 3: notifications

### Complete

- Added `team_notifications` with a unique `(recipient, event_id)` index for idempotent delivery.
- Added mention-event consumption that creates one notification per recipient/event pair.
- Added notification list pagination, unread count, mark-read, mark-unread and mark-all-read routes.
- Server routes only return or mutate notifications owned by the authenticated user.
- Added notification bell and unread count to the team header.
- Added notification center with read/unread actions and loading through real backend routes.

### Partial

- Mention delivery is synchronous from the event writer in this step. Retry/backoff and dead-letter worker processing are not yet implemented; the unique index prevents duplicates.
- Assignment, reassignment, deadline and compute-result notification producers are not yet wired because those team-domain events are not yet exposed consistently.
## Step 4 — Project WebSocket presence

- Added an authenticated `/ws/team/{project_id}` endpoint. It validates the existing team session and project membership, closes unauthorized or expired sessions, and does not log session tokens.
- Added Redis-backed presence keys with a short TTL, snapshots, and presence publish events so presence survives across backend replicas. MongoDB remains the membership source of truth.
- Added frontend chat presence with online/last-seen labels, automatic reconnect with exponential backoff, and snapshot replacement to avoid duplicate state.
- Validation: backend lint/compile and frontend build are being run for this step. The browser UI currently consumes presence snapshots; richer viewing/editing/typing events are planned for the collaboration phase.

## Step 5 — Viewing, editing and typing indicators

- Added Redis TTL collaboration hints for `viewing`, `editing`, and `typing`, with a one-second per-member/project rate limit. Hints are advisory only and do not affect task saves or version conflict checks.
- The project socket now sends collaboration snapshots and clears state naturally after the eight-second TTL or disconnect cleanup.
- Chat sends typing hints and displays an active typing message. Reconnect replaces the snapshot so stale indicators are not retained.
- Task-specific viewing/editing indicators remain partial: the shared socket protocol is ready, but the task detail editor still needs its focus/close lifecycle wired to emit task-targeted hints.

## Step 6 — System Health

- Added an admin-only `/api/team/system-health` route using the existing team session and a configured `HEALTH_ADMIN_EMAILS` allowlist.
- Added Redis-backed backend instance heartbeats with expiry and a frontend System Health page that refreshes every five seconds.
- Healthy, unhealthy, and unknown states are rendered explicitly; unavailable metrics are not invented.
- Scheduler leader election, fencing, queue metrics, and three-replica Nginx deployment remain incomplete because the current scheduler does not yet expose a lease/leader state and the compose file still defines one backend service.

## Step 7 — Demo-only failure simulation

- Added admin-only simulation controls backed by short-lived Redis fault flags and an audited `team_system_audit` record.
- Simulation is refused unless `TASKGRID_DEMO_MODE=true` and the environment is not production. No Docker socket or process-kill mechanism is used.
- The System Health page discovers demo mode from the API and shows labelled, confirmation-gated controls.
- Worker/scheduler processes do not yet consume every fault flag, so automatic reassignment and stale-result rejection require the scheduler/worker fault-consumer phase.

## Step 8 — Historical board replay

- Task writes now append task events with the complete task payload and change set.
- Added a per-project replay baseline and `GET /api/team/projects/{project_id}/replay?at=...`. Requests before the baseline are rejected with `416`; no pre-baseline history is fabricated.
- Added a read-only frontend replay control with date/time selection and baseline completeness messaging.
- Project/member changes are not yet uniformly event-wrapped, so replay is complete for task changes after the baseline but member/project historical reconstruction remains partial.

## Step 9 — Dependency graph and critical path

- Added `GET /api/team/projects/{project_id}/dependency-graph` with permission checks, nodes, edges, blocked/missing-estimate flags, bottlenecks, and a longest path weighted by estimated hours.
- Existing cycle rejection remains active; the analysis also rejects a cycle if corrupted data bypasses normal task validation.
- Finished tasks contribute zero remaining duration and missing estimates are reported rather than guessed.
- Added a keyboard-readable list view with critical-path and blocked highlights. A visual node canvas is not yet included; the list is the mobile/accessibility fallback and current primary view.

## Step 10 — Project templates

- Added six server-owned templates: software sprint, distributed data processing, research, ML pipeline, incident response, and course project.
- Added idempotent `POST /api/team/projects/from-template` requiring `Idempotency-Key`; retries return the existing project.
- Templates create dependencies, required skills, review steps, and due dates from the selected start date in one project insert. Compute work is not auto-run.
- Added template picker and start-date controls to New project.

## Step 11 — Scheduler leadership and fencing

- Added MongoDB `scheduler_leader` CAS lease storage using MongoDB `$$NOW`, configurable instance ID, lease duration, renewal interval and election key.
- Leadership tokens increase on takeover and remain unchanged during renewal. Scheduler status and System Health expose leader ID, fencing token and lease expiry.
- The repository exposes a fencing predicate for scheduler-owned task updates.
- Remaining partial work: the existing scheduler engine is not yet wired to call `acquire_or_renew` on every loop, and all assignment/retry/recovery/publish writes still need the fencing predicate applied at their MongoDB update boundary. These are required before claiming the two-scheduler and stale-writer guarantees.

## Step 12 — Three backend replicas behind Nginx

- Compose now defines `backend-1`, `backend-2`, and `backend-3` from the same image with unique `INSTANCE_ID` values and no backend host ports.
- The frontend Nginx gateway load-balances `/api`, `/health`, and `/ws` across all replicas, forwards client headers and WebSocket upgrades, and uses passive upstream failure detection.
- Backend responses include `X-Served-By`; instance heartbeats are already visible in System Health. The frontend remains configured with relative URLs so the gateway is the single public address.
- Docker validation is blocked because Docker is not installed in this environment. Active Nginx health checks and startup/migration locking still require runtime validation and implementation respectively.

## Step 12 completion pass

- Added a Redis startup lock around MongoDB readiness/index initialization so replicas do not run startup work concurrently.
- Exposed `X-Served-By` through CORS and added the serving instance to the System Health response contract.
- Frontend display of the serving-instance field is pending a small UI follow-up; the API value is available to the existing health page.

## Step 13 — Redis Pub/Sub event fanout

- Added a Mongo-backed event outbox. Every `append_event` write creates an unpublished outbox record in the same database operation sequence.
- Added a background relay that assigns a per-project Mongo sequence and publishes durable event envelopes to `taskgrid:project:{project_id}` Redis channels. Relay retries after Redis loss without dropping unpublished records.
- Added the permission-checked project catch-up route `/projects/{project_id}/events?after=`.
- Full project-WebSocket subscription/fanout and frontend sequence-gap/catch-up handling remain incomplete; the current project socket still handles presence/collaboration but does not yet subscribe to the durable event channel.

## Step 14 — Durable notification processing

- Added notification lifecycle fields, a processing lease, atomic claims, attempt counting and a background worker loop. A crashed processing claim becomes reclaimable after the lease expires.
- Added configured notification attempt and lease settings, plus admin-only audited dead-notification list, retry and discard routes.
- The existing unique `(recipient, event_id)` index remains the idempotency boundary.
- Partial: the current worker delivery adapter marks claimed in-app notifications delivered; provider failure injection, exponential backoff/dead transition, System Health counts and the frontend dead-letter panel still need completion. No fake external delivery provider was added.

## Step 15 — Uniform event wrapping audit

- Audited project/member/invite/task/comment/chat mutation routes. Task and comment mutations already use the shared append-event/outbox path in most cases; project creation, member profile changes, invitations, joins and chat still need to be converted consistently.
- The current codebase does not yet satisfy the strict exactly-one-event invariant for every mutation. This remains partial because the existing embedded-project compare-and-set writes are not wrapped in a Mongo transaction/outbox transaction.

## Step 16 — Demo fault consumption

- Replaced Redis-only demo flags with MongoDB TTL fault records containing type, target, expiry, creator and audit information.
- Added automatic expiry and recovery deletion. Worker execution now checks kill, pause and force-timeout flags before starting an attempt, and ignores all flags unless demo mode is enabled outside production.
- Scheduler heartbeat, Redis-disconnect, duplicate-message and before-commit/before-publish hooks remain incomplete; these require explicit integration points in the scheduler and worker transport loops.
