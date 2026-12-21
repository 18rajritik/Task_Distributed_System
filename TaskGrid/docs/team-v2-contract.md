# TaskGrid Team v2 API contract

This contract documents the team API implemented by `backend/api/team.py`. All team routes are prefixed with `/api/team` and require a valid bearer session unless explicitly marked public.

## Common rules

- JSON is used for requests and responses.
- A project member may read project resources.
- A project lead may manage project tasks, invitations and other members.
- A member may edit their own capacity and skills and update progress on tasks assigned to them.
- `404` hides resources the caller cannot access.
- `409` indicates a version conflict or an operation that is no longer valid.
- `422` indicates validation failure.

## Team task model

Board status values are `To Do`, `In Progress`, `In Review`, and `Done`.

Task fields include `id`, `project_id`, `title`, `description`, `assignee`, `due_at`, `priority`, `estimated_hours`, `status`, `blocker`, `dependencies`, `required_skill`, `blocked`, `task_kind`, `compute_task_id`, `compute_task_type`, `compute_payload`, `version`, `created_by`, and `execution_state`.

`task_kind` is `human`, `compute`, or `hybrid`. `execution_state` is `idle`, `queued`, `assigned`, `running`, `retrying`, `completed`, `failed`, or `cancelled`.

## Routes

| Method | Route | Permission | Purpose |
|---|---|---|---|
| POST | `/auth/otp` | public | Request email OTP |
| POST | `/auth/otp/verify` | public | Verify OTP and create session |
| GET | `/auth/me` | session | Return current user |
| GET | `/projects` | session | List visible projects |
| POST | `/projects` | session | Create project |
| GET | `/projects/{project_id}` | member | Read project |
| GET | `/projects/{project_id}/tasks` | member | List project tasks |
| POST | `/projects/{project_id}/tasks` | lead | Create task |
| PUT | `/projects/{project_id}/tasks/{task_id}` | lead | Replace task; body must include current `version` |
| PUT | `/projects/{project_id}/tasks/{task_id}/progress` | assignee | Update assigned-task progress |
| POST | `/projects/{project_id}/tasks/{task_id}/run` | member | Submit allowlisted compute workload |
| GET | `/projects/{project_id}/tasks/{task_id}/execution` | member | Read linked compute job |
| POST | `/projects/{project_id}/tasks/{task_id}/retry` | member | Retry failed compute job |
| POST | `/projects/{project_id}/tasks/{task_id}/cancel` | member | Cancel compute job |
| GET | `/projects/{project_id}/activity` | member | Read task activity |
| GET | `/projects/{project_id}/messages` | member | Read project chat |
| POST | `/projects/{project_id}/messages` | member | Send project chat message |
| POST | `/projects/{project_id}/invitations` | lead | Invite existing user |
| PUT | `/projects/{project_id}/members/{user_id}` | self or lead | Update capacity and skills |

## Conflict response

Task writes with a stale version return `409` with a message instructing the client to reload the latest task. The server never overwrites a newer task version.

## Compute run request

```json
{"task_type":"fibonacci","payload":{"n":20},"priority":3}
```

Only existing allowlisted workload types are accepted. The response contains the team task and linked compute job.

## Monitoring WebSocket

`/ws/monitor` accepts an optional authenticated token and an optional `since` ISO timestamp. Events have `event_id`, `event_type`, `timestamp`, and `data`. Existing event types include task, worker, scheduler, benchmark and metrics events. MongoDB is authoritative; Redis Pub/Sub is transport and replay uses persisted dashboard events.

## Not yet exposed

Leader election, system-health aggregation, project WebSockets, comments, notifications, historical replay, templates and failure simulation require additional routes and are recorded as partial in `PROGRESS_BACKEND.md` rather than invented here.
