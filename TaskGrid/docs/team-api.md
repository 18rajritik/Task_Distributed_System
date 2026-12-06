# Team collaboration API

Run from the TaskGrid directory with Python 3.12 and a reachable MongoDB instance.

```powershell
py -3.12 -m pip install -r backend/requirements-dev.txt
$env:MONGO_URI = 'mongodb://127.0.0.1:27017'
$env:MONGO_DB_NAME = 'taskgrid'
py -3.12 -m uvicorn backend.main:create_app --factory --port 8000
```

Set MONGO_URI and MONGO_DB_NAME for your deployment. Set CORS_ORIGINS to the comma-separated browser origins if using a separate frontend. Existing production settings such as INTERNAL_API_KEY still apply to the shared app. Team requests only use MongoDB. The existing compute readiness endpoint checks Redis as well.

OpenAPI is served at /openapi.json and Swagger UI at /docs. Look for the team tag. Paths below are relative to /api/team.

| Method and path | Access and behavior |
| --- | --- |
| POST /auth/signup | Public. Send name, email, and a password of at least 12 characters. |
| POST /auth/signin | Public. Send email and password. Returns token and expires_at. |
| GET /auth/me | Authenticated. Returns id and name. |
| GET, POST /projects | List my projects or create one with name and optional timezone. Creator becomes lead. |
| GET /projects/{project_id} | Project members. Lists members and their roles, skills, and capacity. |
| PUT /projects/{project_id}/members/{user_id} | Lead. Set capacity in hours per week and skills. |
| POST /projects/{project_id}/invitations | Lead. Invite an existing account by email. |
| GET /invitations | List invitations addressed to the signed-in account. |
| POST /invitations/{invite_id}/accept | Invitee. Adds membership and consumes the invitation. |
| GET /projects/{project_id}/tasks | Project members. Board or deadline view. Filter by status, assignee, due_after inclusive, and due_before exclusive. |
| POST /projects/{project_id}/tasks | Lead. Create a work item. |
| PUT /projects/{project_id}/tasks/{task_id} | Lead. Replace editable task fields, including assignment. |
| PUT /projects/{project_id}/tasks/{task_id}/progress | Assignee. Send status and/or blocker. |
| GET /projects/{project_id}/tasks/{task_id}/suggestion | Lead. Rank candidates for an unassigned task. |
| GET /projects/{project_id}/activity | Project members. Newest activity first. |
| GET /my-work | Signed-in account. Assigned work sorted by deadline. |

Send Authorization: Bearer <token> on authenticated requests. Sessions expire after 12 hours. User IDs are normalized emails in this MVP and visible to fellow project members. Nonmembers receive 404 for project reads. Role violations receive 403. Concurrent project writes may receive 409, in which case reload and retry. Errors use the shared API error handler.

Example task body:

```json
{"title":"Review presentation","due_at":"2030-01-07T12:00:00Z","priority":3,"estimated_hours":2,"status":"To Do"}
```

A task response also includes id, project_id, and blocked. Assign by sending assignee with the member's user_id in the lead's task update. An assignment suggestion can return:

```json
{"candidates":[{"user_id":"maya@example.com","name":"Maya","remaining_hours":6,"reason":"6 hours remain in the deadline week"}],"recommended":{"user_id":"maya@example.com","name":"Maya","remaining_hours":6,"reason":"6 hours remain in the deadline week"},"message":"Confirm or override the suggestion. Workload is a deadline-week estimate."}
```

A project week starts Monday at midnight in its IANA timezone (UTC by default). Suggestions count unfinished assignments due in the same project week. Unknown capacity or missing estimates produce unknown remaining hours. Suggestions require a separate lead update to change ownership.

The MVP uses three MongoDB collections: team_users, team_sessions, and team_projects. Project documents contain members, invitations, tasks, and activity. Each project is limited to 500 tasks, 100 total members and pending invitations, and the newest 1,000 activity entries. Project writes use a revision check. The backend does not send invitation email.

## Run the focused tests

From TaskGrid:

```powershell
$env:TASKGRID_TEST_MONGO_URI = 'mongodb://127.0.0.1:27017'
py -3.12 -m pytest -q -rs backend/tests/unit/test_team.py
```

The live test creates and drops a randomly named test database. It starts the real FastAPI lifespan with Redis pointed at a closed port. Without TASKGRID_TEST_MONGO_URI, only the MongoDB double and ranking cases run.
