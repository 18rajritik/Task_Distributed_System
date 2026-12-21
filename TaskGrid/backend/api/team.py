"""Collaboration API backed by MongoDB."""

from datetime import datetime, timedelta
from hashlib import sha256
from secrets import token_urlsafe
from typing import Annotated, Literal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
from fastapi import APIRouter, Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import AwareDatetime, BaseModel, EmailStr, Field

from ..constants import TaskType
from ..dependencies import DatabaseDependency, SettingsDependency
from ..models.task import TaskSubmission
from ..services.task_service import TaskServiceDependency
from ..utils.datetime_utils import utc_now

router = APIRouter(prefix="/api/team", tags=["team"])
bearer = HTTPBearer(auto_error=False)
Name = Annotated[str, Field(min_length=1, max_length=140)]
Hours = Annotated[float, Field(ge=0, le=168)]
Status = Literal["To Do", "In Progress", "In Review", "Done"]
PROJECT = "/projects/{project_id}"


class EmailRequest(BaseModel):
    email: EmailStr


class VerifyCode(EmailRequest):
    code: str = Field(pattern=r"^[0-9]{6,10}$")


class User(BaseModel):
    id: str
    name: str


class Session(BaseModel):
    token: str
    expires_at: datetime


def digest(token):
    return sha256(token.encode()).hexdigest()


def auth_request(settings, endpoint, payload):
    if not settings.supabase_url or not settings.supabase_anon_key:
        raise HTTPException(503, "Email sign-in is not configured")
    try:
        response = httpx.post(
            f"{settings.supabase_url.rstrip('/')}/auth/v1/{endpoint}",
            headers={"apikey": settings.supabase_anon_key.get_secret_value()},
            json=payload, timeout=12,
        )
    except httpx.RequestError:
        raise HTTPException(503, "Email sign-in is temporarily unavailable") from None
    if response.status_code == 429:
        raise HTTPException(429, "Please wait before trying again")
    if response.is_error:
        if endpoint == "verify" and response.status_code in (400, 403, 422):
            raise HTTPException(401, "The code is invalid or has expired")
        raise HTTPException(503, "Email sign-in is temporarily unavailable")
    return response


@router.post("/auth/otp")
def send_code(body: EmailRequest, settings: SettingsDependency) -> dict[str, bool]:
    auth_request(settings, "otp", {"email": body.email, "create_user": True})
    return {"sent": True}


@router.post("/auth/otp/verify")
def verify_code(body: VerifyCode, settings: SettingsDependency, db: DatabaseDependency) -> Session:
    response = auth_request(settings, "verify", {"email": body.email, "token": body.code, "type": "email"})
    user = response.json().get("user") or {}
    email = body.email.casefold()
    if not user.get("email_confirmed_at") or (user.get("email") or "").casefold() != email:
        raise HTTPException(401, "Email verification failed")
    db.team_users.update_one({"_id": email}, {"$setOnInsert": {"name": email.split("@")[0]}}, upsert=True)
    token = token_urlsafe(32)
    expires = utc_now() + timedelta(hours=12)
    db.team_sessions.insert_one(
        {"_id": digest(token), "user_id": email, "expires_at": expires}
    )
    return Session(token=token, expires_at=expires)


@router.get("/auth/me")
def me(
    db: DatabaseDependency,
    auth: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> User:
    if auth:
        session = db.team_sessions.find_one(
            {"_id": digest(auth.credentials), "expires_at": {"$gt": utc_now()}}
        )
        if session:
            row = db.team_users.find_one({"_id": session["user_id"]})
            if row:
                return User(id=row["_id"], name=row["name"])
    raise HTTPException(401, "Sign in required", headers={"WWW-Authenticate": "Bearer"})


Actor = Annotated[User, Depends(me)]


class ProjectInput(BaseModel):
    name: Name
    timezone: str = Field(default="UTC", max_length=100)


class Profile(BaseModel):
    capacity: Hours | None = None
    skills: list[Name] = Field(default_factory=list, max_length=30)


class Member(Profile):
    user_id: str
    name: str
    role: Literal["lead", "member"]


class Project(ProjectInput):
    id: str
    members: list[Member]


class ChatMessage(BaseModel):
    id: str
    author_id: str
    author_name: str
    body: str
    created_at: datetime


class ChatMessageInput(BaseModel):
    body: str = Field(min_length=1, max_length=4000)


class InviteInput(BaseModel):
    email: EmailStr


class Invite(BaseModel):
    id: str
    project_id: str
    project_name: str


def project_view(row):
    # Legacy documents may contain duplicate embedded memberships. Treat user_id
    # as the stable identity and keep the first record so the UI never renders a
    # person twice. The migration endpoint/startup repair can persist this too.
    unique = {}
    for member in row.get("members", []):
        unique.setdefault(member["user_id"], member)
    return Project(
        id=row["_id"],
        name=row["name"],
        timezone=row["timezone"],
        members=list(unique.values()),
    )


def membership(actor, role):
    return Member(user_id=actor.id, name=actor.name, role=role).model_dump()


def project(db, project_id, actor, lead=False):
    row = db.team_projects.find_one({"_id": project_id, "members.user_id": actor.id})
    if row is None:
        raise HTTPException(404, "Project not found")
    if lead and not any(
        m["user_id"] == actor.id and m["role"] == "lead" for m in row["members"]
    ):
        raise HTTPException(403, "Project lead required")
    return row


def save(db, row, **changes):
    """Commit each project's changes as one compare-and-set operation."""
    result = db.team_projects.update_one(
        {"_id": row["_id"], "revision": row["revision"]},
        {"$set": changes, "$inc": {"revision": 1}},
    )
    if not result.matched_count:
        raise HTTPException(409, "Project changed. Reload and retry.")


@router.post("/projects", status_code=201)
def create_project(body: ProjectInput, actor: Actor, db: DatabaseDependency) -> Project:
    try:
        ZoneInfo(body.timezone)
    except (ValueError, ZoneInfoNotFoundError):
        raise HTTPException(422, "Invalid IANA time zone") from None
    row = {
        "_id": uuid4().hex,
        **body.model_dump(),
        "revision": 0,
        "members": [membership(actor, "lead")],
        "invites": [],
        "tasks": [],
        "activity": [],
        "messages": [],
    }
    db.team_projects.insert_one(row)
    return project_view(row)


@router.get("/projects")
def projects(actor: Actor, db: DatabaseDependency) -> list[Project]:
    return [
        project_view(row)
        for row in db.team_projects.find({"members.user_id": actor.id})
    ]


@router.get(PROJECT)
def get_project(project_id: str, actor: Actor, db: DatabaseDependency) -> Project:
    return project_view(project(db, project_id, actor))


@router.put(PROJECT + "/members/{user_id}")
def profile(
    project_id: str, user_id: str, body: Profile, actor: Actor, db: DatabaseDependency
) -> Member:
    row = project(db, project_id, actor)
    if actor.id != user_id and not any(
        m["user_id"] == actor.id and m["role"] == "lead" for m in row["members"]
    ):
        raise HTTPException(403, "Project lead required to edit another member")
    for item in row["members"]:
        if item["user_id"] == user_id:
            item.update(body.model_dump())
            save(db, row, members=row["members"])
            return Member.model_validate(item)
    raise HTTPException(404, "Member not found")


def invite_view(row, item):
    return Invite(id=item["id"], project_id=row["_id"], project_name=row["name"])


@router.post(PROJECT + "/invitations", status_code=201)
def invite(
    project_id: str, body: InviteInput, actor: Actor, db: DatabaseDependency
) -> Invite:
    row = project(db, project_id, actor, lead=True)
    target = body.email.casefold()
    if not db.team_users.find_one({"_id": target}):
        raise HTTPException(404, "Invitee must have an account")
    if any(m["user_id"] == target for m in row["members"]):
        raise HTTPException(409, "Already a member")
    for item in row["invites"]:
        if item["user_id"] == target:
            return invite_view(row, item)
    if len(row["members"]) + len(row["invites"]) >= 100:
        raise HTTPException(409, "Project membership limit reached")
    item = {"id": uuid4().hex, "user_id": target}
    save(db, row, invites=[*row["invites"], item])
    return invite_view(row, item)


@router.get("/invitations")
def invitations(actor: Actor, db: DatabaseDependency) -> list[Invite]:
    return [
        invite_view(row, item)
        for row in db.team_projects.find({"invites.user_id": actor.id})
        for item in row["invites"]
        if item["user_id"] == actor.id
    ]


@router.post("/invitations/{invite_id}/accept")
def accept(invite_id: str, actor: Actor, db: DatabaseDependency) -> Project:
    row = db.team_projects.find_one(
        {"invites": {"$elemMatch": {"id": invite_id, "user_id": actor.id}}}
    )
    if not row:
        raise HTTPException(404, "Invitation not found")
    if not any(member["user_id"] == actor.id for member in row.get("members", [])):
        row["members"].append(membership(actor, "member"))
    save(
        db,
        row,
        members=row["members"],
        invites=[item for item in row["invites"] if item["id"] != invite_id],
    )
    return project_view(row)


class Progress(BaseModel):
    status: Status = "To Do"
    blocker: str = Field(default="", max_length=1000)


class TaskInput(Progress):
    title: Name
    description: str = Field(default="", max_length=4000)
    assignee: str | None = None
    due_at: AwareDatetime
    priority: int = Field(default=3, ge=1, le=5)
    estimated_hours: Hours | None = None
    dependencies: list[str] = Field(default_factory=list, max_length=30)
    required_skill: Name | None = None
    task_kind: Literal["human", "compute", "hybrid"] = "human"
    compute_task_id: str | None = None
    compute_task_type: str | None = None
    compute_payload: dict = Field(default_factory=dict)
    # Optional for legacy clients; new clients send the last-read version.
    version: int | None = Field(default=None, ge=1)


class Task(TaskInput):
    id: str
    project_id: str
    blocked: bool
    created_by: str = ""
    execution_state: Literal["idle", "queued", "assigned", "running", "retrying", "completed", "failed", "cancelled"] = "idle"
    last_recovery_reason: str | None = None


class Activity(BaseModel):
    actor_id: str
    task_id: str
    at: datetime
    changes: dict


def task_view(row, item):
    done = {t["id"] for t in row["tasks"] if t["status"] == "Done"}
    return Task(
        **item,
        project_id=row["_id"],
        blocked=bool(item["blocker"] or set(item["dependencies"]) - done),
    )


def find_task(row, task_id):
    for task in row["tasks"]:
        if task["id"] == task_id:
            return task
    raise HTTPException(404, "Task not found")


def validate_task(row, task):
    if task["assignee"] is not None and not any(
        m["user_id"] == task["assignee"] for m in row["members"]
    ):
        raise HTTPException(422, "Assignee must belong to the project")
    graph = {t["id"]: t["dependencies"] for t in row["tasks"]}
    pending = list(task["dependencies"])
    visited = set()
    while pending:
        node = pending.pop()
        if node == task["id"]:
            raise HTTPException(422, "Circular task dependency")
        if node not in graph:
            raise HTTPException(422, "Dependency must belong to the project")
        if node not in visited:
            visited.add(node)
            pending.extend(graph[node])


def write_task(db, row, task, previous, actor):
    expected = task.get("version")
    current = int(previous.get("version", 1)) if previous else 1
    if previous and expected is not None and int(expected) != current:
        raise HTTPException(409, "Task changed since you opened it. Reload the latest version before saving.")
    task["version"] = current + 1 if previous else 1
    task.setdefault("created_by", actor.id)
    task.setdefault("execution_state", "idle")
    validate_task(row, task)
    changes = {
        key: {"from": previous.get(key), "to": task[key]}
        for key in ("assignee", "due_at", "status", "blocker")
        if previous.get(key) != task[key]
    }
    if changes:
        row["activity"].append(
            {
                "actor_id": actor.id,
                "task_id": task["id"],
                "at": utc_now(),
                "changes": changes,
            }
        )
    row["tasks"] = [item for item in row["tasks"] if item["id"] != task["id"]] + [task]
    save(db, row, tasks=row["tasks"], activity=row["activity"][-1000:])
    return task_view(row, task)


@router.post(PROJECT + "/tasks", status_code=201)
def create_task(
    project_id: str, body: TaskInput, actor: Actor, db: DatabaseDependency
) -> Task:
    row = project(db, project_id, actor, lead=True)
    if len(row["tasks"]) >= 500:
        raise HTTPException(409, "Project task limit reached")
    return write_task(db, row, {**body.model_dump(), "id": uuid4().hex}, {}, actor)


@router.put(PROJECT + "/tasks/{task_id}")
def update_task(
    project_id: str, task_id: str, body: TaskInput, actor: Actor, db: DatabaseDependency
) -> Task:
    row = project(db, project_id, actor, lead=True)
    return write_task(
        db, row, {**body.model_dump(), "id": task_id}, find_task(row, task_id), actor
    )


class ComputeRunInput(BaseModel):
    task_type: TaskType
    payload: dict
    priority: int = Field(default=3, ge=1, le=5)


@router.post(PROJECT + "/tasks/{task_id}/run")
def run_compute_task(
    project_id: str,
    task_id: str,
    body: ComputeRunInput,
    actor: Actor,
    db: DatabaseDependency,
    compute: TaskServiceDependency,
) -> Task:
    row = project(db, project_id, actor)
    item = find_task(row, task_id)
    if item.get("compute_task_id"):
        raise HTTPException(409, "This task already has a compute run")
    if item.get("task_kind") not in ("compute", "hybrid"):
        raise HTTPException(409, "Only compute or hybrid tasks can run on workers")
    created, _ = compute.submit(
        [TaskSubmission(task_type=body.task_type, payload=body.payload, priority=body.priority)],
        batch=False, idempotency_key=f"team:{project_id}:{task_id}",
    )
    item["compute_task_id"] = str(created[0].task_id)
    item["compute_task_type"] = body.task_type.value
    item["compute_payload"] = created[0].payload
    item["execution_state"] = created[0].status.value
    return write_task(db, row, item, item, actor)


@router.get(PROJECT + "/tasks/{task_id}/execution")
def task_execution(project_id: str, task_id: str, actor: Actor, db: DatabaseDependency, compute: TaskServiceDependency) -> dict:
    row = project(db, project_id, actor)
    item = find_task(row, task_id)
    if not item.get("compute_task_id"):
        raise HTTPException(404, "This task has no compute execution")
    job = compute.get(UUID(item["compute_task_id"]))
    return {"task": task_view(row, item), "job": job}


@router.post(PROJECT + "/tasks/{task_id}/retry")
def retry_compute_task(project_id: str, task_id: str, actor: Actor, db: DatabaseDependency, compute: TaskServiceDependency) -> Task:
    row = project(db, project_id, actor)
    item = find_task(row, task_id)
    if not item.get("compute_task_id"):
        raise HTTPException(404, "This task has no compute execution")
    job, _ = compute.retry(UUID(item["compute_task_id"]))
    item["compute_task_id"] = str(job.task_id)
    item["execution_state"] = job.status.value
    return write_task(db, row, item, item, actor)


@router.post(PROJECT + "/tasks/{task_id}/cancel")
def cancel_compute_task(project_id: str, task_id: str, actor: Actor, db: DatabaseDependency, compute: TaskServiceDependency) -> Task:
    row = project(db, project_id, actor)
    item = find_task(row, task_id)
    if not item.get("compute_task_id"):
        raise HTTPException(404, "This task has no compute execution")
    job = compute.cancel(UUID(item["compute_task_id"]))
    item["execution_state"] = job.status.value
    return write_task(db, row, item, item, actor)


@router.put(PROJECT + "/tasks/{task_id}/progress")
def progress(
    project_id: str, task_id: str, body: Progress, actor: Actor, db: DatabaseDependency
) -> Task:
    row = project(db, project_id, actor)
    before = find_task(row, task_id)
    if before["assignee"] != actor.id:
        raise HTTPException(403, "Only the assignee can update progress")
    return write_task(
        db, row, {**before, **body.model_dump(exclude_unset=True)}, before, actor
    )


@router.get(PROJECT + "/tasks")
def board(
    project_id: str,
    actor: Actor,
    db: DatabaseDependency,
    status: Status | None = None,
    assignee: str | None = None,
    due_before: AwareDatetime | None = None,
    due_after: AwareDatetime | None = None,
) -> list[Task]:
    row = project(db, project_id, actor)
    return [
        task_view(row, task)
        for task in sorted(row["tasks"], key=lambda t: t["due_at"])
        if (status is None or task["status"] == status)
        and (assignee is None or task["assignee"] == assignee)
        and (due_before is None or task["due_at"] < due_before)
        and (due_after is None or task["due_at"] >= due_after)
    ]


@router.get("/my-work")
def my_work(actor: Actor, db: DatabaseDependency) -> list[Task]:
    return sorted(
        [
            task_view(row, task)
            for row in db.team_projects.find(
                {"members.user_id": actor.id, "tasks.assignee": actor.id}
            )
            for task in row["tasks"]
            if task["assignee"] == actor.id
        ],
        key=lambda task: task.due_at,
    )


@router.get(PROJECT + "/activity")
def activity(project_id: str, actor: Actor, db: DatabaseDependency) -> list[Activity]:
    return [
        Activity.model_validate(item)
        for item in reversed(project(db, project_id, actor)["activity"])
    ]


@router.get(PROJECT + "/messages")
def messages(project_id: str, actor: Actor, db: DatabaseDependency) -> list[ChatMessage]:
    row = project(db, project_id, actor)
    return [ChatMessage.model_validate(item) for item in row.get("messages", [])[-200:]]


@router.post(PROJECT + "/messages", status_code=201)
def send_message(project_id: str, body: ChatMessageInput, actor: Actor, db: DatabaseDependency) -> ChatMessage:
    row = project(db, project_id, actor)
    message = ChatMessage(
        id=uuid4().hex, author_id=actor.id, author_name=actor.name,
        body=body.body.strip(), created_at=utc_now(),
    )
    if not message.body:
        raise HTTPException(422, "Message cannot be empty")
    messages = [*row.get("messages", []), message.model_dump()]
    save(db, row, messages=messages[-200:])
    return message


class Candidate(BaseModel):
    user_id: str
    name: str
    remaining_hours: float | None
    reason: str


class Suggestion(BaseModel):
    candidates: list[Candidate]
    recommended: Candidate | None
    message: str


def week_of(instant, zone):
    day = instant.astimezone(zone).date()
    return day - timedelta(days=day.weekday())


def rank(row, task):
    zone = ZoneInfo(row["timezone"])
    week = week_of(task["due_at"], zone)
    candidates = []
    for person in row["members"]:
        skill = task["required_skill"]
        if skill and skill.casefold() not in {s.casefold() for s in person["skills"]}:
            continue
        estimates = [
            t["estimated_hours"]
            for t in row["tasks"]
            if t["assignee"] == person["user_id"]
            and t["status"] != "Done"
            and week_of(t["due_at"], zone) == week
        ]
        capacity = person["capacity"]
        remaining = None
        if capacity is not None and None not in estimates:
            remaining = round(capacity - sum(estimates), 4)
        candidates.append(
            Candidate(
                user_id=person["user_id"],
                name=person["name"],
                remaining_hours=remaining,
                reason=(
                    "Capacity or assigned effort is unknown"
                    if remaining is None
                    else f"{remaining:g} hours remain in the deadline week"
                ),
            )
        )
    candidates.sort(
        key=lambda c: (c.remaining_hours is None, -(c.remaining_hours or 0), c.user_id)
    )
    estimate = task["estimated_hours"]
    recommended = next(
        (
            c
            for c in candidates
            if estimate is not None
            and c.remaining_hours is not None
            and c.remaining_hours >= estimate
        ),
        None,
    )
    if estimate is None:
        message = "Add a task estimate to determine whether anyone has enough capacity."
    elif recommended:
        message = (
            "Confirm or override the suggestion. Workload is a deadline-week estimate."
        )
    else:
        message = (
            "No eligible member has enough confirmed capacity in the deadline week."
        )
    return Suggestion(candidates=candidates, recommended=recommended, message=message)


@router.get(PROJECT + "/tasks/{task_id}/suggestion")
def suggestion(
    project_id: str, task_id: str, actor: Actor, db: DatabaseDependency
) -> Suggestion:
    row = project(db, project_id, actor, lead=True)
    task = find_task(row, task_id)
    if task["assignee"] is not None:
        raise HTTPException(409, "Suggestions are for unassigned tasks")
    return rank(row, task)
