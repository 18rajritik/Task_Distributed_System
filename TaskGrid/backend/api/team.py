"""Collaboration API backed by MongoDB."""

import re
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from secrets import token_urlsafe
from typing import Annotated, Literal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import AwareDatetime, BaseModel, EmailStr, Field
from pymongo.errors import DuplicateKeyError

from ..config import Settings
from ..constants import TaskType
from ..dependencies import DatabaseDependency, ResourcesDependency, SettingsDependency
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


class MergeAccountsRequest(BaseModel):
    secondary_email: EmailStr
    primary_code: str = Field(pattern=r"^[0-9]{6,10}$")
    secondary_code: str = Field(pattern=r"^[0-9]{6,10}$")


class MergePreview(BaseModel):
    primary_email: str
    secondary_email: str
    projects: int
    memberships: int
    tasks: int
    messages: int
    activity: int
    warning: str


class User(BaseModel):
    id: str
    name: str
    email: str | None = None
    member_id: str | None = None


class Session(BaseModel):
    token: str
    expires_at: datetime


class HealthState(BaseModel):
    status: Literal["healthy", "unhealthy", "unknown"]
    detail: str | None = None


class SystemHealth(BaseModel):
    serving_instance: str | None = None
    demo_mode: bool
    instances: list[dict]
    leader: HealthState
    queue_length: HealthState
    workers: HealthState
    redis: HealthState
    mongodb: HealthState
    websocket_connections: HealthState
    failures: list[dict]
    recoveries: list[dict]


class ReplayBoard(BaseModel):
    project_id: str
    at: datetime
    baseline_at: datetime
    complete_from: datetime
    read_only: bool = True
    tasks: list[dict]
    events: list[dict]


class DependencyGraph(BaseModel):
    nodes: list[dict]
    edges: list[dict]
    critical_path: list[str]
    critical_hours: float | None
    missing_estimates: list[str]
    bottlenecks: list[str]


class FailureSimulation(BaseModel):
    action: Literal["kill_worker", "pause_worker", "recover_worker", "delay_heartbeat", "force_timeout", "duplicate_message", "stop_scheduler"]
    target: str = Field(default="", max_length=160)


def digest(token):
    return sha256(token.encode()).hexdigest()


def _team_actor(db, credentials):
    if credentials is None:
        raise HTTPException(401, "Sign in required")
    row = db.team_sessions.find_one({"_id": digest(credentials.credentials), "expires_at": {"$gt": utc_now()}})
    if not row:
        raise HTTPException(401, "Sign in required")
    return db.team_users.find_one({"_id": row["user_id"]})


@router.post("/system-health/simulate")
def simulate_failure(body: FailureSimulation, db: DatabaseDependency, pools: ResourcesDependency, settings: SettingsDependency, auth: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]) -> dict:
    actor = _team_actor(db, auth)
    admins = {email.strip().lower() for email in settings.health_admin_emails.split(",") if email.strip()}
    if not actor or (actor.get("email") or actor.get("_id", "")).lower() not in admins:
        raise HTTPException(403, "Administrator permission required")
    if not settings.taskgrid_demo_mode or settings.app_env == "production":
        raise HTTPException(409, "Failure simulation is disabled outside demo mode")
    target = body.target or "global"
    if body.action == "recover_worker":
        pools.database.demo_faults.delete_many({"target": target})
    else:
        pools.database.demo_faults.update_one({"type": body.action, "target": target}, {"$set": {"type": body.action, "target": target, "expires_at": utc_now() + timedelta(seconds=120), "creator": actor.get("_id"), "created_at": utc_now()}}, upsert=True)
    db.team_system_audit.insert_one({"actor": actor.get("_id"), "action": body.action, "target": body.target, "at": utc_now(), "demo": True})
    return {"ok": True, "action": body.action, "target": body.target, "simulation": True}


@router.get("/system-health", response_model=SystemHealth)
def system_health(request: Request, db: DatabaseDependency, pools: ResourcesDependency, settings: SettingsDependency, auth: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]) -> SystemHealth:
    actor = _team_actor(db, auth)
    admins = {email.strip().lower() for email in settings.health_admin_emails.split(",") if email.strip()}
    if not actor or (actor.get("email") or actor.get("_id", "")).lower() not in admins:
        raise HTTPException(403, "Administrator permission required")
    now = utc_now()
    instances = []
    for key in pools.redis.scan_iter(match="taskgrid:backend-instance:*"):
        instance_id = key.decode().rsplit(":", 1)[-1] if isinstance(key, bytes) else key.rsplit(":", 1)[-1]
        value = pools.redis.get(key)
        instances.append({"id": instance_id, "last_heartbeat": value.decode() if isinstance(value, bytes) else value, "status": "healthy"})
    mongo = pools.check_mongodb()
    redis = pools.check_redis()
    workers = db.workers.count_documents({"last_heartbeat": {"$gte": now - timedelta(seconds=settings.worker_timeout_seconds)}})
    leader = db.scheduler_leader.find_one({"_id": "central"}, {"_id": 0})
    leader_state = HealthState(status="healthy" if leader else "unknown", detail=None if leader else "No scheduler lease has been acquired")
    return SystemHealth(serving_instance=request.headers.get("X-Served-By"), demo_mode=settings.taskgrid_demo_mode and settings.app_env != "production", instances=instances, leader=leader_state.model_copy(update={"detail": str({"leader_id": leader.get("leader_id"), "fencing_token": leader.get("fencing_token"), "lease_expires_at": leader.get("lease_expires_at")})} if leader else {}), queue_length=HealthState(status="unknown"), workers=HealthState(status="healthy" if workers else "unknown", detail=str(workers)), redis=HealthState(status="healthy" if redis else "unhealthy"), mongodb=HealthState(status="healthy" if mongo else "unhealthy"), websocket_connections=HealthState(status="unknown"), failures=[], recoveries=[])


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


def verify_fresh_code(settings, email: str, code: str) -> None:
    response = auth_request(settings, "verify", {"email": email, "token": code, "type": "email"})
    user = response.json().get("user") or {}
    if not user.get("email_confirmed_at") or (user.get("email") or "").casefold() != email.casefold():
        raise HTTPException(401, "Email verification failed")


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
    db.team_users.update_one(
        {"_id": email},
        {"$setOnInsert": {"name": email.split("@")[0], "member_id": uuid4().hex}},
        upsert=True,
    )
    profile = db.team_users.find_one({"_id": email})
    token = token_urlsafe(32)
    expires = utc_now() + timedelta(hours=12)
    db.team_sessions.insert_one(
        {"_id": digest(token), "user_id": email, "member_id": profile.get("member_id"), "expires_at": expires}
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
                return User(id=row["_id"], name=row["name"], email=row["_id"], member_id=row.get("member_id"))
    raise HTTPException(401, "Sign in required", headers={"WWW-Authenticate": "Bearer"})


Actor = Annotated[User, Depends(me)]


def _merge_preview(db, primary: str, secondary: str) -> MergePreview:
    projects = memberships = tasks = messages = activity = 0
    for row in db.team_projects.find({"$or": [{"members.user_id": primary}, {"members.user_id": secondary}]}):
        projects += 1
        memberships += sum(1 for item in row.get("members", []) if item.get("user_id") in (primary, secondary))
        tasks += sum(1 for item in row.get("tasks", []) if item.get("assignee") in (primary, secondary))
        messages += sum(1 for item in row.get("messages", []) if item.get("author_id") in (primary, secondary))
        activity += sum(1 for item in row.get("activity", []) if item.get("actor_id") in (primary, secondary))
    return MergePreview(primary_email=primary, secondary_email=secondary, projects=projects, memberships=memberships, tasks=tasks, messages=messages, activity=activity, warning="This combines the secondary account into the primary account and keeps the primary identity.")


@router.post("/account-merge/preview")
def merge_preview(body: MergeAccountsRequest, actor: Actor, settings: SettingsDependency, db: DatabaseDependency) -> MergePreview:
    primary = actor.id.casefold()
    secondary = str(body.secondary_email).casefold()
    if secondary == primary:
        raise HTTPException(422, "Choose a different secondary account")
    verify_fresh_code(settings, primary, body.primary_code)
    verify_fresh_code(settings, secondary, body.secondary_code)
    if not db.team_users.find_one({"_id": secondary}):
        raise HTTPException(404, "Secondary account not found")
    return _merge_preview(db, primary, secondary)


@router.post("/account-merge/confirm")
def merge_confirm(body: MergeAccountsRequest, actor: Actor, settings: SettingsDependency, db: DatabaseDependency) -> MergePreview:
    primary = actor.id.casefold()
    secondary = str(body.secondary_email).casefold()
    if secondary == primary:
        raise HTTPException(422, "Choose a different secondary account")
    verify_fresh_code(settings, primary, body.primary_code)
    verify_fresh_code(settings, secondary, body.secondary_code)
    if not db.team_users.find_one({"_id": secondary}):
        raise HTTPException(404, "Secondary account not found")
    preview = _merge_preview(db, primary, secondary)
    primary_user = db.team_users.find_one({"_id": primary})
    primary_member_id = primary_user.get("member_id") or uuid4().hex
    for row in db.team_projects.find({"$or": [{"members.user_id": primary}, {"members.user_id": secondary}]}):
        members = []
        seen = False
        lead = False
        for item in row.get("members", []):
            if item.get("user_id") not in (primary, secondary):
                members.append(item)
                continue
            lead = lead or item.get("role") == "lead"
            if not seen:
                members.append({**item, "user_id": primary, "email": primary, "member_id": primary_member_id, "role": "lead" if lead else item.get("role", "member")})
                seen = True
        for item in members:
            if item.get("user_id") == primary and lead:
                item["role"] = "lead"
        tasks = [{**task, "assignee": primary if task.get("assignee") == secondary else task.get("assignee")} for task in row.get("tasks", [])]
        messages = [{**message, "author_id": primary, "author_name": primary_user.get("name", primary)} if message.get("author_id") == secondary else message for message in row.get("messages", [])]
        activity = [{**event, "actor_id": primary} if event.get("actor_id") == secondary else event for event in row.get("activity", [])]
        db.team_projects.update_one({"_id": row["_id"]}, {"$set": {"members": members, "tasks": tasks, "messages": messages, "activity": activity}})
    db.team_users.update_one({"_id": secondary}, {"$set": {"merged_into": primary, "merged_at": utc_now()}})
    db.team_merge_audit.insert_one({"primary": primary, "secondary": secondary, "at": utc_now(), "preview": preview.model_dump()})
    return preview


class ProjectInput(BaseModel):
    name: Name
    timezone: str = Field(default="UTC", max_length=100)


class TemplateProjectInput(ProjectInput):
    template: Literal["software_sprint", "distributed_data_processing", "research", "ml_pipeline", "incident_response", "course_project"]
    start_date: datetime


class Profile(BaseModel):
    capacity: Hours | None = None
    skills: list[Name] = Field(default_factory=list, max_length=30)


class Member(Profile):
    user_id: str
    member_id: str | None = None
    email: str | None = None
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


class CommentInput(BaseModel):
    body: str = Field(min_length=1, max_length=4000)


class Comment(BaseModel):
    id: str
    project_id: str
    task_id: str
    author_id: str
    author_name: str
    body: str
    mention_member_ids: list[str] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime
    deleted_at: datetime | None = None


class Notification(BaseModel):
    id: str
    recipient: str
    event_id: str
    kind: str
    title: str
    body: str
    project_id: str | None = None
    task_id: str | None = None
    comment_id: str | None = None
    read_at: datetime | None = None
    attempts: int = 0
    dead_letter: bool = False
    created_at: datetime
    status: Literal["pending", "processing", "delivered", "failed", "dead"] = "pending"
    last_error: str | None = None
    next_attempt_at: datetime | None = None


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
    return Member(user_id=actor.id, member_id=actor.member_id, email=actor.email or actor.id, name=actor.name, role=role).model_dump()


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


def consume_notification_event(db, event_id: str, project_id: str, event_type: str, payload: dict) -> None:
    if event_type != "comment.mentioned":
        return
    member_id = payload.get("member_id")
    row = db.team_projects.find_one({"_id": project_id, "members": {"$elemMatch": {"$or": [{"member_id": member_id}, {"user_id": member_id}]}}})
    if not row:
        return
    member = next((item for item in row.get("members", []) if item.get("member_id") == member_id or item.get("user_id") == member_id), None)
    recipient = member.get("user_id") if member else None
    if not recipient:
        return
    now = utc_now()
    notification = {"_id": uuid4().hex, "id": uuid4().hex, "recipient": recipient, "event_id": event_id, "kind": "mention", "title": "You were mentioned", "body": "You were mentioned in a task comment.", "project_id": project_id, "task_id": payload.get("task_id"), "comment_id": payload.get("comment_id"), "read_at": None, "attempts": 0, "dead_letter": False, "status": "pending", "next_attempt_at": now, "created_at": now}
    try:
        db.team_notifications.insert_one(notification)
    except DuplicateKeyError:
        # The unique (recipient, event_id) index makes redelivery idempotent.
        return


def append_event(db, *, project_id: str, entity_id: str, actor_id: str, event_type: str, payload: dict, event_id: str | None = None) -> str:
    event_id = event_id or uuid4().hex
    event = {"_id": event_id, "event_id": event_id, "schema_version": 1, "project_id": project_id, "entity_id": entity_id, "actor_id": actor_id, "event_type": event_type, "at": utc_now(), "payload": payload}
    db.team_events.insert_one(event)
    db.team_event_outbox.update_one({"_id": event_id}, {"$setOnInsert": {"event": event, "published": False, "created_at": event["at"]}}, upsert=True)
    consume_notification_event(db, event_id, project_id, event_type, payload)
    return event_id


@router.get(PROJECT + "/events")
def project_events(project_id: str, actor: Actor, db: DatabaseDependency, after: int = Query(default=0, ge=0), limit: int = Query(default=100, ge=1, le=500)) -> dict:
    project(db, project_id, actor)
    rows = list(db.team_event_outbox.find({"event.project_id": project_id, "published": True, "sequence": {"$gt": after}}, {"_id": 0}).sort("sequence", 1).limit(limit))
    return {"events": [{**row["event"], "sequence": row["sequence"]} for row in rows], "after": after, "next": rows[-1]["sequence"] if rows else after}


def mention_ids(row: dict, body: str) -> list[str]:
    tokens = {token.casefold() for token in re.findall(r"@([A-Za-z0-9_.-]+)", body)}
    result = []
    for member in row.get("members", []):
        email = (member.get("email") or member.get("user_id") or "").split("@", 1)[0].casefold()
        name = re.sub(r"[^a-z0-9]", "", member.get("name", "").casefold())
        if any(token == email or token == name for token in tokens):
            result.append(member.get("member_id") or member.get("user_id"))
    return list(dict.fromkeys(result))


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
    append_event(db, project_id=row["_id"], entity_id=row["_id"], actor_id=actor.id, event_type="project.created", payload={"project": {"id": row["_id"], "name": row["name"], "timezone": row["timezone"]}})
    return project_view(row)


TEMPLATES = {
    "software_sprint": [("Plan sprint", 0, [], ["planning"]), ("Implement feature", 2, [0], ["development"]), ("Review and test", 4, [1], ["testing"]), ("Release", 5, [2], ["release"])],
    "distributed_data_processing": [("Define data contract", 0, [], ["data"]), ("Build producer", 2, [0], ["distributed-systems"]), ("Build processor", 4, [1], ["distributed-systems"]), ("Validate results", 6, [2], ["testing"])],
    "research": [("Research question", 0, [], ["research"]), ("Literature review", 3, [0], ["analysis"]), ("Run study", 7, [1], ["research"]), ("Write findings", 10, [2], ["writing"])],
    "ml_pipeline": [("Prepare data", 0, [], ["data"]), ("Train model", 4, [0], ["machine-learning"]), ("Evaluate model", 7, [1], ["machine-learning"]), ("Deploy model", 9, [2], ["deployment"])],
    "incident_response": [("Triage incident", 0, [], ["incident-response"]), ("Mitigate impact", 1, [0], ["operations"]), ("Verify recovery", 2, [1], ["testing"]), ("Write postmortem", 5, [2], ["writing"])],
    "course_project": [("Choose topic", 0, [], ["planning"]), ("Build prototype", 5, [0], ["development"]), ("Peer review", 10, [1], ["review"]), ("Final presentation", 14, [2], ["presentation"])],
}


@router.get("/project-templates")
def project_templates() -> list[dict]:
    return [{"id": key, "name": key.replace("_", " ").title(), "tasks": [{"title": item[0], "days": item[1], "skills": item[3]} for item in value]} for key, value in TEMPLATES.items()]


@router.post("/projects/from-template", status_code=201)
def create_from_template(body: TemplateProjectInput, actor: Actor, db: DatabaseDependency, idempotency_key: Annotated[str | None, Header()] = None) -> Project:
    if not idempotency_key:
        raise HTTPException(400, "Idempotency-Key is required")
    prior = db.team_template_requests.find_one({"_id": idempotency_key})
    if prior:
        existing = db.team_projects.find_one({"_id": prior["project_id"]})
        if existing: return project_view(existing)
    try: ZoneInfo(body.timezone)
    except (ValueError, ZoneInfoNotFoundError): raise HTTPException(422, "Invalid IANA time zone") from None
    definitions = TEMPLATES[body.template]
    tasks = []
    for index, (title, days, dependencies, skills) in enumerate(definitions):
        tasks.append({"id": uuid4().hex, "title": title, "description": "", "assignee": None, "due_at": (body.start_date + timedelta(days=days)).isoformat(), "priority": 3, "estimated_hours": None, "status": "To Do", "blocker": "", "dependencies": [tasks[item]["id"] for item in dependencies], "required_skill": skills[0], "task_kind": "human", "compute_task_id": None, "compute_task_type": None, "compute_payload": {}, "version": 1, "created_by": actor.id, "execution_state": "idle"})
    row = {"_id": uuid4().hex, "name": body.name, "timezone": body.timezone, "revision": 0, "members": [membership(actor, "lead")], "invites": [], "tasks": tasks, "activity": [], "messages": []}
    db.team_projects.insert_one(row)
    db.team_template_requests.insert_one({"_id": idempotency_key, "project_id": row["_id"], "created_at": utc_now()})
    append_event(db, project_id=row["_id"], entity_id=row["_id"], actor_id=actor.id, event_type="project.template_created", payload={"template": body.template, "task_ids": [task["id"] for task in tasks]})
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
            append_event(db, project_id=project_id, entity_id=user_id, actor_id=actor.id, event_type="member.profile_updated", payload={"member_id": item.get("member_id") or user_id, "changes": body.model_dump()})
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
    append_event(db, project_id=project_id, entity_id=item["id"], actor_id=actor.id, event_type="invite.created", payload={"invite": item})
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
    append_event(db, project_id=row["_id"], entity_id=invite_id, actor_id=actor.id, event_type="member.joined", payload={"member_id": actor.member_id or actor.id})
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


def task_due_at(item: dict) -> datetime:
    """Normalize legacy ISO strings and MongoDB datetimes for comparisons."""

    value = item.get("due_at")
    if isinstance(value, str):
        value = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    if not isinstance(value, datetime):
        raise HTTPException(422, "Task has an invalid due date")
    return value.replace(tzinfo=value.tzinfo or UTC)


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
    append_event(db, project_id=row["_id"], entity_id=task["id"], actor_id=actor.id, event_type="task.updated" if previous else "task.created", payload={"task": task, "changes": changes})
    return task_view(row, task)


@router.get(PROJECT + "/replay", response_model=ReplayBoard)
def replay_board(project_id: str, at: datetime, actor: Actor, db: DatabaseDependency) -> ReplayBoard:
    row = project(db, project_id, actor)
    baseline = db.team_replay_baselines.find_one({"_id": project_id})
    if baseline is None:
        baseline_at = utc_now()
        db.team_replay_baselines.insert_one({"_id": project_id, "baseline_at": baseline_at, "tasks": row.get("tasks", [])})
        baseline = {"baseline_at": baseline_at, "tasks": row.get("tasks", [])}
    baseline_at = baseline["baseline_at"]
    if at < baseline_at:
        raise HTTPException(416, f"History is only complete from {baseline_at.isoformat()}")
    events = list(db.team_events.find({"project_id": project_id, "at": {"$lte": at}}, {"_id": 0}).sort("at", 1))
    tasks = baseline.get("tasks", [])
    for event in events:
        task = event.get("payload", {}).get("task")
        if task:
            tasks = [item for item in tasks if item.get("id") != task.get("id")] + [task]
    return ReplayBoard(project_id=project_id, at=at, baseline_at=baseline_at, complete_from=baseline_at, tasks=tasks, events=events)


@router.get(PROJECT + "/dependency-graph", response_model=DependencyGraph)
def dependency_graph(project_id: str, actor: Actor, db: DatabaseDependency) -> DependencyGraph:
    row = project(db, project_id, actor)
    tasks = row.get("tasks", [])
    by_id = {task["id"]: task for task in tasks}
    edges = [{"from": dependency, "to": task["id"]} for task in tasks for dependency in task.get("dependencies", []) if dependency in by_id]
    indegree = {task["id"]: 0 for task in tasks}
    outgoing = {task["id"]: [] for task in tasks}
    for edge in edges:
        indegree[edge["to"]] += 1
        outgoing[edge["from"]].append(edge["to"])
    queue = [task_id for task_id, degree in indegree.items() if degree == 0]
    order = []
    while queue:
        current = queue.pop(0); order.append(current)
        for child in outgoing[current]:
            indegree[child] -= 1
            if indegree[child] == 0: queue.append(child)
    if len(order) != len(tasks):
        raise HTTPException(409, "Dependency cycle detected")
    missing = [task["id"] for task in tasks if task.get("estimated_hours") is None and task.get("status") != "Done"]
    distance = {task_id: 0.0 for task_id in by_id}
    previous = {}
    for task_id in order:
        task = by_id[task_id]; weight = 0.0 if task.get("status") == "Done" else task.get("estimated_hours")
        if weight is None: continue
        for child in outgoing[task_id]:
            child_weight = 0.0 if by_id[child].get("status") == "Done" else by_id[child].get("estimated_hours")
            if child_weight is None: continue
            candidate = distance[task_id] + weight
            if candidate > distance[child]: distance[child] = candidate; previous[child] = task_id
    ends = [task_id for task_id in by_id if not outgoing[task_id]]
    valid_ends = [task_id for task_id in ends if task_id not in missing]
    critical_end = max(valid_ends, key=lambda task_id: distance[task_id], default=None)
    path = []
    while critical_end:
        path.append(critical_end); critical_end = previous.get(critical_end)
    path.reverse()
    bottlenecks = sorted(by_id, key=lambda task_id: len(outgoing[task_id]), reverse=True)[:3]
    return DependencyGraph(nodes=[{"id": task["id"], "title": task["title"], "status": task["status"], "estimated_hours": task.get("estimated_hours"), "blocked": bool(task.get("blocked")) or task["id"] in missing} for task in tasks], edges=edges, critical_path=path, critical_hours=distance[path[-1]] if path else None, missing_estimates=missing, bottlenecks=bottlenecks)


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
        for task in sorted(row["tasks"], key=task_due_at)
        if (status is None or task["status"] == status)
        and (assignee is None or task["assignee"] == assignee)
        and (due_before is None or task_due_at(task) < due_before)
        and (due_after is None or task_due_at(task) >= due_after)
    ]


@router.get("/my-work")
def my_work(actor: Actor, db: DatabaseDependency) -> list[Task]:
    identities = {actor.id}
    if actor.member_id:
        identities.add(actor.member_id)
    return sorted(
        [
            task_view(row, task)
            for row in db.team_projects.find(
                {"members": {"$elemMatch": {"$or": [
                    {"user_id": actor.id}, {"member_id": actor.member_id}
                ]}}, "tasks.assignee": {"$in": list(identities)}}
            )
            for task in row["tasks"]
            if task.get("assignee") in identities
        ],
        key=lambda task: task.due_at,
    )


@router.get(PROJECT + "/activity")
def activity(project_id: str, actor: Actor, db: DatabaseDependency) -> list[Activity]:
    return [
        Activity.model_validate(item)
        for item in reversed(project(db, project_id, actor)["activity"])
    ]


def comment_row(db, project_id: str, task_id: str, actor: User) -> dict:
    row = project(db, project_id, actor)
    find_task(row, task_id)
    return row


@router.get(PROJECT + "/tasks/{task_id}/comments")
def list_comments(project_id: str, task_id: str, actor: Actor, db: DatabaseDependency) -> list[Comment]:
    comment_row(db, project_id, task_id, actor)
    return [Comment.model_validate(item) for item in db.team_comments.find({"project_id": project_id, "task_id": task_id, "deleted_at": None}).sort("created_at", 1)]


@router.post(PROJECT + "/tasks/{task_id}/comments", status_code=201)
def create_comment(project_id: str, task_id: str, body: CommentInput, actor: Actor, db: DatabaseDependency) -> Comment:
    row = comment_row(db, project_id, task_id, actor)
    now = utc_now()
    item = Comment(id=uuid4().hex, project_id=project_id, task_id=task_id, author_id=actor.id, author_name=actor.name, body=body.body.strip(), mention_member_ids=mention_ids(row, body.body), created_at=now, updated_at=now)
    if not item.body:
        raise HTTPException(422, "Comment cannot be empty")
    db.team_comments.insert_one(item.model_dump())
    append_event(db, project_id=project_id, entity_id=item.id, actor_id=actor.id, event_type="comment.created", payload=item.model_dump(mode="json"))
    for member_id in item.mention_member_ids:
        append_event(db, project_id=project_id, entity_id=item.id, actor_id=actor.id, event_type="comment.mentioned", payload={"member_id": member_id, "comment_id": item.id})
    return item


@router.put(PROJECT + "/tasks/{task_id}/comments/{comment_id}")
def edit_comment(project_id: str, task_id: str, comment_id: str, body: CommentInput, actor: Actor, db: DatabaseDependency) -> Comment:
    row = comment_row(db, project_id, task_id, actor)
    item = db.team_comments.find_one({"_id": comment_id, "project_id": project_id, "task_id": task_id, "deleted_at": None})
    if not item:
        raise HTTPException(404, "Comment not found")
    is_lead = any(member.get("user_id") == actor.id and member.get("role") == "lead" for member in row.get("members", []))
    if item["author_id"] != actor.id and not is_lead:
        raise HTTPException(403, "Only the author or a project lead can edit this comment")
    new_mentions = mention_ids(row, body.body)
    db.team_comments.update_one({"_id": comment_id}, {"$set": {"body": body.body.strip(), "mention_member_ids": new_mentions, "updated_at": utc_now()}})
    append_event(db, project_id=project_id, entity_id=comment_id, actor_id=actor.id, event_type="comment.edited", payload={"body": body.body, "mention_member_ids": new_mentions})
    for member_id in set(new_mentions) - set(item.get("mention_member_ids", [])):
        append_event(db, project_id=project_id, entity_id=comment_id, actor_id=actor.id, event_type="comment.mentioned", payload={"member_id": member_id, "comment_id": comment_id})
    return Comment.model_validate(db.team_comments.find_one({"_id": comment_id}))


@router.delete(PROJECT + "/tasks/{task_id}/comments/{comment_id}")
def delete_comment(project_id: str, task_id: str, comment_id: str, actor: Actor, db: DatabaseDependency) -> dict[str, bool]:
    row = comment_row(db, project_id, task_id, actor)
    item = db.team_comments.find_one({"_id": comment_id, "project_id": project_id, "task_id": task_id, "deleted_at": None})
    if not item:
        raise HTTPException(404, "Comment not found")
    is_lead = any(member.get("user_id") == actor.id and member.get("role") == "lead" for member in row.get("members", []))
    if item["author_id"] != actor.id and not is_lead:
        raise HTTPException(403, "Only the author or a project lead can delete this comment")
    db.team_comments.update_one({"_id": comment_id}, {"$set": {"deleted_at": utc_now(), "updated_at": utc_now()}})
    append_event(db, project_id=project_id, entity_id=comment_id, actor_id=actor.id, event_type="comment.deleted", payload={"comment_id": comment_id})
    return {"deleted": True}


@router.get("/notifications")
def notifications(actor: Actor, db: DatabaseDependency, limit: int = 50, skip: int = 0) -> list[Notification]:
    limit = min(max(limit, 1), 100)
    rows = db.team_notifications.find({"recipient": actor.id, "dead_letter": False}).sort("created_at", -1).skip(max(skip, 0)).limit(limit)
    return [Notification.model_validate(item) for item in rows]


def _require_admin(actor: Actor, settings: Settings) -> None:
    admins = {email.strip().lower() for email in settings.health_admin_emails.split(",") if email.strip()}
    if actor.email.lower() not in admins:
        raise HTTPException(403, "Administrator permission required")


@router.get("/admin/notifications/dead")
def dead_notifications(actor: Actor, db: DatabaseDependency, settings: SettingsDependency) -> list[Notification]:
    _require_admin(actor, settings)
    return [Notification.model_validate(item) for item in db.team_notifications.find({"status": "dead"}).sort("created_at", -1).limit(200)]


@router.post("/admin/notifications/{notification_id}/retry")
def retry_dead_notification(notification_id: str, actor: Actor, db: DatabaseDependency, settings: SettingsDependency) -> dict:
    _require_admin(actor, settings)
    result = db.team_notifications.update_one({"_id": notification_id, "status": "dead"}, {"$set": {"status": "pending", "dead_letter": False, "attempts": 0, "next_attempt_at": utc_now()}, "$unset": {"last_error": "", "lease_until": ""}})
    if not result.modified_count: raise HTTPException(404, "Dead notification not found")
    db.team_system_audit.insert_one({"actor": actor.id, "action": "notification.retry", "notification_id": notification_id, "at": utc_now()})
    return {"ok": True}


@router.delete("/admin/notifications/{notification_id}")
def discard_dead_notification(notification_id: str, actor: Actor, db: DatabaseDependency, settings: SettingsDependency) -> dict:
    _require_admin(actor, settings)
    result = db.team_notifications.delete_one({"_id": notification_id, "status": "dead"})
    if not result.deleted_count: raise HTTPException(404, "Dead notification not found")
    db.team_system_audit.insert_one({"actor": actor.id, "action": "notification.discard", "notification_id": notification_id, "at": utc_now()})
    return {"ok": True}


@router.get("/notifications/unread-count")
def unread_notification_count(actor: Actor, db: DatabaseDependency) -> dict[str, int]:
    return {"count": db.team_notifications.count_documents({"recipient": actor.id, "read_at": None, "dead_letter": False})}


@router.post("/notifications/{notification_id}/read")
def mark_notification_read(notification_id: str, actor: Actor, db: DatabaseDependency) -> Notification:
    row = db.team_notifications.find_one_and_update({"_id": notification_id, "recipient": actor.id, "dead_letter": False}, {"$set": {"read_at": utc_now()}})
    if not row:
        raise HTTPException(404, "Notification not found")
    row["read_at"] = db.team_notifications.find_one({"_id": notification_id})["read_at"]
    return Notification.model_validate(row)


@router.post("/notifications/{notification_id}/unread")
def mark_notification_unread(notification_id: str, actor: Actor, db: DatabaseDependency) -> Notification:
    row = db.team_notifications.find_one_and_update({"_id": notification_id, "recipient": actor.id, "dead_letter": False}, {"$set": {"read_at": None}})
    if not row:
        raise HTTPException(404, "Notification not found")
    row["read_at"] = None
    return Notification.model_validate(row)


@router.post("/notifications/read-all")
def mark_all_notifications_read(actor: Actor, db: DatabaseDependency) -> dict[str, int]:
    result = db.team_notifications.update_many({"recipient": actor.id, "read_at": None, "dead_letter": False}, {"$set": {"read_at": utc_now()}})
    return {"updated": result.modified_count}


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
    append_event(db, project_id=project_id, entity_id=message.id, actor_id=actor.id, event_type="chat.message_created", payload=message.model_dump(mode="json"))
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
