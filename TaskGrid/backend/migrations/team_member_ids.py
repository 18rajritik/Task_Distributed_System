"""Add stable member IDs while preserving legacy email identity fields.

The migration is intentionally additive and repeat-safe. Existing `user_id` and
email fields remain available until all clients have moved to `member_id`.
"""

from uuid import uuid4


def _member_id(user: dict) -> str:
    return user.get("member_id") or uuid4().hex


def migrate(db, *, dry_run: bool = False) -> dict[str, int | bool]:
    users = projects = sessions = changed = 0
    user_ids: dict[str, str] = {}
    for user in db.team_users.find({}):
        users += 1
        member_id = _member_id(user)
        user_ids[user["_id"]] = member_id
        if not user.get("member_id") and not dry_run:
            db.team_users.update_one({"_id": user["_id"]}, {"$set": {"member_id": member_id}})
            changed += 1
    for row in db.team_projects.find({}):
        projects += 1
        updates = {}
        members = []
        seen = set()
        for item in row.get("members", []):
            email = item.get("user_id") or item.get("email")
            member_id = item.get("member_id") or user_ids.get(email)
            if not member_id or member_id in seen:
                continue
            seen.add(member_id)
            updated = {**item, "member_id": member_id, "email": item.get("email") or email}
            members.append(updated)
        if members != row.get("members", []):
            updates["members"] = members
        invites = [{**item, "member_id": item.get("member_id") or user_ids.get(item.get("user_id"))} for item in row.get("invites", [])]
        if invites != row.get("invites", []):
            updates["invites"] = invites
        tasks = []
        for task in row.get("tasks", []):
            updated = dict(task)
            if task.get("assignee") and not task.get("assignee_member_id"):
                updated["assignee_member_id"] = user_ids.get(task["assignee"])
            tasks.append(updated)
        if tasks != row.get("tasks", []):
            updates["tasks"] = tasks
        if updates and not dry_run:
            db.team_projects.update_one({"_id": row["_id"]}, {"$set": updates})
            changed += 1
    for session in db.team_sessions.find({}):
        member_id = session.get("member_id") or user_ids.get(session.get("user_id"))
        if member_id and not session.get("member_id") and not dry_run:
            db.team_sessions.update_one({"_id": session["_id"]}, {"$set": {"member_id": member_id}})
            sessions += 1
    return {"dry_run": dry_run, "users": users, "projects": projects, "sessions": sessions, "changed": changed}
