"""Exercise the HTTP API with no compute infrastructure."""

import os
from uuid import uuid4

import httpx
import mongomock
import pytest
from fastapi.testclient import TestClient
from pymongo import MongoClient

from backend.config import Settings
from backend.dependencies import database
from backend.main import create_app

BASE = "/api/team"


@pytest.fixture(params=["mock", "mongodb"])
def client(request):
    if request.param == "mock":
        app = create_app(Settings(app_env="test"))
        db = mongomock.MongoClient(tz_aware=True).team
        app.dependency_overrides[database] = lambda: db
        yield TestClient(app)
        return
    uri = os.getenv("TASKGRID_TEST_MONGO_URI")
    if not uri:
        pytest.skip("Set TASKGRID_TEST_MONGO_URI to run against MongoDB")
    name = "taskgrid_team_test_" + uuid4().hex
    with MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=3000) as mongo:
        try:
            app = create_app(
                Settings(
                    app_env="test",
                    mongo_uri=uri,
                    mongo_db_name=name,
                    redis_url="redis://127.0.0.1:1/0",
                    monitoring_interval_seconds=3600,
                )
            )
            with TestClient(app) as test_client:
                yield test_client
        finally:
            mongo.drop_database(name)


def test_team_workflow(client, monkeypatch):
    def provider(url, *, headers, json, timeout):
        if url.endswith("/otp"):
            return httpx.Response(200, json={})
        if json["token"] != "123456":
            return httpx.Response(403)
        return httpx.Response(200, json={"user": {"email": json["email"], "email_confirmed_at": "verified"}})

    monkeypatch.setenv("SUPABASE_URL", "https://example.supabase.co")
    from pydantic import SecretStr
    client.app.state.settings.supabase_url = "https://example.supabase.co"
    client.app.state.settings.supabase_anon_key = SecretStr("test")
    monkeypatch.setattr("backend.api.team.httpx.post", provider)


    def account(name):
        credentials = {"email": f"{name}@example.com"}
        assert client.post(BASE + "/auth/otp", json=credentials).status_code == 200
        endpoint = BASE + "/auth/otp/verify"
        assert client.post(endpoint, json={**credentials, "code": "000000"}).status_code == 401
        login = client.post(endpoint, json={**credentials, "code": "123456"})
        assert login.status_code == 200
        headers = {"Authorization": "Bearer " + login.json()["token"]}
        assert (
            client.get(BASE + "/auth/me", headers=headers).json()["id"]
            == credentials["email"]
        )
        return credentials["email"], headers

    _, lead = account("lead")
    member_id, member = account("member")
    outsider_id, outsider = account("outsider")
    created = client.post(BASE + "/projects", headers=lead, json={"name": "Launch"})
    assert created.status_code == 201
    project = BASE + "/projects/" + created.json()["id"]
    assert client.get(project, headers=outsider).status_code == 404
    invite = client.post(
        project + "/invitations", headers=lead, json={"email": member_id}
    )
    assert invite.status_code == 201
    accept = BASE + "/invitations/" + invite.json()["id"] + "/accept"
    assert client.post(accept, headers=outsider).status_code == 404
    assert client.post(accept, headers=member).status_code == 200
    assert client.post(accept, headers=member).status_code == 404
    assert (
        client.put(
            project + "/members/" + member_id,
            headers=lead,
            json={"capacity": 8, "skills": ["Design"]},
        ).status_code
        == 200
    )

    body = {
        "title": "Design",
        "due_at": "2030-01-07T12:00:00Z",
        "estimated_hours": 4,
        "required_skill": "design",
    }
    assert client.post(project + "/tasks", headers=member, json=body).status_code == 403
    task = client.post(project + "/tasks", headers=lead, json=body)
    assert task.status_code == 201
    task_id = task.json()["id"]
    url = project + "/tasks/" + task_id
    assert (
        client.get(url + "/suggestion", headers=lead).json()["recommended"]["user_id"]
        == member_id
    )
    assert (
        client.put(
            url, headers=lead, json={**body, "assignee": outsider_id}
        ).status_code
        == 422
    )
    assert (
        client.put(url, headers=lead, json={**body, "assignee": member_id}).status_code
        == 200
    )
    assert client.get(BASE + "/my-work", headers=member).json()[0]["id"] == task_id
    assert (
        client.put(
            url + "/progress", headers=member, json={"status": "In Review"}
        ).json()["status"]
        == "In Review"
    )
    assert (
        client.get(project + "/activity", headers=lead).json()[0]["actor_id"]
        == member_id
    )

    child = client.post(
        project + "/tasks",
        headers=lead,
        json={**body, "title": "Review", "dependencies": [task_id]},
    )
    assert child.json()["blocked"] is True
    child_id = child.json()["id"]
    assert (
        client.put(
            url, headers=lead, json={**body, "dependencies": [child_id]}
        ).status_code
        == 422
    )
    missing = client.post(
        project + "/tasks",
        headers=lead,
        json={**body, "assignee": member_id, "estimated_hours": None},
    )
    assert missing.status_code == 201
    ranked = client.get(project + "/tasks/" + child_id + "/suggestion", headers=lead)
    assert ranked.json()["recommended"] is None
    assert ranked.json()["candidates"][0]["remaining_hours"] is None
    assert (
        "/api/team/projects/{project_id}/tasks"
        in client.get("/openapi.json").json()["paths"]
    )


def test_ranking_uses_local_deadline_week():
    from datetime import datetime

    from backend.api.team import rank

    def instant(value):
        return datetime.fromisoformat(value)

    task = {
        "due_at": instant("2030-01-07T01:00:00+00:00"),
        "required_skill": "design",
        "estimated_hours": 3,
    }
    project = {
        "timezone": "America/New_York",
        "members": [
            {"user_id": "a", "name": "A", "capacity": 12, "skills": ["Design"]},
            {"user_id": "b", "name": "B", "capacity": 8, "skills": ["design"]},
            {"user_id": "c", "name": "C", "capacity": None, "skills": ["design"]},
            {"user_id": "d", "name": "D", "capacity": 30, "skills": ["research"]},
        ],
        "tasks": [
            {
                "due_at": task["due_at"],
                "assignee": "a",
                "estimated_hours": 7,
                "status": "In Progress",
            },
            {
                "due_at": instant("2030-01-07T06:00:00+00:00"),
                "assignee": "b",
                "estimated_hours": 8,
                "status": "To Do",
            },
            {
                "due_at": task["due_at"],
                "assignee": "b",
                "estimated_hours": 8,
                "status": "Done",
            },
        ],
    }
    result = rank(project, task)
    assert result.recommended.user_id == "b"
    assert [c.remaining_hours for c in result.candidates] == [8, 5, None]
