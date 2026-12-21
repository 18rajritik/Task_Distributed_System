"""Redis-backed WebSocket dashboard stream with bounded client buffers."""

import asyncio
import json
import logging
from datetime import datetime
from secrets import compare_digest
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, status
from pydantic import SecretStr
from redis.exceptions import RedisError

from ..models.event import DashboardEvent
from ..services.event_service import EVENT_CHANNEL, EventService
from ..services.metrics_service import MetricsService

logger = logging.getLogger(__name__)
router = APIRouter(tags=["monitoring"])
CLIENT_QUEUE_SIZE = 100
SEND_TIMEOUT_SECONDS = 10
KEEPALIVE_SECONDS = 20
TEAM_PRESENCE_TTL = 35
COLLAB_TTL = 8
COLLAB_RATE_LIMIT = 12


def _auth_ok(websocket: WebSocket, configured: SecretStr | None) -> bool:
    if configured is None:
        return True
    expected = configured.get_secret_value()
    supplied = websocket.cookies.get("taskgrid_ws_token") or websocket.query_params.get(
        "token"
    )
    return supplied is not None and compare_digest(supplied, expected)


def _since(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        if " " in value:
            split_at = value.rfind(" ")
            if split_at > 10:
                value = value[:split_at] + "+" + value[split_at + 1 :]
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("since must be an ISO 8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("since must include a UTC offset")
    return parsed


async def _enqueue(queue: asyncio.Queue[dict[str, Any]], item: dict[str, Any]) -> None:
    if queue.full():
        try:
            queue.get_nowait()
            queue.task_done()
        except asyncio.QueueEmpty:
            pass
    await queue.put(item)


def _team_session(websocket: WebSocket, db) -> dict | None:
    token = websocket.cookies.get("taskgrid-team-session") or websocket.query_params.get("token")
    if not token:
        return None
    session = db.team_sessions.find_one({"_id": __import__("hashlib").sha256(token.encode()).hexdigest(), "expires_at": {"$gt": __import__("datetime").datetime.now(__import__("datetime").timezone.utc)}})
    if not session:
        return None
    return db.team_users.find_one({"_id": session["user_id"]})


def _presence_snapshot(redis_client, project_id: str) -> list[dict[str, str]]:
    result = []
    for key in redis_client.scan_iter(match=f"taskgrid:presence:{project_id}:*"):
        raw = key.decode() if isinstance(key, bytes) else key
        member_id = raw.rsplit(":", 1)[-1]
        value = redis_client.get(key)
        if value:
            result.append({"member_id": member_id, "last_seen": value.decode() if isinstance(value, bytes) else str(value)})
    return result


def _collaboration_snapshot(redis_client, project_id: str) -> list[dict[str, str]]:
    result = []
    for key in redis_client.scan_iter(match=f"taskgrid:collab:{project_id}:*"):
        raw = key.decode() if isinstance(key, bytes) else key
        parts = raw.split(":", 5)
        if len(parts) != 6:
            continue
        value = redis_client.get(key)
        if value:
            result.append({"kind": parts[3], "member_id": parts[4], "target": parts[5], "last_seen": value.decode() if isinstance(value, bytes) else str(value)})
    return result


@router.websocket("/ws/team/{project_id}")
async def team_presence(websocket: WebSocket, project_id: str) -> None:
    resources = websocket.app.state.resources
    if resources is None:
        await websocket.close(code=status.WS_1013_TRY_AGAIN_LATER, reason="Unavailable")
        return
    actor = await asyncio.to_thread(_team_session, websocket, resources.database)
    row = await asyncio.to_thread(resources.database.team_projects.find_one, {"_id": project_id, "members.user_id": actor.get("_id") if actor else None})
    if not actor or not row:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Project membership required")
        return
    member = next((item for item in row.get("members", []) if item.get("user_id") == actor["_id"]), None)
    member_id = member.get("member_id") or member.get("user_id")
    key = f"taskgrid:presence:{project_id}:{member_id}"
    channel = f"taskgrid:team:presence:{project_id}"
    await websocket.accept()
    try:
        while True:
            now = datetime.now().astimezone().isoformat()
            await asyncio.to_thread(resources.redis.setex, key, TEAM_PRESENCE_TTL, now)
            snapshot = await asyncio.to_thread(_presence_snapshot, resources.redis, project_id)
            await websocket.send_json({"event_id": f"presence:{project_id}:{now}", "event_type": "presence.snapshot", "project_id": project_id, "members": snapshot})
            collab = await asyncio.to_thread(_collaboration_snapshot, resources.redis, project_id)
            await websocket.send_json({"event_id": f"collaboration:{project_id}:{now}", "event_type": "collaboration.snapshot", "project_id": project_id, "items": collab})
            await asyncio.to_thread(resources.redis.publish, channel, json.dumps({"event_type": "presence.updated", "project_id": project_id, "member_id": member_id, "last_seen": now}))
            try:
                message = await asyncio.wait_for(websocket.receive_text(), timeout=10)
                if message:
                    await asyncio.to_thread(resources.redis.setex, key, TEAM_PRESENCE_TTL, now)
                    try:
                        payload = json.loads(message)
                    except (TypeError, ValueError):
                        payload = {}
                    kind = payload.get("kind")
                    target = str(payload.get("target", ""))[:160]
                    if kind in {"viewing", "editing", "typing"} and target:
                        rate_key = f"taskgrid:collab-rate:{project_id}:{member_id}"
                        allowed = await asyncio.to_thread(resources.redis.incr, rate_key)
                        if allowed == 1:
                            await asyncio.to_thread(resources.redis.expire, rate_key, 1)
                        if allowed <= COLLAB_RATE_LIMIT:
                            collab_key = f"taskgrid:collab:{project_id}:{kind}:{member_id}:{target}"
                            await asyncio.to_thread(resources.redis.setex, collab_key, COLLAB_TTL, now)
                            await asyncio.to_thread(resources.redis.publish, channel, json.dumps({"event_type": "collaboration.updated", "project_id": project_id, "kind": kind, "member_id": member_id, "target": target, "last_seen": now}))
            except TimeoutError:
                pass
            fresh = await asyncio.to_thread(_team_session, websocket, resources.database)
            if not fresh or not await asyncio.to_thread(resources.database.team_projects.find_one, {"_id": project_id, "members.user_id": fresh["_id"]}):
                await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Session or membership expired")
                return
    except WebSocketDisconnect:
        pass
    finally:
        try:
            await asyncio.to_thread(resources.redis.delete, key)
            await asyncio.to_thread(resources.redis.publish, channel, json.dumps({"event_type": "presence.left", "project_id": project_id, "member_id": member_id}))
        except (RedisError, OSError):
            pass


@router.websocket("/ws/monitor")
async def monitor(websocket: WebSocket) -> None:
    settings = websocket.app.state.settings
    origin = websocket.headers.get("origin")
    if origin is not None and origin not in settings.cors_origins:
        await websocket.close(
            code=status.WS_1008_POLICY_VIOLATION, reason="Origin is not allowed"
        )
        return
    if not _auth_ok(websocket, settings.websocket_auth_token):
        await websocket.close(
            code=status.WS_1008_POLICY_VIOLATION, reason="Authentication required"
        )
        return
    try:
        since = _since(websocket.query_params.get("since"))
    except ValueError:
        await websocket.close(
            code=status.WS_1008_POLICY_VIOLATION, reason="Invalid since cursor"
        )
        return

    resources = websocket.app.state.resources
    if resources is None:
        await websocket.close(
            code=status.WS_1013_TRY_AGAIN_LATER, reason="Monitoring unavailable"
        )
        return
    await websocket.accept()
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=CLIENT_QUEUE_SIZE)
    pubsub = None
    try:
        pubsub = resources.redis.pubsub(ignore_subscribe_messages=True)
        await asyncio.to_thread(pubsub.subscribe, EVENT_CHANNEL)
        events = EventService(resources.database, resources.redis)
        replay_truncated = False
        if since is not None:
            replay = await asyncio.to_thread(
                events.since, since, limit=CLIENT_QUEUE_SIZE
            )
            replay_truncated = len(replay) >= CLIENT_QUEUE_SIZE
            if not replay_truncated:
                for event in replay:
                    await _enqueue(queue, event.model_dump(mode="json"))

        snapshot = await asyncio.to_thread(
            MetricsService(resources.database, settings.worker_timeout_seconds).snapshot
        )
        await _enqueue(
            queue,
            DashboardEvent(
                event_type="metrics.updated",
                timestamp=snapshot.created_at,
                data={
                    "snapshot": snapshot.model_dump(mode="json"),
                    "resync": True,
                    "replay_truncated": replay_truncated,
                },
            ).model_dump(mode="json"),
        )

        async def read_pubsub() -> None:
            retry = 1
            last_keepalive = asyncio.get_running_loop().time()
            while True:
                try:
                    message = await asyncio.to_thread(
                        pubsub.get_message,
                        ignore_subscribe_messages=True,
                        timeout=1,
                    )
                    if message and message.get("type") == "message":
                        raw = message.get("data")
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8")
                        event = DashboardEvent.model_validate_json(raw)
                        await _enqueue(queue, event.model_dump(mode="json"))
                    retry = 1
                except (RedisError, OSError, ValueError, TypeError):
                    logger.warning(
                        "Redis dashboard subscription interrupted", exc_info=True
                    )
                    try:
                        snapshot = await asyncio.to_thread(
                            MetricsService(
                                resources.database, settings.worker_timeout_seconds
                            ).snapshot
                        )
                        await _enqueue(
                            queue,
                            DashboardEvent(
                                event_type="metrics.updated",
                                timestamp=snapshot.created_at,
                                data={
                                    "snapshot": snapshot.model_dump(mode="json"),
                                    "resync": True,
                                },
                            ).model_dump(mode="json"),
                        )
                    except Exception:
                        logger.warning(
                            "MongoDB dashboard resynchronization failed", exc_info=True
                        )
                    await asyncio.sleep(retry)
                    retry = min(retry * 2, 15)
                    try:
                        await asyncio.to_thread(pubsub.subscribe, EVENT_CHANNEL)
                    except RedisError:
                        continue
                now = asyncio.get_running_loop().time()
                if now - last_keepalive >= KEEPALIVE_SECONDS:
                    snapshot = await asyncio.to_thread(
                        MetricsService(
                            resources.database, settings.worker_timeout_seconds
                        ).snapshot
                    )
                    await _enqueue(
                        queue,
                        DashboardEvent(
                            event_type="metrics.updated",
                            timestamp=snapshot.created_at,
                            data={
                                "snapshot": snapshot.model_dump(mode="json"),
                                "keepalive": True,
                            },
                        ).model_dump(mode="json"),
                    )
                    last_keepalive = now

        async def send_messages() -> None:
            while True:
                item = await queue.get()
                try:
                    await asyncio.wait_for(
                        websocket.send_json(item), timeout=SEND_TIMEOUT_SECONDS
                    )
                finally:
                    queue.task_done()

        reader = asyncio.create_task(read_pubsub())
        sender = asyncio.create_task(send_messages())
        try:
            done, pending = await asyncio.wait(
                {reader, sender}, return_when=asyncio.FIRST_EXCEPTION
            )
            for task in pending:
                task.cancel()
            for task in done:
                task.result()
        finally:
            for task in (reader, sender):
                if not task.done():
                    task.cancel()
            await asyncio.gather(reader, sender, return_exceptions=True)
    except WebSocketDisconnect:
        logger.debug("Monitoring client disconnected")
    except (TimeoutError, RedisError, OSError):
        logger.info("Monitoring connection closed after transport failure")
        try:
            await websocket.close(code=status.WS_1013_TRY_AGAIN_LATER)
        except RuntimeError:
            pass
    finally:
        try:
            if pubsub is not None:
                await asyncio.to_thread(pubsub.close)
        except (RedisError, OSError):
            pass
