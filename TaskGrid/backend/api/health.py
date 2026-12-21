"""Process liveness and dependency readiness probes."""

from typing import Literal

from fastapi import APIRouter, Response
from pydantic import BaseModel

from ..dependencies import ResourcesDependency

router = APIRouter(tags=["health"])


class Liveness(BaseModel):
    status: Literal["ok"] = "ok"


class Readiness(BaseModel):
    status: Literal["healthy", "unavailable"]
    dependencies: dict[str, Literal["up", "down"]]


@router.get("/")
def service_root() -> dict[str, str]:
    """Return a lightweight response for platform probes and humans."""

    return {"status": "ok", "service": "TaskGrid API"}


@router.get("/health/live")
def liveness() -> Liveness:
    return Liveness()


@router.get("/health", responses={503: {"model": Readiness}})
@router.get("/health/ready", responses={503: {"model": Readiness}})
def readiness(response: Response, pools: ResourcesDependency) -> Readiness:
    mongodb = pools.check_mongodb()
    redis = pools.check_redis()
    ready = mongodb and redis
    if not ready:
        response.status_code = 503
    return Readiness(
        status="healthy" if ready else "unavailable",
        dependencies={
            "mongodb": "up" if mongodb else "down",
            "redis": "up" if redis else "down",
        },
    )
