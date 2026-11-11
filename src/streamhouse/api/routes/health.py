"""``/health`` (the process answers) and ``/ready`` (its dependencies do): no key, no rate limit."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter
from pydantic import BaseModel

import streamhouse
from streamhouse.api.context import Ctx
from streamhouse.api.errors import ApiError, error_responses

#: Seconds a client is told to wait before asking ``/ready`` again.
READY_RETRY_AFTER_S = 5

router = APIRouter(tags=["health"])


class Health(BaseModel):
    status: Literal["ok"]
    version: str


class Check(BaseModel):
    ok: bool
    detail: str


class Ready(BaseModel):
    status: Literal["ready"]
    checks: dict[str, Check]


# Two routes, so each method has an operation id of its own; the GET one registered first, so a
# 405 at /health answers with its methods. Asynchronous, as it blocks on nothing: it runs on the
# event loop, not in the pool of threads of the synchronous routes, so it still answers while
# /ready and the routes of data hold every thread of the pool.
@router.head("/health")
@router.get("/health")
async def health() -> Health:
    """The process is up. It asks nothing of the database or the store; HEAD answers too."""
    return Health(status="ok", version=streamhouse.__version__)


@router.get("/ready", responses=error_responses("not_ready"))
def ready(ctx: Ctx) -> Ready:
    """Every probe passed within the deadline; otherwise 503 ``not_ready`` with each check.

    Calls at the same time share one execution of each probe (``ctx.readiness``).
    """
    results = ctx.readiness.run()
    checks = {result.name: Check(ok=result.ok, detail=result.detail) for result in results}
    if not all(result.ok for result in results):
        raise ApiError(
            503,
            "not_ready",
            {"checks": {name: check.model_dump() for name, check in checks.items()}},
            headers={"Retry-After": str(READY_RETRY_AFTER_S)},
        )
    return Ready(status="ready", checks=checks)
