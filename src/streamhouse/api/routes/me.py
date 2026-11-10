"""``/me``: the key that asks, whatever its role, and the rate limit it is under."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from streamhouse.api.auth import KEY_ERRORS, Principal, authenticate
from streamhouse.api.context import Ctx
from streamhouse.api.errors import error_responses
from streamhouse.api.keys import Role

router = APIRouter(tags=["me"])


class RateLimit(BaseModel):
    per_minute: int
    burst: int


class Me(BaseModel):
    key_id: str
    role: Role
    subject: str | None
    rate_limit: RateLimit


@router.get("/me", responses=error_responses(*KEY_ERRORS))
def me(ctx: Ctx, principal: Annotated[Principal, Depends(authenticate)]) -> Me:
    """The key's id, role and subject (the holder's pseudonym, the organisation or none)."""
    return Me(
        key_id=principal.key_id,
        role=principal.role,
        subject=principal.subject,
        rate_limit=RateLimit(
            per_minute=ctx.settings.rate_limit_per_minute, burst=ctx.settings.rate_limit_burst
        ),
    )
