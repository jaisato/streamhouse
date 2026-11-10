"""``/admin/audit``: the operator reads the newest rows of the audit log and verifies its chain."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from streamhouse.api.audit import VerifyResult
from streamhouse.api.auth import ROLE_ERRORS, Principal, require_role
from streamhouse.api.context import Ctx
from streamhouse.api.errors import error_responses

#: How many rows ``GET /admin/audit`` returns at most, and by default.
MAX_AUDIT_ROWS = 500
DEFAULT_AUDIT_ROWS = 100

router = APIRouter(prefix="/admin", tags=["admin"])

Operator = Annotated[Principal, Depends(require_role("operator"))]


class AuditRow(BaseModel):
    """A row of the audit log as :meth:`~streamhouse.api.audit.AuditLog.recent` gives it."""

    id: int
    occurred_at: str
    request_id: str | None
    actor_key_id: str | None
    actor_role: str | None
    action: str
    holder: str | None
    grant_id: str | None
    outcome: str
    details: dict[str, Any]
    prev_hash: str
    row_hash: str


@router.get("/audit", responses=error_responses(*ROLE_ERRORS, "invalid_request"))
def audit(
    ctx: Ctx,
    operator: Operator,
    limit: Annotated[int, Query(ge=1, le=MAX_AUDIT_ROWS)] = DEFAULT_AUDIT_ROWS,
) -> list[AuditRow]:
    """The newest ``limit`` rows, newest first, with their hashes in hex."""
    return [AuditRow.model_validate(row) for row in ctx.audit.recent(ctx.engine, limit)]


@router.post("/audit/verify", responses=error_responses(*ROLE_ERRORS))
def verify(ctx: Ctx, operator: Operator) -> VerifyResult:
    """Walk the whole chain: the rows intact from its start, and where it breaks if it does."""
    return ctx.audit.verify(ctx.engine)
