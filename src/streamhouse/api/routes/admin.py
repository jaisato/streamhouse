"""``/admin/audit``: the operator reads the newest rows of the audit log and verifies its chain."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from streamhouse.api.audit import VerifyResult
from streamhouse.api.auth import ROLE_ERRORS, Principal, require_role
from streamhouse.api.context import Ctx
from streamhouse.api.errors import ApiError, error_responses

#: How many rows ``GET /admin/audit`` returns at most, and by default.
MAX_AUDIT_ROWS = 500
DEFAULT_AUDIT_ROWS = 100
#: Rows per query of ``POST /admin/audit/verify``: a tenth of the CLI's batch, about 3 MB at the
#: peak of a verification instead of 33, as a request shares the container's memory with others.
VERIFY_BATCH = 1_000
#: Seconds a client is told to wait when a verification is running already.
VERIFY_RETRY_AFTER_S = 5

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
    # Any JSON, not only an object: the API writes objects, but a row edited by hand may hold
    # anything, and that is when the operator most needs to read it.
    details: Any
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


@router.post("/audit/verify", responses=error_responses(*ROLE_ERRORS, "busy"))
def verify(ctx: Ctx, operator: Operator) -> VerifyResult:
    """Walk the whole chain: the rows intact from its start, and where it breaks if it does.

    One verification runs at a time: one asked for while another runs is refused (503 `busy`).
    """
    # Each verification holds a connection and its memory for as long as the chain is long, so
    # they run one at a time and VERIFY_BATCH rows per query.
    if not ctx.verifying.acquire(blocking=False):
        raise ApiError(
            503,
            "busy",
            "a verification of the audit chain is running already; try again later",
            headers={"Retry-After": str(VERIFY_RETRY_AFTER_S)},
        )
    try:
        return ctx.audit.verify(ctx.engine, batch=VERIFY_BATCH)
    finally:
        ctx.verifying.release()
