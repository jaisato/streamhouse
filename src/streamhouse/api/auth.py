"""Who is asking: API keys presented as ``Authorization: Bearer``, then the rate limit, then roles.

:func:`authenticate` is the dependency of every route that needs a key and :func:`require_role`
that of a route only some roles may use. A request without a valid key is refused with 401 and
the same answer whatever was wrong with it (no header, another scheme, a malformed, unknown,
revoked or expired key); a 401 is logged by the request's line, never audited. Only a key that
authenticated spends from the rate limit, so a stranger cannot make a bucket. A role refused is
audited (``access.denied``) before the 403 goes out, and :func:`audit_or_refuse` is how every
audited access fails closed: if the row cannot be written, the request is refused with 503.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.exc import SQLAlchemyError

from streamhouse.api.audit import AuditAction, AuditEntry, JsonValue
from streamhouse.api.context import ApiContext, Ctx
from streamhouse.api.errors import ApiError, database_error_fields
from streamhouse.api.keys import Role
from streamhouse.api.middleware import request_id_of, route_template
from streamhouse.logging import get_logger

#: Seconds a client is told to wait when its access could not be audited.
AUDIT_RETRY_AFTER_S = 5

#: The error codes of a route that needs a key (:func:`authenticate`), for
#: :func:`~streamhouse.api.errors.error_responses`: the key, its rate limit and the database it is
#: looked up in.
KEY_ERRORS = ("unauthorized", "rate_limited", "database_unavailable")
#: Those of a route only some roles may use (:func:`require_role`): a refusal, and its audit.
ROLE_ERRORS = (*KEY_ERRORS, "forbidden", "audit_unavailable")

#: Parses the header; refusing is :func:`authenticate`'s job, so the answer is always the same.
_BEARER = HTTPBearer(
    auto_error=False,
    description="Una clave de API, tal como la imprime `streamhouse api keys create`.",
)
_UNAUTHORIZED = "a valid API key is required: Authorization: Bearer <key>"

_log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Principal:
    """The key a request authenticated with: its id, role and subject (``None``: an operator)."""

    key_id: str
    role: Role
    subject: str | None


def authenticate(
    request: Request,
    ctx: Ctx,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_BEARER)],
) -> Principal:
    """The principal of the request's key: 401 without a valid one, 429 once it spent its limit.

    ``bearer`` is matched in any case. The 429 says when to come back (``Retry-After``, whole
    seconds) and what is left (``X-RateLimit-Remaining``, 0).
    """
    record = None if credentials is None else ctx.keys.authenticate(credentials.credentials)
    if record is None:
        raise ApiError(401, "unauthorized", _UNAUTHORIZED, headers={"WWW-Authenticate": "Bearer"})
    request.state.key_id = record.key_id
    decision = ctx.limiter.check(record.key_id)
    if not decision.allowed:
        raise ApiError(
            429,
            "rate_limited",
            "this key made too many requests: wait as long as Retry-After says",
            headers={
                "Retry-After": str(decision.retry_after_s),
                "X-RateLimit-Remaining": str(decision.remaining),
            },
        )
    return Principal(key_id=record.key_id, role=record.role, subject=record.subject)


def require_role(*roles: Role) -> Callable[..., Principal]:
    """A dependency that lets in the keys of ``roles`` only.

    Any other role gets 403 ``forbidden``, after an ``access.denied`` row with the method, the
    route and the roles it needs; if that row cannot be written, 503 instead.
    """
    allowed = frozenset(roles)
    names = sorted(allowed)
    required: list[JsonValue] = [*names]

    def role_check(
        request: Request, ctx: Ctx, principal: Annotated[Principal, Depends(authenticate)]
    ) -> Principal:
        if principal.role in allowed:
            return principal
        entry = ctx.audit.entry(
            AuditAction.ACCESS_DENIED,
            "denied",
            request_id=request_id_of(request),
            actor_key_id=principal.key_id,
            actor_role=principal.role,
            details={
                "method": request.method,
                "path": route_template(request.scope),
                "required_roles": required,
            },
        )
        audit_or_refuse(ctx, entry)
        raise ApiError(403, "forbidden", f"this route is for the role {' or '.join(names)}")

    return role_check


def audit_or_refuse(ctx: ApiContext, entry: AuditEntry) -> None:
    """Append ``entry`` to the audit log in a transaction of its own, or refuse the request.

    An error of the database (it is down, the chain's lock was not granted in time, or the chain
    refused a row after a stale head) means the access cannot be audited, and an access that
    cannot be audited is not made: 503 ``audit_unavailable`` with ``Retry-After``, the error's
    types and SQLSTATE in the log (:func:`~streamhouse.api.errors.database_error_fields`).
    """
    try:
        with ctx.engine.begin() as conn:
            ctx.audit.append(conn, entry)
    except SQLAlchemyError as error:
        _log.error("audit_append_failed", action=entry.action, **database_error_fields(error))
        raise ApiError(
            503,
            "audit_unavailable",
            "the request could not be audited, so it was refused; try again later",
            headers={"Retry-After": str(AUDIT_RETRY_AFTER_S)},
        ) from error
