"""Who is asking: API keys presented as ``Authorization: Bearer``, then the rate limit, then roles.

:func:`authenticate` is the dependency of every route that needs a key and :func:`require_role`
that of a route only some roles may use. A request without a valid key is refused with 401 and
the same answer whatever was wrong with it (no header, another scheme, a malformed, unknown,
revoked or expired key); a 401 is logged by the request's line, never audited. Only a key that
authenticated spends from the rate limit, so a stranger cannot make a bucket. A role refused is
audited (``access.denied``) before the 403 goes out, as is any other refusal of a key that
authenticated (:func:`deny`), and :func:`audit_or_refuse` is how every audited access fails
closed: if the row cannot be written, the request is refused with 503. A change audited in its own
transaction (a grant made or revoked, an export requested) fails closed the same way
(:func:`refused_unless_audited`).
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Annotated, NoReturn
from uuid import UUID

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.exc import SQLAlchemyError

from streamhouse.api.audit import AuditAction, AuditEntry, JsonValue
from streamhouse.api.context import ApiContext, Ctx
from streamhouse.api.errors import ApiError, database_error_fields
from streamhouse.api.keys import AuthFailure, Role
from streamhouse.api.middleware import request_id_of, route_template
from streamhouse.logging import get_logger

#: Seconds a client is told to wait when its access could not be audited.
AUDIT_RETRY_AFTER_S = 5

#: The error codes of a route that needs a key (:func:`authenticate`), for
#: :func:`~streamhouse.api.errors.error_responses`: the key, its rate and in-flight limits, and the
#: database it is looked up in.
KEY_ERRORS = ("unauthorized", "rate_limited", "too_many_in_flight", "database_unavailable")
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


def subject_of(principal: Principal) -> str:
    """The subject of a holder's or a third party's key: the holder's ``driver_pseudo_id`` or the
    organisation's slug, which ``api_keys`` always sets for those roles.

    :class:`RuntimeError` for a key without one (an operator's, or a row the ``CHECK`` of the
    table should have refused): a bug of the caller, never a page or a grant of nobody.
    """
    if principal.subject is None:
        raise RuntimeError(
            f"a {principal.role} key without a subject: the CHECK of api_keys forbids it"
        )
    return principal.subject


def authenticate(
    request: Request,
    ctx: Ctx,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_BEARER)],
) -> Iterator[Principal]:
    """The principal of the request's key: 401 without a valid one, 429 once throttled or full.

    When ``Authorization`` is sent from an IP whose auth-failure bucket is empty, 429
    ``rate_limited`` is raised before inspecting the key. A bad key spends one failure from that
    IP's bucket and raises 401. A valid key checks its per-key token bucket and holds one in-flight
    slot for the whole request lifecycle (``scope="request"``).
    """
    client_ip = request.client.host if request.client is not None else "unknown"
    has_auth = "authorization" in request.headers
    if has_auth:
        ip_decision = ctx.auth_failures.peek(client_ip)
        if not ip_decision.allowed:
            raise ApiError(
                429,
                "rate_limited",
                "too many failed authentication attempts from this address: wait as long as"
                " Retry-After says",
                headers={
                    "Retry-After": str(ip_decision.retry_after_s),
                    "X-RateLimit-Remaining": str(ip_decision.remaining),
                },
            )
    if not has_auth:
        reason: AuthFailure = "missing"
        presented_key_id: str | None = None
        record = None
    elif credentials is None:
        reason = "malformed"
        presented_key_id = None
        record = None
    else:
        checked = ctx.keys.check(credentials.credentials)
        record = checked.record
        reason = checked.failure or "malformed"
        presented_key_id = checked.presented_key_id
    if record is None:
        if has_auth:
            ctx.auth_failures.check(client_ip)
        request.state.auth_failure = reason
        request.state.presented_key_id = presented_key_id
        ctx.metrics.auth_failed(reason)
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
    if not ctx.in_flight.acquire(record.key_id):
        raise ApiError(
            429,
            "too_many_in_flight",
            "this key already has as many requests in flight as it may hold at once",
            headers={"Retry-After": "1"},
        )
    try:
        yield Principal(key_id=record.key_id, role=record.role, subject=record.subject)
    finally:
        ctx.in_flight.release(record.key_id)


def require_role(*roles: Role) -> Callable[..., Principal]:
    """A dependency that lets in the keys of ``roles`` only.

    Any other role gets 403 ``forbidden``, after an ``access.denied`` row with the method, the
    route and the roles it needs; if that row cannot be written, 503 instead.
    """
    allowed = frozenset(roles)
    names = sorted(allowed)
    required: list[JsonValue] = [*names]

    def role_check(
        request: Request,
        ctx: Ctx,
        principal: Annotated[Principal, Depends(authenticate, scope="request")],
    ) -> Principal:
        if principal.role in allowed:
            return principal
        deny(
            request,
            ctx,
            principal,
            f"this route is for the role {' or '.join(names)}",
            details={"required_roles": required},
        )

    return role_check


#: The principal of a ``holder`` key, the dependency of every route of a holder's own.
Holder = Annotated[Principal, Depends(require_role("holder"))]


def deny(
    request: Request,
    ctx: ApiContext,
    principal: Principal,
    reason: str,
    *,
    code: str = "forbidden",
    holder: str | None = None,
    grant_id: UUID | None = None,
    details: Mapping[str, JsonValue],
) -> NoReturn:
    """Refuse ``principal``'s request with 403 ``code`` and ``reason``, once audited.

    The ``access.denied`` row names the method and the route, then ``details``, and ``holder``
    and ``grant_id`` when the refusal concerns a holder's data under a grant; if it cannot be
    written, 503 instead (:func:`audit_or_refuse`).
    """
    entry = ctx.audit.entry(
        AuditAction.ACCESS_DENIED,
        "denied",
        request_id=request_id_of(request),
        actor_key_id=principal.key_id,
        actor_role=principal.role,
        holder=holder,
        grant_id=grant_id,
        details={"method": request.method, "path": route_template(request.scope), **details},
    )
    audit_or_refuse(ctx, entry)
    raise ApiError(403, code, reason)


def audit_or_refuse(ctx: ApiContext, entry: AuditEntry) -> None:
    """Append ``entry`` to the audit log in a transaction of its own, or refuse the request.

    An error of the database (it is down, the chain's lock was not granted in time, or the chain
    refused a row after a stale head) means the access cannot be audited, and an access that
    cannot be audited is not made: 503 ``audit_unavailable`` with ``Retry-After``, the error's
    types and SQLSTATE in the log (``audit_append_failed``,
    :func:`~streamhouse.api.errors.database_error_fields`).
    """
    with _refused_on_error("audit_append_failed", entry.action), ctx.engine.begin() as conn:
        ctx.audit.append(conn, entry)


@contextmanager
def refused_unless_audited(action: str) -> Iterator[None]:
    """Refuse the request with 503 ``audit_unavailable`` if the block's database work fails.

    For a change that a store writes with its audit row in one transaction (``action``: what that
    row records): whatever failed, the change or its row, they rolled back together, so nothing
    was done and the client is told to try again, never that the database alone failed. The log
    says just that, a change that could not be made (``audited_change_failed``), with the error's
    types and SQLSTATE (:func:`~streamhouse.api.errors.database_error_fields`), not that the chain
    refused a row, which it may not have been.
    """
    with _refused_on_error("audited_change_failed", action):
        yield


@contextmanager
def _refused_on_error(event: str, action: str) -> Iterator[None]:
    """503 ``audit_unavailable`` for a database error in the block, logged as ``event``."""
    try:
        yield
    except SQLAlchemyError as error:
        _log.error(event, action=action, **database_error_fields(error))
        raise ApiError(
            503,
            "audit_unavailable",
            "the request could not be audited, so it was refused; try again later",
            headers={"Retry-After": str(AUDIT_RETRY_AFTER_S)},
        ) from error
