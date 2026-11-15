"""``/me/grants`` and ``/grants``: a holder grants an organisation access to some of their data,
and the organisation reads it under the grant (Data Act Art. 5 and 6).

The holder makes a grant (``POST /me/grants``), lists every one they made with its state and
revokes one at once (``DELETE``); making and revoking are audited by the store in the transaction
that writes them, so one that cannot be audited is not done (503 ``audit_unavailable``). The
holder is always the subject of the key that asks, never a field of the body.

The organisation (the subject of its ``third_party`` keys) lists the grants in force made to it
and reads, under one, the holder's records and sessions with the parameters, formats and cut of
the holder's own routes, down the same path (:func:`.data.serve_records`). Every request reads the
grant again, with the store's lookup that only finds it if it was made to that organisation and
is in force, and looks for it once more after the page is written and before it is audited: the
grant is checked right before each page is handed over, and a revocation holds from the moment it
is committed. That last look is outside the transaction that audits the revocation, so a read
whose check arrives while the revocation is being committed (a few milliseconds) still goes out,
and its audit row comes after the revocation's. A grant that is another's, revoked, expired or
unknown is a 404, the four alike and unaudited, so the organisation learns nothing of a grant that
is not its own. The holder of the page is the grant's.
A type the grant does not cover is a 403 ``out_of_scope``, audited as a refusal with the grant,
its holder and the type asked for. The grant's ``data_since`` bounds every page of a walk, and the
walk's cursors are good for that grant alone. Each page is audited as ``grant.data.read``.

What the OpenAPI document says of these routes is in :mod:`.grants_docs`.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Path, Query, Request
from pydantic import AwareDatetime
from starlette.responses import Response

from streamhouse.api.audit import AuditAction
from streamhouse.api.auth import (
    ROLE_ERRORS,
    Holder,
    Principal,
    deny,
    refused_unless_audited,
    require_role,
    subject_of,
)
from streamhouse.api.context import ApiContext, Ctx
from streamhouse.api.errors import ApiError, error_responses
from streamhouse.api.middleware import request_id_of
from streamhouse.api.personal import legal_basis_only, personal_data
from streamhouse.api.portability.cursor import Freshness
from streamhouse.api.portability.formats import Format
from streamhouse.api.portability.records import SESSIONS
from streamhouse.api.routes import data_docs
from streamhouse.api.routes import grants_docs as docs
from streamhouse.api.routes.data import (
    PAGE_ERRORS,
    CursorParam,
    FormatParam,
    FreshnessParam,
    LimitParam,
    RecordTypeName,
    page_params,
    serve_records,
)
from streamhouse.api.sharing.grants import Grant, GrantQuotaExceeded

#: The error codes of a page read under a grant: a holder's page's, a grant that is not there and
#: a type out of its scope.
GRANTED_PAGE_ERRORS = (*PAGE_ERRORS, "not_found", "out_of_scope")
#: What a third party is told of a grant that is not its own in force, whatever the reason.
_NO_SUCH_GRANT = "no grant to you in force has that id"

router = APIRouter(tags=["grants"])

ThirdParty = Annotated[Principal, Depends(require_role("third_party"))]


# --- the holder -------------------------------------------------------------------------------


@router.post(
    "/me/grants",
    status_code=201,
    operation_id="create_grant",
    summary=docs.CREATE_SUMMARY,
    description=docs.CREATE_DESCRIPTION,
    response_description="La concesión hecha, vigente.",
    responses=error_responses(*ROLE_ERRORS, "grant_quota_exceeded", "invalid_request"),
    openapi_extra=personal_data(*docs.GRANTING_LEGAL_BASIS),  # the grant names its holder
)
def create_grant(
    request: Request, ctx: Ctx, holder: Holder, body: docs.GrantBody
) -> docs.GrantView:
    """Grant ``body.grantee`` what ``body`` says of the key's holder's data; 422 for an expiry not
    after now or beyond the longest grant, which only the clock can tell."""
    try:
        with refused_unless_audited(AuditAction.GRANT_CREATED):
            made = ctx.grants.create(
                subject_of(holder), body, holder, request_id=request_id_of(request)
            )
    except ValueError as error:
        problem = {"type": "value_error", "loc": ["body", "expires_at"], "msg": str(error)}
        raise ApiError(422, "invalid_request", [problem]) from None
    except GrantQuotaExceeded as error:
        raise ApiError(
            409,
            "grant_quota_exceeded",
            str(error),
            headers={"Retry-After": str(error.retry_after_s)},
        ) from None
    return docs.GrantView.of(made, ctx.clock.now())


@router.get(
    "/me/grants",
    operation_id="list_my_grants",
    summary=docs.MY_GRANTS_SUMMARY,
    description=docs.MY_GRANTS_DESCRIPTION,
    response_description="Tus concesiones, de la más nueva a la más antigua.",
    responses=error_responses(*ROLE_ERRORS),
    openapi_extra=personal_data(*docs.MY_GRANTS_LEGAL_BASIS),
)
def my_grants(ctx: Ctx, holder: Holder) -> list[docs.GrantView]:
    """Every grant the key's holder made, ended ones too, newest first, with its state now."""
    now = ctx.clock.now()
    return [docs.GrantView.of(made, now) for made in ctx.grants.for_holder(subject_of(holder))]


@router.delete(
    "/me/grants/{grant_id}",
    status_code=204,
    response_class=Response,
    operation_id="revoke_grant",
    summary=docs.REVOKE_SUMMARY,
    description=docs.REVOKE_DESCRIPTION,
    response_description="La concesión ha terminado: revocada ahora, o ya antes.",
    responses=error_responses(*ROLE_ERRORS, "not_found", "invalid_request"),
    openapi_extra=legal_basis_only(*docs.GRANTING_LEGAL_BASIS),  # no body: nothing to cache
)
def revoke_grant(
    request: Request,
    ctx: Ctx,
    holder: Holder,
    grant_id: Annotated[UUID, Path(description=docs.MY_GRANT_ID)],
) -> Response:
    """End the key's holder's grant ``grant_id`` now; 404 if they have none with that id."""
    with refused_unless_audited(AuditAction.GRANT_REVOKED):
        revoked = ctx.grants.revoke(
            grant_id, subject_of(holder), holder, request_id=request_id_of(request)
        )
    if revoked is None:
        raise ApiError(404, "not_found", "you have no grant with that id")
    return Response(status_code=204)


# --- the third party --------------------------------------------------------------------------


@router.get(
    "/grants",
    operation_id="list_received_grants",
    summary=docs.RECEIVED_SUMMARY,
    description=docs.RECEIVED_DESCRIPTION,
    response_description="Las concesiones vigentes hechas a tu organización.",
    responses=error_responses(*ROLE_ERRORS),
    openapi_extra=personal_data(*docs.RECEIVED_GRANTS_LEGAL_BASIS),  # each names its holder
)
def received_grants(ctx: Ctx, third_party: ThirdParty) -> list[docs.GrantView]:
    """The grants in force made to the key's organisation, newest first."""
    now = ctx.clock.now()
    received = ctx.grants.for_grantee(subject_of(third_party), now)
    return [docs.GrantView.of(made, now) for made in received]


_GRANT_ID = Annotated[UUID, Path(description=docs.GRANT_ID)]


@router.get(
    "/grants/{grant_id}/data",
    operation_id="list_granted_records",
    summary=docs.GRANTED_RECORDS_SUMMARY,
    description=docs.GRANTED_RECORDS_DESCRIPTION,
    responses={
        200: data_docs.page_response("los registros del titular"),
        **error_responses(*GRANTED_PAGE_ERRORS),
    },
    openapi_extra=personal_data(*docs.GRANTED_DATA_LEGAL_BASIS),
)
def granted_records(
    request: Request,
    ctx: Ctx,
    third_party: ThirdParty,
    grant_id: _GRANT_ID,
    record_type: Annotated[
        RecordTypeName, Query(alias="type", description=docs.GRANTED_RECORD_TYPE)
    ],
    fmt: FormatParam = None,
    freshness: FreshnessParam = "settled",
    cursor: CursorParam = None,
    limit: LimitParam = None,
    since: Annotated[AwareDatetime | None, Query(description=docs.GRANTED_RECORDS_SINCE)] = None,
    until: Annotated[AwareDatetime | None, Query(description=docs.GRANTED_RECORDS_UNTIL)] = None,
) -> Response:
    """A page of the records of ``type`` of the holder of the grant ``grant_id``."""
    return _serve_granted(
        request,
        ctx,
        third_party,
        grant_id,
        record_type,
        fmt=fmt,
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
    )


@router.get(
    "/grants/{grant_id}/sessions",
    operation_id="list_granted_sessions",
    summary=docs.GRANTED_SESSIONS_SUMMARY,
    description=docs.GRANTED_SESSIONS_DESCRIPTION,
    responses={
        200: data_docs.page_response("las sesiones del titular"),
        **error_responses(*GRANTED_PAGE_ERRORS),
    },
    openapi_extra=personal_data(*docs.GRANTED_DATA_LEGAL_BASIS),
)
def granted_sessions(
    request: Request,
    ctx: Ctx,
    third_party: ThirdParty,
    grant_id: _GRANT_ID,
    fmt: FormatParam = None,
    freshness: FreshnessParam = "settled",
    cursor: CursorParam = None,
    limit: LimitParam = None,
    since: Annotated[AwareDatetime | None, Query(description=docs.GRANTED_SESSIONS_SINCE)] = None,
    until: Annotated[AwareDatetime | None, Query(description=docs.GRANTED_SESSIONS_UNTIL)] = None,
) -> Response:
    """A page of the sessions of the holder of the grant ``grant_id``."""
    return _serve_granted(
        request,
        ctx,
        third_party,
        grant_id,
        SESSIONS,
        fmt=fmt,
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
    )


def _serve_granted(
    request: Request,
    ctx: ApiContext,
    third_party: Principal,
    grant_id: UUID,
    record_type: str,
    *,
    fmt: Format | None,
    freshness: Freshness,
    cursor: str | None,
    limit: int | None,
    since: datetime | None,
    until: datetime | None,
) -> Response:
    """The page of ``record_type`` under the grant ``grant_id`` of the key's organisation.

    404 unless the grant is the organisation's and in force now, read afresh; 403 ``out_of_scope``,
    audited, if it does not cover ``record_type``; then the holder's page, as the grant bounds it.
    The grant is looked for once more after the page is written and before it is audited: if it
    ended meanwhile (revoked, or expired by then), the same 404, with no page and no audit row.
    """
    grant = _in_force(ctx, third_party, grant_id)
    if record_type not in grant.scope:
        deny(
            request,
            ctx,
            third_party,
            f"the grant does not cover {record_type}",
            code="out_of_scope",
            holder=grant.holder,
            grant_id=grant.id,
            details={"type": record_type},
        )
    params = page_params(
        request,
        fmt=fmt,
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
    )

    def still_in_force() -> None:
        _in_force(ctx, third_party, grant.id)

    return serve_records(
        ctx,
        grant.holder,
        record_type,
        params,
        actor=third_party,
        grant_id=grant.id,
        data_since=grant.data_since,
        recheck=still_in_force,
    )


def _in_force(ctx: ApiContext, third_party: Principal, grant_id: UUID) -> Grant:
    """The grant ``grant_id`` made to the key's organisation, if in force now; 404 otherwise,
    the same whether it is another's, revoked, expired or unknown, and unaudited."""
    grant = ctx.grants.get_active(grant_id, subject_of(third_party), ctx.clock.now())
    if grant is None:
        raise ApiError(404, "not_found", _NO_SUCH_GRANT)
    return grant
