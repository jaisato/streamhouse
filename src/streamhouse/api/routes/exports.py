"""``/me/exports``: a holder takes away a copy of their data as files (Data Act Art. 4(1), GDPR
Art. 20(1)).

The holder asks for an export (``POST``), which waits in the queue until the export worker writes
it (:mod:`streamhouse.api.sharing.export_worker`); asking is audited by the store in the
transaction that queues it, so one that cannot be audited is not queued (503
``audit_unavailable``), and a holder with as many open as the store allows is refused with 409
``too_many_exports``. The holder lists every export they asked for with its state, and looks at
one: once it succeeded, and until it expires, the answer brings its manifest and a link presigned
for each file, made then and never kept, which lives the presigner's time and never past the
export's expiry. Handing them out is audited (``export.url_issued``) before the answer: without
the audit, no link (503). An expired export is a 410 ``export_expired``; another holder's, a 404
like one that does not exist. The holder is always the subject of the key that asks, never a field
of the body, and every answer names them, so none is kept by a cache.

What the OpenAPI document says of these routes is in :mod:`.exports_docs`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Path, Request

from streamhouse.api.audit import AuditAction
from streamhouse.api.auth import (
    ROLE_ERRORS,
    Holder,
    audit_or_refuse,
    refused_unless_audited,
    subject_of,
)
from streamhouse.api.context import Ctx
from streamhouse.api.errors import ApiError, error_responses
from streamhouse.api.middleware import request_id_of
from streamhouse.api.personal import personal_data
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.routes import exports_docs as docs
from streamhouse.api.sharing.export_objects import object_prefix
from streamhouse.api.sharing.exports import ExportJob, ExportQuotaExceeded, TooManyExports

router = APIRouter(prefix="/me", tags=["exports"])


@router.post(
    "/exports",
    status_code=202,
    operation_id="request_export",
    summary=docs.REQUEST_SUMMARY,
    description=docs.REQUEST_DESCRIPTION,
    response_description="La exportación pedida, pendiente.",
    responses=error_responses(
        *ROLE_ERRORS, "too_many_exports", "export_quota_exceeded", "invalid_request"
    ),
    openapi_extra=personal_data(*docs.EXPORTS_LEGAL_BASIS),  # the export names its holder
)
def request_export(
    request: Request, ctx: Ctx, holder: Holder, body: docs.ExportBody
) -> docs.ExportView:
    """Queue the export ``body`` asks for of the key's holder; 409 if open cap or quota is full."""
    try:
        with refused_unless_audited(AuditAction.EXPORT_REQUESTED):
            job = ctx.exports.request(
                subject_of(holder), body, holder, request_id=request_id_of(request)
            )
    except TooManyExports as error:
        raise ApiError(409, "too_many_exports", str(error)) from None
    except ExportQuotaExceeded as error:
        raise ApiError(
            409,
            "export_quota_exceeded",
            str(error),
            headers={"Retry-After": str(error.retry_after_s)},
        ) from None
    return docs.ExportView.of(job, ctx.clock.now())


@router.get(
    "/exports",
    operation_id="list_my_exports",
    summary=docs.LIST_SUMMARY,
    description=docs.LIST_DESCRIPTION,
    response_description="Tus exportaciones, de la más nueva a la más antigua.",
    responses=error_responses(*ROLE_ERRORS),
    openapi_extra=personal_data(*docs.EXPORTS_LEGAL_BASIS),
)
def my_exports(ctx: Ctx, holder: Holder) -> list[docs.ExportView]:
    """Every export the key's holder asked for, newest first, with its state now; no links."""
    now = ctx.clock.now()
    return [docs.ExportView.of(job, now) for job in ctx.exports.for_holder(subject_of(holder))]


@router.get(
    "/exports/{export_id}",
    operation_id="get_my_export",
    summary=docs.GET_SUMMARY,
    description=docs.GET_DESCRIPTION,
    response_description="Tu exportación y, si está lista, los enlaces a sus ficheros.",
    responses=error_responses(*ROLE_ERRORS, "not_found", "export_expired", "invalid_request"),
    openapi_extra=personal_data(*docs.EXPORTS_LEGAL_BASIS),
)
def my_export(
    request: Request,
    ctx: Ctx,
    holder: Holder,
    export_id: Annotated[UUID, Path(description=docs.EXPORT_ID)],
) -> docs.ExportView:
    """The key's holder's export ``export_id``: once succeeded, with its links, audited first."""
    owner = subject_of(holder)
    job = ctx.exports.get(export_id, owner)
    if job is None:
        raise ApiError(404, "not_found", "you have no export with that id")
    now = ctx.clock.now()
    shown = docs.ExportView.of(job, now)
    if shown.status == "expired":
        raise _expired()
    if shown.status != "succeeded":
        return shown
    prefix, files = _own_files(job, owner, ctx.presigner.bucket)
    if job.expires_at is None:
        raise RuntimeError(f"the succeeded export {job.id} has no expiry: a row edited by hand")
    # Whole seconds, never past the export's own expiry: a link outliving it would serve its
    # files until the sweep deletes them.
    left = int((job.expires_at - now).total_seconds())
    if left < 1:
        raise _expired()
    url_expires_at = now + timedelta(seconds=min(ctx.presigner.ttl_s, left))
    entry = ctx.audit.entry(
        AuditAction.EXPORT_URL_ISSUED,
        "allowed",
        request_id=request_id_of(request),
        actor_key_id=holder.key_id,
        actor_role=holder.role,
        holder=owner,
        details={
            "export_id": str(job.id),
            "files": len(files),
            "url_expires_at": utc_text(url_expires_at),
        },
    )
    audit_or_refuse(ctx, entry)
    # Signed after the audit, which may have waited for the lock of the chain: from the clock
    # read now, so that no link outlives what the audit row says.
    expires_in = int((url_expires_at - ctx.clock.now()).total_seconds())
    if expires_in < 1:
        raise _expired()
    links = ctx.presigner.urls(prefix, list(files.values()), expires_in=expires_in)
    by_type = {name: links[filename] for name, filename in files.items()}
    return docs.ExportView.of(job, now, files=by_type, url_expires_at=url_expires_at)


def _expired() -> ApiError:
    return ApiError(410, "export_expired", "the export expired: ask for another")


def _own_files(job: ExportJob, owner: str, bucket: str) -> tuple[str, dict[str, str]]:
    """The prefix of ``job``'s files and the file of each type, by type, once checked to be the
    export's own.

    Its prefix is that of its attempt in ``bucket`` under ``owner`` and its id, and each name is
    ``<type>.<format>`` for each type it holds. Anything else is a row edited by hand:
    :class:`RuntimeError` (an internal error, logged), never a link to it.
    """
    expected = object_prefix(bucket, owner, job.id, job.attempts)
    types = (job.manifest or {}).get("types")
    files = {name: entry.get("object") for name, entry in (types or {}).items()}
    if job.object_prefix != expected or files != {
        name: f"{name}.{job.format}" for name in job.record_types
    }:
        raise RuntimeError(f"the succeeded export {job.id} is not where its files are")
    return expected, files
