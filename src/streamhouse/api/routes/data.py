"""``/me/data``, ``/me/sessions`` and ``/me/data/schema``: a holder reads their own data.

The access of the EU Data Act (Art. 4(1)) and the GDPR (Art. 15 and 20(1)): the holder's records
of each type and their sessions, a page at a time, as JSON, NDJSON, CSV or Parquet
(:mod:`~streamhouse.api.portability.formats`), and the JSON Schema of each kind, which is what a
client needs to read them (:mod:`~streamhouse.api.portability.schema`). What the OpenAPI document
says of them is in :mod:`.data_docs`.

The holder is always the subject of the key that asks: no parameter and no cursor names one. A
page cuts at ``as_of``: the clock minus the settling time when settled, the clock when live, and
the cursor's on every page after the first, so a walk never moves its cut. Each page is read and
written whole on a slot of the DuckDB pool, and its rows are let go before the slot is: the rows
being read and the bodies being written are never more than the slots. A body written waits for
its audit in its thread, so at most ``request_threads`` of them, and is then sent by the event
loop once the route has returned it: bodies waiting to be sent to slow clients are bounded by the
open connections (uvicorn sets no ``limit_concurrency``), not by the threads. With every slot
taken for the pool's wait, 503 ``busy``, never a queue, and with a lakehouse that does not answer
(no table yet, a file gone, a connection that cannot be set up), 503 ``lakehouse_unavailable``,
never an empty page, which would say the holder has no data. The store is asked first through
httpfs, which gives up within seconds: a store already down when the page starts never reaches
delta-kernel and its minute of retries. One that goes down, or that lists but stops serving
files, after that question still holds the slot for that minute. Any other error is a bug, a
500. Once the slot is given back, the read is audited (``data.read``, ``sessions.read`` or, under
a grant, ``grant.data.read``) with its exact number of rows, the bounds it was asked for and the
keys of its first and last row, and only then is the answer sent: a page that cannot be audited is
refused with 503 and no data, and one that cannot be written leaves no row. The two routes of
pages are marked as ones with personal data (:mod:`streamhouse.api.personal`), so no cache keeps
their answers; the schema holds none and only states the legal basis of what it gives.

:func:`serve_records` is that whole path for any reader: the holder's routes here, and a third
party's under a grant (:mod:`.grants`), whose pages start no earlier than the grant's
``data_since`` and whose cursors continue no other walk.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Annotated, Literal, get_args
from uuid import UUID

import duckdb
import pyarrow as pa
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime
from starlette.responses import Response

from streamhouse.api.audit import AuditAction, JsonValue
from streamhouse.api.auth import (
    KEY_ERRORS,
    ROLE_ERRORS,
    Principal,
    audit_or_refuse,
    authenticate,
    require_role,
    subject_of,
)
from streamhouse.api.context import ApiContext, Ctx
from streamhouse.api.error_text import log_fields
from streamhouse.api.errors import ApiError, error_responses
from streamhouse.api.middleware import request_id_of
from streamhouse.api.personal import legal_basis_only, personal_data
from streamhouse.api.portability.cursor import Freshness, InvalidCursor, decode
from streamhouse.api.portability.duckpool import PoolBusy
from streamhouse.api.portability.formats import Format, negotiate, render
from streamhouse.api.portability.query import (
    RECORD_KEY,
    SESSION_KEY,
    Page,
    fetch_page,
    fetch_sessions_page,
)
from streamhouse.api.portability.records import RECORD_SPECS, SESSIONS, RecordType
from streamhouse.api.portability.schema import record_schema, sessions_schema
from streamhouse.api.portability.sources import check_reachable, relation_sql
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.routes import data_docs as docs
from streamhouse.api.security import LABEL_CURSOR, derive_subkey
from streamhouse.lakehouse.duck import DuckDBSetupError
from streamhouse.logging import get_logger

#: Seconds a client is told to wait when every slot of DuckDB stayed taken.
BUSY_RETRY_AFTER_S = 2
#: Seconds a client is told to wait when the lakehouse did not answer.
LAKEHOUSE_RETRY_AFTER_S = 5
#: The error codes of a route that answers with a page of a holder's data.
PAGE_ERRORS = (
    *ROLE_ERRORS,
    "invalid_request",
    "invalid_cursor",
    "not_acceptable",
    "busy",
    "lakehouse_unavailable",
)
#: The values of :class:`~streamhouse.api.portability.records.RecordType`, spelt for the parameter
#: ``type`` (a test keeps them equal): as a ``Literal`` the document shows them in the parameter,
#: where an enumeration would add a schema of its own, described by its docstring.
RecordTypeName = Literal["meter_values", "session_started", "session_ended", "payment_receipts"]
#: What ``/me/data/schema`` describes: each record type and the sessions.
SchemaTypeName = Literal[RecordTypeName, "sessions"]
SCHEMA_TYPES: tuple[str, ...] = get_args(SchemaTypeName)
router = APIRouter(prefix="/me", tags=["data"])

Holder = Annotated[Principal, Depends(require_role("holder"))]

_log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class PageParams:
    """What a request asks of a page, besides whose and which data it is.

    ``format`` wins over ``accept`` (the request's ``Accept``); ``limit`` ``None`` is the default
    page size of the settings; ``since`` and ``until`` bound the time of a record, or the start of
    a session, as ``[since, until)``; ``cursor`` is the text a page gave for the next one.
    ``request_id`` goes into the audit row of the page.
    """

    format: Format | None = None
    accept: str | None = None
    freshness: Freshness = "settled"
    cursor: str | None = None
    limit: int | None = None
    since: datetime | None = None
    until: datetime | None = None
    request_id: str | None = None


def serve_records(
    ctx: ApiContext,
    principal_holder: str,
    record_type: str,
    params: PageParams,
    *,
    actor: Principal,
    grant_id: UUID | None = None,
    data_since: date | None = None,
    recheck: Callable[[], None] | None = None,
) -> Response:
    """The page ``params`` ask for of ``principal_holder``'s ``record_type``, once audited.

    ``record_type`` is a :class:`~streamhouse.api.portability.records.RecordType` or
    :data:`~streamhouse.api.portability.records.SESSIONS` (:class:`ValueError` otherwise: a bug of
    the caller). ``actor`` is the key that reads: the holder's own, or a third party's under
    ``grant_id``, whose ``data_since`` (00:00 UTC of that day) is the earliest time any page
    reaches, with or without a cursor: the page starts at the later of it and ``since``, and is
    empty if ``until`` comes before. Before reading anything: 406 ``not_acceptable``, 422
    ``invalid_request`` for a ``limit`` below 1 or above ``max_page_size`` or a ``since`` after
    ``until``, and 400 ``invalid_cursor`` for a cursor not issued for this record type, freshness
    and way in (the holder's own routes, or this very grant). Then 503
    ``busy`` if no slot of DuckDB frees up within the pool's wait, 503 ``lakehouse_unavailable``
    if DuckDB fails or its connection cannot be set up
    (:class:`~streamhouse.lakehouse.duck.DuckDBSetupError`), and 503 ``audit_unavailable`` if the
    page cannot be audited. ``recheck``, if given, runs once the page is written and its slot
    given back, right before the audit: it refuses the page by raising (an :class:`ApiError`), and
    then nothing is audited or sent. A route under a grant passes the grant's lookup again, so a
    grant revoked or expired while its page was read serves no page.

    It waits up to the pool's wait (2 s) for a slot, and reads and writes the page on it, in the
    calling thread, giving it back before the audit: call
    it from a synchronous (``def``) route, which Starlette runs in its pool of threads, never from
    an ``async def`` one, whose event loop it would stall. The route must be marked with
    :func:`~streamhouse.api.personal.personal_data`, which keeps the answer out of every cache.
    """
    kind = None if record_type == SESSIONS else RecordType(record_type)
    fmt = negotiate(params.format, params.accept)
    limit = _page_size(ctx, params.limit)
    _check_bounds(params.since, params.until)
    since, until = _within_grant(params.since, params.until, data_since)
    cursor_key = derive_subkey(ctx.settings.key_pepper, LABEL_CURSOR)
    settling = timedelta(seconds=ctx.settings.settle_seconds)
    after: tuple[datetime | None, str] | None = None
    if params.cursor is None:
        now = ctx.clock.now()
        as_of = now - settling if params.freshness == "settled" else now
    else:
        try:
            cursor = decode(
                params.cursor,
                cursor_key,
                record_type=record_type,
                freshness=params.freshness,
                grant_id=grant_id,
            )
        except InvalidCursor as error:  # its text never quotes the cursor
            raise ApiError(400, "invalid_cursor", str(error)) from None
        as_of, after = cursor.as_of, cursor.last
    complete_until = as_of if params.freshness == "settled" else as_of - settling
    uri = ctx.sources.sessions if kind is None else ctx.sources.silver[kind]
    try:
        with ctx.duck.cursor() as con:
            check_reachable(con, uri)  # within httpfs's time limits, not delta-kernel's minute
            page = _read(
                con,
                uri,
                kind,
                freshness=params.freshness,
                holder=principal_holder,
                as_of=as_of,
                complete_until=complete_until,
                after=after,
                limit=limit,
                cursor_key=cursor_key,
                since=since,
                until=until,
                grant_id=grant_id,
            )
            # Written whole within the slot, so the bodies being written never outnumber the
            # slots, and before the audit: a row never tells of a page unsent. Only the body
            # outlives the slot: the rows are let go here, before the audit, which may wait for
            # the chain's lock.
            response = render(page, fmt)
            rows, page_as_of = page.rows.num_rows, page.as_of
            keys = _delivered(page.rows, SESSION_KEY if kind is None else RECORD_KEY)
            del page
    except PoolBusy:
        raise ApiError(
            503,
            "busy",
            "every query slot of the lakehouse stayed taken; try again later",
            headers={"Retry-After": str(BUSY_RETRY_AFTER_S)},
        ) from None
    except (duckdb.Error, DuckDBSetupError) as error:
        _log.error(
            "api_lakehouse_unavailable",
            request_id=params.request_id,
            record_type=record_type,
            **log_fields(error, uri),
        )
        raise ApiError(
            503,
            "lakehouse_unavailable",
            "the lakehouse did not answer; try again later",
            headers={"Retry-After": str(LAKEHOUSE_RETRY_AFTER_S)},
        ) from None
    if recheck is not None:
        recheck()
    entry = ctx.audit.entry(
        _action(kind, grant_id),
        "allowed",
        request_id=params.request_id,
        actor_key_id=actor.key_id,
        actor_role=actor.role,
        holder=principal_holder,
        grant_id=grant_id,
        details={
            "type": record_type,
            "format": fmt,
            "freshness": params.freshness,
            "rows": rows,
            "as_of": utc_text(page_as_of),
            "since": _utc_or_none(since),
            "until": _utc_or_none(until),
            **keys,
        },
    )
    audit_or_refuse(ctx, entry)
    return response


def _page_size(ctx: ApiContext, limit: int | None) -> int:
    """``limit``, or the default page size; 422 below 1 or above the largest page of the settings.

    The largest page is a setting, so a route cannot declare it, and a caller other than a route
    has no declaration at all: the 422 says what FastAPI's own would.
    """
    if limit is None:
        return ctx.settings.default_page_size
    largest = ctx.settings.max_page_size
    if limit < 1:
        problem = {
            "type": "greater_than_equal",
            "loc": ["query", "limit"],
            "msg": "Input should be greater than or equal to 1",
            "ctx": {"ge": 1},
        }
    elif limit > largest:
        problem = {
            "type": "less_than_equal",
            "loc": ["query", "limit"],
            "msg": f"Input should be less than or equal to {largest}",
            "ctx": {"le": largest},
        }
    else:
        return limit
    raise ApiError(422, "invalid_request", [problem])


def _check_bounds(since: datetime | None, until: datetime | None) -> None:
    """422 if ``since`` is after ``until``: no time is in ``[since, until)``, nothing to read."""
    if since is not None and until is not None and since > until:
        problem = {
            "type": "value_error",
            "loc": ["query", "until"],
            "msg": "until must not be before since",
        }
        raise ApiError(422, "invalid_request", [problem])


def _within_grant(
    since: datetime | None, until: datetime | None, data_since: date | None
) -> tuple[datetime | None, datetime | None]:
    """``[since, until)`` within what a grant from ``data_since`` covers (all of it if ``None``).

    The start is the later of ``since`` and 00:00 UTC of ``data_since``; an ``until`` before that
    start leaves nothing within, so it becomes the start too: an empty page, not an error.
    """
    if data_since is None:
        return since, until
    floor = datetime.combine(data_since, time.min, tzinfo=UTC)
    start = floor if since is None else max(since, floor)
    return start, None if until is None else max(until, start)


def _read(
    con: duckdb.DuckDBPyConnection,
    uri: str,
    kind: RecordType | None,
    *,
    freshness: Freshness,
    holder: str,
    as_of: datetime,
    complete_until: datetime,
    after: tuple[datetime | None, str] | None,
    limit: int,
    cursor_key: bytes,
    since: datetime | None,
    until: datetime | None,
    grant_id: UUID | None,
) -> Page:
    """The page of ``holder``'s records of ``kind`` at ``uri``, or of their sessions if ``None``."""
    if kind is None:
        return fetch_sessions_page(
            con,
            relation_sql(uri),
            [uri],
            holder=holder,
            as_of=as_of,
            complete_until=complete_until,
            after=after,
            limit=limit,
            cursor_key=cursor_key,
            freshness=freshness,
            since=since,
            until=until,
            grant_id=grant_id,
        )
    return fetch_page(
        con,
        relation_sql(uri),
        [uri],
        columns=RECORD_SPECS[kind].columns,
        holder=holder,
        as_of=as_of,
        complete_until=complete_until,
        after=after,
        limit=limit,
        cursor_key=cursor_key,
        record_type=str(kind),
        freshness=freshness,
        since=since,
        until=until,
        grant_id=grant_id,
    )


def _delivered(rows: pa.Table, order: tuple[str, str]) -> dict[str, JsonValue]:
    """The keys (``order``: a time and an id) of the first and last of ``rows``, for the audit.

    All ``None`` without rows; the time alone is ``None`` for a session whose start is unknown.
    """
    if rows.num_rows == 0:
        return dict.fromkeys(("first_instant", "first_id", "last_instant", "last_id"))
    time_column, id_column = order
    times, ids = rows[time_column], rows[id_column]
    last = rows.num_rows - 1
    return {
        "first_instant": _utc_or_none(times[0].as_py()),
        "first_id": str(ids[0].as_py()),
        "last_instant": _utc_or_none(times[last].as_py()),
        "last_id": str(ids[last].as_py()),
    }


def _utc_or_none(value: datetime | None) -> str | None:
    return None if value is None else utc_text(value)


def _action(kind: RecordType | None, grant_id: UUID | None) -> AuditAction:
    if grant_id is not None:
        return AuditAction.GRANT_DATA_READ
    return AuditAction.SESSIONS_READ if kind is None else AuditAction.DATA_READ


def page_params(
    request: Request,
    *,
    fmt: Format | None,
    freshness: Freshness,
    cursor: str | None,
    limit: int | None,
    since: datetime | None,
    until: datetime | None,
) -> PageParams:
    """What ``request`` asks of its page, with its ``Accept`` and its request id: what a route of
    pages (the holder's here, a third party's under a grant) hands :func:`serve_records`."""
    return PageParams(
        format=fmt,
        accept=request.headers.get("accept"),
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
        request_id=request_id_of(request),
    )


# --- the routes -------------------------------------------------------------------------------

#: The parameters of every route of pages, described once.
FormatParam = Annotated[Format | None, Query(alias="format", description=docs.FORMAT)]
FreshnessParam = Annotated[Freshness, Query(description=docs.FRESHNESS)]
CursorParam = Annotated[str | None, Query(description=docs.CURSOR)]
LimitParam = Annotated[int | None, Query(ge=1, description=docs.LIMIT)]


@router.get(
    "/data",
    operation_id="list_my_records",
    summary=docs.RECORDS_SUMMARY,
    description=docs.RECORDS_DESCRIPTION,
    responses={200: docs.page_response("tus registros"), **error_responses(*PAGE_ERRORS)},
    openapi_extra=personal_data(*docs.DATA_LEGAL_BASIS),
)
def my_records(
    request: Request,
    ctx: Ctx,
    holder: Holder,
    record_type: Annotated[RecordTypeName, Query(alias="type", description=docs.RECORD_TYPE)],
    fmt: FormatParam = None,
    freshness: FreshnessParam = "settled",
    cursor: CursorParam = None,
    limit: LimitParam = None,
    since: Annotated[AwareDatetime | None, Query(description=docs.RECORDS_SINCE)] = None,
    until: Annotated[AwareDatetime | None, Query(description=docs.RECORDS_UNTIL)] = None,
) -> Response:
    """A page of the records of ``type`` of the key's holder (:func:`serve_records`)."""
    params = page_params(
        request,
        fmt=fmt,
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
    )
    return serve_records(ctx, subject_of(holder), record_type, params, actor=holder)


@router.get(
    "/sessions",
    operation_id="list_my_sessions",
    summary=docs.SESSIONS_SUMMARY,
    description=docs.SESSIONS_DESCRIPTION,
    responses={200: docs.page_response("tus sesiones"), **error_responses(*PAGE_ERRORS)},
    openapi_extra=personal_data(*docs.DATA_LEGAL_BASIS),
)
def my_sessions(
    request: Request,
    ctx: Ctx,
    holder: Holder,
    fmt: FormatParam = None,
    freshness: FreshnessParam = "settled",
    cursor: CursorParam = None,
    limit: LimitParam = None,
    since: Annotated[AwareDatetime | None, Query(description=docs.SESSIONS_SINCE)] = None,
    until: Annotated[AwareDatetime | None, Query(description=docs.SESSIONS_UNTIL)] = None,
) -> Response:
    """A page of the sessions of the key's holder (:func:`serve_records`)."""
    params = page_params(
        request,
        fmt=fmt,
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
    )
    return serve_records(ctx, subject_of(holder), SESSIONS, params, actor=holder)


@router.get(
    "/data/schema",
    operation_id="get_record_schema",
    summary=docs.SCHEMA_SUMMARY,
    description=docs.SCHEMA_DESCRIPTION,
    dependencies=[Depends(authenticate)],
    responses={
        200: docs.schema_response(),
        **error_responses(*KEY_ERRORS, "invalid_request"),
    },
    openapi_extra=legal_basis_only(*docs.SCHEMA_LEGAL_BASIS),
)
def record_type_schema(
    record_type: Annotated[
        SchemaTypeName | None, Query(alias="type", description=docs.SCHEMA_TYPE)
    ] = None,
) -> Response:
    """The JSON Schema of ``type``, or the index of every type with the ``$id`` of its schema."""
    if record_type is None:
        index = docs.SchemaIndex(
            types=[
                docs.SchemaEntry.model_validate({"type": name, "$id": _schema_of(name)["$id"]})
                for name in SCHEMA_TYPES
            ]
        )
        return JSONResponse(index.model_dump(by_alias=True))
    return JSONResponse(_schema_of(record_type), media_type="application/schema+json")


def _schema_of(name: str) -> dict[str, object]:
    return sessions_schema() if name == SESSIONS else record_schema(RecordType(name))
