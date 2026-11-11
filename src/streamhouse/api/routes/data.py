"""``/me/data``, ``/me/sessions`` and ``/me/data/schema``: a holder reads their own data.

The access of the EU Data Act (Art. 4(1)) and the GDPR (Art. 15 and 20(1)): the holder's records
of each type and their sessions, a page at a time, as JSON, NDJSON, CSV or Parquet
(:mod:`~streamhouse.api.portability.formats`), and the JSON Schema of each kind, which is what a
client needs to read them (:mod:`~streamhouse.api.portability.schema`).

The holder is always the subject of the key that asks: no parameter and no cursor names one. A
page cuts at ``as_of``: the clock minus the settling time when settled, the clock when live, and
the cursor's on every page after the first, so a walk never moves its cut (ruling R2). Each page
is read on a slot of the DuckDB pool, given back before anything else is done; with every slot
taken for the pool's wait, 503 ``busy`` with ``Retry-After``, never a queue. Then the read is
audited (``data.read``, ``sessions.read`` or, under a grant, ``grant.data.read``) with the exact
number of rows, and only then is the body made: a page that cannot be audited is refused with
503 and no data. A page is personal data, so no cache may keep it (``Cache-Control: no-store``).

:func:`serve_records` is that whole path for any reader: the holder's routes here, and a third
party's under a grant.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Annotated, Any, Literal, get_args
from uuid import UUID

import duckdb
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from starlette.responses import Response

from streamhouse.api.audit import AuditAction
from streamhouse.api.auth import (
    KEY_ERRORS,
    ROLE_ERRORS,
    Principal,
    audit_or_refuse,
    authenticate,
    require_role,
)
from streamhouse.api.context import ApiContext, Ctx
from streamhouse.api.errors import ApiError, error_responses
from streamhouse.api.middleware import request_id_of
from streamhouse.api.portability.cursor import Freshness, InvalidCursor, decode
from streamhouse.api.portability.duckpool import PoolBusy
from streamhouse.api.portability.formats import MEDIA_TYPES, Format, negotiate, render
from streamhouse.api.portability.query import Page, fetch_page, fetch_sessions_page
from streamhouse.api.portability.records import RECORD_SPECS, SESSIONS, RecordType
from streamhouse.api.portability.schema import record_schema, sessions_schema
from streamhouse.api.portability.sources import DataSources, relation_sql
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.security import LABEL_CURSOR, derive_subkey

#: Seconds a client is told to wait when every slot of DuckDB stayed taken.
BUSY_RETRY_AFTER_S = 2
#: The legal basis (``x-legal-basis``) of the access to a holder's data, and of the metadata a
#: client needs to read them.
DATA_LEGAL_BASIS = ("Data Act Art. 4(1)", "GDPR Art. 15", "GDPR Art. 20(1)")
SCHEMA_LEGAL_BASIS = ("Data Act Art. 4(1) (metadatos necesarios para interpretar los datos)",)
#: The error codes of a route that answers with a page of a holder's data.
PAGE_ERRORS = (*ROLE_ERRORS, "invalid_request", "invalid_cursor", "not_acceptable", "busy")
#: The values of :class:`~streamhouse.api.portability.records.RecordType`, spelt for the parameter
#: ``type`` (a test keeps them equal): as a ``Literal`` the document shows them in the parameter,
#: where an enumeration would add a schema of its own, described by its docstring.
RecordTypeName = Literal["meter_values", "session_started", "session_ended", "payment_receipts"]
#: What ``/me/data/schema`` describes: each record type and the sessions.
SchemaTypeName = Literal[RecordTypeName, "sessions"]
SCHEMA_TYPES: tuple[str, ...] = get_args(SchemaTypeName)

router = APIRouter(prefix="/me", tags=["data"])

Holder = Annotated[Principal, Depends(require_role("holder"))]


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
) -> Response:
    """The page ``params`` ask for of ``principal_holder``'s ``record_type``, once audited.

    ``record_type`` is a :class:`~streamhouse.api.portability.records.RecordType` or
    :data:`~streamhouse.api.portability.records.SESSIONS` (:class:`ValueError` otherwise: a bug of
    the caller). ``actor`` is the key that reads: the holder's own, or a third party's under
    ``grant_id``. Before reading anything: 406 ``not_acceptable``, 422 ``invalid_request`` for a
    ``limit`` above ``max_page_size`` and 400 ``invalid_cursor`` for a cursor not issued for this
    record type and freshness. Then 503 ``busy`` if no slot of DuckDB frees up within the pool's
    wait, and 503 ``audit_unavailable`` if the read cannot be audited. The page is the response,
    with ``Cache-Control: no-store``.
    """
    kind = None if record_type == SESSIONS else RecordType(record_type)
    fmt = negotiate(params.format, params.accept)
    limit = _page_size(ctx, params.limit)
    cursor_key = derive_subkey(ctx.settings.key_pepper, LABEL_CURSOR)
    settling = timedelta(seconds=ctx.settings.settle_seconds)
    after: tuple[datetime | None, str] | None = None
    if params.cursor is None:
        now = ctx.clock.now()
        as_of = now - settling if params.freshness == "settled" else now
    else:
        try:
            cursor = decode(
                params.cursor, cursor_key, record_type=record_type, freshness=params.freshness
            )
        except InvalidCursor as error:  # its text never quotes the cursor
            raise ApiError(400, "invalid_cursor", str(error)) from None
        as_of, after = cursor.as_of, cursor.last
    complete_until = as_of if params.freshness == "settled" else as_of - settling
    try:
        with ctx.duck.cursor() as con:
            page = _read(
                con,
                ctx.sources,
                kind,
                params,
                holder=principal_holder,
                as_of=as_of,
                complete_until=complete_until,
                after=after,
                limit=limit,
                cursor_key=cursor_key,
            )
    except PoolBusy:
        raise ApiError(
            503,
            "busy",
            "every query slot of the lakehouse stayed taken; try again later",
            headers={"Retry-After": str(BUSY_RETRY_AFTER_S)},
        ) from None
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
            "rows": page.rows.num_rows,
            "as_of": utc_text(page.as_of),
        },
    )
    audit_or_refuse(ctx, entry)
    response = render(page, fmt)
    response.headers["Cache-Control"] = "no-store"
    return response


def _page_size(ctx: ApiContext, limit: int | None) -> int:
    """``limit``, or the default page size; 422 above the largest page of the settings.

    The largest page is a setting, so the route cannot declare it: the 422 says what FastAPI's
    own would.
    """
    if limit is None:
        return ctx.settings.default_page_size
    largest = ctx.settings.max_page_size
    if limit > largest:
        problem = {
            "type": "less_than_equal",
            "loc": ["query", "limit"],
            "msg": f"Input should be less than or equal to {largest}",
            "ctx": {"le": largest},
        }
        raise ApiError(422, "invalid_request", [problem])
    return limit


def _read(
    con: duckdb.DuckDBPyConnection,
    sources: DataSources,
    kind: RecordType | None,
    params: PageParams,
    *,
    holder: str,
    as_of: datetime,
    complete_until: datetime,
    after: tuple[datetime | None, str] | None,
    limit: int,
    cursor_key: bytes,
) -> Page:
    """The page of ``holder``'s records of ``kind``, or of their sessions if it is ``None``."""
    if kind is None:
        uri = sources.sessions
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
            freshness=params.freshness,
            since=params.since,
            until=params.until,
        )
    uri = sources.silver[kind]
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
        freshness=params.freshness,
        since=params.since,
        until=params.until,
    )


def _action(kind: RecordType | None, grant_id: UUID | None) -> AuditAction:
    if grant_id is not None:
        return AuditAction.GRANT_DATA_READ
    return AuditAction.SESSIONS_READ if kind is None else AuditAction.DATA_READ


def _pseudonym_of(holder: Principal) -> str:
    """The ``driver_pseudo_id`` of a holder key: its subject, which ``api_keys`` always sets."""
    if holder.subject is None:
        raise RuntimeError("a holder key without a subject: the CHECK of api_keys forbids it")
    return holder.subject


# --- the OpenAPI document ---------------------------------------------------------------------


class DataPage(BaseModel):
    """A page in JSON, as :func:`~streamhouse.api.portability.formats.render` writes it."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Una página en JSON: sus datos y su corte."}
    )

    data: list[dict[str, Any]] = Field(
        description="Los registros de la página en el orden de su clave, cada uno con todas sus"
        " columnas; el esquema de cada tipo lo da `GET /me/data/schema`."
    )
    next_cursor: str | None = Field(
        description="El `cursor` de la página siguiente; `null` en la última."
    )
    as_of: str = Field(
        description="El corte de la página, en UTC: solo trae lo anterior a este instante. Es el"
        " mismo en todas las páginas de un recorrido.",
        json_schema_extra={"format": "date-time"},
    )
    complete_until: str = Field(
        description="Hasta dónde está completa la página, en UTC: en `settled`, el propio `as_of`;"
        " en `live`, `as_of` menos el tiempo de asentamiento.",
        json_schema_extra={"format": "date-time"},
    )
    partial: bool = Field(
        description="`true` si aún pueden llegar datos entre `complete_until` y `as_of`, como en"
        " `live`."
    )


class SchemaEntry(BaseModel):
    """A kind of record the API exports and the ``$id`` of its JSON Schema."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Un tipo de dato y el `$id` de su esquema."}
    )

    type: str = Field(description="El tipo: un valor de `type` en `/me/data`, o `sessions`.")
    id: str = Field(
        alias="$id",
        description="El `$id` de su JSON Schema (Draft 2020-12), que lleva la versión del formato.",
    )


class SchemaIndex(BaseModel):
    """What ``/me/data/schema`` answers without a type."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Los tipos de dato que exporta la API."}
    )

    types: list[SchemaEntry] = Field(
        description="Cada tipo con el `$id` de su esquema: los cuatro de `/me/data` y `sessions`."
    )


#: Said of every page's ``X-*`` headers: JSON carries the same in its body.
_IN_HEADERS = "Solo en NDJSON, CSV y Parquet (JSON lo lleva en el cuerpo):"


def _page_response(what: str) -> dict[str, Any]:
    """The documented 200 of a page of ``what``: its four formats and its headers (fresh dicts)."""
    return {
        "model": DataPage,
        "description": f"Una página de {what}, en el formato pedido.",
        "content": {
            MEDIA_TYPES["ndjson"]: {
                "schema": {
                    "type": "string",
                    "description": "Un objeto JSON por registro, cada uno en su línea.",
                }
            },
            MEDIA_TYPES["csv"]: {
                "schema": {
                    "type": "string",
                    "description": "RFC 4180 en UTF-8, con una cabecera con los nombres de las"
                    " columnas; un nulo es un campo vacío.",
                }
            },
            MEDIA_TYPES["parquet"]: {
                "schema": {
                    "type": "string",
                    "format": "binary",
                    "description": "Un fichero Parquet con zstd, con los tipos de las columnas.",
                }
            },
        },
        "headers": {
            "Cache-Control": {
                "description": "Siempre `no-store`: son datos personales y ninguna caché debe"
                " guardarlos.",
                "schema": {"type": "string"},
            },
            "X-Next-Cursor": {
                "description": f"{_IN_HEADERS} el `cursor` de la página siguiente; no está en la"
                " última.",
                "schema": {"type": "string"},
            },
            "X-As-Of": {
                "description": f"{_IN_HEADERS} el corte de la página (`as_of`), en UTC.",
                "schema": {"type": "string", "format": "date-time"},
            },
            "X-Complete-Until": {
                "description": f"{_IN_HEADERS} hasta dónde está completa (`complete_until`), en"
                " UTC.",
                "schema": {"type": "string", "format": "date-time"},
            },
            "X-Partial": {
                "description": f"{_IN_HEADERS} `true` si aún pueden llegar datos entre"
                " `complete_until` y `as_of` (`partial`); si no, `false`.",
                "schema": {"type": "string", "enum": ["true", "false"]},
            },
        },
    }


_ABOUT_A_PAGE = (
    " El titular es siempre el de la clave: ningún parámetro ni cursor lo cambia."
    " `freshness=settled` (por defecto) solo trae lo anterior al momento de la primera página"
    " menos el tiempo de asentamiento (2 h por defecto), así que las páginas no cambian;"
    " `freshness=live` llega hasta ese momento, y lo último puede completarse después."
    " Para seguir, repite la petición con el `cursor` que da cada página (`next_cursor` en JSON,"
    " `X-Next-Cursor` en los demás formatos): todas las páginas de un recorrido cortan en el"
    " mismo `as_of`. El formato lo da `format` o, sin él, la cabecera `Accept`: JSON, NDJSON, CSV"
    " o Parquet. Cada página queda en la auditoría, con su número de registros, antes de"
    " enviarse; si no puede auditarse, no se envía. Solo para el rol `holder`."
)
_FORMAT = Annotated[
    Format | None,
    Query(
        alias="format",
        description="El formato de la respuesta: `json`, `ndjson`, `csv` o `parquet`. Gana a la"
        " cabecera `Accept`; sin él decide `Accept`, y sin `Accept`, JSON.",
    ),
]
_FRESHNESS = Annotated[
    Freshness,
    Query(
        description="`settled`: solo lo asentado, en páginas que no cambian. `live`: hasta ahora,"
        " con lo último quizá incompleto (`partial`). Con `cursor`, la de la primera página."
    ),
]
_CURSOR = Annotated[
    str | None,
    Query(
        description="El cursor de la página anterior (`next_cursor` o `X-Next-Cursor`), tal cual;"
        " sin él, la primera página. Vale para el mismo tipo y la misma frescura."
    ),
]
_LIMIT = Annotated[
    int | None,
    Query(
        ge=1,
        description="Cuántos registros trae la página como mucho: al menos 1 y no más que la"
        " página más grande del servicio (10 000 salvo otra configuración). Sin él, el tamaño por"
        " defecto (1 000 salvo otra configuración).",
    ),
]


@router.get(
    "/data",
    operation_id="list_my_records",
    summary="Leer tus registros de un tipo",
    description="Una página de tus registros del tipo `type`: las filas de las tablas de eventos"
    " que llevan tu `driver_pseudo_id`, en el orden de `event_time` y `event_id`." + _ABOUT_A_PAGE,
    responses={200: _page_response("tus registros"), **error_responses(*PAGE_ERRORS)},
    openapi_extra={"x-legal-basis": list(DATA_LEGAL_BASIS)},
)
def my_records(
    request: Request,
    ctx: Ctx,
    holder: Holder,
    record_type: Annotated[
        RecordTypeName,
        Query(
            alias="type",
            description="El tipo de registro: `meter_values` (las lecturas del contador),"
            " `session_started`, `session_ended` o `payment_receipts`. Es obligatorio: cada tipo"
            " tiene sus propias columnas.",
        ),
    ],
    fmt: _FORMAT = None,
    freshness: _FRESHNESS = "settled",
    cursor: _CURSOR = None,
    limit: _LIMIT = None,
    since: Annotated[
        AwareDatetime | None,
        Query(description="Solo los registros con `event_time` igual o posterior; con su zona."),
    ] = None,
    until: Annotated[
        AwareDatetime | None,
        Query(description="Solo los registros con `event_time` anterior; con su zona."),
    ] = None,
) -> Response:
    """A page of the records of ``type`` of the key's holder (:func:`serve_records`)."""
    params = PageParams(
        format=fmt,
        accept=request.headers.get("accept"),
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
        request_id=request_id_of(request),
    )
    return serve_records(ctx, _pseudonym_of(holder), record_type, params, actor=holder)


_WITHOUT_A_START = (
    " Las sesiones sin inicio (`started_at` nulo: el recibo llegó antes que el inicio) quedan"
    " fuera, porque la cota es sobre el inicio; sin `since` ni `until`, salen al final."
)


@router.get(
    "/sessions",
    operation_id="list_my_sessions",
    summary="Leer tus sesiones de carga",
    description="Una página de tus sesiones de carga: el inicio, el final y el recibo de cada una"
    " fusionados en una fila, con `is_complete` (si han llegado los tres), en el orden de"
    " `started_at`, con las sesiones sin inicio al final, y `session_id`." + _ABOUT_A_PAGE,
    responses={200: _page_response("tus sesiones"), **error_responses(*PAGE_ERRORS)},
    openapi_extra={"x-legal-basis": list(DATA_LEGAL_BASIS)},
)
def my_sessions(
    request: Request,
    ctx: Ctx,
    holder: Holder,
    fmt: _FORMAT = None,
    freshness: _FRESHNESS = "settled",
    cursor: _CURSOR = None,
    limit: _LIMIT = None,
    since: Annotated[
        AwareDatetime | None,
        Query(
            description="Solo las sesiones con `started_at` igual o posterior; con su zona."
            + _WITHOUT_A_START
        ),
    ] = None,
    until: Annotated[
        AwareDatetime | None,
        Query(
            description="Solo las sesiones con `started_at` anterior; con su zona."
            + _WITHOUT_A_START
        ),
    ] = None,
) -> Response:
    """A page of the sessions of the key's holder (:func:`serve_records`)."""
    params = PageParams(
        format=fmt,
        accept=request.headers.get("accept"),
        freshness=freshness,
        cursor=cursor,
        limit=limit,
        since=since,
        until=until,
        request_id=request_id_of(request),
    )
    return serve_records(ctx, _pseudonym_of(holder), SESSIONS, params, actor=holder)


@router.get(
    "/data/schema",
    operation_id="get_record_schema",
    summary="Describir el formato de tus datos",
    description="El JSON Schema (Draft 2020-12) de un registro del tipo `type` tal como lo dan"
    " `/me/data` y, con `type=sessions`, `/me/sessions`: cada columna, su tipo y si admite nulos."
    " Sin `type`, la lista de los tipos con el `$id` de su esquema. No contiene datos personales:"
    " la puede usar cualquier rol y no queda en la auditoría.",
    dependencies=[Depends(authenticate)],
    responses={
        200: {
            "model": SchemaIndex,
            "description": "El esquema del tipo pedido o, sin `type`, la lista de los tipos.",
            "content": {
                "application/schema+json": {
                    "schema": {
                        "type": "object",
                        "description": "El JSON Schema (Draft 2020-12) de un registro del tipo.",
                    }
                }
            },
        },
        **error_responses(*KEY_ERRORS, "invalid_request"),
    },
    openapi_extra={"x-legal-basis": list(SCHEMA_LEGAL_BASIS)},
)
def record_type_schema(
    record_type: Annotated[
        SchemaTypeName | None,
        Query(
            alias="type",
            description="El tipo cuyo esquema quieres: uno de los de `/me/data` o `sessions`."
            " Sin él, la lista de los tipos.",
        ),
    ] = None,
) -> Response:
    """The JSON Schema of ``type``, or the index of every type with the ``$id`` of its schema."""
    if record_type is None:
        index = SchemaIndex(
            types=[
                SchemaEntry.model_validate({"type": name, "$id": _schema_of(name)["$id"]})
                for name in SCHEMA_TYPES
            ]
        )
        return JSONResponse(index.model_dump(by_alias=True))
    return JSONResponse(_schema_of(record_type), media_type="application/schema+json")


def _schema_of(name: str) -> dict[str, Any]:
    return sessions_schema() if name == SESSIONS else record_schema(RecordType(name))
