"""The errors of the API: every one is JSON ``{"error": <code>, "detail": ...}``.

The shape is the control plane's. ``code`` is a stable snake-case word a client can branch on;
``detail`` says more, or is null. The handlers turn into that shape what the routes raise
(:class:`ApiError`), what FastAPI finds wrong with a request (422 ``invalid_request``), what
routing refuses (404 ``not_found``, 405 ``method_not_allowed``), a database that does not answer
(503 ``database_unavailable``, at any step, authentication included) and anything else (500
``internal_error``, which tells only the request id: the text of an unexpected error is for the
logs, never for the client).

The OpenAPI document says the same: each route declares, with :func:`error_responses`, the codes
it can answer with, and every one is documented as an :class:`ErrorResponse`. Declaring the 422
of a route with parameters also keeps FastAPI from documenting its own validation error, which
the API never sends. What the document says of each code and header is in Spanish, written for
the clients, as the rest of the document is.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from http import HTTPStatus
from typing import Any

from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.exc import InterfaceError, OperationalError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request

from streamhouse.api.error_text import log_fields
from streamhouse.api.middleware import REQUEST_ID_HEADER, request_id_of
from streamhouse.logging import get_logger

#: Seconds a client is told to wait when the database does not answer.
DATABASE_RETRY_AFTER_S = 5
#: What a database that does not answer raises: it is down or unreachable (the driver's
#: operational and interface errors), or the pool had no connection to give in time.
_DATABASE_UNAVAILABLE: tuple[type[SQLAlchemyError], ...] = (
    OperationalError,
    InterfaceError,
    PoolTimeoutError,
)

_log = get_logger(__name__)


class ApiError(Exception):
    """An error a route answers with: ``status``, ``code``, ``detail`` and extra ``headers``."""

    def __init__(
        self,
        status: int,
        code: str,
        detail: Any = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.detail = detail
        self.headers = dict(headers or {})


def error_response(
    status: int, code: str, detail: Any = None, headers: Mapping[str, str] | None = None
) -> JSONResponse:
    """The JSON answer of an error: ``{"error": code, "detail": detail}`` with ``status``."""
    return JSONResponse({"error": code, "detail": detail}, status_code=status, headers=headers)


class ErrorResponse(BaseModel):
    """The body of every error: a stable code to branch on, and what more there is to say."""

    model_config = ConfigDict(
        json_schema_extra={
            "description": "El cuerpo de todo error: un código estable con el que decidir y lo"
            " que haya que añadir."
        }
    )

    error: str = Field(
        description="Un código estable en snake_case con el que decidir, por ejemplo"
        " `unauthorized`."
    )
    detail: Any = Field(description="Lo que haya que añadir sobre el error, o `null`.")


@dataclass(frozen=True, slots=True)
class _ErrorDoc:
    """What the OpenAPI document says of an error code: its status, meaning and headers."""

    status: int
    description: str
    headers: tuple[str, ...] = ()


_ERRORS: dict[str, _ErrorDoc] = {
    "invalid_cursor": _ErrorDoc(
        400,
        "el cursor no es uno que la API haya dado para esta misma consulta: es de otro tipo de"
        " registro, de otra frescura o de otra vía (de las rutas del titular, `/me/…`, o de otra"
        " concesión), está alterado o mal formado. Vuelve a empezar sin cursor.",
    ),
    "unauthorized": _ErrorDoc(
        401,
        "no hay una clave de API válida. La respuesta es la misma sea cual sea el problema: sin"
        " cabecera, otro esquema o una clave mal formada, desconocida, revocada o caducada.",
        ("WWW-Authenticate",),
    ),
    "forbidden": _ErrorDoc(
        403, "el rol de la clave no puede usar esta ruta; la negativa queda en la auditoría."
    ),
    "out_of_scope": _ErrorDoc(
        403,
        "la concesión no cubre lo pedido: el tipo de registro, o las sesiones, no están en su"
        " alcance; la negativa queda en la auditoría.",
    ),
    "not_found": _ErrorDoc(
        404,
        "no hay ninguna concesión ni exportación tuya con ese identificador; para el tercero,"
        " ninguna concesión vigente hecha a él. La respuesta es la misma si es de otro, si no"
        " existe o, si es una concesión, si se revocó o caducó: no dice cuál.",
    ),
    "not_acceptable": _ErrorDoc(
        406,
        "ninguno de los cuatro formatos cabe en la cabecera `Accept`; `detail.available` da cada"
        " formato con su tipo de medio. El parámetro `format` elige uno sin negociar.",
    ),
    "too_many_exports": _ErrorDoc(
        409,
        "ya tienes el máximo de exportaciones pendientes o en curso; pide otra cuando termine"
        " alguna.",
    ),
    "export_quota_exceeded": _ErrorDoc(
        409,
        "ya has pedido el máximo diario de exportaciones; espera lo que diga `Retry-After`.",
        ("Retry-After",),
    ),
    "grant_quota_exceeded": _ErrorDoc(
        409,
        "ya has creado el máximo diario de concesiones; espera lo que diga `Retry-After`.",
        ("Retry-After",),
    ),
    "export_expired": _ErrorDoc(
        410,
        "la exportación caducó y sus ficheros se borran: ya no se puede descargar. Pide otra.",
    ),
    "invalid_request": _ErrorDoc(
        422, "un parámetro no vale; `detail` es la lista de problemas, sin los valores recibidos."
    ),
    "rate_limited": _ErrorDoc(
        429,
        "la clave o la dirección han hecho demasiadas peticiones: espera lo que diga"
        " `Retry-After`.",
        ("Retry-After", "X-RateLimit-Remaining"),
    ),
    "too_many_in_flight": _ErrorDoc(
        429,
        "la clave ya tiene en vuelo todas las peticiones simultáneas que admite; espera lo que"
        " diga `Retry-After`.",
        ("Retry-After",),
    ),
    "database_unavailable": _ErrorDoc(
        503,
        "la base de datos no ha respondido; vuelve a intentarlo pasado `Retry-After`.",
        ("Retry-After",),
    ),
    "audit_unavailable": _ErrorDoc(
        503,
        "no se ha podido auditar el acceso, así que no se ha hecho; vuelve a intentarlo pasado"
        " `Retry-After`.",
        ("Retry-After",),
    ),
    "lakehouse_unavailable": _ErrorDoc(
        503,
        "el almacén de datos no ha respondido, o aún no tiene la tabla que hay que leer; vuelve"
        " a intentarlo pasado `Retry-After`. Nunca es una página vacía: no dice que no tengas"
        " datos.",
        ("Retry-After",),
    ),
    "not_ready": _ErrorDoc(
        503, "una dependencia no está lista: `detail.checks` dice cuál.", ("Retry-After",)
    ),
    "busy": _ErrorDoc(
        503,
        "la API ya está haciendo todo lo que admite a la vez de esta operación (una verificación"
        " de la cadena, o el máximo de consultas de datos simultáneas); vuelve a intentarlo pasado"
        " `Retry-After`.",
        ("Retry-After",),
    ),
}

#: Stable error codes declared in :data:`_ERRORS` (anything else is counted as ``other``).
KNOWN_ERROR_CODES: frozenset[str] = frozenset(_ERRORS)

_HEADERS: dict[str, dict[str, Any]] = {
    "WWW-Authenticate": {"description": "Siempre `Bearer`.", "schema": {"type": "string"}},
    "Retry-After": {
        "description": "Segundos que esperar antes de volver a intentarlo.",
        "schema": {"type": "integer"},
    },
    "X-RateLimit-Remaining": {
        "description": "Las peticiones que le quedan a la clave: ninguna.",
        "schema": {"type": "integer"},
    },
}


def error_responses(*codes: str) -> dict[int | str, dict[str, Any]]:
    """The OpenAPI ``responses`` of a route that may answer with the error ``codes``.

    One response per status, its body an :class:`ErrorResponse`; the description lists the codes
    of that status (``- `code`: what it means``) and the headers are those the codes come with.
    """
    by_status: dict[int, list[str]] = {}
    for code in codes:
        by_status.setdefault(_ERRORS[code].status, []).append(code)
    responses: dict[int | str, dict[str, Any]] = {}
    for status, grouped in by_status.items():
        response: dict[str, Any] = {
            "model": ErrorResponse,
            "description": "\n".join(
                f"- `{code}`: {_ERRORS[code].description}" for code in grouped
            ),
        }
        headers = {header for code in grouped for header in _ERRORS[code].headers}
        if headers:
            response["headers"] = {name: _HEADERS[name] for name in sorted(headers)}
        responses[status] = response
    return responses


def database_error_fields(error: SQLAlchemyError) -> dict[str, str]:
    """The fields of a log line that tell one database error from another, without its text.

    ``error`` is the type SQLAlchemy raised; ``cause`` the type of the driver's error under it
    (``ConnectionTimeout``, ``LockNotAvailable``...) and ``sqlstate`` its SQLSTATE code, each
    only if there is one (an empty pool raises with no driver error under it). Never the text:
    a driver's message can name the host, the user or a value.
    """
    fields = {"error": type(error).__name__}
    cause = getattr(error, "orig", None)
    if cause is not None:
        fields["cause"] = type(cause).__name__
        sqlstate = getattr(cause, "sqlstate", None)
        if sqlstate is not None:
            fields["sqlstate"] = str(sqlstate)
    return fields


def error_fields(error: Exception, *known: str) -> dict[str, str]:
    """A database error by its types and SQLSTATE alone (:func:`database_error_fields`); any
    other as :func:`~streamhouse.api.error_text.log_fields`, without ``known`` nor any place."""
    if isinstance(error, SQLAlchemyError):
        return database_error_fields(error)
    return log_fields(error, *known)


def install_error_handlers(app: FastAPI) -> None:
    """Make ``app`` answer every error in the shape of :func:`error_response`."""
    app.exception_handler(ApiError)(_api_error)
    app.exception_handler(RequestValidationError)(_invalid_request)
    app.exception_handler(StarletteHTTPException)(_http_error)
    for unavailable in _DATABASE_UNAVAILABLE:
        app.exception_handler(unavailable)(_database_unavailable)
    app.exception_handler(Exception)(_internal_error)


def _count_error(request: Request, code: str) -> None:
    request.app.state.ctx.metrics.error(code)


async def _api_error(request: Request, error: ApiError) -> JSONResponse:
    _count_error(request, error.code)
    return error_response(error.status, error.code, error.detail, error.headers)


async def _invalid_request(request: Request, error: RequestValidationError) -> JSONResponse:
    """422 with Pydantic's list of problems, without the ``input`` of each: no value echoed."""
    _count_error(request, "invalid_request")
    problems = [
        {key: value for key, value in problem.items() if key != "input"}
        for problem in error.errors()
    ]
    return error_response(422, "invalid_request", jsonable_encoder(problems))


async def _http_error(request: Request, error: StarletteHTTPException) -> JSONResponse:
    """The reason phrase in snake case as the code; the detail only if it says more than that."""
    phrase = HTTPStatus(error.status_code).phrase
    code = phrase.lower().replace(" ", "_").replace("-", "_")
    _count_error(request, code)
    detail = None if error.detail == phrase else error.detail
    return error_response(error.status_code, code, detail, error.headers)


async def _database_unavailable(request: Request, error: SQLAlchemyError) -> JSONResponse:
    """503 with ``Retry-After``: the database did not answer.

    The log gets what tells the causes apart (:func:`database_error_fields`), not the text.
    """
    _count_error(request, "database_unavailable")
    _log.error(
        "api_database_unavailable",
        request_id=request_id_of(request),
        **database_error_fields(error),
    )
    return error_response(
        503,
        "database_unavailable",
        "the database did not answer; try again later",
        {"Retry-After": str(DATABASE_RETRY_AFTER_S)},
    )


async def _internal_error(request: Request, error: Exception) -> JSONResponse:
    """500 with the request id alone.

    Starlette raises the error again once this answer is sent, so the server logs its traceback;
    this line ties the request id to the type of the error.
    """
    _count_error(request, "internal_error")
    request_id = request_id_of(request)
    _log.error("api_internal_error", request_id=request_id, error=type(error).__name__)
    headers = None if request_id is None else {REQUEST_ID_HEADER: request_id}
    return error_response(500, "internal_error", {"request_id": request_id}, headers)
