"""The errors of the API: every one is JSON ``{"error": <code>, "detail": ...}``.

The shape is the control plane's. ``code`` is a stable snake-case word a client can branch on;
``detail`` says more, or is null. The handlers turn into that shape what the routes raise
(:class:`ApiError`), what FastAPI finds wrong with a request (422 ``invalid_request``), what
routing refuses (404 ``not_found``, 405 ``method_not_allowed``), a database that does not answer
(503 ``database_unavailable``, at any step, authentication included) and anything else (500
``internal_error``, which tells only the request id: the text of an unexpected error is for the
logs, never for the client).
"""

from __future__ import annotations

from collections.abc import Mapping
from http import HTTPStatus
from typing import Any

from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import InterfaceError, OperationalError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request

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


def install_error_handlers(app: FastAPI) -> None:
    """Make ``app`` answer every error in the shape of :func:`error_response`."""
    app.exception_handler(ApiError)(_api_error)
    app.exception_handler(RequestValidationError)(_invalid_request)
    app.exception_handler(StarletteHTTPException)(_http_error)
    for unavailable in _DATABASE_UNAVAILABLE:
        app.exception_handler(unavailable)(_database_unavailable)
    app.exception_handler(Exception)(_internal_error)


async def _api_error(request: Request, error: ApiError) -> JSONResponse:
    return error_response(error.status, error.code, error.detail, error.headers)


async def _invalid_request(request: Request, error: RequestValidationError) -> JSONResponse:
    """422 with Pydantic's list of problems, without the ``input`` of each: no value echoed."""
    problems = [
        {key: value for key, value in problem.items() if key != "input"}
        for problem in error.errors()
    ]
    return error_response(422, "invalid_request", jsonable_encoder(problems))


async def _http_error(request: Request, error: StarletteHTTPException) -> JSONResponse:
    """The reason phrase in snake case as the code; the detail only if it says more than that."""
    phrase = HTTPStatus(error.status_code).phrase
    code = phrase.lower().replace(" ", "_").replace("-", "_")
    detail = None if error.detail == phrase else error.detail
    return error_response(error.status_code, code, detail, error.headers)


async def _database_unavailable(request: Request, error: SQLAlchemyError) -> JSONResponse:
    """503 with ``Retry-After``: the database did not answer. The error's type goes to the log."""
    _log.error(
        "api_database_unavailable", request_id=request_id_of(request), error=type(error).__name__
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
    request_id = request_id_of(request)
    _log.error("api_internal_error", request_id=request_id, error=type(error).__name__)
    headers = None if request_id is None else {REQUEST_ID_HEADER: request_id}
    return error_response(500, "internal_error", {"request_id": request_id}, headers)
