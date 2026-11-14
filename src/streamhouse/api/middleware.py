"""The request id of every request, and the one log line each request leaves.

The line (``api_request``) holds the method, the template of the route (``/admin/audit``, never
the path the client sent nor its query string), the status, the duration, the request id and the
``key_id`` of the key that authenticated, if one did; never a header. Authentication puts the
``key_id`` in the request's state (:func:`streamhouse.api.auth.authenticate`): the routes run in
threads, whose context variables do not come back to the middleware.
"""

from __future__ import annotations

import re
import time
from typing import TYPE_CHECKING, Any

import structlog
from starlette.datastructures import Headers, MutableHeaders
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from uuid_utils.compat import uuid7

from streamhouse.logging import get_logger

if TYPE_CHECKING:
    from streamhouse.api.metrics import ApiMetrics

REQUEST_ID_HEADER = "X-Request-ID"
#: A request id of the client is kept if it is this, whole: anything else could forge log lines.
_CLIENT_REQUEST_ID = re.compile(r"[A-Za-z0-9-]{8,64}")
#: What the OpenAPI document says of the request id every response carries (the app points every
#: response to it), made from the pattern above so that the two cannot disagree.
REQUEST_ID_DOC: dict[str, Any] = {
    "description": "Identificador de la petición: el `X-Request-ID` que mandaste si casa entero"
    f" con `^{_CLIENT_REQUEST_ID.pattern}$`; si no, uno nuevo (UUIDv7). Es el mismo que llevan los"
    " logs y la auditoría de la petición.",
    "schema": {"type": "string"},
}
#: What the client gets when the app raises before it answers.
_INTERNAL_ERROR = 500

_log = get_logger(__name__)


def request_id_of(request: Request) -> str | None:
    """The request id the middleware gave ``request``; ``None`` if it never saw it."""
    request_id = getattr(request.state, "request_id", None)
    return request_id if isinstance(request_id, str) else None


def route_template(scope: Scope) -> str | None:
    """The template of the route that matched the request (``/things/{thing_id}``), if one did.

    The router puts the route it matched in the scope, a partial match (a 405) too. No route, no
    template: the path of a request that matched none is only the client's text, which may hold
    anything, so it is never logged.
    """
    route = scope.get("route")
    return None if route is None else str(route.path)


class RequestContextMiddleware:
    """Gives each HTTP request its id, binds it to the logs and logs the request when it ends.

    The id is the client's ``X-Request-ID`` if it matches ``^[A-Za-z0-9-]{8,64}$``, a new
    UUIDv7 otherwise; it goes in the request's state, in structlog's context variables while the
    request runs and in the ``X-Request-ID`` of the response.
    """

    def __init__(self, app: ASGIApp, metrics: ApiMetrics | None = None) -> None:
        self.app = app
        self.metrics = metrics

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_id = _request_id(Headers(scope=scope).get(REQUEST_ID_HEADER))
        state = scope.setdefault("state", {})
        state["request_id"] = request_id
        status = _INTERNAL_ERROR
        started = time.perf_counter()

        async def send_with_request_id(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)[REQUEST_ID_HEADER] = request_id
            await send(message)

        with structlog.contextvars.bound_contextvars(request_id=request_id):
            try:
                await self.app(scope, receive, send_with_request_id)
            finally:
                duration_s = time.perf_counter() - started
                route = route_template(scope)
                if self.metrics is not None:
                    self.metrics.observe_request(scope["method"], route, status, duration_s)
                extra: dict[str, Any] = {}
                auth_failure = state.get("auth_failure")
                if status == 401 and auth_failure is not None:
                    extra["auth"] = auth_failure
                    presented = state.get("presented_key_id")
                    if presented is not None:
                        extra["presented_key_id"] = presented
                _log.info(
                    "api_request",
                    method=scope["method"],
                    path=route,
                    status=status,
                    duration_ms=round(duration_s * 1000, 3),
                    request_id=request_id,
                    key_id=state.get("key_id"),
                    **extra,
                )


def _request_id(sent: str | None) -> str:
    """The client's request id if it is a safe one, a new UUIDv7 otherwise."""
    if sent is not None and _CLIENT_REQUEST_ID.fullmatch(sent):
        return sent
    return str(uuid7())
