"""The FastAPI application of the data portability API.

Its endpoints are synchronous: DuckDB and psycopg block, and Starlette runs such endpoints in its
pool of threads, ``request_threads`` of them (they bound the pages waiting for their
audit, not those waiting to be sent, which the event loop sends once a route has returned its
answer); only ``/health``, which blocks on nothing, runs on the event loop. One uvicorn
process serves it (ADR-0011), which is what lets the rate limit live in memory. ``/docs`` is the
Swagger UI FastAPI ships (its assets come from a CDN); there is no ReDoc. ``/health``, ``/ready``,
``/docs`` and ``/openapi.json`` need no key, so no rate limit. A path with a trailing slash is not
redirected to the one without (``redirect_slashes=False``): it is a 404 like any unknown path, as
a redirect would come before authentication and, behind a misconfigured proxy, send the client to
repeat its key over plain HTTP.

The OpenAPI document is FastAPI's with three changes made once for every route: a route that
answers ``HEAD`` is documented by its ``GET`` alone, as ``HEAD`` is ``GET`` without the body,
every response documents the ``X-Request-ID`` it carries (:mod:`streamhouse.api.middleware`), and
every successful response of a route with personal data its ``Cache-Control: no-store``
(:mod:`streamhouse.api.personal`).
"""

from __future__ import annotations

import copy
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import anyio.to_thread
import pyarrow
from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.routing import APIRoute, iter_route_contexts
from starlette.routing import BaseRoute
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

import streamhouse
from streamhouse.api.context import ApiContext
from streamhouse.api.docs_page import docs_response
from streamhouse.api.errors import install_error_handlers
from streamhouse.api.middleware import REQUEST_ID_DOC, REQUEST_ID_HEADER, RequestContextMiddleware
from streamhouse.api.personal import NoStoreMiddleware, document_no_store
from streamhouse.api.routes import admin, data, exports, grants, health, me, metrics, quality
from streamhouse.logging import get_logger

_log = get_logger(__name__)


class _Api(FastAPI):
    """FastAPI with the OpenAPI document of this API (see the module's docstring)."""

    def openapi(self) -> dict[str, Any]:
        """The document, made on the first call with FastAPI's own arguments; kept after.

        They are those of ``FastAPI.openapi()``, one by one: a test compares them with the
        parameters of ``get_openapi``, so an upgrade that adds one fails it.
        """
        if not self.openapi_schema:
            document = get_openapi(
                title=self.title,
                version=self.version,
                openapi_version=self.openapi_version,
                summary=self.summary,
                description=self.description,
                terms_of_service=self.terms_of_service,
                contact=self.contact,
                license_info=self.license_info,
                routes=[_without_head(rc.route) for rc in iter_route_contexts(self.routes)],
                webhooks=self.webhooks.routes,
                tags=self.openapi_tags,
                servers=self.servers,
                separate_input_output_schemas=self.separate_input_output_schemas,
                external_docs=self.openapi_external_docs,
            )
            self.openapi_schema = _with_request_id(document_no_store(document))
        return self.openapi_schema


def _without_head(route: BaseRoute) -> BaseRoute:
    """``route`` as the document shows it: a copy without ``HEAD`` if it answers ``HEAD`` too.

    One operation per method would give a ``HEAD`` operation with the body of the ``GET`` and the
    same operationId; the route itself, which serves the requests, keeps both methods.
    """
    if not isinstance(route, APIRoute) or route.methods is None or "HEAD" not in route.methods:
        return route
    shown = copy.copy(route)
    shown.methods = route.methods - {"HEAD"}
    return shown


def _with_request_id(document: dict[str, Any]) -> dict[str, Any]:
    """``document`` with the request id among the headers of each of its responses."""
    headers = document.setdefault("components", {}).setdefault("headers", {})
    headers[REQUEST_ID_HEADER] = copy.deepcopy(REQUEST_ID_DOC)
    reference = f"#/components/headers/{REQUEST_ID_HEADER}"
    for operations in document["paths"].values():
        for operation in operations.values():
            for response in operation["responses"].values():
                response.setdefault("headers", {})[REQUEST_ID_HEADER] = {"$ref": reference}
    return document


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Set the threads of the synchronous routes to ``request_threads`` for the life of the app,
    and run the export worker of the context, if it has one, as long as the app.

    Starlette runs a synchronous route or dependency in a thread of anyio's default limiter, which
    belongs to the event loop: only a coroutine on that loop can size it, so it is done here. The
    worker runs in a thread of its own, outside that limiter; stopping it waits a bounded time
    for the export under way, in a thread, so the event loop goes on meanwhile.
    """
    ctx: ApiContext = app.state.ctx
    anyio.to_thread.current_default_thread_limiter().total_tokens = ctx.settings.request_threads
    # compose asks Arrow for jemalloc; without it, Arrow warns on stderr and falls back
    # to mimalloc, and the memory measured no longer holds: the log says which pool is in use.
    _log.info("api_arrow_memory_pool", backend=pyarrow.default_memory_pool().backend_name)
    worker = ctx.export_worker
    if worker is None:
        yield
        return
    worker.start()
    try:
        yield
    finally:
        await anyio.to_thread.run_sync(worker.stop)


def create_app(ctx: ApiContext) -> FastAPI:
    """The app over ``ctx``, which it keeps in ``app.state.ctx``."""
    app = _Api(
        lifespan=_lifespan,
        title="streamhouse API",
        version=streamhouse.__version__,
        docs_url=None,
        redoc_url=None,
        swagger_ui_oauth2_redirect_url=None,  # keys are bearer tokens: no OAuth2 flow to finish
        redirect_slashes=False,
    )
    app.state.ctx = ctx
    install_error_handlers(app)
    app.add_middleware(NoStoreMiddleware)
    app.add_middleware(RequestContextMiddleware, metrics=ctx.metrics)
    app.add_middleware(ProxyHeadersMiddleware, trusted_hosts=ctx.settings.forwarded_allow_ips)

    if app.openapi_url:
        openapi_url = app.openapi_url
        app.routes[:] = [r for r in app.routes if getattr(r, "path", None) != openapi_url]

        @app.api_route(openapi_url, methods=["GET", "HEAD"], include_in_schema=False)
        def openapi_document() -> JSONResponse:
            return JSONResponse(app.openapi())

    @app.get("/docs", include_in_schema=False)
    def swagger_docs() -> HTMLResponse:
        return docs_response(app.openapi_url or "/openapi.json")

    app.include_router(health.router)
    app.include_router(metrics.router)
    app.include_router(quality.router)
    app.include_router(me.router)
    app.include_router(data.router)
    app.include_router(grants.router)
    app.include_router(exports.router)
    app.include_router(admin.router)
    return app
