"""The FastAPI application of the data portability API.

Its endpoints are synchronous: DuckDB and psycopg block, and Starlette runs such endpoints in its
pool of threads; only ``/health``, which blocks on nothing, runs on the event loop. One uvicorn
process serves it (ADR-0011), which is what lets the rate limit live in memory. ``/docs`` is the
Swagger UI FastAPI ships (its assets come from a CDN); there is no ReDoc. ``/health``, ``/ready``,
``/docs`` and ``/openapi.json`` need no key, so no rate limit. A path with a trailing slash is not
redirected to the one without (``redirect_slashes=False``): it is a 404 like any unknown path, as
a redirect would come before authentication and, behind a misconfigured proxy, send the client to
repeat its key over plain HTTP.

The OpenAPI document is FastAPI's with two changes made once for every route: a route that
answers ``HEAD`` is documented by its ``GET`` alone, as ``HEAD`` is ``GET`` without the body, and
every response documents the ``X-Request-ID`` it carries (:mod:`streamhouse.api.middleware`).
"""

from __future__ import annotations

import copy
from typing import Any

from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi
from fastapi.routing import APIRoute
from starlette.routing import BaseRoute

import streamhouse
from streamhouse.api.context import ApiContext
from streamhouse.api.errors import install_error_handlers
from streamhouse.api.middleware import REQUEST_ID_HEADER, RequestContextMiddleware
from streamhouse.api.routes import admin, health, me

#: What the document says of the request id, once, for every response to point to.
_REQUEST_ID_DOC: dict[str, Any] = {
    "description": (
        "Identificador de la petición: el `X-Request-ID` que mandaste si casa entero con"
        " `^[A-Za-z0-9-]{8,64}$`; si no, uno nuevo (UUIDv7). Es el mismo que llevan los logs y la"
        " auditoría de la petición."
    ),
    "schema": {"type": "string"},
}


class _Api(FastAPI):
    """FastAPI with the OpenAPI document of this API (see the module's docstring)."""

    def openapi(self) -> dict[str, Any]:
        """The document, made on the first call with FastAPI's own arguments; kept after."""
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
                routes=[_without_head(route) for route in self.routes],
                webhooks=self.webhooks.routes,
                tags=self.openapi_tags,
                servers=self.servers,
                separate_input_output_schemas=self.separate_input_output_schemas,
                external_docs=self.openapi_external_docs,
            )
            self.openapi_schema = _with_request_id(document)
        return self.openapi_schema


def _without_head(route: BaseRoute) -> BaseRoute:
    """``route`` as the document shows it: a copy without ``HEAD`` if it answers ``HEAD`` too.

    One operation per method would give a ``HEAD`` operation with the body of the ``GET`` and the
    same operationId; the route itself, which serves the requests, keeps both methods.
    """
    if not isinstance(route, APIRoute) or "HEAD" not in route.methods:
        return route
    shown = copy.copy(route)
    shown.methods = route.methods - {"HEAD"}
    return shown


def _with_request_id(document: dict[str, Any]) -> dict[str, Any]:
    """``document`` with the request id among the headers of each of its responses."""
    headers = document.setdefault("components", {}).setdefault("headers", {})
    headers[REQUEST_ID_HEADER] = copy.deepcopy(_REQUEST_ID_DOC)
    reference = f"#/components/headers/{REQUEST_ID_HEADER}"
    for operations in document["paths"].values():
        for operation in operations.values():
            for response in operation["responses"].values():
                response.setdefault("headers", {})[REQUEST_ID_HEADER] = {"$ref": reference}
    return document


def create_app(ctx: ApiContext) -> FastAPI:
    """The app over ``ctx``, which it keeps in ``app.state.ctx``."""
    app = _Api(
        title="streamhouse API",
        version=streamhouse.__version__,
        docs_url="/docs",
        redoc_url=None,
        swagger_ui_oauth2_redirect_url=None,  # keys are bearer tokens: no OAuth2 flow to finish
        redirect_slashes=False,
    )
    app.state.ctx = ctx
    install_error_handlers(app)
    app.add_middleware(RequestContextMiddleware)
    app.include_router(health.router)
    app.include_router(me.router)
    app.include_router(admin.router)
    return app
