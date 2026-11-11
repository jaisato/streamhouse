"""The FastAPI application of the data portability API.

Its endpoints are synchronous: DuckDB and psycopg block, and Starlette runs such endpoints in its
pool of threads; only ``/health``, which blocks on nothing, runs on the event loop. One uvicorn
process serves it (ADR-0011), which is what lets the rate limit live in memory. ``/docs`` is the
Swagger UI FastAPI ships (its assets come from a CDN); there is no ReDoc. ``/health``, ``/ready``,
``/docs`` and ``/openapi.json`` need no key, so no rate limit. A path with a trailing slash is not
redirected to the one without (``redirect_slashes=False``): it is a 404 like any unknown path, as
a redirect would come before authentication and, behind a misconfigured proxy, send the client to
repeat its key over plain HTTP.
"""

from __future__ import annotations

from fastapi import FastAPI

import streamhouse
from streamhouse.api.context import ApiContext
from streamhouse.api.errors import install_error_handlers
from streamhouse.api.middleware import RequestContextMiddleware
from streamhouse.api.routes import admin, health, me


def create_app(ctx: ApiContext) -> FastAPI:
    """The app over ``ctx``, which it keeps in ``app.state.ctx``."""
    app = FastAPI(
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
