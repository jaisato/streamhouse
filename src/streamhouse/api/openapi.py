"""The OpenAPI document of the API, as the repository keeps it in ``docs/openapi.json``.

``streamhouse api openapi`` (``make openapi``) writes it, and a unit test compares it with what
the app renders: a route that changes without regenerating it fails the tests. It holds the
routes, their keys (``HTTPBearer``) and the errors each route can answer with, all in the API's
own format (:mod:`streamhouse.api.errors`); never where the API is served, nor an example key.
"""

from __future__ import annotations

import json
import secrets

from fastapi import FastAPI
from pydantic import SecretStr
from sqlalchemy import create_engine

from streamhouse.api.app import create_app
from streamhouse.api.audit import AuditLog
from streamhouse.api.context import ApiContext
from streamhouse.api.keys import KeyStore
from streamhouse.api.ratelimit import TokenBucketLimiter
from streamhouse.api.security import LABEL_API_KEY, derive_subkey
from streamhouse.clock import SystemClock
from streamhouse.config import ApiSettings


def render(app: FastAPI) -> str:
    """The OpenAPI document of ``app`` as JSON with sorted keys, indented by two, ending in ``\\n``.

    The same routes always give the same bytes. ``servers`` is left out: where the API is served
    belongs to a deployment, not to its contract.
    """
    document = dict(app.openapi())
    document.pop("servers", None)
    return json.dumps(document, sort_keys=True, indent=2) + "\n"


def offline_app() -> FastAPI:
    """The app over a context that never serves a request, to render its document alone.

    The settings are the defaults whatever the environment says, the pepper is made now and
    dropped with the app, and the database is an in-memory SQLite engine that never connects: the
    document depends on the routes, not on a setting, a secret or a service that answers.
    """
    settings = ApiSettings.model_construct(key_pepper=SecretStr(secrets.token_hex(24)))
    engine = create_engine("sqlite://")
    clock = SystemClock()
    return create_app(
        ApiContext(
            settings=settings,
            engine=engine,
            keys=KeyStore(engine, derive_subkey(settings.key_pepper, LABEL_API_KEY), clock),
            audit=AuditLog(clock),
            limiter=TokenBucketLimiter(
                settings.rate_limit_per_minute, settings.rate_limit_burst, clock
            ),
            clock=clock,
            probes=(),
        )
    )
