"""The OpenAPI document of the API, as the repository keeps it in ``docs/openapi.json``.

``streamhouse api openapi`` (``make openapi``) writes it, and a unit test compares it with what
the app renders: a route that changes without regenerating it fails the tests. It holds the
routes, their keys (``HTTPBearer``) and the errors each route can answer with, all in the API's
own format (:mod:`streamhouse.api.errors`); never where the API is served, nor an example key.
"""

from __future__ import annotations

import json
import secrets

import duckdb
from fastapi import FastAPI
from pydantic import SecretStr
from sqlalchemy import create_engine

from streamhouse.api.app import create_app
from streamhouse.api.context import assemble_context
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.sources import DataSources
from streamhouse.clock import SystemClock
from streamhouse.config import ApiSettings, S3Settings


def render(app: FastAPI) -> str:
    """The OpenAPI document of ``app`` as JSON with sorted keys, indented by two, ending in ``\\n``.

    The same routes always give the same bytes. ``servers`` is left out: where the API is served
    belongs to a deployment, not to its contract. Text is kept as it is, not escaped
    (``ensure_ascii=False``): the descriptions are in Spanish, and whoever writes or reads the
    document does it in UTF-8 (``streamhouse api openapi``).
    """
    document = dict(app.openapi())
    document.pop("servers", None)
    return json.dumps(document, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def offline_app() -> FastAPI:
    """The app over a context that never serves a request, to render its document alone.

    The settings are the defaults whatever the environment says, the pepper is made now and
    dropped with the app, the database is an in-memory SQLite engine and DuckDB a pool of an
    in-memory database, neither of which ever connects, the store's credentials are made now too,
    there are no data to read and no export worker: the document depends on the routes, not on a
    setting, a secret or a service that answers.
    """
    settings = ApiSettings.model_construct(key_pepper=SecretStr(secrets.token_hex(24)))
    store = S3Settings.model_construct(
        access_key=SecretStr(secrets.token_hex(8)), secret_key=SecretStr(secrets.token_hex(16))
    )
    return create_app(
        assemble_context(
            settings,
            create_engine("sqlite://"),
            SystemClock(),
            probes=(),
            duck=DuckPool(duckdb.connect, settings.max_concurrent_queries),
            sources=DataSources(silver={}, sessions=""),
            s3=store,
        )
    )
