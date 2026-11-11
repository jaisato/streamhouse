"""What the routes of the API share: settings, database, keys, audit log, rate limit and probes.

:func:`build_context` makes it from the settings once per process, and :func:`assemble_context`
is how anything makes one from its parts; :func:`~streamhouse.api.app.create_app` keeps it in
``app.state.ctx`` and the routes reach it through :data:`Ctx`. Silver and the aggregates live in
the bucket of the streaming job (``STREAMHOUSE_STREAMING_BUCKET``), not in the lakehouse bucket of
:class:`~streamhouse.config.S3Settings`, so the lakehouse probe reads the sessions there.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Annotated

import duckdb
from fastapi import Depends, Request
from sqlalchemy import Engine

from streamhouse.api.audit import AuditLog
from streamhouse.api.db import make_engine
from streamhouse.api.health import (
    PROBE_TIMEOUT_S,
    Probe,
    ProbeRunner,
    lakehouse_probe,
    postgres_probe,
)
from streamhouse.api.keys import KeyStore
from streamhouse.api.ratelimit import TokenBucketLimiter
from streamhouse.api.security import LABEL_API_KEY, derive_subkey
from streamhouse.clock import Clock, SystemClock
from streamhouse.config import ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings
from streamhouse.lakehouse.duck import connect
from streamhouse.lakehouse.specs import CHARGING_SESSIONS


@dataclass(frozen=True, slots=True)
class ApiContext:
    """Everything a request may need, made once for the process.

    ``probes`` are the checks of ``/ready``, each waited for ``probe_timeout_s`` from the start of
    its execution; ``readiness`` runs them for every call of ``/ready``, with at most one
    execution of each in flight (:class:`~streamhouse.api.health.ProbeRunner`). ``verifying`` is
    held by the verification of the audit chain that ``POST /admin/audit/verify`` runs, one at a
    time for the process.
    """

    settings: ApiSettings
    engine: Engine
    keys: KeyStore
    audit: AuditLog
    limiter: TokenBucketLimiter
    clock: Clock
    probes: Sequence[Probe]
    probe_timeout_s: float = PROBE_TIMEOUT_S
    readiness: ProbeRunner = field(init=False, repr=False, compare=False)
    verifying: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        # Frozen: the field made from the others is set past the dataclass's own __setattr__.
        object.__setattr__(self, "readiness", ProbeRunner(self.probes, self.probe_timeout_s))


def assemble_context(
    settings: ApiSettings,
    engine: Engine,
    clock: Clock,
    probes: Sequence[Probe],
    *,
    probe_timeout_s: float = PROBE_TIMEOUT_S,
) -> ApiContext:
    """The context over its parts: the one place that wires them together.

    Keys are hashed with the subkey of ``settings.key_pepper`` for API keys and looked up in
    ``engine``, the limiter holds ``rate_limit_burst`` requests per key and earns
    ``rate_limit_per_minute``, and the keys, the audit log and the limiter all read ``clock``.
    :func:`build_context` gives it the service's parts; the offline app of the OpenAPI document
    and the tests give it theirs.
    """
    return ApiContext(
        settings=settings,
        engine=engine,
        keys=KeyStore(engine, derive_subkey(settings.key_pepper, LABEL_API_KEY), clock),
        audit=AuditLog(clock),
        limiter=TokenBucketLimiter(
            settings.rate_limit_per_minute, settings.rate_limit_burst, clock
        ),
        clock=clock,
        probes=tuple(probes),
        probe_timeout_s=probe_timeout_s,
    )


def build_context(
    settings: ApiSettings,
    db: DatabaseSettings,
    s3: S3Settings,
    location: StreamingLocationSettings,
) -> ApiContext:
    """The context of the service: Postgres of ``db``, the system clock and real probes.

    The lakehouse probe reads ``charging_sessions`` in the streaming bucket of ``location``.
    Nothing connects yet: the engine opens its connections when first used.
    """
    engine = make_engine(db)
    sessions = f"s3://{location.bucket}/{CHARGING_SESSIONS.path}"
    return assemble_context(
        settings,
        engine,
        SystemClock(),
        (postgres_probe(engine), lakehouse_probe(_duckdb_connect(settings, s3), sessions)),
    )


def _duckdb_connect(
    settings: ApiSettings, s3: S3Settings
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """DuckDB connections to the store of ``s3``, in UTC and within the API's memory and threads."""

    def open_connection() -> duckdb.DuckDBPyConnection:
        con = connect(s3)
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET memory_limit = ?", [settings.duckdb_memory_limit])
        con.execute("SET threads = ?", [settings.duckdb_threads])
        return con

    return open_connection


def get_context(request: Request) -> ApiContext:
    """The context of the app that serves ``request``: a FastAPI dependency."""
    ctx: ApiContext = request.app.state.ctx
    return ctx


#: A route's parameter for the context: ``def route(ctx: Ctx) -> ...``.
Ctx = Annotated[ApiContext, Depends(get_context)]
