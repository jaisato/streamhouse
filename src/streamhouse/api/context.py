"""What the routes of the API share: settings, database, keys, audit log, grants, rate limit,
probes, data.

:func:`build_context` makes it from the settings once per process, and :func:`assemble_context`
is how anything makes one from its parts; :func:`~streamhouse.api.app.create_app` keeps it in
``app.state.ctx`` and the routes reach it through :data:`Ctx`. Silver and the aggregates live in
the bucket of the streaming job (``STREAMHOUSE_STREAMING_BUCKET``), not in the lakehouse bucket of
:class:`~streamhouse.config.S3Settings`: the holders' data are read there, and so are the
sessions the lakehouse probe reads.
"""

from __future__ import annotations

import threading
import time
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
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.ratelimit import TokenBucketLimiter
from streamhouse.api.security import LABEL_API_KEY, derive_subkey
from streamhouse.api.sharing.grants import GrantStore
from streamhouse.clock import Clock, SystemClock
from streamhouse.config import ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings
from streamhouse.lakehouse.duck import connect


@dataclass(frozen=True, slots=True)
class ApiContext:
    """Everything a request may need, made once for the process.

    ``probes`` are the checks of ``/ready``, each waited for ``probe_timeout_s`` from the start of
    its execution; ``readiness`` runs them for every call of ``/ready``, with at most one
    execution of each in flight and each result kept two seconds by ``monotonic``
    (:class:`~streamhouse.api.health.ProbeRunner`). ``duck`` is the one DuckDB connection of the
    process and the bound on the queries in flight on it, the lakehouse probe's included;
    ``sources`` says where each holder's data are read from. ``grants`` keeps the holders' grants
    to third parties, audited in ``audit``. ``verifying`` is held by the
    verification of the audit chain that ``POST /admin/audit/verify`` runs, one at a time for the
    process.
    """

    settings: ApiSettings
    engine: Engine
    keys: KeyStore
    audit: AuditLog
    grants: GrantStore
    limiter: TokenBucketLimiter
    clock: Clock
    probes: Sequence[Probe]
    duck: DuckPool
    sources: DataSources
    probe_timeout_s: float = PROBE_TIMEOUT_S
    monotonic: Callable[[], float] = field(default=time.monotonic, repr=False, compare=False)
    readiness: ProbeRunner = field(init=False, repr=False, compare=False)
    verifying: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        # Frozen: the field made from the others is set past the dataclass's own __setattr__.
        runner = ProbeRunner(self.probes, self.probe_timeout_s, monotonic=self.monotonic)
        object.__setattr__(self, "readiness", runner)


def assemble_context(
    settings: ApiSettings,
    engine: Engine,
    clock: Clock,
    probes: Sequence[Probe],
    *,
    duck: DuckPool,
    sources: DataSources,
    probe_timeout_s: float = PROBE_TIMEOUT_S,
    monotonic: Callable[[], float] = time.monotonic,
) -> ApiContext:
    """The context over its parts: the one place that wires them together.

    Keys are hashed with the subkey of ``settings.key_pepper`` for API keys and looked up in
    ``engine``, the limiter holds ``rate_limit_burst`` requests per key and earns
    ``rate_limit_per_minute``, and the keys, the audit log, the grants and the limiter all read
    ``clock``. The grants live in ``engine`` and are audited in the same log as the rest. The
    holders' data are read from ``sources`` through ``duck``; ``monotonic`` times the probes.
    :func:`build_context` gives it the service's parts; the offline app of the OpenAPI document
    and the tests give it theirs.
    """
    audit = AuditLog(clock)
    return ApiContext(
        settings=settings,
        engine=engine,
        keys=KeyStore(engine, derive_subkey(settings.key_pepper, LABEL_API_KEY), clock),
        audit=audit,
        grants=GrantStore(engine, audit, clock),
        limiter=TokenBucketLimiter(
            settings.rate_limit_per_minute, settings.rate_limit_burst, clock
        ),
        clock=clock,
        probes=tuple(probes),
        duck=duck,
        sources=sources,
        probe_timeout_s=probe_timeout_s,
        monotonic=monotonic,
    )


def build_context(
    settings: ApiSettings,
    db: DatabaseSettings,
    s3: S3Settings,
    location: StreamingLocationSettings,
) -> ApiContext:
    """The context of the service: Postgres of ``db``, the system clock, the store and probes.

    The data are read from the streaming bucket of ``location`` in the store of ``s3``, through a
    pool of ``max_concurrent_queries`` slots on one DuckDB connection, which the lakehouse probe
    uses too to read ``charging_sessions``. Nothing connects yet: the engine and the pool open
    their connections when first used.
    """
    engine = make_engine(db)
    pool = DuckPool(duckdb_factory(settings, s3), settings.max_concurrent_queries)
    sources = DataSources.from_settings(location)
    return assemble_context(
        settings,
        engine,
        SystemClock(),
        (postgres_probe(engine), lakehouse_probe(pool, sources.sessions)),
        duck=pool,
        sources=sources,
    )


#: Seconds an operation of httpfs waits for the store (to connect, send or receive) before it
#: fails, and the retries it gets. Resolving the store's name is not within them: with the
#: resolver of compose (one try of 1 s), a page found its store gone in 2 to 4 s, measured.
HTTP_TIMEOUT_S = 3
HTTP_RETRIES = 1


def duckdb_factory(
    settings: ApiSettings, s3: S3Settings
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """DuckDB connections to the store of ``s3``, in UTC and within the API's memory and threads.

    They keep their connections to the store open from one file to the next
    (``httpfs_connection_caching``): a query reads every file of its table that it
    cannot prune, a few hundred in a day of Silver before its compaction, and without it opened a
    connection for each one (690 per query on 688 files, 841 on 836, measured), which ran the
    container out of ports within a minute of steady reads; with it, 3 to 7 (7 on 836 and on
    1 020 files). It only reuses connections: no table's
    state is cached, so a new commit is in the next query. An operation of httpfs that the store
    does not answer within :data:`HTTP_TIMEOUT_S` fails after :data:`HTTP_RETRIES` retry
    (DuckDB's defaults, 30 s and 3, held a slot for up to two minutes).
    """

    def open_connection() -> duckdb.DuckDBPyConnection:
        con = connect(s3)
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET memory_limit = ?", [settings.duckdb_memory_limit])
        con.execute("SET threads = ?", [settings.duckdb_threads])
        # GLOBAL: a plain SET is the connection's own, and the pool's cursors would not see it.
        con.execute("SET GLOBAL httpfs_connection_caching = true")
        con.execute("SET GLOBAL http_timeout = ?", [HTTP_TIMEOUT_S])
        con.execute("SET GLOBAL http_retries = ?", [HTTP_RETRIES])
        return con

    return open_connection


def get_context(request: Request) -> ApiContext:
    """The context of the app that serves ``request``: a FastAPI dependency."""
    ctx: ApiContext = request.app.state.ctx
    return ctx


#: A route's parameter for the context: ``def route(ctx: Ctx) -> ...``.
Ctx = Annotated[ApiContext, Depends(get_context)]
