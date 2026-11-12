"""What the routes of the API share: settings, database, keys, audit log, grants, exports, rate
limit, probes, data, and the worker of the exports.

:func:`build_context` makes it from the settings once per process, and :func:`assemble_context`
is how anything makes one from its parts; :func:`~streamhouse.api.app.create_app` keeps it in
``app.state.ctx`` and the routes reach it through :data:`Ctx`. Silver and the aggregates live in
the bucket of the streaming job (``STREAMHOUSE_STREAMING_BUCKET``), not in the lakehouse bucket of
:class:`~streamhouse.config.S3Settings`: the holders' data are read there, and so are the
sessions the lakehouse probe reads. The exports are written to the exports bucket.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from functools import partial
from typing import Annotated

import duckdb
from fastapi import Depends, Request
from sqlalchemy import Engine

from streamhouse.api.audit import AnchorSource, AuditLog
from streamhouse.api.audit_anchors import S3AuditAnchors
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
from streamhouse.api.sharing.export_objects import S3ExportObjects
from streamhouse.api.sharing.export_worker import ExportWorker, run_pending
from streamhouse.api.sharing.exports import ExportJobStore
from streamhouse.api.sharing.grants import GrantStore
from streamhouse.api.sharing.presign import Presigner
from streamhouse.clock import Clock, SystemClock
from streamhouse.config import ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings
from streamhouse.lakehouse.duck import connect


@dataclass(frozen=True, slots=True)
class ApiContext:
    """Everything a request may need, made once for the process.

    ``probes`` are the checks of ``/ready``, each waited for ``probe_timeout_s`` from the start of
    its execution; ``readiness`` runs them for every call of ``/ready``, with at most one
    execution of each in flight and each result kept two seconds by ``monotonic``
    (:class:`~streamhouse.api.health.ProbeRunner`). ``duck`` is the DuckDB connection of the
    queries and the bound on the queries in flight on it, the lakehouse probe's included (the
    export worker writes with another instance of DuckDB, its own); ``sources`` says where each
    holder's data are read from. ``grants`` keeps the holders' grants
    to third parties and ``exports`` the queue of their exports, both audited in ``audit``;
    ``presigner`` signs the links to the files of an export. ``export_worker`` runs that queue in
    a thread that the app starts and stops with itself; ``None`` when the process runs none.
    ``verifying`` is held by the verification of the audit chain that ``POST /admin/audit/verify``
    runs, one at a time for the process, against the newest anchor of ``anchors`` (``None``: the
    chain alone).
    """

    settings: ApiSettings
    engine: Engine
    keys: KeyStore
    audit: AuditLog
    grants: GrantStore
    exports: ExportJobStore
    presigner: Presigner
    limiter: TokenBucketLimiter
    clock: Clock
    probes: Sequence[Probe]
    duck: DuckPool
    sources: DataSources
    export_worker: ExportWorker | None = None
    anchors: AnchorSource | None = None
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
    s3: S3Settings,
    export_pool: DuckPool | None = None,
    anchors: AnchorSource | None = None,
    probe_timeout_s: float = PROBE_TIMEOUT_S,
    monotonic: Callable[[], float] = time.monotonic,
) -> ApiContext:
    """The context over its parts: the one place that wires them together.

    Keys are hashed with the subkey of ``settings.key_pepper`` for API keys and looked up in
    ``engine``, the limiter holds ``rate_limit_burst`` requests per key and earns
    ``rate_limit_per_minute``, and the keys, the audit log, the grants, the exports and the
    limiter all read ``clock``. The grants and the exports live in ``engine`` and are audited in
    the same log as the rest. The holders' data are read from ``sources`` through ``duck``;
    ``monotonic`` times the probes. A holder may have ``max_open_exports`` exports open. The
    links to the files of an export are signed with the credentials of ``s3`` for
    ``public_s3_endpoint`` (or else the store's own) and live ``export_url_ttl_seconds`` at most.
    With an ``export_pool``, a worker runs the exports on it,
    one at a time: each cuts ``settle_seconds`` back (settled data alone), expires after
    ``export_retention_days`` and is written to the exports bucket of ``s3``; it looks for the
    next every ``export_poll_seconds`` while there is none. The audit chain is verified against
    the newest anchor of ``anchors``, if given. :func:`build_context` gives it the service's
    parts; the offline app of the OpenAPI document and the tests give it theirs.
    """
    audit = AuditLog(clock)
    exports = ExportJobStore(engine, audit, clock, max_open=settings.max_open_exports)
    worker = None
    if export_pool is not None:
        work = partial(
            run_pending,
            exports,
            export_pool,
            sources,
            S3ExportObjects(s3),
            clock=clock,
            settle_seconds=settings.settle_seconds,
            retention_days=settings.export_retention_days,
            max_jobs=1,
        )
        worker = ExportWorker(work, export_pool, poll_seconds=settings.export_poll_seconds)
    return ApiContext(
        settings=settings,
        engine=engine,
        keys=KeyStore(engine, derive_subkey(settings.key_pepper, LABEL_API_KEY), clock),
        audit=audit,
        grants=GrantStore(engine, audit, clock),
        exports=exports,
        presigner=Presigner(s3, settings.public_s3_endpoint, settings.export_url_ttl_seconds),
        limiter=TokenBucketLimiter(
            settings.rate_limit_per_minute, settings.rate_limit_burst, clock
        ),
        clock=clock,
        probes=tuple(probes),
        duck=duck,
        sources=sources,
        export_worker=worker,
        anchors=anchors,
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
    uses too to read ``charging_sessions``. Unless ``export_worker_enabled`` is false, the export
    worker gets a pool of its own, of one slot (:func:`export_duckdb_factory`). The anchors of the
    audit chain are read from the quality bucket of ``s3``. Nothing connects yet: the engine, the
    pools and the anchors open their connections when first used.
    """
    engine = make_engine(db)
    pool = DuckPool(duckdb_factory(settings, s3), settings.max_concurrent_queries)
    sources = DataSources.from_settings(location)
    export_pool = (
        DuckPool(export_duckdb_factory(settings, s3), 1) if settings.export_worker_enabled else None
    )
    return assemble_context(
        settings,
        engine,
        SystemClock(),
        (postgres_probe(engine), lakehouse_probe(pool, sources.sessions)),
        duck=pool,
        sources=sources,
        s3=s3,
        export_pool=export_pool,
        anchors=S3AuditAnchors(s3),
    )


#: Seconds an operation of httpfs waits for the store (to connect, send or receive) before it
#: fails, and the retries it gets. Resolving the store's name is not within them: with the
#: resolver of compose (one try of 1 s), a page found its store gone in 2 to 4 s, measured.
HTTP_TIMEOUT_S = 3
HTTP_RETRIES = 1


def duckdb_factory(
    settings: ApiSettings, s3: S3Settings
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """The DuckDB connections of the routes' queries: :func:`store_connections` within the API's
    ``duckdb_memory_limit`` and ``duckdb_threads``."""
    return store_connections(
        s3, memory_limit=settings.duckdb_memory_limit, threads=settings.duckdb_threads
    )


def export_duckdb_factory(
    settings: ApiSettings, s3: S3Settings
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """The DuckDB connections of the export worker: :func:`export_connections` within
    ``export_duckdb_memory_limit`` and ``duckdb_threads``."""
    return export_connections(
        s3, memory_limit=settings.export_duckdb_memory_limit, threads=settings.duckdb_threads
    )


#: The largest file the uploads of an export to the store are sized for: the least DuckDB takes.
#: DuckDB writes a file to S3 in up to 10 000 parts, each a buffer within its memory limit sized
#: as that largest file over 10 000: about 5 MiB here, 80 MiB with its default of 800GB.
EXPORT_UPLOAD_MAX_FILE = "50GB"
#: The parts of an export being uploaded at once, each a buffer of about 5 MiB within the memory
#: limit: DuckDB's 50 could take 250 MiB of the 256MB when the store is slower than the writer.
EXPORT_UPLOAD_THREADS = 4


def export_connections(
    s3: S3Settings, *, memory_limit: str, threads: int
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """The connections of :func:`store_connections` as an export needs them: they never spill to
    disk and they upload in small parts, a few at a time.

    With nowhere to spill (``temp_directory`` empty), what does not fit in ``memory_limit`` fails
    with ``OutOfMemoryException``. DuckDB's default directory, ``.tmp`` under the working
    directory, is on the read-only file system of the ``api`` container, and the one place it
    could write there, the tmpfs of ``/tmp``, is memory of the same container: spilling there
    would only move the memory out of DuckDB's limit, and the container could be killed for it.
    The uploads go in parts of about 5 MiB (:data:`EXPORT_UPLOAD_MAX_FILE`): with DuckDB's own,
    of 80 MiB, a part took a third of 256MB and an export of 250 000 rows ran out of memory where
    with these one of 290 000 fits (measured against SeaweedFS). At most
    :data:`EXPORT_UPLOAD_THREADS` parts are in flight, so the buffers of the uploads stay small
    however slow the store is.
    """
    connections = store_connections(s3, memory_limit=memory_limit, threads=threads)

    def open_connection() -> duckdb.DuckDBPyConnection:
        con = connections()
        con.execute("SET temp_directory = ''")  # the database's own: every cursor sees it
        con.execute("SET GLOBAL s3_uploader_max_filesize = ?", [EXPORT_UPLOAD_MAX_FILE])
        con.execute("SET GLOBAL s3_uploader_thread_limit = ?", [EXPORT_UPLOAD_THREADS])
        return con

    return open_connection


def store_connections(
    s3: S3Settings, *, memory_limit: str, threads: int
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """DuckDB connections to the store of ``s3``, in UTC and within ``memory_limit`` and
    ``threads``.

    They keep their connections to the store open from one file to the next
    (``httpfs_connection_caching``): a query reads every file of its table that it
    cannot prune, a few hundred in a day of Silver before its compaction, and without it opened a
    connection for each one (690 per query on 688 files, 841 on 836, measured), which ran the
    container out of ports within a minute of steady reads; with it, 3 to 7 (7 on 836 and on
    1 020 files). It only reuses connections: no table's
    state is cached, so a new commit is in the next query. An operation of httpfs that the store
    does not answer within :data:`HTTP_TIMEOUT_S` fails after :data:`HTTP_RETRIES` retry
    (DuckDB's defaults, 30 s and 3, held a slot for up to two minutes).

    They also start the background thread of the jemalloc built into DuckDB
    (``allocator_background_threads``), which gives back to the system the memory DuckDB lets go:
    without it, what a large export or page had used stayed taken by the process. The thread is
    the process's, and each new instance of DuckDB sets it to its own value as it opens (off
    unless set), so every instance of the service turns it on: the queries' and the export
    worker's, which opens with the first export. Closing either instance turns it off for the
    whole process, the other still open (measured): no pool is closed while the other serves
    (ADR-0013).
    """

    def open_connection() -> duckdb.DuckDBPyConnection:
        con = connect(s3)
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET memory_limit = ?", [memory_limit])
        con.execute("SET threads = ?", [threads])
        # GLOBAL: a plain SET is the connection's own, and the pool's cursors would not see it.
        con.execute("SET GLOBAL httpfs_connection_caching = true")
        con.execute("SET GLOBAL http_timeout = ?", [HTTP_TIMEOUT_S])
        con.execute("SET GLOBAL http_retries = ?", [HTTP_RETRIES])
        con.execute("SET GLOBAL allocator_background_threads = true")
        return con

    return open_connection


def get_context(request: Request) -> ApiContext:
    """The context of the app that serves ``request``: a FastAPI dependency."""
    ctx: ApiContext = request.app.state.ctx
    return ctx


#: A route's parameter for the context: ``def route(ctx: Ctx) -> ...``.
Ctx = Annotated[ApiContext, Depends(get_context)]
