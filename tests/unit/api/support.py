"""What the API tests share: a clock to move, a context on a migrated SQLite database, fakes."""

from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import duckdb
from pydantic import SecretStr
from sqlalchemy import Engine, create_engine
from sqlalchemy.pool import StaticPool

from streamhouse.api.audit import Anchor, AnchorSource, AnchorsUnavailable, UnreadableAnchor
from streamhouse.api.context import ApiContext, assemble_context
from streamhouse.api.health import PROBE_TIMEOUT_S, Probe, ProbeResult
from streamhouse.api.migrate import upgrade
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.security import ApiKey
from streamhouse.api.sharing.grants import Grant, GrantStore
from streamhouse.config import ApiSettings, S3Settings
from streamhouse.lakehouse import duck
from tests.conftest import isolated_settings

#: Where a :class:`FakeClock` stands unless told otherwise: after every row of the fixtures of the
#: lakehouse, and more than their settling time after it.
START = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)
#: The lakehouse of the tests (``tests/fixtures/lakehouse``): two holders and their sessions.
LAKEHOUSE_FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "lakehouse"
#: What ``holders.json`` says of those fixtures: the two holders, their rows and their sessions.
HOLDERS: dict[str, Any] = json.loads(
    (LAKEHOUSE_FIXTURES / "holders.json").read_text(encoding="utf-8")
)
#: A driver_pseudo_id, as the producer derives it: 64 lowercase hex digits.
HOLDER = secrets.token_hex(32)
#: The slug of the organisation of the third-party keys.
ORGANISATION = "acme-fleet"
#: The largest page the service serves unless configured otherwise: more rows than any holder of
#: the fixtures has.
LARGEST_PAGE = 4_000
#: The object store of a test context, with credentials made now: the export links are signed
#: for it, and nothing here reaches it.
STORE = isolated_settings(
    S3Settings,
    access_key=SecretStr(secrets.token_hex(8)),
    secret_key=SecretStr(secrets.token_hex(16)),
)


class FakeClock:
    """Stands still until a test moves it, backwards too; safe to share between threads.

    The test client runs the app in a thread of its own and the app runs its routes in a pool of
    threads, so a test and the route it calls may read and move the clock at the same time.
    """

    def __init__(self, now: datetime = START) -> None:
        self._now = now
        self._lock = threading.Lock()

    def now(self) -> datetime:
        with self._lock:
            return self._now

    def sleep(self, seconds: float) -> None:
        self.advance(timedelta(seconds=seconds))

    def advance(self, delta: timedelta) -> None:
        with self._lock:
            self._now += delta

    def set(self, now: datetime) -> None:
        with self._lock:
            self._now = now


def thread_safe_engine() -> Engine:
    """A migrated in-memory SQLite database that any thread may use.

    The test client runs the app in a thread of its own and the app runs its routes in a pool of
    threads, so the single connection of the database has to cross threads. The client sends one
    request at a time, so two threads never use it at once.
    """
    engine = create_engine(
        "sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
    )
    upgrade(engine)
    return engine


@contextmanager
def api_context(
    clock: FakeClock,
    *,
    engine: Engine | None = None,
    probes: Sequence[Probe] = (),
    probe_timeout_s: float = PROBE_TIMEOUT_S,
    per_minute: int = 120,
    burst: int = 30,
    default_page_size: int | None = None,
    max_page_size: int | None = None,
    request_threads: int = 16,
    pool: DuckPool | None = None,
    sources: DataSources | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    export_pool: DuckPool | None = None,
    anchors: AnchorSource | None = None,
    metrics_token: str | SecretStr | None = None,
    max_exports_per_day: int = 10,
    max_grants_per_day: int = 20,
    max_in_flight_per_key: int = 2,
    forwarded_allow_ips: str = "127.0.0.1",
    auth_failures_per_minute: int = 20,
    auth_failures_burst: int = 10,
    quality_objects: Any = None,
    quality_max_concurrent: int = 4,
    quality_max_object_bytes: int = 10_485_760,
) -> Iterator[ApiContext]:
    """A context assembled as the service's is, on test doubles; its engine and pool closed after.

    The database is a new :func:`thread_safe_engine` unless ``engine`` is given; the pepper is
    made now, for this context only. The page sizes are the service's unless given. The data are
    ``sources``, or else the fixtures of the lakehouse, read through ``pool`` or else a pool of
    the settings' size over local DuckDB connections, which opens its connection on its first
    query only. ``monotonic`` is the clock of the probes' deadlines and of their results kept. The
    store is :data:`STORE` (presigning reaches no network). There is no export worker unless
    ``export_pool`` is given: the worker's own pool, closed after with the rest. The chain is
    verified against the anchors of ``anchors`` (such as :class:`KeptAnchors`), and without an
    anchor if none is given.
    """
    sizes: dict[str, Any] = {
        name: size
        for name, size in (
            ("default_page_size", default_page_size),
            ("max_page_size", max_page_size),
        )
        if size is not None
    }
    token = SecretStr(metrics_token) if isinstance(metrics_token, str) else metrics_token
    # Also made by module fixtures, before the test's own isolation.
    settings = isolated_settings(
        ApiSettings,
        key_pepper=SecretStr(secrets.token_hex(24)),
        metrics_token=token,
        rate_limit_per_minute=per_minute,
        rate_limit_burst=burst,
        request_threads=request_threads,
        max_exports_per_day=max_exports_per_day,
        max_grants_per_day=max_grants_per_day,
        max_in_flight_per_key=max_in_flight_per_key,
        forwarded_allow_ips=forwarded_allow_ips,
        auth_failures_per_minute=auth_failures_per_minute,
        auth_failures_burst=auth_failures_burst,
        quality_max_concurrent=quality_max_concurrent,
        quality_max_object_bytes=quality_max_object_bytes,
        **sizes,
    )
    database = engine if engine is not None else thread_safe_engine()
    queries = pool if pool is not None else DuckPool(duck.connect, settings.max_concurrent_queries)
    extra: dict[str, Any] = {}
    if quality_objects is not None:
        extra["quality_objects"] = quality_objects
    try:
        yield assemble_context(
            settings,
            database,
            clock,
            probes,
            duck=queries,
            sources=sources if sources is not None else DataSources.from_root(LAKEHOUSE_FIXTURES),
            s3=STORE,
            export_pool=export_pool,
            anchors=anchors,
            probe_timeout_s=probe_timeout_s,
            monotonic=monotonic,
            **extra,
        )
    finally:
        queries.close()
        if export_pool is not None:
            export_pool.close()
        database.dispose()


def holder_key(ctx: ApiContext) -> ApiKey:
    key, _ = ctx.keys.create("holder", HOLDER, "phone of the holder")
    return key


def third_party_key(ctx: ApiContext) -> ApiKey:
    key, _ = ctx.keys.create("third_party", ORGANISATION, "fleet manager")
    return key


def operator_key(ctx: ApiContext) -> ApiKey:
    key, _ = ctx.keys.create("operator", None, "on call")
    return key


def bearer(key: ApiKey | str) -> dict[str, str]:
    """The headers of a request that presents ``key``."""
    return {"Authorization": f"Bearer {key}"}


class LocalExportObjects:
    """The objects of the exports in a local directory laid out like the bucket.

    What the worker's tests write to instead of the store: an attempt's directory is made when its
    prefix is asked for, as DuckDB needs it to write a file there, while a bucket has none.
    ``deleted`` lists each prefix deleted, in order.
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self.deleted: list[str] = []

    def prefix(self, holder: str, job_id: UUID, attempt: int) -> str:
        directory = self.root / "holders" / holder / str(job_id) / str(attempt)
        directory.mkdir(parents=True, exist_ok=True)
        return f"{directory}/"

    def put(self, uri: str, body: bytes) -> None:
        Path(uri).write_bytes(body)

    def sha256(self, uri: str) -> str:
        return hashlib.sha256(Path(uri).read_bytes()).hexdigest()

    def delete_under(self, prefix: str) -> int:
        files = [path for path in Path(prefix).rglob("*") if path.is_file()]
        for path in files:
            path.unlink()
        self.deleted.append(prefix)
        return len(files)

    def files(self) -> dict[str, bytes]:
        """Every file under the root, by its path relative to the root."""
        return {
            str(path.relative_to(self.root)): path.read_bytes()
            for path in sorted(self.root.rglob("*"))
            if path.is_file()
        }


def stored_grant(store: GrantStore, grant_id: UUID, holder: str) -> Grant | None:
    """The grant ``grant_id`` of ``holder`` as the store keeps it, whatever its state, read as the
    holder lists their own; ``None`` if they have none with that id, whoever else may."""
    return next((grant for grant in store.for_holder(holder) if grant.id == grant_id), None)


class KeptAnchors:
    """The anchors of the audit chain kept in memory, as the quality bucket keeps them.

    ``written`` holds each anchor written, in order, and the newest up to a day is the last of
    them of that day or before. With ``unreadable`` set, the newest is an object of that day that
    holds no anchor; with ``unavailable``, the store does not answer.
    """

    def __init__(self, *written: Anchor) -> None:
        self.written = list(written)
        self.unreadable: date | None = None
        self.unavailable = False

    def write(self, anchor: Anchor) -> None:
        self.written.append(anchor)

    def newest(self, today: date) -> Anchor | None:
        if self.unavailable:
            raise ConnectionError("the store did not answer")
        if self.unreadable is not None:
            raise UnreadableAnchor(self.unreadable)
        kept = [anchor for anchor in self.written if anchor.date <= today]
        return kept[-1] if kept else None

    def latest(self, today: date) -> Anchor | None:
        """:meth:`newest`, but an error of the store is :class:`AnchorsUnavailable`, as the real
        one's is; an object that holds no anchor is still raised as it is."""
        try:
            return self.newest(today)
        except UnreadableAnchor:
            raise
        except Exception:
            raise AnchorsUnavailable from None


class LockNotAvailable(sqlite3.OperationalError):
    """A driver error with a SQLSTATE, as psycopg raises them: a lock not granted in time.

    A SQLite error underneath, so SQLAlchemy wraps it as it wraps psycopg's on Postgres.
    """

    sqlstate = "55P03"


class WithoutHttpfs:
    """A real DuckDB connection whose ``INSTALL httpfs`` fails, as with no network and no cache.

    Put in place of ``duckdb.connect`` (``monkeypatch.setattr(duck.duckdb, "connect", ...)``, given
    the real one), it makes :func:`streamhouse.lakehouse.duck.connect` fail inside DuckDB for a
    store, the way the service's first connection does; ``delta`` still installs and loads.
    """

    #: DuckDB's own words for it, which name the URL it could not reach.
    ERROR = (
        'Failed to download extension "httpfs" at URL'
        ' "http://extensions.duckdb.org/v1.5.6/linux_amd64/httpfs.duckdb_extension.gz"'
    )

    def __init__(self, connect: Callable[[], duckdb.DuckDBPyConnection]) -> None:
        self._con = connect()

    def execute(self, sql: str, params: object = None) -> object:
        if sql == "INSTALL httpfs":
            raise duckdb.IOException(self.ERROR)
        return self._con.execute(sql) if params is None else self._con.execute(sql, params)

    def close(self) -> None:
        self._con.close()


@dataclass
class FakeProbe:
    """A probe that answers ``ok`` with ``detail``, after ``release`` is set if one is given.

    A held probe waits at most 5 s, so a test that fails before releasing it leaves no thread
    behind for long; ``calls`` counts the times it ran and ``entered`` is set once it has started.
    """

    name: str
    ok: bool = True
    detail: str = "fine"
    release: threading.Event | None = None
    calls: list[None] = field(default_factory=list)
    entered: threading.Event = field(default_factory=threading.Event)

    def __call__(self) -> ProbeResult:
        self.calls.append(None)
        self.entered.set()
        if self.release is not None:
            self.release.wait(5)
        return ProbeResult(self.name, self.ok, self.detail)
