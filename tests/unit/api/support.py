"""What the tests of the FastAPI app share: a context on a migrated SQLite database and fakes."""

from __future__ import annotations

import secrets
import sqlite3
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field

from pydantic import SecretStr
from sqlalchemy import Engine, create_engine
from sqlalchemy.pool import StaticPool

from streamhouse.api.audit import AuditLog
from streamhouse.api.context import ApiContext
from streamhouse.api.health import PROBE_TIMEOUT_S, Probe, ProbeResult
from streamhouse.api.keys import KeyStore
from streamhouse.api.migrate import upgrade
from streamhouse.api.ratelimit import TokenBucketLimiter
from streamhouse.api.security import LABEL_API_KEY, ApiKey, derive_subkey
from streamhouse.config import ApiSettings
from tests.unit.api.conftest import FakeClock

#: A driver_pseudo_id, as the producer derives it: 64 lowercase hex digits.
HOLDER = secrets.token_hex(32)
#: The slug of the organisation of the third-party keys.
ORGANISATION = "acme-fleet"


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
) -> Iterator[ApiContext]:
    """A context as :func:`~streamhouse.api.context.build_context` makes it, on test doubles.

    The database is a new :func:`thread_safe_engine` unless ``engine`` is given; the pepper is
    made now, for this context only.
    """
    settings = ApiSettings(
        key_pepper=SecretStr(secrets.token_hex(24)),
        rate_limit_per_minute=per_minute,
        rate_limit_burst=burst,
    )
    database = engine if engine is not None else thread_safe_engine()
    try:
        yield ApiContext(
            settings=settings,
            engine=database,
            keys=KeyStore(database, derive_subkey(settings.key_pepper, LABEL_API_KEY), clock),
            audit=AuditLog(clock),
            limiter=TokenBucketLimiter(per_minute, burst, clock),
            clock=clock,
            probes=tuple(probes),
            probe_timeout_s=probe_timeout_s,
        )
    finally:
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


class LockNotAvailable(sqlite3.OperationalError):
    """A driver error with a SQLSTATE, as psycopg raises them: a lock not granted in time.

    A SQLite error underneath, so SQLAlchemy wraps it as it wraps psycopg's on Postgres.
    """

    sqlstate = "55P03"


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
