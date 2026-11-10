"""The API schema on a real Postgres: append-only triggers, the chain lock and sessions in UTC.

Each test gets a database of its own in the shared container, created with a random name and
migrated to the head revision, so no test sees the rows of another.
"""

from __future__ import annotations

import secrets
import threading
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from psycopg import sql
from sqlalchemy import Engine, func, select, text
from sqlalchemy.exc import DBAPIError

from streamhouse.api.audit import AuditAction, AuditEntry, AuditLog
from streamhouse.api.db import audit_log, make_engine
from streamhouse.api.keys import KeyStore
from streamhouse.api.migrate import HEAD, current_revision, upgrade
from streamhouse.clock import SystemClock
from streamhouse.config import DatabaseSettings

pytestmark = pytest.mark.integration

CLOCK = SystemClock()


@pytest.fixture
def pg_engine(db_settings: DatabaseSettings) -> Iterator[Engine]:
    """A new database in the shared container, migrated to the head revision."""
    name = f"api_{uuid.uuid4().hex[:16]}"
    with psycopg.connect(db_settings.dsn(), autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    engine = make_engine(db_settings.model_copy(update={"name": name}))
    upgrade(engine)
    yield engine
    engine.dispose()
    with psycopg.connect(db_settings.dsn(), autocommit=True) as admin:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


def an_entry(n: int) -> AuditEntry:
    return AuditEntry(
        occurred_at=CLOCK.now(),
        request_id=f"req-{n}",
        actor_key_id="0123456789abcdef",
        actor_role="holder",
        action=AuditAction.DATA_READ,
        holder="ab" * 32,
        grant_id=uuid.uuid4(),
        outcome="allowed",
        # JSONB reorders keys and drops the spaces: the canonical form must not notice.
        details={"n": n, "zona": "Cataluña", "filters": {"to": None, "from": "2026-11-01"}},
    )


def append(engine: Engine, n: int) -> int:
    with engine.begin() as conn:
        return AuditLog(CLOCK).append(conn, an_entry(n))


def test_the_engine_opens_sessions_in_utc_whatever_the_server_default(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    name = sql.Identifier(str(pg_engine.url.database))
    with psycopg.connect(db_settings.dsn(), autocommit=True) as admin:
        admin.execute(sql.SQL("ALTER DATABASE {} SET TimeZone = 'Europe/Madrid'").format(name))
    pg_engine.dispose()  # the next session starts after the change

    with pg_engine.connect() as conn:
        assert conn.execute(text("SHOW TimeZone")).scalar_one() == "UTC"
    # Without the engine's option a session gets the database's default.
    with psycopg.connect(
        db_settings.model_copy(update={"name": pg_engine.url.database}).dsn()
    ) as plain:
        assert plain.execute("SHOW TimeZone").fetchone() == ("Europe/Madrid",)


def test_a_new_database_is_at_the_head_revision(pg_engine: Engine) -> None:
    assert current_revision(pg_engine) == HEAD


def test_upgrading_again_changes_nothing(pg_engine: Engine) -> None:
    append(pg_engine, 0)

    upgrade(pg_engine)

    assert current_revision(pg_engine) == HEAD
    assert AuditLog(CLOCK).verify(pg_engine).rows == 1


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE audit_log SET details = '{}'::jsonb",
        "DELETE FROM audit_log",
        "TRUNCATE audit_log",
    ],
    ids=["update", "delete", "truncate"],
)
def test_the_audit_log_refuses_to_change_or_lose_rows(pg_engine: Engine, statement: str) -> None:
    append(pg_engine, 0)

    with pytest.raises(DBAPIError, match="audit_log is append-only"), pg_engine.begin() as conn:
        conn.execute(text(statement))

    result = AuditLog(CLOCK).verify(pg_engine)
    assert (result.ok, result.rows) == (True, 1)


def test_concurrent_appends_build_a_single_chain(pg_engine: Engine) -> None:
    threads, per_thread = 8, 50
    start = threading.Barrier(threads)

    def work(thread: int) -> None:
        start.wait()
        for n in range(per_thread):
            append(pg_engine, thread * per_thread + n)

    with ThreadPoolExecutor(max_workers=threads) as pool:
        list(pool.map(work, range(threads)))

    with pg_engine.connect() as conn:
        assert conn.execute(select(func.count()).select_from(audit_log)).scalar_one() == 400
    result = AuditLog(CLOCK).verify(pg_engine, batch=64)
    assert (result.ok, result.rows) == (True, 400)


def test_an_append_rolled_back_leaves_a_gap_in_the_ids_but_not_in_the_chain(
    pg_engine: Engine,
) -> None:
    first = append(pg_engine, 1)
    with pg_engine.connect() as conn:
        transaction = conn.begin()
        AuditLog(CLOCK).append(conn, an_entry(2))
        transaction.rollback()
    third = append(pg_engine, 3)

    assert third > first + 1  # the identity skipped the id of the row rolled back
    result = AuditLog(CLOCK).verify(pg_engine)
    assert (result.ok, result.rows) == (True, 2)


def test_a_key_lives_and_dies_in_postgres_with_its_audit_trail(pg_engine: Engine) -> None:
    store = KeyStore(pg_engine, secrets.token_bytes(32), CLOCK)
    key, record = store.create("holder", secrets.token_hex(32), "phone")

    assert store.authenticate(str(key)) == record
    assert store.list() == [record]
    assert store.revoke(record.key_id) is True
    assert store.authenticate(str(key)) is None

    actions = [row["action"] for row in AuditLog(CLOCK).recent(pg_engine, 10)]
    assert actions == ["key.revoked", "key.created"]
    assert AuditLog(CLOCK).verify(pg_engine).ok
