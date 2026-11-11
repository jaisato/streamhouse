"""The API schema on a real Postgres: append-only triggers, a chain that never forks, UTC sessions.

Each test gets a database of its own in the shared container, created with a random name and
migrated to the head revision, so no test sees the rows of another. The walk of a holder through
their data keeps its keys and audit rows there and reads the fixtures of the lakehouse.
"""

from __future__ import annotations

import json
import secrets
import threading
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import psycopg
import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from fastapi.testclient import TestClient
from psycopg import sql
from pydantic import SecretStr
from sqlalchemy import Engine, func, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from typer.testing import CliRunner

from streamhouse.api.app import create_app
from streamhouse.api.audit import AuditAction, AuditEntry, AuditLog
from streamhouse.api.context import assemble_context
from streamhouse.api.db import audit_log, make_engine, metadata
from streamhouse.api.health import lakehouse_probe, postgres_probe
from streamhouse.api.keys import KeyStore
from streamhouse.api.migrate import AUDIT_CHAIN_LOCK, HEAD, current_revision, upgrade
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.sources import DataSources
from streamhouse.cli import app
from streamhouse.clock import SystemClock
from streamhouse.config import ApiSettings, DatabaseSettings
from streamhouse.lakehouse import duck

pytestmark = pytest.mark.integration

CLOCK = SystemClock()
LAKEHOUSE_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "lakehouse"
HOLDERS = json.loads((LAKEHOUSE_FIXTURES / "holders.json").read_text(encoding="utf-8"))


@pytest.fixture
def new_database(db_settings: DatabaseSettings) -> Iterator[DatabaseSettings]:
    """The settings of a new database in the shared container, never migrated."""
    name = f"api_{uuid.uuid4().hex[:16]}"
    with psycopg.connect(db_settings.dsn(), autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    yield db_settings.model_copy(update={"name": name})
    with psycopg.connect(db_settings.dsn(), autocommit=True) as admin:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture
def pg_engine(new_database: DatabaseSettings) -> Iterator[Engine]:
    """A new database in the shared container, migrated to the head revision."""
    engine = make_engine(new_database)
    upgrade(engine)
    yield engine
    engine.dispose()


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


def set_database_default(
    db_settings: DatabaseSettings, engine: Engine, setting: str, value: str
) -> None:
    """Change what each new session of the engine's database gets unless it asks otherwise."""
    with psycopg.connect(db_settings.dsn(), autocommit=True) as admin:
        admin.execute(
            sql.SQL("ALTER DATABASE {} SET {} = {}").format(
                sql.Identifier(str(engine.url.database)),
                sql.Identifier(setting),
                sql.Literal(value),
            )
        )
    engine.dispose()  # the pooled sessions predate the change


def plain_session_shows(db_settings: DatabaseSettings, engine: Engine, setting: str) -> str:
    """What a session of the engine's database shows without the engine's options."""
    plain_dsn = db_settings.model_copy(update={"name": engine.url.database}).dsn()
    with psycopg.connect(plain_dsn) as plain:
        row = plain.execute(sql.SQL("SHOW {}").format(sql.Identifier(setting))).fetchone()
    assert row is not None
    return str(row[0])


def test_the_engine_opens_sessions_in_utc_whatever_the_server_default(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    set_database_default(db_settings, pg_engine, "timezone", "Europe/Madrid")

    with pg_engine.connect() as conn:
        assert conn.execute(text("SHOW timezone")).scalar_one() == "UTC"
    assert plain_session_shows(db_settings, pg_engine, "timezone") == "Europe/Madrid"


def test_the_engine_runs_read_committed_whatever_the_server_default(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    """The chain lock only works if each statement reads what was committed before it."""
    set_database_default(db_settings, pg_engine, "default_transaction_isolation", "repeatable read")

    with pg_engine.connect() as conn:
        assert conn.execute(text("SHOW transaction_isolation")).scalar_one() == "read committed"
    assert plain_session_shows(db_settings, pg_engine, "transaction_isolation") == "repeatable read"


def test_the_engine_gives_up_connecting_after_five_seconds(pg_engine: Engine) -> None:
    """The driver got the timeout: psycopg reports the parameters it connected with."""
    with pg_engine.connect() as conn:
        dbapi = conn.connection.dbapi_connection
        assert isinstance(dbapi, psycopg.Connection)
        assert dbapi.info.get_parameters()["connect_timeout"] == "5"


def test_a_full_pool_fails_a_checkout_after_five_seconds(pg_engine: Engine) -> None:
    """Five pooled and ten overflow connections in use: the next one waits 5 s, then fails."""
    held = [pg_engine.connect() for _ in range(15)]
    try:
        started = time.monotonic()
        with pytest.raises(PoolTimeoutError):
            pg_engine.connect()
        waited = time.monotonic() - started
    finally:
        for conn in held:
            conn.close()

    assert 4.5 <= waited < 15


def test_a_new_database_is_at_the_head_revision(pg_engine: Engine) -> None:
    assert current_revision(pg_engine) == HEAD


def test_the_migrated_schema_is_the_one_the_code_queries(pg_engine: Engine) -> None:
    """The twin of the SQLite check, with the JSONB and BIGINT variants and every constraint."""
    with pg_engine.connect() as conn:
        assert compare_metadata(MigrationContext.configure(conn), metadata) == []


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


def test_a_transaction_that_reads_a_stale_head_cannot_fork_the_chain(pg_engine: Engine) -> None:
    """Should a session ever leave READ COMMITTED, the unique prev_hash refuses the second child.

    Under REPEATABLE READ the snapshot predates the lock, so the append reads the head as it was
    before a concurrent append committed and links its row to the same head.
    """
    append(pg_engine, 1)
    with pg_engine.connect() as stale:
        stale.execution_options(isolation_level="REPEATABLE READ")
        transaction = stale.begin()
        stale.execute(text("SELECT 1"))  # the snapshot is taken here
        append(pg_engine, 2)

        with pytest.raises(IntegrityError, match="audit_log_prev_hash_key"):
            AuditLog(CLOCK).append(stale, an_entry(3))
        transaction.rollback()

    result = AuditLog(CLOCK).verify(pg_engine)
    assert (result.ok, result.rows) == (True, 2)


def test_an_append_gives_up_on_a_chain_lock_held_too_long_and_the_chain_goes_on(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    """A transaction that takes the chain's lock and never ends must not hang every audited
    request: the append fails within its deadline, which the API answers with a 503."""
    dsn = db_settings.model_copy(update={"name": pg_engine.url.database}).dsn()
    with psycopg.connect(dsn) as holder:  # an advisory lock belongs to its database
        holder.execute("SELECT pg_advisory_xact_lock(%s)", [AUDIT_CHAIN_LOCK])  # and keeps it
        started = time.monotonic()
        with pytest.raises(OperationalError) as refused, pg_engine.begin() as conn:
            AuditLog(CLOCK, lock_timeout_ms=200).append(conn, an_entry(1))
        waited = time.monotonic() - started
        holder.rollback()  # the lock is free again

    appended = append(pg_engine, 2)

    assert isinstance(refused.value.orig, psycopg.errors.LockNotAvailable)
    assert waited < 3
    assert appended > 0
    result = AuditLog(CLOCK).verify(pg_engine)
    assert (result.ok, result.rows) == (True, 1)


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


def tamper_behind_the_triggers(engine: Engine, statement: str, **params: Any) -> None:
    """Change the audit log as its owner can: with the append-only triggers off for a moment."""
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE audit_log DISABLE TRIGGER USER"))
        conn.execute(text(statement), params)
        conn.execute(text("ALTER TABLE audit_log ENABLE TRIGGER USER"))


def test_verify_counts_every_break_of_a_chain_edited_behind_the_triggers(
    pg_engine: Engine,
) -> None:
    """Two rows far apart: both count, the first one is described, and the walk read the rest
    of the chain in batches past it (JSONB gives the details back reordered: no break)."""
    ids = [append(pg_engine, n) for n in range(6)]
    tamper_behind_the_triggers(
        pg_engine,
        "UPDATE audit_log SET outcome = 'denied' WHERE id IN (:a, :b)",
        a=ids[1],
        b=ids[4],
    )

    result = AuditLog(CLOCK).verify(pg_engine, batch=2)

    assert (result.ok, result.breaks) == (False, 2)
    assert (result.first_broken_id, result.reason, result.rows) == (ids[1], "row_hash_mismatch", 1)


def test_verify_counts_a_deleted_row_and_a_later_edited_one(pg_engine: Engine) -> None:
    ids = [append(pg_engine, n) for n in range(6)]
    tamper_behind_the_triggers(pg_engine, "DELETE FROM audit_log WHERE id = :id", id=ids[1])
    tamper_behind_the_triggers(
        pg_engine, "UPDATE audit_log SET details = '{}'::jsonb WHERE id = :id", id=ids[4]
    )

    result = AuditLog(CLOCK).verify(pg_engine)

    assert (result.ok, result.breaks) == (False, 2)
    assert (result.first_broken_id, result.reason, result.rows) == (ids[2], "prev_hash_mismatch", 1)


def test_verify_counts_a_deleted_row_and_the_next_one_edited_as_two_failed_checks(
    pg_engine: Engine,
) -> None:
    """The next row fails its link and its own hash: an edit there does not hide behind the gap."""
    ids = [append(pg_engine, n) for n in range(6)]
    tamper_behind_the_triggers(pg_engine, "DELETE FROM audit_log WHERE id = :id", id=ids[1])
    tamper_behind_the_triggers(
        pg_engine, "UPDATE audit_log SET outcome = 'denied' WHERE id = :id", id=ids[2]
    )

    result = AuditLog(CLOCK).verify(pg_engine)

    assert (result.ok, result.breaks) == (False, 2)
    assert (result.first_broken_id, result.reason, result.rows) == (ids[2], "prev_hash_mismatch", 1)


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


def test_the_newest_audit_rows_page_backwards_and_filter_on_postgres(pg_engine: Engine) -> None:
    """An action given as an AuditAction matches the text it is stored as."""
    store = KeyStore(pg_engine, secrets.token_bytes(32), CLOCK)
    holder = secrets.token_hex(32)
    _, first = store.create("holder", holder, "phone")
    _, second = store.create("operator", None, "on call")
    store.revoke(first.key_id)
    log = AuditLog(CLOCK)

    created = log.recent(pg_engine, 10, action=AuditAction.KEY_CREATED)
    older = log.recent(pg_engine, 1, before_id=created[0]["id"], action="key.created")
    about_the_holder = log.recent(pg_engine, 10, holder=holder)

    assert [row["details"]["key_id"] for row in created] == [second.key_id, first.key_id]
    assert [row["details"]["key_id"] for row in older] == [first.key_id]
    assert [row["action"] for row in about_the_holder] == ["key.revoked", "key.created"]


def _walk(client: TestClient, path: str, key: str, **params: Any) -> list[dict[str, Any]]:
    """The JSON pages of ``path`` for ``key``, from the first to the last by their cursors."""
    pages: list[dict[str, Any]] = []
    cursor = None
    while not pages or cursor is not None:
        query = params if cursor is None else {**params, "cursor": cursor}
        response = client.get(path, params=query, headers={"Authorization": f"Bearer {key}"})
        assert response.status_code == 200, response.text
        assert response.headers["cache-control"] == "no-store"
        pages.append(response.json())
        cursor = pages[-1]["next_cursor"]
    return pages


def test_a_holder_walks_their_data_with_the_keys_and_the_audit_in_postgres(
    pg_engine: Engine,
) -> None:
    """The unit tests' walk of holder A on Postgres: each page audited there with its rows, and
    the chain whole after it. The system clock is long past the fixtures and their settling."""
    holder = HOLDERS["HOLDER_A"]
    settings = ApiSettings(key_pepper=SecretStr(secrets.token_hex(24)), _env_file=None)
    pool = DuckPool(duck.connect, settings.max_concurrent_queries)
    ctx = assemble_context(
        settings,
        pg_engine,
        CLOCK,
        (),
        duck=pool,
        sources=DataSources.from_root(LAKEHOUSE_FIXTURES),
    )
    key, _ = ctx.keys.create("holder", holder, "phone")
    other, _ = ctx.keys.create("holder", HOLDERS["HOLDER_B"], "phone")
    try:
        with TestClient(create_app(ctx)) as client:
            records = {
                record_type: _walk(client, "/me/data", str(key), type=record_type, limit=25)
                for record_type in HOLDERS["rows"][holder]
            }
            sessions = _walk(client, "/me/sessions", str(key), limit=2)
            first = records["meter_values"][0]["next_cursor"]
            taken = client.get(
                "/me/data",
                params={"type": "meter_values", "cursor": first},
                headers={"Authorization": f"Bearer {other}"},
            )
    finally:
        pool.close()

    for record_type, pages in records.items():
        rows = [row for page in pages for row in page["data"]]
        assert len(rows) == HOLDERS["rows"][holder][record_type], record_type
        assert {row["driver_pseudo_id"] for row in rows} == {holder}, record_type
    session_ids = [session["session_id"] for page in sessions for session in page["data"]]
    assert session_ids == HOLDERS["sessions"][holder]
    assert {row["driver_pseudo_id"] for row in taken.json()["data"]} == {HOLDERS["HOLDER_B"]}
    reads = [
        row
        for row in reversed(ctx.audit.recent(pg_engine, 100))
        if row["action"] in {"data.read", "sessions.read"}
    ]
    pages_read = [*(page for pages in records.values() for page in pages), *sessions]
    assert [row["details"]["rows"] for row in reads[: len(pages_read)]] == [
        len(page["data"]) for page in pages_read
    ]
    assert {(row["holder"], row["actor_key_id"]) for row in reads[: len(pages_read)]} == {
        (holder, key.key_id)
    }
    assert (reads[-1]["holder"], reads[-1]["actor_key_id"]) == (HOLDERS["HOLDER_B"], other.key_id)
    result = ctx.audit.verify(pg_engine)
    assert result.ok
    assert result.rows == 2 + len(pages_read) + 1  # two keys created, then every page read


def point_the_cli_at(database: DatabaseSettings, monkeypatch: pytest.MonkeyPatch) -> None:
    """Give ``streamhouse api`` the settings of ``database`` and a pepper, as the containers do."""
    for name, value in {
        "HOST": database.host,
        "PORT": str(database.port),
        "NAME": database.name,
        "USER": database.user,
        "PASSWORD": database.password.get_secret_value(),
    }.items():
        monkeypatch.setenv(f"STREAMHOUSE_DB_{name}", value)
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))


def test_an_older_image_runs_on_a_database_that_a_newer_one_migrated(
    pg_engine: Engine, new_database: DatabaseSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The database is ahead of the code: `api migrate` leaves it as it is and exits 0, `/ready`
    is ready and says so, and the routes on the tables this code knows go on working."""
    append(pg_engine, 0)
    with pg_engine.begin() as conn:
        conn.execute(text("UPDATE alembic_version SET version_num = '0099'"))
    point_the_cli_at(new_database, monkeypatch)

    migrated = CliRunner().invoke(app, ["api", "migrate"])

    assert migrated.exit_code == 0, migrated.output
    assert f"revision 0099, later than this code's {HEAD}: left as it is" in migrated.output
    assert current_revision(pg_engine) == "0099"
    with pg_engine.connect() as conn:
        assert compare_metadata(MigrationContext.configure(conn), metadata) == []

    holder = HOLDERS["HOLDER_A"]
    settings = ApiSettings(key_pepper=SecretStr(secrets.token_hex(24)), _env_file=None)
    pool = DuckPool(duck.connect, settings.max_concurrent_queries)
    sources = DataSources.from_root(LAKEHOUSE_FIXTURES)
    probes = (postgres_probe(pg_engine), lakehouse_probe(pool, sources.sessions))
    ctx = assemble_context(settings, pg_engine, CLOCK, probes, duck=pool, sources=sources)
    key, _ = ctx.keys.create("holder", holder, "phone")
    operator, _ = ctx.keys.create("operator", None, "on call")
    try:
        with TestClient(create_app(ctx)) as client:
            ready = client.get("/ready")
            sessions = _walk(client, "/me/sessions", str(key), limit=2)
            audit = client.get("/admin/audit", headers={"Authorization": f"Bearer {operator}"})
    finally:
        pool.close()

    assert ready.status_code == 200, ready.text
    assert ready.json()["checks"]["postgres"] == {
        "ok": True,
        "detail": f"revision 0099 ahead of code {HEAD}",
    }
    session_ids = [session["session_id"] for page in sessions for session in page["data"]]
    assert session_ids == HOLDERS["sessions"][holder]
    assert audit.status_code == 200
    assert audit.json()[0]["action"] == "sessions.read"
    result = ctx.audit.verify(pg_engine)
    assert (result.ok, result.rows) == (True, 1 + 2 + len(sessions))


def test_the_cli_says_the_audit_chain_is_busy_while_another_transaction_holds_its_lock(
    pg_engine: Engine,
    new_database: DatabaseSettings,
    db_settings: DatabaseSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`keys create` waits the five seconds of the chain lock, then ends with one line that says
    what happened, and creates nothing."""
    point_the_cli_at(new_database, monkeypatch)
    dsn = db_settings.model_copy(update={"name": pg_engine.url.database}).dsn()
    with psycopg.connect(dsn) as holder:
        holder.execute("SELECT pg_advisory_xact_lock(%s)", [AUDIT_CHAIN_LOCK])
        result = CliRunner().invoke(app, ["api", "keys", "create", "--role", "operator"])
        holder.rollback()

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert result.output.strip().splitlines() == [
        "the audit chain is busy, try again in a moment:"
        " LockNotAvailable: canceling statement due to lock timeout"
    ]
    assert KeyStore(pg_engine, secrets.token_bytes(32), CLOCK).list() == []


SUBJECT = secrets.token_hex(32)


@pytest.mark.parametrize(
    "command",
    [
        pytest.param(
            ["keys", "create", "--role", "holder", "--subject", SUBJECT, "--label", "phone"],
            id="keys-create",
        ),
        pytest.param(["keys", "list"], id="keys-list"),
        pytest.param(["keys", "revoke", "0123456789abcdef"], id="keys-revoke"),
        pytest.param(["audit", "verify"], id="audit-verify"),
    ],
)
def test_the_cli_on_a_database_never_migrated_asks_to_migrate_it_and_shows_no_sql(
    new_database: DatabaseSettings, monkeypatch: pytest.MonkeyPatch, command: list[str]
) -> None:
    """Postgres answers a missing table with a ProgrammingError whose text quotes the statement
    and, unless hidden, its parameters: a secret's HMAC, the subject and the label."""
    point_the_cli_at(new_database, monkeypatch)

    result = CliRunner().invoke(app, ["api", *command])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # an exit of its own, not a traceback
    assert "run `streamhouse api migrate`" in result.output
    for leak in (SUBJECT, "phone", "LINE 1", "[SQL", "[parameters", "secret_hash"):
        assert leak not in result.output
