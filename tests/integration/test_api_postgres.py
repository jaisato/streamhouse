"""The API schema on a real Postgres: append-only triggers, a chain that never forks, UTC sessions.

Each test gets a database of its own in the shared container, created with a random name and
migrated to the head revision, so no test sees the rows of another. The walk of a holder through
their data keeps its keys and audit rows there and reads the fixtures of the lakehouse. The grants
and the queue of exports are checked where only Postgres decides: the 90-day check of a grant and
the lock that hands each pending export to one worker.
"""

from __future__ import annotations

import json
import secrets
import threading
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from fastapi.testclient import TestClient
from psycopg import sql
from pydantic import SecretStr
from sqlalchemy import Engine, event, func, insert, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from typer.testing import CliRunner

from streamhouse.api.app import create_app
from streamhouse.api.audit import AuditAction, AuditEntry, AuditLog
from streamhouse.api.auth import Principal
from streamhouse.api.context import assemble_context
from streamhouse.api.db import audit_log, export_jobs, grants, make_engine, metadata
from streamhouse.api.health import lakehouse_probe, postgres_probe
from streamhouse.api.keys import KeyStore
from streamhouse.api.migrate import AUDIT_CHAIN_LOCK, HEAD, current_revision, upgrade
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.sharing.exports import ExportJobStore, ExportRequest, TooManyExports
from streamhouse.api.sharing.grants import GrantRequest, GrantStore
from streamhouse.cli import app
from streamhouse.clock import SystemClock
from streamhouse.config import ApiSettings, DatabaseSettings, S3Settings
from streamhouse.lakehouse import duck
from tests.conftest import isolated_settings

pytestmark = pytest.mark.integration

CLOCK = SystemClock()
LAKEHOUSE_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "lakehouse"
HOLDERS = json.loads((LAKEHOUSE_FIXTURES / "holders.json").read_text(encoding="utf-8"))
#: The object store of a context that reads the local fixtures and signs no link: never reached.
STORE = isolated_settings(
    S3Settings,
    access_key=SecretStr(secrets.token_hex(8)),
    secret_key=SecretStr(secrets.token_hex(16)),
)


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


def test_a_database_at_0001_migrates_to_0002_with_its_chain_intact(
    new_database: DatabaseSettings,
) -> None:
    """The second revision only adds: the rows of the first stay, and so does their chain."""
    engine = make_engine(new_database)
    try:
        upgrade(engine, "0001")
        append(engine, 0)
        append(engine, 1)

        upgrade(engine, "0002")
        assert current_revision(engine) == "0002"

        upgrade(engine)

        assert current_revision(engine) == HEAD
        with engine.connect() as conn:
            assert compare_metadata(MigrationContext.configure(conn), metadata) == []
        result = AuditLog(CLOCK).verify(engine)
        assert (result.ok, result.rows) == (True, 2)
    finally:
        engine.dispose()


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


# --- grants and exports -----------------------------------------------------------------------


def a_holder() -> tuple[str, Principal]:
    """A driver_pseudo_id and the principal of a key of theirs."""
    holder = secrets.token_hex(32)
    return holder, Principal(key_id=secrets.token_hex(8), role="holder", subject=holder)


def insert_grant(engine: Engine, created_at: datetime, expires_at: datetime) -> None:
    """Write a grant straight into the table, past the store and its checks."""
    with engine.begin() as conn:
        conn.execute(
            insert(grants).values(
                id=uuid.uuid4(),
                holder=secrets.token_hex(32),
                grantee="acme-fleet",
                scope=["sessions"],
                purpose="Gestión de la flota",
                created_at=created_at,
                expires_at=expires_at,
            )
        )


@pytest.mark.parametrize(
    "lasts",
    [
        timedelta(days=90, seconds=1),
        timedelta(days=90, microseconds=1),
        timedelta(0),
        timedelta(seconds=-1),
    ],
    ids=["a_second_past_ninety_days", "a_microsecond_past_ninety_days", "no_time", "backwards"],
)
def test_postgres_refuses_a_grant_that_does_not_end_within_ninety_days_of_being_made(
    pg_engine: Engine, lasts: timedelta
) -> None:
    made = CLOCK.now()

    with pytest.raises(IntegrityError, match="grants_expires_at_check"):
        insert_grant(pg_engine, made, made + lasts)

    with pg_engine.connect() as conn:
        assert conn.execute(select(func.count()).select_from(grants)).scalar_one() == 0


_GRANT_ROW = (
    "INSERT INTO grants (id, holder, grantee, scope, purpose, created_at, expires_at)"
    " VALUES (%s, %s, 'acme-fleet', '[\"sessions\"]', 'Gestión de la flota', %s, %s)"
)


def plain_session(db_settings: DatabaseSettings, engine: Engine) -> psycopg.Connection[Any]:
    """A session of the engine's database without the engine's options, as an operator's psql."""
    dsn = db_settings.model_copy(update={"name": engine.url.database}).dsn()
    return psycopg.connect(dsn, autocommit=True)


def test_ninety_days_cross_a_change_of_the_clocks_in_any_session(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    """Madrid moves its clocks on 29 March: 90 days of its calendar from 1 March are 90 times 24
    hours less one. A session in Madrid without the engine's options (a psql, a restore, an
    UPDATE in an incident, after which Postgres checks the row again) still counts 90 x 24 h, as
    the store does."""
    made = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)
    with plain_session(db_settings, pg_engine) as session:
        session.execute("SET TimeZone = 'Europe/Madrid'")

        session.execute(_GRANT_ROW, [uuid.uuid4(), "ab" * 32, made, made + timedelta(days=90)])
        session.execute("UPDATE grants SET revoked_at = now()")
        with pytest.raises(psycopg.errors.CheckViolation, match="grants_expires_at_check"):
            session.execute(
                _GRANT_ROW, [uuid.uuid4(), "cd" * 32, made, made + timedelta(days=90, seconds=1)]
            )

    with pg_engine.connect() as conn:
        assert conn.execute(select(func.count()).select_from(grants)).scalar_one() == 1


_PURPOSE_ROW = (
    "INSERT INTO grants (id, holder, grantee, scope, purpose, created_at, expires_at)"
    " VALUES (%s, %s, 'acme-fleet', '[\"sessions\"]', %s, now(), now() + interval '1 hour')"
)


def test_postgres_counts_the_characters_of_a_purpose_as_the_store_does(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    """Ten to five hundred characters, not bytes: each ñ takes two in UTF-8."""
    with plain_session(db_settings, pg_engine) as session:
        session.execute(_PURPOSE_ROW, [uuid.uuid4(), "ab" * 32, "ñ" * 500])
        with pytest.raises(psycopg.errors.CheckViolation, match="grants_purpose_check"):
            session.execute(_PURPOSE_ROW, [uuid.uuid4(), "ab" * 32, "x" * 9])


def test_a_grant_lives_and_ends_in_postgres_with_its_audit_trail(pg_engine: Engine) -> None:
    log = AuditLog(CLOCK)
    store = GrantStore(pg_engine, log, CLOCK)
    holder, actor = a_holder()
    request = GrantRequest(
        grantee="acme-fleet",
        scope=["sessions", "meter_values"],
        purpose="Gestión de la flota de Cataluña",
        expires_at=CLOCK.now() + timedelta(days=1),
        data_since=date(2026, 11, 1),
    )
    expiring = store.create(holder, request, actor)
    revoked = store.create(holder, request, actor)

    assert [grant for grant in store.for_holder(holder) if grant.id == expiring.id] == [expiring]
    now = CLOCK.now()
    assert store.for_grantee("acme-fleet", now) == store.for_holder(holder) == [revoked, expiring]
    assert store.get_active(revoked.id, "acme-fleet", now) == revoked
    assert store.revoke(revoked.id, holder, actor) is not None
    assert store.get_active(revoked.id, "acme-fleet", CLOCK.now()) is None
    assert store.for_grantee("acme-fleet", CLOCK.now()) == [expiring]
    later = CLOCK.now() + timedelta(days=2)
    assert store.get_active(expiring.id, "acme-fleet", later) is None
    assert store.expire_due(later) == [expiring.id]
    assert store.expire_due(later) == []

    rows = log.recent(pg_engine, 10)
    assert [(row["action"], row["grant_id"]) for row in rows] == [
        ("grant.expired", str(expiring.id)),
        ("grant.revoked", str(revoked.id)),
        ("grant.created", str(revoked.id)),
        ("grant.created", str(expiring.id)),
    ]
    assert rows[-1]["details"]["scope"] == ["sessions", "meter_values"]
    assert log.verify(pg_engine).ok


def test_two_workers_claiming_the_only_pending_export_get_it_once(pg_engine: Engine) -> None:
    store = ExportJobStore(pg_engine, AuditLog(CLOCK), CLOCK)

    def claim(start: threading.Barrier) -> uuid.UUID | None:
        start.wait()
        claimed = store.claim_next()
        return None if claimed is None else claimed.id

    for _ in range(10):
        holder, actor = a_holder()
        job = store.request(holder, ExportRequest(), actor)
        start = threading.Barrier(2)

        with ThreadPoolExecutor(max_workers=2) as pool:
            claims = list(pool.map(claim, [start, start]))

        assert sorted(claims, key=lambda claimed: claimed is not None) == [None, job.id]


def test_two_sweeps_at_once_audit_the_expiry_of_each_grant_once(pg_engine: Engine) -> None:
    log = AuditLog(CLOCK)
    store = GrantStore(pg_engine, log, CLOCK)
    holder, actor = a_holder()
    request = GrantRequest(
        grantee="acme-fleet",
        scope=["sessions"],
        purpose="Gestión de la flota",
        expires_at=CLOCK.now() + timedelta(days=1),
    )
    made = {store.create(holder, request, actor).id for _ in range(20)}
    start = threading.Barrier(2)
    later = CLOCK.now() + timedelta(days=2)

    def sweep(_: int) -> list[uuid.UUID]:
        start.wait()
        return store.expire_due(later)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(sweep, range(2))

    assert set(first).isdisjoint(second)
    assert set(first) | set(second) == made
    expiries = [row["grant_id"] for row in log.recent(pg_engine, 100, action="grant.expired")]
    assert sorted(expiries) == sorted(str(grant_id) for grant_id in made)
    assert log.verify(pg_engine).ok


def test_the_sweep_finds_the_expiry_of_a_grant_in_the_index_by_grant_and_action(
    pg_engine: Engine,
) -> None:
    """Each sweep looks again at every grant ever expired for its ``grant.expired`` row: with the
    action in the index that is one lookup, not a walk through every read the grant left."""
    with pg_engine.connect() as conn:
        indexdef = conn.execute(
            text(
                "SELECT indexdef FROM pg_indexes WHERE indexname = 'audit_log_grant_id_action_idx'"
            )
        ).scalar_one()
    assert indexdef.endswith("ON public.audit_log USING btree (grant_id, action)")

    store = GrantStore(pg_engine, AuditLog(CLOCK), CLOCK)
    holder, actor = a_holder()
    request = GrantRequest(
        grantee="acme-fleet",
        scope=["sessions"],
        purpose="Gestión de la flota",
        expires_at=CLOCK.now() + timedelta(days=1),
    )
    expired = [store.create(holder, request, actor) for _ in range(20)]
    with pg_engine.begin() as conn:
        # The reads each grant left, straight into the table: the hashes only need to be unique.
        conn.execute(
            text(
                "INSERT INTO audit_log (occurred_at, action, holder, grant_id, outcome, details,"
                " prev_hash, row_hash)"
                " SELECT now(), 'grant.data.read', :holder, grant_id, 'allowed', '{}',"
                " sha256(('prev ' || grant_id || n)::bytea),"
                " sha256(('row ' || grant_id || n)::bytea)"
                " FROM unnest(CAST(:grants AS uuid[])) AS grant_id, generate_series(1, 500) AS n"
            ),
            {"holder": holder, "grants": [str(grant.id) for grant in expired]},
        )
        conn.exec_driver_sql("ANALYZE audit_log")
        conn.exec_driver_sql("ANALYZE grants")
    statements: list[tuple[str, Any]] = []

    def keep(conn: Any, cursor: Any, statement: str, parameters: Any, *_: Any) -> None:
        statements.append((statement, parameters))

    event.listen(pg_engine, "before_cursor_execute", keep)
    try:
        assert len(store._due(CLOCK.now() + timedelta(days=2))) == len(expired)
    finally:
        event.remove(pg_engine, "before_cursor_execute", keep)
    [(due, parameters)] = [each for each in statements if "FROM grants" in each[0]]
    with pg_engine.connect() as conn:
        plan = "\n".join(conn.exec_driver_sql(f"EXPLAIN {due}", parameters).scalars())

    lookups = [line for line in plan.splitlines() if "audit_log_grant_id_action_idx" in line]
    assert len(lookups) == 1, plan
    condition = plan.split(lookups[0], 1)[1].splitlines()[1]
    assert "Index Cond" in condition, plan
    assert "grant_id = grants.id" in condition, plan
    assert "action = 'grant.expired'" in condition, plan


def test_a_sweep_skips_a_grant_whose_row_another_transaction_holds_and_a_later_one_audits_it(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    """An operator's UPDATE left open in a psql must not stop the sweep: it audits the others at
    once and leaves that one to the next. A sweep that waited would fail after the database's
    lock_timeout here (in production, the default has none: it would wait for ever)."""
    set_database_default(db_settings, pg_engine, "lock_timeout", "2s")
    log = AuditLog(CLOCK)
    store = GrantStore(pg_engine, log, CLOCK)
    holder, actor = a_holder()
    request = GrantRequest(
        grantee="acme-fleet",
        scope=["sessions"],
        purpose="Gestión de la flota",
        expires_at=CLOCK.now() + timedelta(days=1),
    )
    held, free = store.create(holder, request, actor), store.create(holder, request, actor)
    later = CLOCK.now() + timedelta(days=2)

    with pg_engine.connect() as other, other.begin():
        other.execute(select(grants.c.id).where(grants.c.id == held.id).with_for_update())
        started = time.monotonic()
        assert store.expire_due(later) == [free.id]
        assert time.monotonic() - started < 2

    assert store.expire_due(later) == [held.id]
    expiries = [row["grant_id"] for row in log.recent(pg_engine, 10, action="grant.expired")]
    assert expiries == [str(held.id), str(free.id)]


def test_a_burst_of_requests_never_leaves_a_holder_more_than_three_open_exports(
    pg_engine: Engine,
) -> None:
    """With two open, two requests at once: exactly one more fits."""
    store = ExportJobStore(pg_engine, AuditLog(CLOCK), CLOCK)

    def ask(burst: tuple[threading.Barrier, str, Principal]) -> str:
        start, holder, actor = burst
        start.wait()
        try:
            store.request(holder, ExportRequest(), actor)
        except TooManyExports:
            return "refused"
        return "queued"

    for _ in range(10):
        holder, actor = a_holder()
        for _ in range(2):
            store.request(holder, ExportRequest(), actor)
        burst = (threading.Barrier(2), holder, actor)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = sorted(pool.map(ask, [burst, burst]))

        assert outcomes == ["queued", "refused"]
        assert len(store.for_holder(holder)) == 3


def test_a_claim_skips_an_export_another_transaction_holds_instead_of_waiting(
    pg_engine: Engine, db_settings: DatabaseSettings
) -> None:
    """A claim that waited for the lock would fail after the database's lock_timeout."""
    set_database_default(db_settings, pg_engine, "lock_timeout", "2s")
    store = ExportJobStore(pg_engine, AuditLog(CLOCK), CLOCK)
    holder, actor = a_holder()
    job = store.request(holder, ExportRequest(), actor)

    with pg_engine.connect() as other, other.begin():
        other.execute(select(export_jobs.c.id).with_for_update())
        assert store.claim_next() is None

    claimed = store.claim_next()
    assert claimed is not None
    assert (claimed.id, claimed.status, claimed.attempts) == (job.id, "running", 1)


def test_an_export_goes_through_the_queue_in_postgres_with_its_audit_trail(
    pg_engine: Engine,
) -> None:
    log = AuditLog(CLOCK)
    store = ExportJobStore(pg_engine, log, CLOCK)
    holder, actor = a_holder()
    manifest = {"types": {"sessions": {"rows": 2, "sha256": "ab" * 32}}, "schema_version": 1}
    done = store.request(holder, ExportRequest(format="csv"), actor)
    stale = store.request(holder, ExportRequest(types=["sessions"]), actor)
    first, second = store.claim_next(), store.claim_next()
    assert first is not None
    assert second is not None
    assert (first.id, second.id) == (done.id, stale.id)

    finished = store.complete(
        first, f"s3://exports/holders/{holder}/{done.id}/", manifest, CLOCK.now()
    )

    assert finished is not None
    assert finished == store.get(done.id, holder)
    assert (finished.status, finished.record_types, finished.manifest) == (
        "succeeded",
        GRANT_SCOPES,
        manifest,
    )
    hour = CLOCK.now() + timedelta(hours=1)
    assert store.requeue_stale(hour, timedelta(minutes=30), max_attempts=1) == 1
    assert [job.id for job in store.expire_due(hour)] == [done.id]
    assert [(job.id, job.status) for job in store.for_holder(holder)] == [
        (stale.id, "failed"),
        (done.id, "expired"),
    ]
    grace = timedelta(minutes=30)  # the failed one, past it within the hour
    assert [job.id for job in store.awaiting_cleanup(hour, grace)] == [done.id, stale.id]
    cleaned = store.mark_files_deleted(done.id)
    assert cleaned is not None
    assert cleaned.files_deleted_at is not None
    assert [job.id for job in store.awaiting_cleanup(hour, grace)] == [stale.id]

    actions = [row["action"] for row in reversed(log.recent(pg_engine, 10))]
    assert actions == [
        "export.requested",
        "export.requested",
        "export.succeeded",
        "export.failed",
        "export.expired",
    ]
    assert log.verify(pg_engine).ok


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
        s3=STORE,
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
    ctx = assemble_context(settings, pg_engine, CLOCK, probes, duck=pool, sources=sources, s3=STORE)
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


def test_a_burst_of_requests_never_passes_the_daily_quota(pg_engine: Engine) -> None:
    from streamhouse.api.sharing.exports import ExportQuotaExceeded

    store = ExportJobStore(pg_engine, AuditLog(CLOCK), CLOCK, max_open=30, max_per_day=10)
    holder, actor = a_holder()
    ready = threading.Event()

    def burst(_: int) -> str:
        ready.wait()
        try:
            store.request(holder, ExportRequest(), actor)
        except ExportQuotaExceeded:
            return "quota"
        return "created"

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(burst, idx) for idx in range(30)]
        ready.set()
        outcomes = [future.result() for future in futures]

    assert outcomes.count("created") == 10
    assert outcomes.count("quota") == 20
    assert len(store.for_holder(holder)) == 10


def test_a_statement_past_its_timeout_fails_fast(new_database: DatabaseSettings) -> None:
    from psycopg.errors import QueryCanceled
    from sqlalchemy.exc import OperationalError

    engine = make_engine(new_database)
    try:
        started = time.monotonic()
        with pytest.raises(OperationalError) as excinfo, engine.connect() as conn:
            conn.execute(text("SELECT pg_sleep(20)"))
        elapsed = time.monotonic() - started
    finally:
        engine.dispose()

    assert isinstance(excinfo.value.orig, QueryCanceled)
    assert 12.0 <= elapsed < 17.0


def test_the_service_role_appends_to_the_chain_but_cannot_rewrite_it(
    postgres_container: Any,
    new_database: DatabaseSettings,
) -> None:
    from psycopg.errors import InsufficientPrivilege
    from sqlalchemy.exc import ProgrammingError

    from tests.integration.conftest import DB_APP_PASSWORD, DB_APP_USER

    exec_result = postgres_container.exec(
        [
            "sh",
            "-c",
            f"STREAMHOUSE_DB_NAME={new_database.name} /docker-entrypoint-initdb.d/02-app-role.sh",
        ]
    )
    assert exec_result.exit_code == 0, exec_result.output

    owner_engine = make_engine(new_database, statement_timeout_ms=None)
    app_settings = new_database.model_copy(
        update={"user": DB_APP_USER, "password": SecretStr(DB_APP_PASSWORD)}
    )
    app_engine = make_engine(app_settings)
    try:
        upgrade(owner_engine)
        assert current_revision(app_engine) == HEAD

        # The service role can append to audit_log and verify the chain.
        row_id = append(app_engine, 1)
        assert row_id == 1
        assert AuditLog(CLOCK).verify(app_engine).ok

        # Every mutation or trigger removal on audit_log and alembic_version is denied.
        for forbidden_sql in (
            "UPDATE audit_log SET action = 'grant.revoked' WHERE id = 1",
            "DELETE FROM audit_log WHERE id = 1",
            "TRUNCATE audit_log",
            "DROP TRIGGER audit_log_append_only ON audit_log",
            "UPDATE alembic_version SET version_num = '0002'",
            "DELETE FROM alembic_version",
            "INSERT INTO alembic_version (version_num) VALUES ('0099')",
        ):
            with pytest.raises(ProgrammingError) as exc_info, app_engine.begin() as conn:
                conn.execute(text(forbidden_sql))
            assert isinstance(exc_info.value.orig, InsufficientPrivilege), forbidden_sql
    finally:
        app_engine.dispose()
        owner_engine.dispose()
