"""The API database: its tables, the migrations that build them and the engine that reaches them."""

import io
import logging
import secrets
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from alembic.script import Script, ScriptDirectory
from alembic.util import CommandError
from pydantic import SecretStr
from sqlalchemy import Engine, event, inspect, text
from sqlalchemy.exc import IntegrityError

from streamhouse.api import migrate as migrate_module
from streamhouse.api.db import (
    IDLE_IN_TRANSACTION_TIMEOUT_MS,
    KEEPALIVES,
    STATEMENT_TIMEOUT_MS,
    TCP_USER_TIMEOUT_MS,
    as_utc,
    make_engine,
    metadata,
)
from streamhouse.api.migrate import (
    APP_ROLE,
    HEAD,
    SCRIPT_LOCATION,
    Standing,
    UnknownRevision,
    chain_lock_sql,
    current_revision,
    postgres_ddl_0001,
    postgres_ddl_0002,
    postgres_ddl_0003,
    standing,
    upgrade,
)
from streamhouse.api.sharing.grants import MAX_GRANT_DAYS
from streamhouse.config import DatabaseSettings
from tests.unit.api.conftest import memory_engine

# --- migrations -------------------------------------------------------------------------------


def test_upgrade_brings_an_empty_database_to_the_head_revision() -> None:
    engine = memory_engine()
    assert current_revision(engine) is None

    upgrade(engine)

    assert HEAD == "0003"
    assert current_revision(engine) == HEAD
    assert {"api_keys", "audit_log", "grants", "export_jobs"} <= set(
        inspect(engine).get_table_names()
    )


def test_upgrading_a_database_at_0001_keeps_its_rows_and_adds_the_tables_of_0002() -> None:
    engine = memory_engine()
    upgrade(engine, "0001")
    with engine.begin() as conn:
        conn.execute(text(_KEY_ROW), {"role": "operator", "subject": None})
        conn.execute(text(_AUDIT_ROW), {"prev": bytes(32), "row": b"\x0a" * 32})

    upgrade(engine, "0002")

    assert current_revision(engine) == "0002"
    assert {"grants", "export_jobs"} <= set(inspect(engine).get_table_names())
    with engine.connect() as conn:
        assert conn.execute(text("SELECT key_id FROM api_keys")).scalars().all() == [
            "0123456789abcdef"
        ]
        assert conn.execute(text("SELECT action FROM audit_log")).scalars().all() == ["data.read"]


def test_revision_0003_only_adds() -> None:
    engine = memory_engine()
    upgrade(engine, "0002")
    cols_0002 = [col["name"] for col in inspect(engine).get_columns("export_jobs")]
    assert "heartbeat_at" not in cols_0002
    with engine.begin() as conn:
        conn.execute(text(_EXPORT_ROW), {"format": "parquet", "status": "running"})

    upgrade(engine)

    assert current_revision(engine) == "0003"
    assert standing("0003") is Standing.AT_HEAD
    cols_0003 = [col["name"] for col in inspect(engine).get_columns("export_jobs")]
    assert cols_0003 == [*cols_0002, "heartbeat_at"]
    col_map = {col["name"]: col for col in inspect(engine).get_columns("export_jobs")}
    assert col_map["heartbeat_at"]["nullable"] is True
    with engine.connect() as conn:
        row = (
            conn.execute(text("SELECT id, holder, format, status, heartbeat_at FROM export_jobs"))
            .mappings()
            .one()
        )
    assert dict(row) == {
        "id": "1",
        "holder": "h",
        "format": "parquet",
        "status": "running",
        "heartbeat_at": None,
    }


def test_the_audit_log_grants_and_exports_are_indexed_by_what_they_are_looked_up_by(
    engine: Engine,
) -> None:
    """Who acted, whose data, which grant and what was done with it (the sweep looks for the
    ``grant.expired`` row of each grant past its expiry, not through every read of the grant);
    whose grants, granted to whom; whose exports, and the queue of those waiting (an index of the
    pending ones only)."""
    indexes = {
        table: {
            index["name"]: index["column_names"] for index in inspect(engine).get_indexes(table)
        }
        for table in ("audit_log", "grants", "export_jobs")
    }

    assert indexes == {
        "audit_log": {
            "audit_log_actor_key_id_idx": ["actor_key_id"],
            "audit_log_holder_idx": ["holder"],
            "audit_log_grant_id_action_idx": ["grant_id", "action"],
        },
        "grants": {"grants_holder_idx": ["holder"], "grants_grantee_idx": ["grantee"]},
        "export_jobs": {
            "export_jobs_holder_idx": ["holder"],
            "export_jobs_pending_idx": ["created_at"],
        },
    }


def test_upgrading_a_database_at_the_head_changes_nothing(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO api_keys (id, key_id, secret_hash, role, subject, label, created_at)"
                " VALUES ('0' , '0123456789abcdef', x'00', 'operator', NULL, 'kept', '2026-11-10')"
            )
        )

    upgrade(engine)

    assert current_revision(engine) == HEAD
    with engine.connect() as conn:
        assert conn.execute(text("SELECT label FROM api_keys")).scalars().all() == ["kept"]


def test_reading_the_revision_writes_no_log_line(
    engine: Engine, caplog: pytest.LogCaptureFixture
) -> None:
    # The Postgres probe of /ready reads the revision on every run: an Alembic MigrationContext
    # would log two INFO lines ("Context impl …", "Will assume … DDL.") each time.
    caplog.set_level(logging.DEBUG, logger="alembic")

    assert current_revision(engine) == HEAD
    assert current_revision(memory_engine()) is None

    logged = [record.getMessage() for record in caplog.records if record.name.startswith("alembic")]
    assert logged == []


def stamp(engine: Engine, revision: str) -> None:
    """Set the revision Alembic reads, as a migration of other code would have left it."""
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE alembic_version SET version_num = :revision"), {"revision": revision}
        )


def revisions() -> list[Script]:
    """The revisions of the package, from the first to the newest."""
    config = Config()
    config.set_main_option("script_location", SCRIPT_LOCATION)
    return list(reversed(list(ScriptDirectory.from_config(config).walk_revisions())))


def test_the_revisions_are_numbered_in_four_digits_from_0001_up_to_the_head() -> None:
    """The order of the revisions is their number: that is how a database ahead is told apart."""
    scripts = revisions()

    assert [script.revision for script in scripts] == [
        f"{number:04d}" for number in range(1, len(scripts) + 1)
    ]
    assert [script.down_revision for script in scripts] == [
        None,
        *(script.revision for script in scripts[:-1]),
    ]
    assert scripts[-1].revision == HEAD


@pytest.mark.parametrize(
    ("revision", "expected"),
    [
        (None, Standing.BEHIND),  # never migrated
        (HEAD, Standing.AT_HEAD),
        (f"{int(HEAD) + 1:04d}", Standing.AHEAD),
        ("0099", Standing.AHEAD),
        ("9999", Standing.AHEAD),
    ],
)
def test_a_revision_stands_behind_at_or_ahead_of_the_head_by_its_number(
    revision: str | None, expected: Standing
) -> None:
    assert standing(revision) is expected


@pytest.mark.parametrize(
    ("revision", "expected"),
    [
        ("0001", Standing.BEHIND),
        ("0002", Standing.BEHIND),
        ("0003", Standing.AT_HEAD),
        ("0004", Standing.AHEAD),
        ("0010", Standing.AHEAD),  # a number, not text: "0010" > "0003" either way, "10" would not
    ],
)
def test_with_a_later_head_the_earlier_revisions_stand_behind(
    monkeypatch: pytest.MonkeyPatch, revision: str, expected: Standing
) -> None:
    monkeypatch.setattr(migrate_module, "HEAD", "0003")

    assert standing(revision) is expected


@pytest.mark.parametrize(
    "revision",
    # The last is 0001 in Arabic-Indic digits: int() reads it as 1, but it is no revision id.
    [
        *("", "1", "001", "00001", "0x01", " 001", "abcd"),
        "\N{ARABIC-INDIC DIGIT ZERO}" * 3 + "\N{ARABIC-INDIC DIGIT ONE}",
    ],
)
def test_a_revision_that_is_not_four_digits_is_not_recognised(revision: str) -> None:
    with pytest.raises(UnknownRevision, match="not four digits"):
        standing(revision)


def test_revision_0000_is_not_recognised_either() -> None:
    """The revisions run from 0001 with no gap (a test above checks it): below 0001 there is none,
    so the probe and `migrate` say the same without asking Alembic."""
    with pytest.raises(UnknownRevision, match="numbered from 0001"):
        standing("0000")


def test_a_database_ahead_of_the_code_is_left_as_it_is(engine: Engine) -> None:
    """A newer image migrated it; this one runs on it, as each change of the schema only adds."""
    with engine.begin() as conn:
        conn.execute(text(_KEY_ROW), {"role": "operator", "subject": None})
    stamp(engine, "0099")
    tables = sorted(inspect(engine).get_table_names())

    upgrade(engine)

    assert current_revision(engine) == "0099"
    assert sorted(inspect(engine).get_table_names()) == tables
    with engine.connect() as conn:
        assert conn.execute(text("SELECT key_id FROM api_keys")).scalars().all() == [
            "0123456789abcdef"
        ]


@pytest.mark.parametrize("revision", ["abcd", "1", "0000"])
def test_a_database_at_a_revision_that_is_not_recognised_is_refused_and_left_as_it_is(
    engine: Engine, revision: str
) -> None:
    stamp(engine, revision)

    with pytest.raises(UnknownRevision):
        upgrade(engine)

    assert current_revision(engine) == revision


def test_an_error_of_alembic_s_own_comes_out_as_alembic_raises_it(engine: Engine) -> None:
    """A target that is no revision of this code: Alembic refuses it and nothing changes."""
    with pytest.raises(CommandError, match="0042"):
        upgrade(engine, "0042")

    assert current_revision(engine) == HEAD


def test_the_migrations_build_exactly_the_tables_the_code_queries(engine: Engine) -> None:
    with engine.connect() as conn:
        differences = compare_metadata(MigrationContext.configure(conn), metadata)

    assert differences == []


def test_on_postgres_revision_0001_makes_the_audit_log_append_only_with_triggers() -> None:
    ddl = postgres_ddl_0001("postgresql")

    script = "\n".join(ddl)
    assert "RAISE EXCEPTION 'audit_log is append-only'" in script
    assert "CREATE TRIGGER audit_log_append_only BEFORE UPDATE OR DELETE ON audit_log" in script
    assert "FOR EACH ROW EXECUTE FUNCTION audit_log_append_only()" in script
    assert "BEFORE TRUNCATE ON audit_log" in script
    assert "FOR EACH STATEMENT EXECUTE FUNCTION audit_log_append_only()" in script


def test_on_postgres_revision_0002_bounds_a_grant_to_ninety_days_after_it_was_made() -> None:
    """The interval is written out in the revision, frozen with it, and is the store's limit, in
    hours: elapsed time, unlike days of the calendar of the session's time zone."""
    [statement] = postgres_ddl_0002("postgresql")

    assert " ".join(statement.split()) == (
        "ALTER TABLE grants ADD CONSTRAINT grants_expires_at_check"
        " CHECK (expires_at > created_at AND expires_at <= created_at + interval '2160 hours')"
    )
    assert timedelta(hours=2160) == timedelta(days=MAX_GRANT_DAYS)
    assert MAX_GRANT_DAYS == 90


def test_on_postgres_revision_0003_revokes_audit_and_alembic_mutations() -> None:
    assert APP_ROLE == "streamhouse_app"
    [statement] = postgres_ddl_0003("postgresql")
    assert "IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'streamhouse_app')" in statement
    assert "REVOKE UPDATE, DELETE, TRUNCATE ON audit_log FROM streamhouse_app;" in statement
    assert "REVOKE INSERT, UPDATE, DELETE ON alembic_version FROM streamhouse_app;" in statement


@pytest.mark.parametrize("ddl", [postgres_ddl_0001, postgres_ddl_0002, postgres_ddl_0003])
def test_other_databases_get_no_postgres_only_statements(ddl: Any) -> None:
    assert ddl("sqlite") == []


# --- what each revision runs on Postgres ------------------------------------------------------

#: What each revision runs on Postgres, one file per revision: ``<revision>.sql``.
SNAPSHOTS = Path(__file__).parent / "revision_snapshots"


def postgres_sql(script: Script) -> str:
    """The SQL that the revision ``script`` runs on Postgres, as Alembic renders it offline."""
    output = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}
    )
    with Operations.context(context):
        script.module.upgrade()
    return output.getvalue()


def _lines(sql: str) -> list[str]:
    """The lines of ``sql`` without trailing blanks: SQLAlchemy leaves one after each comma."""
    return [line.rstrip() for line in sql.strip().splitlines()]


@pytest.mark.parametrize("script", revisions(), ids=lambda script: script.revision)
def test_a_published_revision_runs_on_postgres_exactly_what_its_snapshot_holds(
    script: Script,
) -> None:
    """The tables it creates and the statements only Postgres runs: every database it migrated
    holds what it ran then, so changing it would leave them unlike the new ones, silently."""
    snapshot = SNAPSHOTS / f"{script.revision}.sql"
    rendered = postgres_sql(script)

    assert snapshot.is_file(), (
        f"revision {script.revision} has no snapshot of what it runs on Postgres: write"
        f" {snapshot.name} in {SNAPSHOTS} with\n{rendered}"
    )
    assert _lines(rendered) == _lines(snapshot.read_text(encoding="utf-8")), (
        f"revision {script.revision} is published and a published revision is never changed:"
        " add a new revision instead. (Should a newer Alembic or SQLAlchemy only render the same"
        " statements differently, check that they are the same and update the snapshot.)"
    )


def test_every_snapshot_is_that_of_a_revision() -> None:
    assert sorted(path.stem for path in SNAPSHOTS.glob("*.sql")) == [
        script.revision for script in revisions()
    ]


def test_the_chain_lock_is_a_transaction_advisory_lock_that_only_postgres_takes() -> None:
    """Waited for five seconds at most, and only while taking it: the rest of the transaction
    keeps the session's own lock_timeout."""
    assert chain_lock_sql("postgresql") == [
        "SET LOCAL lock_timeout = '5000ms'",
        "SELECT pg_advisory_xact_lock(7243)",
        "SET LOCAL lock_timeout = DEFAULT",
    ]
    assert chain_lock_sql("sqlite") == []


def test_the_wait_for_the_chain_lock_can_be_shortened() -> None:
    assert chain_lock_sql("postgresql", timeout_ms=250)[0] == "SET LOCAL lock_timeout = '250ms'"


@pytest.mark.parametrize("dialect", ["postgresql", "sqlite"])
@pytest.mark.parametrize("timeout_ms", [0, -1])
def test_the_wait_for_the_chain_lock_always_ends(dialect: str, timeout_ms: int) -> None:
    """A lock_timeout of 0 is no deadline at all in Postgres: refused on every dialect alike."""
    with pytest.raises(ValueError, match="at least 1 ms"):
        chain_lock_sql(dialect, timeout_ms=timeout_ms)


# --- constraints of the tables ----------------------------------------------------------------

_KEY_ROW = (
    "INSERT INTO api_keys (id, key_id, secret_hash, role, subject, label, created_at)"
    " VALUES ('1', '0123456789abcdef', x'00', :role, :subject, 'x', '2026-11-10')"
)


@pytest.mark.parametrize(
    ("role", "subject"),
    [
        ("admin", None),  # not a role
        ("operator", "someone"),  # an operator acts for nobody
        ("holder", None),  # a holder key is the key of a holder
        ("third_party", None),  # and a third-party key, the key of an organisation
    ],
)
def test_the_table_refuses_a_role_or_a_subject_that_does_not_fit(
    engine: Engine, role: str, subject: str | None
) -> None:
    with pytest.raises(IntegrityError), engine.begin() as conn:
        conn.execute(text(_KEY_ROW), {"role": role, "subject": subject})


_AUDIT_ROW = (
    "INSERT INTO audit_log (occurred_at, action, outcome, details, prev_hash, row_hash)"
    " VALUES ('2026-11-10', 'data.read', 'allowed', '{}', :prev, :row)"
)


@pytest.mark.parametrize("head", [bytes(32), b"\x01" * 32], ids=["genesis", "a_row"])
def test_the_audit_log_refuses_a_second_row_after_the_same_head(
    engine: Engine, head: bytes
) -> None:
    """A chain does not fork: each row, the genesis too, is followed by at most one."""
    with engine.begin() as conn:
        conn.execute(text(_AUDIT_ROW), {"prev": head, "row": b"\x0a" * 32})

    with pytest.raises(IntegrityError, match="prev_hash"), engine.begin() as conn:
        conn.execute(text(_AUDIT_ROW), {"prev": head, "row": b"\x0b" * 32})


def test_the_audit_log_refuses_an_outcome_it_does_not_know(engine: Engine) -> None:
    with pytest.raises(IntegrityError), engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO audit_log (occurred_at, action, outcome, details, prev_hash, row_hash)"
                " VALUES ('2026-11-10', 'data.read', 'maybe', '{}', x'00', x'01')"
            )
        )


_GRANT_ROW = (
    "INSERT INTO grants (id, holder, grantee, scope, purpose, created_at, expires_at)"
    " VALUES ('1', 'h', 'acme-fleet', '[]', :purpose, '2026-11-10', '2026-11-11')"
)


@pytest.mark.parametrize("purpose", ["ñ" * 10, "ñ" * 500], ids=["ten", "five_hundred"])
def test_a_purpose_of_ten_to_five_hundred_characters_fits(engine: Engine, purpose: str) -> None:
    """Characters, not bytes: each ñ takes two in UTF-8."""
    with engine.begin() as conn:
        conn.execute(text(_GRANT_ROW), {"purpose": purpose})


@pytest.mark.parametrize("length", [0, 9, 501])
def test_the_table_refuses_a_purpose_too_short_or_too_long(engine: Engine, length: int) -> None:
    """The store refuses it first, with a reason; the table is the net beneath."""
    with pytest.raises(IntegrityError, match="grants_purpose_check"), engine.begin() as conn:
        conn.execute(text(_GRANT_ROW), {"purpose": "x" * length})


_EXPORT_ROW = (
    "INSERT INTO export_jobs (id, holder, requested_by, format, record_types, status, attempts,"
    " created_at) VALUES ('1', 'h', '0123456789abcdef', :format, '[]', :status, 0, '2026-11-10')"
)


@pytest.mark.parametrize(
    ("export_format", "status"),
    [
        ("parquet", "pending"),
        ("csv", "running"),
        ("csv", "succeeded"),
        ("parquet", "failed"),
        ("parquet", "expired"),
    ],
)
def test_an_export_is_parquet_or_csv_and_in_one_of_five_states(
    engine: Engine, export_format: str, status: str
) -> None:
    with engine.begin() as conn:
        conn.execute(text(_EXPORT_ROW), {"format": export_format, "status": status})


@pytest.mark.parametrize(
    ("export_format", "status"),
    [("json", "pending"), ("PARQUET", "pending"), ("csv", "cancelled"), ("csv", "Pending")],
)
def test_the_table_refuses_an_export_format_or_state_it_does_not_know(
    engine: Engine, export_format: str, status: str
) -> None:
    with pytest.raises(IntegrityError), engine.begin() as conn:
        conn.execute(text(_EXPORT_ROW), {"format": export_format, "status": status})


# --- the engine -------------------------------------------------------------------------------


def a_database(**changes: Any) -> DatabaseSettings:
    values: dict[str, Any] = {
        "host": "db.internal",
        "port": 5433,
        "name": "api",
        "user": "svc",
        # Delimiters of a URI on purpose: the engine must get the password back intact.
        "password": SecretStr(f"{secrets.token_hex(8)}/@:#"),
        "_env_file": None,
    }
    return DatabaseSettings(**(values | changes))


def test_the_engine_reaches_postgres_through_psycopg_with_a_pool_of_five() -> None:
    settings = a_database()

    engine = make_engine(settings)

    assert engine.url.drivername == "postgresql+psycopg"
    assert (engine.url.host, engine.url.port, engine.url.database) == ("db.internal", 5433, "api")
    assert engine.url.username == "svc"
    assert engine.url.password == settings.password.get_secret_value()
    assert engine.pool.size() == 5  # type: ignore[attr-defined]
    assert settings.password.get_secret_value() not in repr(engine)


def test_the_errors_of_the_engine_hide_the_parameters_of_their_statement() -> None:
    """A failed INSERT INTO api_keys would otherwise print the secret's HMAC and the subject."""
    assert make_engine(a_database()).hide_parameters is True


def test_a_request_waits_five_seconds_at_most_for_a_connection_from_a_full_pool() -> None:
    engine = make_engine(a_database())

    assert engine.pool.timeout() == 5  # type: ignore[attr-defined]


class _Stop(Exception):
    """Stops a connection attempt once its parameters are known."""


def connect_params(engine: Engine) -> dict[str, Any]:
    """The parameters the engine hands the driver to open a connection, without opening it."""
    seen: dict[str, Any] = {}

    @event.listens_for(engine, "do_connect")
    def _capture(_dialect: Any, _record: Any, _args: Any, params: dict[str, Any]) -> None:
        seen.update(params)
        raise _Stop

    with pytest.raises(_Stop):
        engine.connect()
    return seen


def test_the_engine_bounds_every_statement_and_dead_connections() -> None:
    assert STATEMENT_TIMEOUT_MS == 15_000
    assert IDLE_IN_TRANSACTION_TIMEOUT_MS == 60_000
    assert KEEPALIVES == (10, 5, 3)
    assert TCP_USER_TIMEOUT_MS == 30_000

    params = connect_params(make_engine(a_database()))
    assert params["options"] == (
        "-c TimeZone=UTC -c statement_timeout=15000 -c idle_in_transaction_session_timeout=60000"
    )
    assert params["keepalives"] == 1
    assert params["keepalives_idle"] == 10
    assert params["keepalives_interval"] == 5
    assert params["keepalives_count"] == 3
    assert params["tcp_user_timeout"] == 30_000

    unbounded = connect_params(make_engine(a_database(), statement_timeout_ms=None))
    assert unbounded["options"] == "-c TimeZone=UTC -c idle_in_transaction_session_timeout=60000"


def test_opening_a_connection_gives_up_after_five_seconds() -> None:
    """A database that does not answer fails the request in seconds instead of holding it."""
    assert connect_params(make_engine(a_database()))["connect_timeout"] == 5


# --- times read back --------------------------------------------------------------------------


def test_a_naive_time_is_read_as_utc() -> None:
    naive = datetime(2026, 11, 10, 12, 0, 0, 1)

    assert as_utc(naive) == datetime(2026, 11, 10, 12, 0, 0, 1, tzinfo=UTC)
    assert as_utc(naive).tzinfo is UTC


def test_an_aware_time_is_moved_to_utc() -> None:
    madrid = timezone(timedelta(hours=1))

    moved = as_utc(datetime(2026, 11, 10, 13, 0, tzinfo=madrid))

    assert moved == datetime(2026, 11, 10, 12, 0, tzinfo=UTC)
    assert moved.tzinfo is UTC
