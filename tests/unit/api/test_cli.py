"""``streamhouse api``: serve, migrate, openapi, keys and audit verify, over a SQLite file.

The commands reach the database through :func:`streamhouse.api.db.make_engine`, which the fixtures
replace with an engine on a file of the test's own; the settings come from the environment, as in
the containers.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import secrets
import sqlite3
import subprocess
import sys
import typing
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import typer.main
import uvicorn
from alembic.util import CommandError
from botocore.exceptions import EndpointConnectionError
from fastapi import FastAPI
from pydantic import SecretStr
from sqlalchemy import Engine, create_engine, event, select, update
from sqlalchemy.exc import OperationalError
from typer.testing import CliRunner

from streamhouse.api import audit_anchors
from streamhouse.api import cli as api_cli
from streamhouse.api import db as db_module
from streamhouse.api import keys as keys_module
from streamhouse.api import migrate as migrate_module
from streamhouse.api.audit import Anchor, AuditLog
from streamhouse.api.audit_anchors import write_anchor
from streamhouse.api.auth import Principal
from streamhouse.api.db import audit_log, export_jobs
from streamhouse.api.keys import KeyStore
from streamhouse.api.migrate import HEAD, current_revision, upgrade
from streamhouse.api.openapi import offline_app, render
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.security import LABEL_API_KEY, derive_subkey, parse_key
from streamhouse.api.sharing import export_worker
from streamhouse.api.sharing import sweep as sweep_module
from streamhouse.api.sharing.export_objects import S3ExportObjects
from streamhouse.api.sharing.export_worker import RunSummary
from streamhouse.api.sharing.export_worker import run_pending as real_run_pending
from streamhouse.api.sharing.exports import ExportJobStore, ExportRequest
from streamhouse.api.sharing.grants import GrantStore
from streamhouse.api.sharing.sweep import SweepSummary
from streamhouse.cli import app
from streamhouse.clock import SystemClock
from streamhouse.config import (
    ApiSettings,
    DatabaseSettings,
    S3Settings,
    StreamingLocationSettings,
)
from streamhouse.lakehouse import duck
from tests.unit.api.support import (
    HOLDER,
    HOLDERS,
    LAKEHOUSE_FIXTURES,
    ORGANISATION,
    FakeClock,
    KeptAnchors,
    LockNotAvailable,
    WithoutHttpfs,
)

#: The driver with most sessions in the fixtures of the lakehouse (three; B has two, others one).
HOLDER_A = HOLDERS["HOLDER_A"]

ROOT = Path(__file__).resolve().parents[3]
PEPPER = "STREAMHOUSE_API_KEY_PEPPER"

runner = CliRunner()

_ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
_BOX = re.compile(r"[\s│╭╮╰╯─]+")


def _message(output: str) -> str:
    """The text of the output in one line: on GitHub Actions Typer forces colour, and rich draws
    a usage error in a box whose lines it wraps."""
    return _BOX.sub(" ", _ANSI.sub("", output))


@dataclass
class Database:
    """The API database of a test: a SQLite file, an engine on it for the test's own reads, and
    the settings each ``make_engine`` of the commands was called with."""

    path: Path
    engine: Engine
    opened_with: list[DatabaseSettings] = field(default_factory=list)
    statement_timeouts: list[int | None] = field(default_factory=list)


@pytest.fixture
def database(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Database]:
    """An unmigrated SQLite file that every ``make_engine`` of the commands opens."""
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", secrets.token_hex(12))
    path = tmp_path / "api.db"
    database = Database(path, create_engine(f"sqlite:///{path}"))

    def make_engine(
        settings: DatabaseSettings,
        *,
        statement_timeout_ms: int | None = 15_000,
    ) -> Engine:
        database.opened_with.append(settings)
        database.statement_timeouts.append(statement_timeout_ms)
        return create_engine(f"sqlite:///{path}")

    monkeypatch.setattr(db_module, "make_engine", make_engine)
    yield database
    database.engine.dispose()


@pytest.fixture
def migrated(database: Database) -> Database:
    upgrade(database.engine)
    return database


@pytest.fixture
def pepper(monkeypatch: pytest.MonkeyPatch) -> SecretStr:
    value = secrets.token_hex(24)
    monkeypatch.setenv(PEPPER, value)
    return SecretStr(value)


def _store(database: Database, pepper: SecretStr | None = None) -> KeyStore:
    """A key store on the test's database; with no pepper, one of its own (to audit rows only)."""
    key_pepper = pepper if pepper is not None else SecretStr(secrets.token_hex(24))
    return KeyStore(database.engine, derive_subkey(key_pepper, LABEL_API_KEY), SystemClock())


def test_the_api_group_holds_serve_migrate_openapi_keys_audit_exports_and_sweep() -> None:
    # Read from the command objects: the rendered help is colour-dependent.
    group = typer.main.get_command(app).commands["api"]  # type: ignore[attr-defined]

    assert set(group.commands) == {
        "serve",
        "migrate",
        "openapi",
        "keys",
        "audit",
        "exports",
        "sweep",
    }
    assert set(group.commands["keys"].commands) == {"create", "revoke", "list", "demo"}
    assert set(group.commands["audit"].commands) == {"verify"}


def test_the_roles_of_the_cli_are_those_of_the_key_store() -> None:
    assert typing.get_args(api_cli.KeyRole) == typing.get_args(keys_module.Role)


# --- keys create --------------------------------------------------------------------------------


def test_keys_create_prints_once_a_key_that_authenticates_and_the_database_does_not_keep(
    migrated: Database, pepper: SecretStr
) -> None:
    result = runner.invoke(
        app,
        ["api", "keys", "create", "--role", "holder", "--subject", HOLDER, "--label", "phone"],
    )

    assert result.exit_code == 0, result.output
    key = result.stdout.strip()
    record = _store(migrated, pepper).authenticate(key)
    assert record is not None
    assert (record.role, record.subject, record.label, record.expires_at) == (
        "holder",
        HOLDER,
        "phone",
        None,
    )
    # The key alone on stdout, so that a script can take it; the warning on stderr.
    assert "not shown again" in _message(result.stderr)
    assert key not in result.stderr
    assert parse_key(key).secret.encode() not in migrated.path.read_bytes()


def test_keys_create_with_an_expiry_makes_a_key_that_lasts_that_many_days(
    migrated: Database, pepper: SecretStr
) -> None:
    result = runner.invoke(
        app, ["api", "keys", "create", "--role", "operator", "--expires-days", "30"]
    )

    assert result.exit_code == 0, result.output
    (record,) = _store(migrated, pepper).list()
    assert record.expires_at is not None
    lifetime = record.expires_at - record.created_at
    assert timedelta(days=30) - timedelta(seconds=5) < lifetime <= timedelta(days=30)
    assert record.expires_at.strftime("%Y-%m-%dT%H:%M:%SZ") in result.stderr


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        pytest.param(["--role", "holder"], "driver_pseudo_id", id="holder-without-subject"),
        pytest.param(
            ["--role", "holder", "--subject", ORGANISATION], "driver_pseudo_id", id="holder-slug"
        ),
        pytest.param(["--role", "third_party"], "an organisation", id="third-party-no-subject"),
        pytest.param(
            ["--role", "operator", "--subject", ORGANISATION],
            "an operator key has no subject",
            id="operator-with-subject",
        ),
        pytest.param(["--role", "admin"], "third_party", id="unknown-role"),
        pytest.param(["--role", "operator", "--expires-days", "0"], "--expires-days", id="no-days"),
        pytest.param(
            ["--role", "operator", "--expires-days", str(api_cli.MAX_EXPIRES_DAYS + 1)],
            "--expires-days",
            id="past-what-a-date-can-hold",
        ),
    ],
)
def test_arguments_that_do_not_make_a_key_are_a_usage_error_and_create_nothing(
    migrated: Database, pepper: SecretStr, arguments: list[str], message: str
) -> None:
    result = runner.invoke(app, ["api", "keys", "create", *arguments])

    assert result.exit_code == 2
    assert message in _message(result.output)
    assert _store(migrated, pepper).list() == []


# --- keys list ----------------------------------------------------------------------------------


def test_keys_list_shows_every_key_with_its_state_and_no_secret(
    migrated: Database, pepper: SecretStr
) -> None:
    store = _store(migrated, pepper)
    holder, _ = store.create("holder", HOLDER, "phone")
    operator, _ = store.create("operator", None, "on call")
    old, _ = store.create(
        "third_party", ORGANISATION, "pilot", expires_at=datetime(2026, 1, 1, tzinfo=UTC)
    )
    store.revoke(operator.key_id)

    result = runner.invoke(app, ["api", "keys", "list"])

    assert result.exit_code == 0, result.output
    header, *lines = result.stdout.splitlines()
    assert header.split() == ["KEY_ID", "ROLE", "STATE", "CREATED", "EXPIRES", "SUBJECT", "LABEL"]
    rows = {line.split()[0]: line.split() for line in lines}
    assert rows.keys() == {holder.key_id, operator.key_id, old.key_id}
    assert rows[holder.key_id][1:3] == ["holder", "active"]
    assert rows[holder.key_id][4:] == ["never", HOLDER, "phone"]
    assert rows[operator.key_id][1:3] == ["operator", "revoked"]
    assert rows[operator.key_id][5:] == ["-", "on", "call"]
    # SQLite gives the times back naive: the list reads them as the UTC they are.
    assert rows[old.key_id][1:3] == ["third_party", "expired"]
    assert rows[old.key_id][4:] == ["2026-01-01T00:00:00Z", ORGANISATION, "pilot"]
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", rows[old.key_id][3])
    assert "shk_" not in result.output
    for key in (holder, operator, old):
        assert key.secret not in result.output


def test_keys_list_without_keys_says_so(migrated: Database, pepper: SecretStr) -> None:
    result = runner.invoke(app, ["api", "keys", "list"])

    assert result.exit_code == 0, result.output
    assert result.stdout == ""
    assert "no API keys" in result.stderr


# --- keys revoke --------------------------------------------------------------------------------


def test_keys_revoke_revokes_the_key_once_and_for_all(
    migrated: Database, pepper: SecretStr
) -> None:
    store = _store(migrated, pepper)
    key, _ = store.create("operator", None, "on call")

    result = runner.invoke(app, ["api", "keys", "revoke", key.key_id])
    again = runner.invoke(app, ["api", "keys", "revoke", key.key_id])

    assert result.exit_code == 0, result.output
    assert key.key_id in result.stdout
    assert store.authenticate(str(key)) is None
    assert again.exit_code == 1
    assert "no active key" in again.output


def test_keys_revoke_of_a_key_that_does_not_exist_exits_1(
    migrated: Database, pepper: SecretStr
) -> None:
    result = runner.invoke(app, ["api", "keys", "revoke", secrets.token_hex(8)])

    assert result.exit_code == 1
    assert "no active key" in result.output


def test_keys_revoke_refuses_what_is_not_a_key_id_without_echoing_it(
    migrated: Database, pepper: SecretStr
) -> None:
    store = _store(migrated, pepper)
    key, _ = store.create("operator", None, "on call")

    # The whole key, pasted where its id goes: the secret must not come back on the screen.
    result = runner.invoke(app, ["api", "keys", "revoke", str(key)])

    assert result.exit_code == 2
    assert "16 hex digits" in _message(result.output)
    assert key.secret not in result.output
    assert store.authenticate(str(key)) is not None
    assert migrated.opened_with == []


# --- keys demo ----------------------------------------------------------------------------------


@pytest.fixture
def lakehouse(monkeypatch: pytest.MonkeyPatch) -> list[S3Settings | None]:
    """The sessions of the fixtures of the lakehouse where the settings put the streaming bucket.

    The store's settings are there, as in the containers; the connections are local ones, and
    the list keeps the store settings each was asked for.
    """
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    connected: list[S3Settings | None] = []
    local = duck.connect

    def connect(s3: S3Settings | None = None) -> duckdb.DuckDBPyConnection:
        connected.append(s3)
        return local()

    monkeypatch.setattr(duck, "connect", connect)
    monkeypatch.setattr(
        DataSources,
        "from_settings",
        classmethod(lambda cls, location: cls.from_root(LAKEHOUSE_FIXTURES)),
    )
    return connected


def _printed_keys(stdout: str) -> dict[str, str]:
    """The keys ``keys demo`` printed, by role: one ``<role> <key>`` per line."""
    return dict(line.split() for line in stdout.splitlines())


def test_keys_demo_picks_the_driver_with_most_sessions_and_prints_three_keys_once(
    migrated: Database, pepper: SecretStr, lakehouse: list[S3Settings | None]
) -> None:
    result = runner.invoke(app, ["api", "keys", "demo"])

    assert result.exit_code == 0, result.output
    keys = _printed_keys(result.stdout)
    assert keys.keys() == {"holder", "third_party", "operator"}
    store = _store(migrated, pepper)
    records = {role: store.authenticate(key) for role, key in keys.items()}
    assert {
        role: (record.role, record.subject, record.label)
        for role, record in records.items()
        if record is not None
    } == {
        "holder": ("holder", HOLDER_A, "demo"),
        "third_party": ("third_party", "demo-partner", "demo"),
        "operator": ("operator", None, "demo"),
    }
    assert len(lakehouse) == 1  # one connection, with the store's settings
    assert "not shown again" in _message(result.stderr)
    for key in keys.values():
        assert key not in result.stderr
        assert parse_key(key).secret.encode() not in migrated.path.read_bytes()


def test_keys_demo_without_a_holder_needs_the_store_before_opening_anything(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("STREAMHOUSE_S3_ACCESS_KEY", raising=False)

    result = runner.invoke(app, ["api", "keys", "demo"])

    assert result.exit_code == 1
    assert "Falta la variable STREAMHOUSE_S3_ACCESS_KEY" in result.output
    assert migrated.opened_with == []


def test_keys_demo_for_a_given_holder_reads_no_lakehouse(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No store settings in the environment: with --holder, the lakehouse is never asked."""

    def connect(s3: S3Settings | None = None) -> duckdb.DuckDBPyConnection:
        raise AssertionError("the lakehouse was read")

    monkeypatch.setattr(duck, "connect", connect)

    result = runner.invoke(app, ["api", "keys", "demo", "--holder", HOLDER])

    assert result.exit_code == 0, result.output
    holder = _store(migrated, pepper).authenticate(_printed_keys(result.stdout)["holder"])
    assert holder is not None
    assert (holder.subject, holder.label) == (HOLDER, "demo")


def test_keys_demo_with_a_holder_that_is_no_pseudonym_is_a_usage_error_and_creates_nothing(
    migrated: Database, pepper: SecretStr
) -> None:
    result = runner.invoke(app, ["api", "keys", "demo", "--holder", ORGANISATION])

    assert result.exit_code == 2
    assert "driver_pseudo_id" in _message(result.output)
    assert ORGANISATION not in result.output  # never quoted
    assert _store(migrated, pepper).list() == []


def _failing_on_the_operator_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the third key of ``keys demo`` fail as a database that went away would."""
    create = KeyStore.create

    def failing(self: KeyStore, role: Any, subject: Any, label: str, **kwargs: Any) -> Any:
        if role == "operator":
            raise OperationalError("INSERT INTO api_keys", {}, sqlite3.OperationalError("disk I/O"))
        return create(self, role, subject, label, **kwargs)

    monkeypatch.setattr(KeyStore, "create", failing)


def test_keys_demo_that_cannot_make_every_key_revokes_those_it_made_and_prints_none(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    _failing_on_the_operator_key(monkeypatch)

    result = runner.invoke(app, ["api", "keys", "demo", "--holder", HOLDER])

    assert result.exit_code == 1
    assert result.stdout == ""  # no key is shown
    assert "the API database did not answer: OperationalError: disk I/O" in result.stderr
    records = _store(migrated, pepper).list()
    assert [(record.role, record.revoked_at is not None) for record in records] == [
        ("holder", True),
        ("third_party", True),
    ]


def test_keys_demo_names_the_keys_it_made_but_could_not_revoke(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    _failing_on_the_operator_key(monkeypatch)

    def revoke(self: KeyStore, key_id: str) -> bool:
        raise OperationalError("UPDATE api_keys", {}, sqlite3.OperationalError("disk I/O"))

    monkeypatch.setattr(KeyStore, "revoke", revoke)

    result = runner.invoke(app, ["api", "keys", "demo", "--holder", HOLDER])

    assert result.exit_code == 1
    assert result.stdout == ""
    records = _store(migrated, pepper).list()
    assert [record.revoked_at for record in records] == [None, None]
    for record in records:
        assert f"run `streamhouse api keys revoke {record.key_id}`" in _message(result.stderr)


def test_keys_demo_without_sessions_to_choose_from_exits_1_and_creates_nothing(
    migrated: Database,
    pepper: SecretStr,
    lakehouse: list[S3Settings | None],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    empty = tmp_path / "sessions.parquet"
    pq.write_table(pa.table({"driver_pseudo_id": pa.array([], pa.string())}), empty)
    monkeypatch.setattr(
        DataSources, "from_settings", classmethod(lambda cls, location: cls({}, str(empty)))
    )

    result = runner.invoke(app, ["api", "keys", "demo"])

    assert result.exit_code == 1
    assert "no sessions" in _message(result.output)
    assert "--holder" in _message(result.output)
    assert _store(migrated, pepper).list() == []


def test_keys_demo_whose_duckdb_cannot_be_set_up_exits_1_with_one_line(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The API's own connection (``duckdb_factory`` over ``duck.connect``) on a DuckDB that cannot
    install ``httpfs``: one line naming the store, exit 1, no traceback and no key."""
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "http://store.internal.example:8333")
    real = duckdb.connect
    monkeypatch.setattr(duck.duckdb, "connect", lambda: WithoutHttpfs(real))

    result = runner.invoke(app, ["api", "keys", "demo"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # an exit of its own, not a traceback
    assert result.output.strip().splitlines() == [
        "the sessions could not be read: DuckDBSetupError: DuckDB could not be set up for"
        " store.internal.example:8333: IOException"
    ]
    assert _store(migrated, pepper).list() == []


def test_keys_demo_that_cannot_read_the_sessions_exits_1_with_one_line(
    migrated: Database,
    pepper: SecretStr,
    lakehouse: list[S3Settings | None],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        DataSources, "from_settings", classmethod(lambda cls, location: cls.from_root(tmp_path))
    )

    result = runner.invoke(app, ["api", "keys", "demo"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # an exit of its own, not a traceback
    (line,) = result.output.strip().splitlines()
    assert line.startswith("the sessions could not be read: IOException: ")
    assert _store(migrated, pepper).list() == []


# --- audit verify -------------------------------------------------------------------------------


def test_audit_verify_of_a_whole_chain_exits_0_with_its_rows_and_head(migrated: Database) -> None:
    store = _store(migrated)
    store.create("operator", None, "on call")
    store.create("holder", HOLDER, "phone")
    walk = AuditLog(SystemClock()).verify(migrated.engine)

    result = runner.invoke(app, ["api", "audit", "verify"])

    assert result.exit_code == 0, result.output
    assert walk.ok
    assert walk.head_hash is not None
    assert "2 rows" in result.stdout
    assert walk.head_hash in result.stdout


def test_audit_verify_json_is_the_result_of_the_walk(migrated: Database) -> None:
    _store(migrated).create("operator", None, "on call")

    result = runner.invoke(app, ["api", "audit", "verify", "--json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == asdict(AuditLog(SystemClock()).verify(migrated.engine))


def test_audit_verify_names_the_first_broken_row_and_exits_1(migrated: Database) -> None:
    store = _store(migrated)
    store.create("operator", None, "on call")
    store.create("holder", HOLDER, "phone")
    with migrated.engine.begin() as conn:
        first, second = conn.execute(select(audit_log.c.id).order_by(audit_log.c.id)).scalars()
        head = conn.execute(select(audit_log.c.row_hash).where(audit_log.c.id == first)).scalar()
        conn.execute(update(audit_log).where(audit_log.c.id == second).values(outcome="denied"))
    assert isinstance(head, bytes)

    as_json = runner.invoke(app, ["api", "audit", "verify", "--json"])
    as_text = runner.invoke(app, ["api", "audit", "verify"])

    assert as_json.exit_code == 1
    assert json.loads(as_json.stdout) == {
        "ok": False,
        "rows": 1,
        "head_hash": head.hex(),
        "first_broken_id": second,
        "reason": "row_hash_mismatch",
        "breaks": 1,
        "anchor_date": None,
        "anchor_ok": None,
        "anchor_consulted": False,  # no store's settings
    }
    assert as_text.exit_code == 1
    assert as_text.stdout.strip() == (
        f"audit chain broken at row {second} (row_hash_mismatch), 1 break in all:"
        f" 1 rows whole before it, head {head.hex()}; anchor not consulted"
    )


def test_audit_verify_counts_every_break_of_the_chain(migrated: Database) -> None:
    store = _store(migrated)
    for label in ("first", "second", "third"):
        store.create("operator", None, label)
    with migrated.engine.begin() as conn:
        ids = conn.execute(select(audit_log.c.id).order_by(audit_log.c.id)).scalars().all()
        edited = update(audit_log).where(audit_log.c.id.in_([ids[0], ids[2]]))
        conn.execute(edited.values(outcome="denied"))

    as_json = runner.invoke(app, ["api", "audit", "verify", "--json"])
    as_text = runner.invoke(app, ["api", "audit", "verify"])

    assert as_json.exit_code == as_text.exit_code == 1
    walk = json.loads(as_json.stdout)
    assert (walk["breaks"], walk["first_broken_id"], walk["rows"]) == (2, ids[0], 0)
    assert as_text.stdout.strip() == (
        f"audit chain broken at row {ids[0]} (row_hash_mismatch), 2 breaks in all:"
        " 0 rows whole before it, head -; anchor not consulted"
    )


@dataclass
class Anchors:
    """The anchors the commands read and write, kept in memory, and the settings of the store
    each :class:`~streamhouse.api.audit_anchors.S3AuditAnchors` was made with."""

    kept: KeptAnchors
    made_with: list[S3Settings]


@pytest.fixture
def anchors(monkeypatch: pytest.MonkeyPatch) -> Anchors:
    """The object store's settings in the environment, and its anchors in memory."""
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    monkeypatch.setenv("STREAMHOUSE_S3_QUALITY_BUCKET", "calidad")
    anchors = Anchors(KeptAnchors(), [])

    def make(s3: S3Settings) -> KeptAnchors:
        anchors.made_with.append(s3)
        return anchors.kept

    monkeypatch.setattr(audit_anchors, "S3AuditAnchors", make)
    return anchors


def _anchor(database: Database, anchors: Anchors) -> Anchor:
    """Write the anchor of the chain as it stands now."""
    anchor = write_anchor(
        AuditLog(SystemClock()), database.engine, anchors.kept, SystemClock().now()
    )
    assert anchor is not None
    return anchor


def test_audit_verify_checks_the_chain_against_its_anchor_in_the_quality_bucket(
    migrated: Database, anchors: Anchors
) -> None:
    store = _store(migrated)
    store.create("operator", None, "on call")
    anchor = _anchor(migrated, anchors)
    store.create("holder", HOLDER, "phone")  # after the anchor: the tail it does not cover
    walk = AuditLog(SystemClock()).verify(migrated.engine)

    as_text = runner.invoke(app, ["api", "audit", "verify"])
    as_json = runner.invoke(app, ["api", "audit", "verify", "--json"])

    assert as_text.exit_code == 0, as_text.output
    assert as_text.stdout.strip() == (
        f"audit chain whole: 2 rows, head {walk.head_hash}; anchor of {anchor.date} holds"
    )
    assert as_json.exit_code == 0, as_json.output
    assert json.loads(as_json.stdout) == {
        **asdict(walk),
        "anchor_date": anchor.date.isoformat(),
        "anchor_ok": True,
        "anchor_consulted": True,
    }
    assert [s3.quality_bucket for s3 in anchors.made_with] == ["calidad", "calidad"]


def test_audit_verify_with_no_anchor_kept_yet_says_it_looked(
    migrated: Database, anchors: Anchors
) -> None:
    """The store answered and the sweep has written none yet: the chain is checked alone, and
    the line says so apart from a store that could not be consulted."""
    _store(migrated).create("operator", None, "on call")

    as_text = runner.invoke(app, ["api", "audit", "verify"])
    as_json = runner.invoke(app, ["api", "audit", "verify", "--json"])

    assert as_text.exit_code == as_json.exit_code == 0
    assert as_text.stdout.strip().endswith("; no anchor yet")
    result = json.loads(as_json.stdout)
    assert (result["ok"], result["anchor_date"], result["anchor_ok"]) == (True, None, None)
    assert result["anchor_consulted"] is True


def test_audit_verify_of_a_chain_cut_from_its_end_past_its_anchor_exits_1(
    migrated: Database, anchors: Anchors
) -> None:
    store = _store(migrated)
    for label in ("first", "second"):
        store.create("operator", None, label)
    anchor = _anchor(migrated, anchors)
    with migrated.engine.begin() as conn:
        conn.execute(audit_log.delete().where(audit_log.c.id == anchor.head_id))
    walk = AuditLog(SystemClock()).verify(migrated.engine)  # whole, one row shorter

    as_text = runner.invoke(app, ["api", "audit", "verify"])
    as_json = runner.invoke(app, ["api", "audit", "verify", "--json"])

    assert as_text.exit_code == as_json.exit_code == 1
    assert as_text.stdout.strip() == (
        f"audit chain whole but not as its anchor of {anchor.date} says (anchor_mismatch):"
        f" 1 rows, head {walk.head_hash}"
    )
    result = json.loads(as_json.stdout)
    assert (result["ok"], result["reason"], result["first_broken_id"], result["breaks"]) == (
        False,
        "anchor_mismatch",
        None,
        0,
    )
    assert (result["anchor_date"], result["anchor_ok"]) == (anchor.date.isoformat(), False)


def test_audit_verify_with_an_anchor_that_holds_no_anchor_exits_1(
    migrated: Database, anchors: Anchors
) -> None:
    _store(migrated).create("operator", None, "on call")
    day = SystemClock().now().date()
    anchors.kept.unreadable = day
    walk = AuditLog(SystemClock()).verify(migrated.engine)

    as_text = runner.invoke(app, ["api", "audit", "verify"])
    as_json = runner.invoke(app, ["api", "audit", "verify", "--json"])

    assert as_text.exit_code == as_json.exit_code == 1
    assert as_text.stdout.strip() == (
        f"audit chain whole but its anchor of {day} cannot be read (anchor_unreadable):"
        f" 1 rows, head {walk.head_hash}"
    )
    result = json.loads(as_json.stdout)
    assert (result["ok"], result["reason"], result["anchor_date"], result["anchor_ok"]) == (
        False,
        "anchor_unreadable",
        day.isoformat(),
        False,
    )


@pytest.mark.parametrize(
    ("column", "holds"),
    [("outcome", "holds"), ("row_hash", "does not hold")],
    ids=["content-edited", "hash-edited"],
)
def test_audit_verify_of_a_broken_chain_says_whether_it_holds_its_anchor_too(
    migrated: Database, anchors: Anchors, column: str, holds: str
) -> None:
    _store(migrated).create("operator", None, "on call")
    anchor = _anchor(migrated, anchors)
    value = "denied" if column == "outcome" else b"\x01" * 32
    with migrated.engine.begin() as conn:
        conn.execute(update(audit_log).values({column: value}))

    result = runner.invoke(app, ["api", "audit", "verify"])

    assert result.exit_code == 1
    assert result.stdout.strip() == (
        f"audit chain broken at row {anchor.head_id} (row_hash_mismatch), 1 break in all:"
        f" 0 rows whole before it, head -; anchor of {anchor.date} {holds}"
    )


def test_audit_verify_without_the_store_s_settings_checks_the_chain_alone_and_says_so(
    migrated: Database,
) -> None:
    _store(migrated).create("operator", None, "on call")

    result = runner.invoke(app, ["api", "audit", "verify"])

    assert result.exit_code == 0, result.output
    assert result.stdout.strip().endswith("; anchor not consulted")
    assert result.stderr.strip().splitlines() == [
        "the chain is checked without its anchor:"
        " Falta la variable STREAMHOUSE_S3_ACCESS_KEY;"
        " Falta la variable STREAMHOUSE_S3_SECRET_KEY"
    ]


def test_audit_verify_with_the_store_unreachable_checks_the_chain_alone_without_a_traceback(
    migrated: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))

    class Unreachable:
        def get_paginator(self, operation: str) -> None:
            raise EndpointConnectionError(endpoint_url="http://objectstore:8333/quality")

    monkeypatch.setattr(audit_anchors, "make_s3_client", lambda given, **options: Unreachable())
    _store(migrated).create("operator", None, "on call")

    result = runner.invoke(app, ["api", "audit", "verify", "--json"])
    as_text = runner.invoke(app, ["api", "audit", "verify"])

    assert result.exit_code == as_text.exit_code == 0, result.output
    *logged, said = result.stdout.splitlines()  # the logs go to stdout, as in the containers
    assert [json.loads(line)["event"] for line in logged] == ["audit_anchor_unavailable"]
    walk = json.loads(said)
    assert (walk["ok"], walk["anchor_ok"], walk["anchor_consulted"]) == (True, None, False)
    assert as_text.stdout.strip().endswith("; anchor not consulted")
    assert "objectstore" not in result.output + as_text.output


# --- migrate ------------------------------------------------------------------------------------


def test_migrate_brings_the_database_of_the_settings_to_the_newest_revision(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_HOST", "postgres")

    result = runner.invoke(app, ["api", "migrate"])
    again = runner.invoke(app, ["api", "migrate"])

    assert result.exit_code == 0, result.output
    assert HEAD in result.stdout
    assert current_revision(database.engine) == HEAD
    assert again.exit_code == 0, again.output  # nothing left to do
    assert [settings.host for settings in database.opened_with] == ["postgres", "postgres"]


def _stamp(database: Database, revision: str) -> None:
    """Set the revision Alembic reads, as a migration of other code would have left it."""
    with database.engine.begin() as conn:
        conn.exec_driver_sql("UPDATE alembic_version SET version_num = ?", (revision,))


def _said(output: str) -> list[str]:
    """The lines of ``output`` that are no log record: Alembic logs as it starts, in JSON."""
    lines = output.strip().splitlines()
    return [line for line in lines if not (line.startswith("{") and '"logger"' in line)]


def test_migrate_leaves_a_database_ahead_of_the_code_as_it_is_and_says_so(
    migrated: Database,
) -> None:
    """An older image started on a database that a newer one migrated: nothing to do, exit 0."""
    _store(migrated).create("operator", None, "on call")
    _stamp(migrated, "0099")

    result = runner.invoke(app, ["api", "migrate"])

    assert result.exit_code == 0, result.output
    assert result.stdout == ""
    assert result.stderr.strip().splitlines() == [
        f"the API database is at revision 0099, later than this code's {HEAD}: left as it is"
    ]
    assert current_revision(migrated.engine) == "0099"
    assert AuditLog(SystemClock()).verify(migrated.engine).rows == 1


@pytest.mark.parametrize(
    ("revision", "error"),
    [
        ("abcd", "UnknownRevision: revision 'abcd' is not four digits"),
        ("0000", "UnknownRevision: revision '0000' is none: they are numbered from 0001"),
    ],
    ids=["not-four-digits", "zero"],
)
def test_migrate_on_a_revision_it_cannot_place_exits_1_with_one_line_and_changes_nothing(
    migrated: Database, revision: str, error: str
) -> None:
    _stamp(migrated, revision)

    result = runner.invoke(app, ["api", "migrate"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # an exit of its own, not a traceback
    assert _said(result.output) == [f"the API database could not be migrated: {error}"]
    assert current_revision(migrated.engine) == revision


def test_migrate_ends_any_error_of_alembic_s_own_with_one_line(
    migrated: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(engine: Engine, revision: str = "head") -> None:
        raise CommandError("Multiple heads are present; please specify the head revision")

    monkeypatch.setattr(migrate_module, "upgrade", refuse)

    result = runner.invoke(app, ["api", "migrate"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert _said(result.output) == [
        "the API database could not be migrated: CommandError: Multiple heads are present;"
        " please specify the head revision"
    ]


@pytest.mark.parametrize("command", [["migrate"], ["audit", "verify"]])
def test_migrate_and_audit_verify_need_the_database_but_not_the_pepper(
    migrated: Database, monkeypatch: pytest.MonkeyPatch, command: list[str]
) -> None:
    assert PEPPER not in os.environ

    with_database = runner.invoke(app, ["api", *command])
    monkeypatch.delenv("STREAMHOUSE_DB_PASSWORD")
    without = runner.invoke(app, ["api", *command])

    assert with_database.exit_code == 0, with_database.output
    assert without.exit_code == 1
    assert "Falta la variable STREAMHOUSE_DB_PASSWORD" in without.output


@pytest.mark.parametrize(
    "command",
    [
        pytest.param(["serve"], id="serve"),
        pytest.param(["keys", "create", "--role", "operator"], id="keys-create"),
        pytest.param(["keys", "list"], id="keys-list"),
        pytest.param(["keys", "revoke", "0123456789abcdef"], id="keys-revoke"),
        pytest.param(["keys", "demo", "--holder", HOLDER], id="keys-demo"),
    ],
)
def test_the_commands_that_hash_keys_exit_1_naming_the_pepper_without_it(
    migrated: Database, command: list[str]
) -> None:
    result = runner.invoke(app, ["api", *command])

    assert result.exit_code == 1
    assert f"Falta la variable {PEPPER}" in result.output
    assert migrated.opened_with == []  # refused before opening the database


def test_a_database_that_does_not_answer_ends_the_command_with_its_message(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", secrets.token_hex(12))
    unreachable = f"sqlite:///{tmp_path / 'no-such-directory' / 'api.db'}"
    monkeypatch.setattr(
        db_module, "make_engine", lambda settings, **_kw: create_engine(unreachable)
    )

    result = runner.invoke(app, ["api", "migrate"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # an exit of its own, not a traceback
    assert (
        "the API database did not answer: OperationalError: unable to open database file"
        in result.output
    )


_COMMANDS_ON_THE_SCHEMA = [
    pytest.param(
        ["keys", "create", "--role", "holder", "--subject", HOLDER, "--label", "phone"],
        id="keys-create",
    ),
    pytest.param(["keys", "list"], id="keys-list"),
    pytest.param(["keys", "revoke", "0123456789abcdef"], id="keys-revoke"),
    pytest.param(["keys", "demo", "--holder", HOLDER], id="keys-demo"),
    pytest.param(["audit", "verify"], id="audit-verify"),
]


@pytest.mark.parametrize("command", _COMMANDS_ON_THE_SCHEMA)
def test_a_database_never_migrated_ends_the_command_asking_to_migrate_it(
    database: Database, pepper: SecretStr, command: list[str]
) -> None:
    result = runner.invoke(app, ["api", *command])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "run `streamhouse api migrate`" in _message(result.output)
    assert "no such table" not in result.output


class UndefinedTable(sqlite3.ProgrammingError):
    """Postgres's answer to a table that does not exist, as psycopg raises it (SQLSTATE 42P01).

    Its second line quotes the statement, as Postgres's own does.
    """

    sqlstate = "42P01"


class UniqueViolation(sqlite3.IntegrityError):
    """A refusal whose details, on the lines after the first, quote the values."""

    sqlstate = "23505"


def _failing_engine(monkeypatch: pytest.MonkeyPatch, database: Database, error: Exception) -> None:
    """Make each ``make_engine`` of the commands give an engine whose statements raise ``error``."""

    def make_engine(settings: DatabaseSettings, **_kw: Any) -> Engine:
        engine = create_engine(f"sqlite:///{database.path}")

        @event.listens_for(engine, "do_execute")
        def _fail(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
            raise error

        return engine

    monkeypatch.setattr(db_module, "make_engine", make_engine)


@pytest.mark.parametrize("command", _COMMANDS_ON_THE_SCHEMA)
def test_a_postgres_never_migrated_ends_the_command_asking_to_migrate_it(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch, command: list[str]
) -> None:
    missing = UndefinedTable('relation "api_keys" does not exist\nLINE 1: INSERT INTO api_keys')
    _failing_engine(monkeypatch, migrated, missing)

    result = runner.invoke(app, ["api", *command])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "run `streamhouse api migrate`" in _message(result.output)
    assert "LINE 1" not in result.output


@pytest.mark.parametrize(
    ("error", "line"),
    [
        pytest.param(
            UndefinedTable('relation "alembic_version" does not exist\nLINE 1: SELECT'),
            'the API database failed: UndefinedTable: relation "alembic_version" does not exist',
            id="undefined-table",
        ),
        pytest.param(
            LockNotAvailable("canceling statement due to lock timeout"),
            "the API database failed: LockNotAvailable: canceling statement due to lock timeout",
            id="lock-not-available",
        ),
    ],
)
def test_migrate_never_asks_to_run_itself_nor_blames_the_audit_chain(
    migrated: Database, monkeypatch: pytest.MonkeyPatch, error: Exception, line: str
) -> None:
    """A missing table while migrating is no database never migrated, and migrating takes no lock
    of the chain: each is the plain line of the error."""
    _failing_engine(monkeypatch, migrated, error)

    result = runner.invoke(app, ["api", "migrate"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert _said(result.output) == [line]


@pytest.mark.parametrize(
    "command",
    [
        pytest.param(
            ["keys", "create", "--role", "holder", "--subject", HOLDER, "--label", "phone"],
            id="keys-create",
        ),
        pytest.param(["keys", "revoke", "0123456789abcdef"], id="keys-revoke"),
        pytest.param(["keys", "demo", "--holder", HOLDER], id="keys-demo"),
    ],
)
def test_a_chain_lock_not_granted_in_time_says_the_audit_chain_is_busy(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch, command: list[str]
) -> None:
    """Another transaction held the lock of the audit chain past its deadline: the database did
    answer, and trying again in a moment is what to do."""
    _failing_engine(
        monkeypatch, migrated, LockNotAvailable("canceling statement due to lock timeout")
    )

    result = runner.invoke(app, ["api", *command])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert result.output.strip().splitlines() == [
        "the audit chain is busy, try again in a moment:"
        " LockNotAvailable: canceling statement due to lock timeout"
    ]


@pytest.mark.parametrize(
    "command",
    [
        pytest.param(["keys", "list"], id="keys-list"),
        pytest.param(["audit", "verify"], id="verify"),
    ],
)
def test_a_lock_not_granted_in_a_command_that_audits_nothing_is_no_busy_audit_chain(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch, command: list[str]
) -> None:
    """They never take the lock of the chain: the plain line of the error, never "did not
    answer" either, since the database answered."""
    _failing_engine(
        monkeypatch, migrated, LockNotAvailable("canceling statement due to lock timeout")
    )

    result = runner.invoke(app, ["api", *command])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert result.output.strip().splitlines() == [
        "the API database failed: LockNotAvailable: canceling statement due to lock timeout"
    ]


def test_any_other_error_of_the_database_ends_the_command_with_its_first_line_only(
    migrated: Database, pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The type and the first line of the driver's error: never the statement nor its values."""
    refused = UniqueViolation(
        'duplicate key value violates unique constraint "api_keys_key_id_key"\n'
        f"DETAIL:  Key (subject)=({HOLDER}) already exists."
    )
    _failing_engine(monkeypatch, migrated, refused)

    result = runner.invoke(
        app, ["api", "keys", "create", "--role", "holder", "--subject", HOLDER, "--label", "phone"]
    )

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert result.output.strip().splitlines() == [
        "the API database failed: UniqueViolation: duplicate key value violates unique"
        ' constraint "api_keys_key_id_key"'
    ]
    for leak in (HOLDER, "phone", "INSERT", "[SQL", "[parameters", "secret_hash"):
        assert leak not in result.output


# --- serve --------------------------------------------------------------------------------------


def test_serve_runs_uvicorn_bounded_and_without_server_header(
    pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment = {
        "STREAMHOUSE_DB_HOST": "postgres",
        "STREAMHOUSE_DB_PASSWORD": secrets.token_hex(12),
        "STREAMHOUSE_S3_ACCESS_KEY": secrets.token_hex(8),
        "STREAMHOUSE_S3_SECRET_KEY": secrets.token_hex(16),
        "STREAMHOUSE_API_BIND_HOST": "192.0.2.10",
        "STREAMHOUSE_API_PORT": "8001",
        "STREAMHOUSE_API_EXPORT_POLL_SECONDS": "2.5",
        "STREAMHOUSE_API_EXPORT_DUCKDB_MEMORY_LIMIT": "512MB",
    }
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    calls: list[tuple[Any, dict[str, Any]]] = []

    def run(served: Any, **options: Any) -> None:
        calls.append((served, options))

    monkeypatch.setattr(uvicorn, "run", run)

    result = runner.invoke(app, ["api", "serve"])

    assert result.exit_code == 0, result.output
    ((served, options),) = calls
    assert options == {
        "host": "192.0.2.10",
        "port": 8001,
        "workers": 1,
        "log_config": None,
        "access_log": False,
        "proxy_headers": True,
        "forwarded_allow_ips": "127.0.0.1",
        "limit_concurrency": 48,
        "server_header": False,
        "timeout_keep_alive": 5,
    }
    assert isinstance(served, FastAPI)
    ctx = served.state.ctx
    assert ctx.settings.key_pepper == pepper
    assert ctx.engine.url.drivername == "postgresql+psycopg"
    assert ctx.engine.url.host == "postgres"
    # The export worker and its settings: the app starts it (uvicorn did not run it here).
    assert ctx.settings.export_duckdb_memory_limit == "512MB"
    assert ctx.export_worker is not None
    assert (ctx.export_worker.alive, ctx.export_worker.poll_seconds) == (False, 2.5)


def test_migrations_run_without_a_statement_timeout(database: Database, pepper: SecretStr) -> None:
    assert pepper.get_secret_value()
    migrated = runner.invoke(app, ["api", "migrate"])
    listed = runner.invoke(app, ["api", "keys", "list"])

    assert migrated.exit_code == 0, migrated.output
    assert listed.exit_code == 0, listed.output
    assert database.statement_timeouts == [None, db_module.STATEMENT_TIMEOUT_MS]


def test_serve_runs_no_export_worker_when_told_not_to(
    pepper: SecretStr, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name, value in {
        "STREAMHOUSE_DB_PASSWORD": secrets.token_hex(12),
        "STREAMHOUSE_S3_ACCESS_KEY": secrets.token_hex(8),
        "STREAMHOUSE_S3_SECRET_KEY": secrets.token_hex(16),
        "STREAMHOUSE_API_EXPORT_WORKER_ENABLED": "false",
    }.items():
        monkeypatch.setenv(name, value)
    served: list[Any] = []
    monkeypatch.setattr(uvicorn, "run", lambda app, **options: served.append(app))

    result = runner.invoke(app, ["api", "serve"])

    assert result.exit_code == 0, result.output
    [ctx] = [each.state.ctx for each in served]
    assert ctx.settings.export_worker_enabled is False
    assert ctx.export_worker is None


# --- exports run --------------------------------------------------------------------------------


@dataclass
class Run:
    """What a fake :func:`~streamhouse.api.sharing.export_worker.run_pending` was given, and the
    settings of DuckDB on the pool it was given."""

    store: ExportJobStore
    sources: DataSources
    objects: S3ExportObjects
    options: dict[str, Any]
    duckdb: list[Any]


def local_store_connection(s3: S3Settings) -> duckdb.DuckDBPyConnection:
    """A local DuckDB with httpfs loaded, as the real one is with a store: never connected."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    return con


@pytest.fixture
def runs(monkeypatch: pytest.MonkeyPatch) -> list[Run]:
    """Every run of the queue the command makes, each answering 3 claimed, 2 done and 1 failed;
    DuckDB is local (the store is never reached)."""
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    monkeypatch.setattr(duck, "connect", local_store_connection)
    made: list[Run] = []

    def run_pending(
        store: ExportJobStore,
        pool: DuckPool,
        sources: DataSources,
        objects: S3ExportObjects,
        **options: Any,
    ) -> RunSummary:
        settings = (
            "SELECT current_setting('TimeZone'), current_setting('memory_limit'),"
            " current_setting('threads'), current_setting('temp_directory'),"
            " current_setting('s3_uploader_max_filesize'),"
            " current_setting('s3_uploader_thread_limit'), current_setting('http_timeout')"
        )
        with pool.cursor() as con:
            limits = list(con.execute(settings).fetchone() or ())
        made.append(Run(store, sources, objects, options, limits))
        return RunSummary(claimed=3, succeeded=2, failed=1)

    monkeypatch.setattr(export_worker, "run_pending", run_pending)
    return made


def test_exports_run_runs_the_queue_of_the_database_without_the_pepper(
    migrated: Database, runs: list[Run], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_EXPORTS_BUCKET", "descargas")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_BUCKET", "flujo")
    assert PEPPER not in os.environ

    result = runner.invoke(app, ["api", "exports", "run"])

    assert result.exit_code == 0, result.output
    assert result.output == "exports: 3 claimed, 2 succeeded, 1 failed\n"
    [run] = runs
    assert run.sources == DataSources.from_settings(StreamingLocationSettings(bucket="flujo"))
    assert run.objects.bucket == "descargas"
    assert isinstance(run.options.pop("clock"), SystemClock)
    # The defaults of the worker of serve, from its settings.
    fields = ApiSettings.model_fields
    assert run.options == {
        "settle_seconds": fields["settle_seconds"].default,
        "retention_days": fields["export_retention_days"].default,
        "max_jobs": 10,
    }
    # The worker's DuckDB of the API, with the defaults of its settings: in UTC, 256MB (244.1
    # MiB to DuckDB), two threads, nowhere to spill, small parts, the short waits of the store.
    assert run.duckdb == ["UTC", "244.1 MiB", 2, "", "50GB", 4, 3]
    # The queue is the database's, audited there.
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER)
    queued = run.store.request(HOLDER, ExportRequest(types=["sessions"]), actor)
    with migrated.engine.connect() as conn:
        assert conn.execute(select(export_jobs.c.id)).scalars().all() == [queued.id]


def test_exports_run_with_the_store_not_answering_exits_1_leaving_the_jobs_queued(
    migrated: Database, runs: list[Run], monkeypatch: pytest.MonkeyPatch
) -> None:
    def down(*args: Any, **options: Any) -> RunSummary:
        return RunSummary(claimed=1, succeeded=1, failed=0, store_answered=False)

    monkeypatch.setattr(export_worker, "run_pending", down)

    result = runner.invoke(app, ["api", "exports", "run"])

    assert result.exit_code == 1
    assert _said(result.output) == [
        "exports: 1 claimed, 1 succeeded, 0 failed",
        "the object store did not answer: the other exports wait in the queue",
    ]


def test_exports_run_takes_how_many_jobs_and_how_settled_and_long_lived(
    migrated: Database, runs: list[Run]
) -> None:
    result = runner.invoke(
        app,
        [
            "api",
            "exports",
            "run",
            "--max-jobs",
            "2",
            "--settle-seconds",
            "0",
            "--retention-days",
            "1",
        ],
    )

    assert result.exit_code == 0, result.output
    [run] = runs
    run.options.pop("clock")
    assert run.options == {"settle_seconds": 0, "retention_days": 1, "max_jobs": 2}


def test_exports_run_takes_the_memory_limit_of_its_duckdb(
    migrated: Database, runs: list[Run]
) -> None:
    result = runner.invoke(app, ["api", "exports", "run", "--duckdb-memory-limit", "128MB"])

    assert result.exit_code == 0, result.output
    [run] = runs
    assert run.duckdb[1] == "122.0 MiB"  # 128MB to DuckDB


@pytest.mark.parametrize(
    "option",
    [
        ["--max-jobs", "0"],
        ["--settle-seconds", "-1"],
        ["--retention-days", "0"],
        ["--duckdb-memory-limit", "256"],
        ["--duckdb-memory-limit", "1.5GB"],
        ["--duckdb-memory-limit", "0MB"],
    ],
    ids=["no-jobs", "negative-settling", "no-retention", "no-unit", "fraction", "zero"],
)
def test_exports_run_refuses_options_out_of_their_values_before_opening_anything(
    migrated: Database, runs: list[Run], option: list[str]
) -> None:
    result = runner.invoke(app, ["api", "exports", "run", *option])

    assert result.exit_code == 2
    assert (runs, migrated.opened_with) == ([], [])


def test_exports_run_without_the_store_s_settings_exits_1_naming_them(
    migrated: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = runner.invoke(app, ["api", "exports", "run"])

    assert result.exit_code == 1
    assert "Falta la variable STREAMHOUSE_S3_ACCESS_KEY" in result.output
    assert migrated.opened_with == []


def test_exports_run_that_cannot_reach_the_database_exits_1_with_one_line(
    runs: list[Run], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", secrets.token_hex(12))
    unreachable = f"sqlite:///{tmp_path / 'no-such-directory' / 'api.db'}"
    monkeypatch.setattr(
        db_module, "make_engine", lambda settings, **_kw: create_engine(unreachable)
    )
    monkeypatch.setattr(export_worker, "run_pending", real_run_pending)

    result = runner.invoke(app, ["api", "exports", "run"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert _said(result.output) == [
        "the API database did not answer: OperationalError: unable to open database file"
    ]


def test_exports_run_on_a_database_never_migrated_asks_to_migrate_it(
    database: Database, runs: list[Run], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(export_worker, "run_pending", real_run_pending)

    result = runner.invoke(app, ["api", "exports", "run"])

    assert result.exit_code == 1
    assert "run `streamhouse api migrate`" in _message(result.output)


# --- sweep --------------------------------------------------------------------------------------


@dataclass
class Sweep:
    """What a fake :func:`~streamhouse.api.sharing.sweep.run_sweep` was given."""

    grants: GrantStore
    exports: ExportJobStore
    delete_prefix: Any
    now: datetime
    options: dict[str, Any]


#: What the fake sweep answers unless a test says otherwise.
SWEPT = SweepSummary(
    grants_expired=2,
    stale_exports=1,
    exports_expired=3,
    exports_cleaned=4,
    objects_deleted=9,
    cleanups_failed=0,
    anchor=Anchor(
        date=datetime(2026, 11, 18, tzinfo=UTC).date(),
        written_at=datetime(2026, 11, 18, 10, 15, tzinfo=UTC),
        rows=56,
        head_id=58,
        head_hash="ab" * 32,
    ),
    failed=(),
)


@dataclass
class Sweeps:
    """Every sweep the command ran, and what each answers."""

    made: list[Sweep] = field(default_factory=list)
    answer: SweepSummary = SWEPT


@pytest.fixture
def sweeps(anchors: Anchors, monkeypatch: pytest.MonkeyPatch) -> Sweeps:
    """The sweeps the command runs, faked: each answers what ``answer`` holds."""
    monkeypatch.setenv("STREAMHOUSE_S3_EXPORTS_BUCKET", "descargas")
    sweeps = Sweeps()

    def run_sweep(
        grants: GrantStore,
        exports: ExportJobStore,
        delete_prefix: Any,
        now: datetime,
        **options: Any,
    ) -> SweepSummary:
        sweeps.made.append(Sweep(grants, exports, delete_prefix, now, options))
        return sweeps.answer

    monkeypatch.setattr(sweep_module, "run_sweep", run_sweep)
    return sweeps


def test_sweep_runs_once_on_the_database_and_the_store_without_the_pepper(
    migrated: Database, sweeps: Sweeps, anchors: Anchors
) -> None:
    assert PEPPER not in os.environ
    before = datetime.now(UTC)

    result = runner.invoke(app, ["api", "sweep"])

    assert result.exit_code == 0, result.output
    assert result.output == (
        "sweep: grants expired 2, exports taken back 1, exports expired 3, exports cleaned 4"
        " (9 objects), cleanups failed 0; anchor 2026-11-18 (56 rows)\n"
    )
    [sweep] = sweeps.made
    assert before <= sweep.now <= datetime.now(UTC)
    # The stores of the database, the exports bucket of the settings and the anchors of the
    # quality bucket, written with the chain of that database.
    assert sweep.options.pop("exports_bucket") == "descargas"
    assert sweep.options.pop("places") == ("calidad",)  # never named in a log either
    write = sweep.options.pop("write_anchor")
    assert sweep.options == {}
    assert sweep.delete_prefix.__self__.bucket == "descargas"
    assert sweep.delete_prefix.__func__ is S3ExportObjects.delete_under
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER)
    queued = sweep.exports.request(HOLDER, ExportRequest(types=["sessions"]), actor)
    assert sweep.grants.for_holder(HOLDER) == []
    anchor = write(sweep.now)
    assert anchor is not None
    assert anchors.kept.written == [anchor]
    assert (anchor.rows, [s3.quality_bucket for s3 in anchors.made_with]) == (1, ["calidad"])
    with migrated.engine.connect() as conn:
        assert conn.execute(select(export_jobs.c.id)).scalars().all() == [queued.id]


def test_sweep_help_says_that_its_count_of_abandoned_exports_takes_in_the_failed_ones() -> None:
    """The JSON keeps ``requeued``, the name the DAG and the docs read, though it counts the
    exports failed at their last attempt too: the help says so."""
    group = typer.main.get_command(app).commands["api"]  # type: ignore[attr-defined]
    said = " ".join((group.commands["sweep"].help or "").split())

    assert "back to the queue or failed once they have had their attempts" in said
    assert '"exports taken back" ("requeued" in the JSON)' in said


def test_sweep_json_is_the_summary_in_one_object(migrated: Database, sweeps: Sweeps) -> None:
    result = runner.invoke(app, ["api", "sweep", "--json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "ok": True,
        "failed": [],
        "grants_expired": 2,
        "requeued": 1,
        "exports_expired": 3,
        "exports_cleaned": 4,
        "objects_deleted": 9,
        "cleanups_failed": 0,
        "anchor": {
            "date": "2026-11-18",
            "written_at": "2026-11-18T10:15:00.000000Z",
            "rows": 56,
            "head_id": 58,
            "head_hash": "ab" * 32,
        },
    }


@pytest.mark.parametrize("as_json", [False, True], ids=["text", "json"])
def test_sweep_with_a_step_failed_says_which_and_exits_1(
    migrated: Database, sweeps: Sweeps, as_json: bool
) -> None:
    sweeps.answer = dataclasses.replace(
        SWEPT, cleanups_failed=1, anchor=None, failed=("file_cleanup", "audit_anchor")
    )

    result = runner.invoke(app, ["api", "sweep", *(["--json"] if as_json else [])])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # an exit of its own, not a traceback
    said = result.stdout.strip()
    if as_json:
        assert (json.loads(said)["ok"], json.loads(said)["failed"]) == (
            False,
            ["file_cleanup", "audit_anchor"],
        )
    else:
        assert said.endswith("cleanups failed 1; no anchor")
    assert result.stderr.strip().splitlines() == [
        "the sweep did not finish file_cleanup, audit_anchor: the next one tries file_cleanup"
        f" again, but {ANCHOR_NOT_FIXED}"
    ]


#: What the sweep says of its anchor when that step is among those that failed: the next sweep
#: does not mend it if the chain no longer holds the anchor before it, or that one cannot be read.
ANCHOR_NOT_FIXED = (
    "the anchor was not written, and if the chain no longer holds the anchor before it, or that"
    " anchor cannot be read, no later sweep will fix it: see the runbook in docs/api.md"
)


def test_sweep_with_a_step_failed_that_the_next_sweep_mends_says_so(
    migrated: Database, sweeps: Sweeps
) -> None:
    sweeps.answer = dataclasses.replace(SWEPT, cleanups_failed=1, failed=("file_cleanup",))

    result = runner.invoke(app, ["api", "sweep"])

    assert result.exit_code == 1
    assert result.stderr.strip().splitlines() == [
        "the sweep did not finish file_cleanup: the next one tries them again"
    ]


def test_sweep_cleans_the_files_of_an_ended_export_and_anchors_the_chain(
    migrated: Database, anchors: Anchors, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The real sweep on the command's parts: the files in the exports bucket of the settings."""
    monkeypatch.setenv("STREAMHOUSE_S3_EXPORTS_BUCKET", "descargas")
    asked: list[str] = []
    monkeypatch.setattr(
        S3ExportObjects, "delete_under", lambda objects, prefix: asked.append(prefix) or 3
    )
    an_hour_ago = FakeClock(datetime.now(UTC) - timedelta(hours=1))  # past its grace now
    store = ExportJobStore(migrated.engine, AuditLog(an_hour_ago), an_hour_ago)
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER)
    store.request(HOLDER, ExportRequest(types=["sessions"]), actor)
    claimed = store.claim_next()
    assert claimed is not None
    store.fail(claimed, RuntimeError("the store went away"))

    result = runner.invoke(app, ["api", "sweep", "--json"])

    assert result.exit_code == 0, result.output
    summary = json.loads(result.stdout)
    assert (summary["exports_cleaned"], summary["objects_deleted"], summary["ok"]) == (1, 3, True)
    assert asked == [f"s3://descargas/holders/{HOLDER}/{claimed.id}/"]
    done = store.get(claimed.id, HOLDER)
    assert done is not None
    assert done.files_deleted_at is not None
    [anchor] = anchors.kept.written
    assert summary["anchor"]["head_id"] == anchor.head_id
    verified = AuditLog(SystemClock()).verify(migrated.engine, anchors=anchors.kept)
    assert verified.anchor_ok is True


def test_sweep_after_a_cut_of_the_tail_writes_no_anchor_exits_1_and_verify_still_sees_it(
    migrated: Database, anchors: Anchors
) -> None:
    store = _store(migrated)
    for label in ("first", "second"):
        store.create("operator", None, label)
    before = _anchor(migrated, anchors)
    with migrated.engine.begin() as conn:
        conn.execute(audit_log.delete().where(audit_log.c.id == before.head_id))

    swept = runner.invoke(app, ["api", "sweep", "--json"])
    verified = runner.invoke(app, ["api", "audit", "verify", "--json"])

    assert swept.exit_code == 1
    assert isinstance(swept.exception, SystemExit)  # an exit of its own, not a traceback
    *logged, said = swept.stdout.splitlines()
    assert [json.loads(line)["error"] for line in logged] == ["AnchorNotHeld"]
    assert (json.loads(said)["failed"], json.loads(said)["anchor"]) == (["audit_anchor"], None)
    assert swept.stderr.strip().splitlines() == [
        f"the sweep did not finish audit_anchor: {ANCHOR_NOT_FIXED}"
    ]
    assert anchors.kept.written == [before]
    assert verified.exit_code == 1
    assert json.loads(verified.stdout)["reason"] == "anchor_mismatch"


def test_sweep_without_the_store_s_settings_exits_1_naming_them_before_the_database(
    migrated: Database,
) -> None:
    result = runner.invoke(app, ["api", "sweep"])

    assert result.exit_code == 1
    assert "Falta la variable STREAMHOUSE_S3_ACCESS_KEY" in result.output
    assert migrated.opened_with == []


def test_sweep_that_cannot_reach_the_database_exits_1_with_one_line(
    anchors: Anchors, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", secrets.token_hex(12))
    unreachable = f"sqlite:///{tmp_path / 'no-such-directory' / 'api.db'}"
    monkeypatch.setattr(
        db_module, "make_engine", lambda settings, **_kw: create_engine(unreachable)
    )

    result = runner.invoke(app, ["api", "sweep"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert _said(result.output) == [
        "the API database did not answer: OperationalError: unable to open database file"
    ]
    assert anchors.kept.written == []


def test_sweep_on_a_database_never_migrated_asks_to_migrate_it(
    database: Database, anchors: Anchors
) -> None:
    result = runner.invoke(app, ["api", "sweep"])

    assert result.exit_code == 1
    assert _said(result.output) == [
        "the API database has no tables yet: run `streamhouse api migrate` first"
    ]


# --- openapi ------------------------------------------------------------------------------------


def test_openapi_writes_the_document_the_repository_keeps(tmp_path: Path) -> None:
    out = tmp_path / "out" / "openapi.json"

    result = runner.invoke(app, ["api", "openapi", "--out", str(out)])

    assert result.exit_code == 0, result.output
    assert out.read_text(encoding="utf-8") == (ROOT / "docs" / "openapi.json").read_text(
        encoding="utf-8"
    )


def test_openapi_writes_docs_openapi_json_by_default_and_needs_no_setting(tmp_path: Path) -> None:
    assert not [name for name in os.environ if name.startswith("STREAMHOUSE_")]

    # The conftest runs every test from its own temporary directory.
    result = runner.invoke(app, ["api", "openapi"])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "docs" / "openapi.json").read_text(encoding="utf-8") == render(offline_app())


def _as_rendered(document: dict[str, Any]) -> str:
    """``document`` as :func:`~streamhouse.api.openapi.render` writes one."""
    return json.dumps(document, sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def test_openapi_writes_and_checks_the_document_in_utf_8_whatever_the_locale(
    tmp_path: Path,
) -> None:
    """The document keeps its Spanish text unescaped: under an ASCII locale, as in a bare
    container, the command still writes and reads UTF-8, and a stale copy is a diff, not a crash."""
    ascii_locale = {
        **os.environ,
        "LC_ALL": "C",
        "LANG": "C",
        "PYTHONUTF8": "0",
        "PYTHONCOERCECLOCALE": "0",
    }
    encoding = subprocess.run(
        [sys.executable, "-c", "import locale; print(locale.getencoding())"],
        env=ascii_locale,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert "utf" not in encoding.lower()  # the locale really is not UTF-8
    command = [sys.executable, "-c", "from streamhouse.cli import app; app()", "api", "openapi"]
    out = tmp_path / "openapi.json"

    def run(*options: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*command, *options, "--out", str(out)],
            env=ascii_locale,
            capture_output=True,
            text=True,
            check=False,
        )

    written = run()
    raw = out.read_bytes()
    checked = run("--check")
    out.write_text(raw.decode("utf-8").replace("petición", "peticion"), encoding="utf-8")
    stale = run("--check")

    assert written.returncode == 0, written.stderr
    assert raw == render(offline_app()).encode("utf-8")
    assert "petición".encode() in raw
    assert checked.returncode == 0, checked.stderr
    assert checked.stdout.strip() == f"{out} is up to date"
    assert stale.returncode == 1
    assert stale.stderr.splitlines()[-1] == f"{out} is stale: run `make openapi`"
    assert "Traceback" not in stale.stderr


def test_openapi_check_accepts_the_document_of_the_repository() -> None:
    out = ROOT / "docs" / "openapi.json"

    result = runner.invoke(app, ["api", "openapi", "--check", "--out", str(out)])

    assert result.exit_code == 0, result.output
    assert "up to date" in result.output


def test_openapi_check_shows_a_short_diff_of_a_stale_document_and_leaves_it_alone(
    tmp_path: Path,
) -> None:
    document = json.loads(render(offline_app()))
    del document["paths"]
    stale = tmp_path / "openapi.json"
    stale.write_text(_as_rendered(document), encoding="utf-8")
    before = stale.read_text(encoding="utf-8")

    result = runner.invoke(app, ["api", "openapi", "--check", "--out", str(stale)])

    assert result.exit_code == 1
    lines = result.output.splitlines()
    assert any(line.startswith("+") and '"paths"' in line for line in lines)
    assert "more lines of diff" in result.output
    assert len(lines) <= api_cli.DIFF_LINES + 2
    assert lines[-1].endswith("run `make openapi`")
    assert stale.read_text(encoding="utf-8") == before


def test_openapi_check_shows_the_whole_diff_when_it_is_short(tmp_path: Path) -> None:
    document = json.loads(render(offline_app()))
    document["info"]["version"] = "0.0.0"
    stale = tmp_path / "openapi.json"
    stale.write_text(_as_rendered(document), encoding="utf-8")

    result = runner.invoke(app, ["api", "openapi", "--check", "--out", str(stale)])

    assert result.exit_code == 1
    assert '-    "version": "0.0.0"' in result.output.splitlines()
    assert "more lines of diff" not in result.output


def test_openapi_check_of_a_file_that_does_not_exist_exits_1(tmp_path: Path) -> None:
    result = runner.invoke(
        app, ["api", "openapi", "--check", "--out", str(tmp_path / "openapi.json")]
    )

    assert result.exit_code == 1
    assert "run `make openapi`" in result.output
    assert not (tmp_path / "openapi.json").exists()
