"""``streamhouse api``: serve the portability API and look after its database, keys and audit log.

FastAPI, uvicorn, SQLAlchemy and Alembic (the serving extra) are imported inside the commands:
``streamhouse --help`` and ``api --help`` load none of them. What each command reads:

- ``serve``: the API settings, the database, the object store and the streaming bucket; one
  uvicorn process (ADR-0011), which is what lets the rate limit live in memory.
- ``keys create|revoke|list``: the API settings (the pepper keys the HMAC of the secrets) and the
  database.
- ``keys demo``: the same and, without ``--holder``, the object store and the streaming bucket,
  where it finds the driver with most sessions.
- ``migrate``: the database alone; it never sees the pepper.
- ``audit verify``: the database and, for the anchor of the audit chain, the object store's
  quality bucket (without the store's settings, the chain alone); never the pepper.
- ``exports run``: the database, the object store and the streaming bucket, never the pepper: it
  runs the queue of exports by hand, as the worker of ``serve`` does on its own.
- ``sweep``: the database and the object store (the exports and the quality buckets), never the
  pepper, which the task of Airflow that runs it does not get.
- ``openapi``: nothing: the document depends on the routes alone.

Exit codes: 0 done (``migrate`` on a database at a later revision too, which it leaves as it is,
and ``exports run`` with some job failed, which the queue keeps as failed); 1 a setting is missing
or not valid, the database did not answer or refused a statement, the database was never
migrated (every command but ``migrate`` and ``openapi``), the object store did not answer
``exports run``, a step of ``sweep`` failed, ``migrate`` found a revision it cannot place,
``audit verify`` found a break or a chain that does not hold its anchor, ``keys revoke`` found no
active key with that id, ``keys demo`` could not read the sessions or found none, or ``openapi
--check`` found a difference; 2 a usage error (Click's own, a subject that does not fit the role
and a ``keys revoke`` id that is not 16 hex digits).
"""

from __future__ import annotations

import difflib
import json
import re
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal, NoReturn

import typer

from streamhouse.clock import SystemClock
from streamhouse.config import (
    MEMORY_LIMIT_PATTERN,
    ApiSettings,
    DatabaseSettings,
    S3Settings,
    StreamingLocationSettings,
    load_settings,
)

if TYPE_CHECKING:
    from sqlalchemy import Engine
    from sqlalchemy.exc import SQLAlchemyError

    from streamhouse.api.audit import VerifyResult
    from streamhouse.api.keys import KeyRecord, KeyStore
    from streamhouse.api.security import ApiKey
    from streamhouse.api.sharing.sweep import SweepSummary

api_app = typer.Typer(
    help="Serve the data portability API and look after its database, keys and audit log.",
    no_args_is_help=True,
)
keys_app = typer.Typer(help="Create, revoke and list the API keys.", no_args_is_help=True)
audit_app = typer.Typer(help="Check the audit log.", no_args_is_help=True)
exports_app = typer.Typer(help="Run the exports the holders asked for.", no_args_is_help=True)
api_app.add_typer(keys_app, name="keys")
api_app.add_typer(audit_app, name="audit")
api_app.add_typer(exports_app, name="exports")

#: The roles of :data:`streamhouse.api.keys.Role`, spelt here so that the help needs no SQLAlchemy.
KeyRole = Literal["holder", "third_party", "operator"]
#: Where ``api openapi`` writes the document unless told otherwise: the repository's copy.
OPENAPI_PATH = Path("docs", "openapi.json")
#: The lines of diff ``api openapi --check`` shows at most.
DIFF_LINES = 40
#: The longest life of a key, in days (a hundred years): with a bound, no number of days given
#: overflows the expiry date into a traceback.
MAX_EXPIRES_DAYS = 36_500
#: The organisation of the third-party key of ``keys demo``, and the label of its three keys.
DEMO_ORGANISATION = "demo-partner"
DEMO_LABEL = "demo"

_KEY_ID = re.compile(r"[0-9a-f]{16}")
_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
#: The SQLSTATE of a table that does not exist (psycopg's ``UndefinedTable``): never migrated.
_UNDEFINED_TABLE = "42P01"
#: The SQLSTATE of a lock not granted within its ``lock_timeout`` (psycopg's ``LockNotAvailable``):
#: in a command that audits, the lock of the audit chain, held by another transaction too long.
_LOCK_NOT_AVAILABLE = "55P03"


def _fail(lines: Sequence[str]) -> NoReturn:
    for line in lines:
        typer.echo(line, err=True)
    raise typer.Exit(code=1)


def _database_settings() -> DatabaseSettings:
    errors: list[str] = []
    database = load_settings(DatabaseSettings, errors)
    if database is None:
        _fail(errors)
    return database


@contextmanager
def _engine(
    settings: DatabaseSettings, *, migrating: bool = False, audits: bool = False
) -> Iterator[Engine]:
    """An engine on the API database, disposed of on the way out.

    Any error of the database ends the command with exit 1 and one line, never a traceback: a
    database never migrated asks for ``streamhouse api migrate``, unless ``migrating`` (that
    command itself); in a command that ``audits``, the lock of the audit chain not granted in
    time says that the chain is busy; a database that does not answer (down, unreachable,
    refusing the login) or refuses a statement gives the type and the first line of the
    driver's error, which may name the server and the user but never the password, the
    statement or its values (those of the key store carry a secret's HMAC and a subject).
    """
    from sqlalchemy.exc import SQLAlchemyError

    from streamhouse.api import db

    timeout_ms = None if migrating else db.STATEMENT_TIMEOUT_MS
    engine = db.make_engine(settings, statement_timeout_ms=timeout_ms)
    try:
        yield engine
    except SQLAlchemyError as error:
        _fail([_database_failure(error, migrating=migrating, audits=audits)])
    finally:
        engine.dispose()


def _database_failure(
    error: SQLAlchemyError, *, migrating: bool = False, audits: bool = False
) -> str:
    """The line that ends a command on ``error``, without the statement or its parameters.

    While ``migrating`` a missing table is no database never migrated. Only a command that
    ``audits`` takes the lock of the audit chain, so only there is a lock not granted in time
    the chain being busy; anywhere, it is no database that did not answer.
    """
    from sqlalchemy.exc import InterfaceError, OperationalError

    from streamhouse.api.error_text import describe

    cause = getattr(error, "orig", None)
    sqlstate = getattr(cause, "sqlstate", None)
    source: BaseException = error if cause is None else cause
    if not migrating and (
        sqlstate == _UNDEFINED_TABLE or str(cause).startswith("no such table")  # SQLite's words
    ):
        return "the API database has no tables yet: run `streamhouse api migrate` first"
    if audits and sqlstate == _LOCK_NOT_AVAILABLE:
        return f"the audit chain is busy, try again in a moment: {describe(source)}"
    unanswered = isinstance(error, OperationalError | InterfaceError)
    what = "did not answer" if unanswered and sqlstate != _LOCK_NOT_AVAILABLE else "failed"
    return f"the API database {what}: {describe(source)}"


@contextmanager
def _key_store(*, audits: bool = False) -> Iterator[KeyStore]:
    """The key store of the settings: the pepper's subkey for API keys, on the API database.

    ``audits`` says that the command changes keys, and so appends to the audit chain.
    """
    errors: list[str] = []
    settings = load_settings(ApiSettings, errors)
    database = load_settings(DatabaseSettings, errors)
    if settings is None or database is None:
        _fail(errors)
    with _key_store_of(settings, database, audits=audits) as store:
        yield store


@contextmanager
def _key_store_of(
    settings: ApiSettings, database: DatabaseSettings, *, audits: bool = False
) -> Iterator[KeyStore]:
    """The key store of ``settings``'s pepper on the database of ``database``."""
    from streamhouse.api.keys import KeyStore
    from streamhouse.api.security import LABEL_API_KEY, derive_subkey

    with _engine(database, audits=audits) as engine:
        yield KeyStore(engine, derive_subkey(settings.key_pepper, LABEL_API_KEY), SystemClock())


@api_app.command("serve")
def serve() -> None:
    """Serve the API on STREAMHOUSE_API_BIND_HOST:STREAMHOUSE_API_PORT with one uvicorn process."""
    errors: list[str] = []
    settings = load_settings(ApiSettings, errors)
    database = load_settings(DatabaseSettings, errors)
    s3 = load_settings(S3Settings, errors)
    location = load_settings(StreamingLocationSettings, errors)
    if settings is None or database is None or s3 is None or location is None:
        _fail(errors)

    import uvicorn

    from streamhouse.api.app import create_app
    from streamhouse.api.context import build_context

    ctx = build_context(settings, database, s3, location)
    try:
        # One worker: the rate limit lives in its memory. Uvicorn's loggers keep the handler of
        # configure_logging (log_config=None), and the app logs each request itself, without the
        # query string (no access log). The forwarded headers are those of the proxy in front.
        uvicorn.run(
            create_app(ctx),
            host=settings.bind_host,
            port=settings.port,
            workers=1,
            log_config=None,
            access_log=False,
            proxy_headers=True,
            forwarded_allow_ips=settings.forwarded_allow_ips,
            limit_concurrency=settings.limit_concurrency,
            server_header=False,
            timeout_keep_alive=5,
        )
    finally:
        ctx.duck.close()
        ctx.engine.dispose()


def _memory_limit(value: str) -> str:
    """A memory limit of DuckDB as the settings take one; a usage error otherwise."""
    if re.fullmatch(MEMORY_LIMIT_PATTERN, value) is None:
        raise typer.BadParameter("a positive whole number of KB, MB or GB, such as 256MB")
    return value


@exports_app.command("run")
def run_exports(
    max_jobs: Annotated[
        int, typer.Option("--max-jobs", min=1, help="The most exports to run, one after another.")
    ] = 10,
    settle_seconds: Annotated[
        int,
        typer.Option(
            "--settle-seconds", min=0, help="How far back each export cuts: settled data alone."
        ),
    ] = ApiSettings.model_fields["settle_seconds"].default,
    retention_days: Annotated[
        int,
        typer.Option("--retention-days", min=1, help="Days an export is kept once written."),
    ] = ApiSettings.model_fields["export_retention_days"].default,
    duckdb_memory_limit: Annotated[
        str,
        typer.Option(
            "--duckdb-memory-limit",
            callback=_memory_limit,
            help="The memory of its DuckDB, as STREAMHOUSE_API_EXPORT_DUCKDB_MEMORY_LIMIT.",
        ),
    ] = ApiSettings.model_fields["export_duckdb_memory_limit"].default,
) -> None:
    """Run the exports in the queue, up to --max-jobs, and print how many were done and failed.

    The worker of ``serve`` runs them on its own: this empties the queue by hand. Each export is
    written to the exports bucket from the tables of the streaming bucket, with the DuckDB of that
    worker (its default threads, and the memory of --duckdb-memory-limit, by default the
    worker's). A job that fails is kept as failed and does
    not change the exit code; a store that does not answer, which leaves the jobs in the queue,
    ends it with 1.
    """
    errors: list[str] = []
    database = load_settings(DatabaseSettings, errors)
    s3 = load_settings(S3Settings, errors)
    location = load_settings(StreamingLocationSettings, errors)
    if database is None or s3 is None or location is None:
        _fail(errors)

    from streamhouse.api.audit import AuditLog
    from streamhouse.api.context import export_connections
    from streamhouse.api.portability.duckpool import DuckPool
    from streamhouse.api.portability.sources import DataSources
    from streamhouse.api.sharing import export_worker
    from streamhouse.api.sharing.export_objects import S3ExportObjects
    from streamhouse.api.sharing.exports import ExportJobStore

    connections = export_connections(
        s3,
        memory_limit=duckdb_memory_limit,
        threads=ApiSettings.model_fields["duckdb_threads"].default,
    )
    clock = SystemClock()
    pool = DuckPool(connections, 1)
    try:
        with _engine(database) as engine:
            summary = export_worker.run_pending(
                ExportJobStore(engine, AuditLog(clock), clock),
                pool,
                DataSources.from_settings(location),
                S3ExportObjects(s3),
                clock=clock,
                settle_seconds=settle_seconds,
                retention_days=retention_days,
                max_jobs=max_jobs,
            )
    finally:
        pool.close()
    typer.echo(
        f"exports: {summary.claimed} claimed, {summary.succeeded} succeeded,"
        f" {summary.failed} failed"
    )
    if not summary.store_answered:
        _fail(["the object store did not answer: the other exports wait in the queue"])


@api_app.command("sweep")
def sweep(
    as_json: Annotated[
        bool, typer.Option("--json", help="Print the summary as one JSON object.")
    ] = False,
) -> None:
    """Run the sweep once and print what it did; exit 1 if a step failed.

    It audits the grants expired, recovers the exports abandoned (running for more than half an
    hour: their worker died), back to the queue or failed once they have had their attempts, all
    counted as "exports taken back" ("requeued" in the JSON), expires the exports past their time,
    deletes the files of the expired and failed ones from the exports bucket and anchors the audit
    chain in the quality bucket. A step that fails stops none of the others and is taken
    again by the next sweep, which Airflow runs every hour; the anchor is the exception when the
    chain no longer holds the one before it or that one cannot be read: the runbook of
    ``docs/api.md`` says what to do.
    """
    errors: list[str] = []
    database = load_settings(DatabaseSettings, errors)
    s3 = load_settings(S3Settings, errors)
    if database is None or s3 is None:
        _fail(errors)

    from functools import partial

    from streamhouse.api import audit_anchors
    from streamhouse.api.audit import AuditLog
    from streamhouse.api.sharing import sweep as sweeping
    from streamhouse.api.sharing.export_objects import S3ExportObjects
    from streamhouse.api.sharing.exports import ExportJobStore
    from streamhouse.api.sharing.grants import GrantStore

    clock = SystemClock()
    audit = AuditLog(clock)
    objects = S3ExportObjects(s3)
    anchors = audit_anchors.S3AuditAnchors(s3)
    with _engine(database) as engine:
        _check_schema(engine)  # every step goes on whatever fails: a database down ends it here
        summary = sweeping.run_sweep(
            GrantStore(engine, audit, clock),
            ExportJobStore(engine, audit, clock),
            objects.delete_under,
            clock.now(),
            exports_bucket=objects.bucket,
            write_anchor=partial(audit_anchors.write_anchor, audit, engine, anchors),
            places=(s3.quality_bucket,),
        )
    if as_json:
        typer.echo(json.dumps(_sweep_document(summary), sort_keys=True))
    else:
        typer.echo(_sweep_line(summary))
    if not summary.ok:
        _fail([_sweep_failure(summary.failed)])


def _sweep_failure(failed: tuple[str, ...]) -> str:
    """What ``sweep`` says on stderr of the steps that failed. The next sweep mends them all but
    the anchor: if the chain no longer holds the anchor before it, or that one cannot be read, no
    later sweep writes a new one, and the operator must act."""
    said = f"the sweep did not finish {', '.join(failed)}: "
    mended = [step for step in failed if step != "audit_anchor"]
    if len(mended) == len(failed):
        return said + "the next one tries them again"
    anchor = (
        "the anchor was not written, and if the chain no longer holds the anchor before it, or that"
        " anchor cannot be read, no later sweep will fix it: see the runbook in docs/api.md"
    )
    if not mended:
        return said + anchor
    return f"{said}the next one tries {', '.join(mended)} again, but {anchor}"


def _check_schema(engine: Engine) -> None:
    """Read the audit log once: an error of the database (down, never migrated) is raised."""
    from sqlalchemy import select

    from streamhouse.api.db import audit_log

    with engine.connect() as conn:
        conn.execute(select(audit_log.c.id).limit(1))


def _sweep_line(summary: SweepSummary) -> str:
    """The line that ``sweep`` prints of ``summary``."""
    anchor = summary.anchor
    anchored = "no anchor" if anchor is None else f"anchor {anchor.date} ({anchor.rows} rows)"
    return (
        f"sweep: grants expired {summary.grants_expired}, exports taken back"
        f" {summary.stale_exports},"
        f" exports expired {summary.exports_expired}, exports cleaned {summary.exports_cleaned}"
        f" ({summary.objects_deleted} objects), cleanups failed {summary.cleanups_failed};"
        f" {anchored}"
    )


def _sweep_document(summary: SweepSummary) -> dict[str, object]:
    """The JSON object that ``sweep --json`` prints of ``summary``."""
    from streamhouse.api.audit_anchors import anchor_body

    anchor = summary.anchor
    return {
        "ok": summary.ok,
        "failed": list(summary.failed),
        "grants_expired": summary.grants_expired,
        "requeued": summary.stale_exports,  # the name the docs and the DAG task's log keep
        "exports_expired": summary.exports_expired,
        "exports_cleaned": summary.exports_cleaned,
        "objects_deleted": summary.objects_deleted,
        "cleanups_failed": summary.cleanups_failed,
        "anchor": None if anchor is None else json.loads(anchor_body(anchor)),
    }


@api_app.command("migrate")
def migrate() -> None:
    """Bring the API database to the newest revision of this code and print that revision.

    A database at a later revision, which a newer image migrated, is left as it is: this code
    runs on it. A revision that no code has (not four digits, or ``0000``), or any other error of
    Alembic's, ends the command with one line.
    """
    database = _database_settings()

    from alembic.util import CommandError

    from streamhouse.api import migrate as migrations
    from streamhouse.api.error_text import describe

    with _engine(database, migrating=True) as engine:
        try:
            migrations.upgrade(engine)
        except (CommandError, migrations.UnknownRevision) as error:
            _fail([f"the API database could not be migrated: {describe(error)}"])
        revision = migrations.current_revision(engine)
    if migrations.standing(revision) is migrations.Standing.AHEAD:
        typer.echo(
            f"the API database is at revision {revision}, later than this code's"
            f" {migrations.HEAD}: left as it is",
            err=True,
        )
        return
    typer.echo(f"API database at revision {revision}")


@api_app.command("openapi")
def openapi(
    out: Annotated[
        Path, typer.Option("--out", help="The file to write; with --check, the one to compare.")
    ] = OPENAPI_PATH,
    check: Annotated[
        bool,
        typer.Option("--check", help="Only compare: exit 1 with a short diff if --out differs."),
    ] = False,
) -> None:
    """Write the OpenAPI document of the API (docs/openapi.json is the repository's copy)."""
    from streamhouse.api.openapi import offline_app, render

    document = render(offline_app())
    if not check:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(document, encoding="utf-8")
        typer.echo(out)
        return
    current = out.read_text(encoding="utf-8") if out.is_file() else ""
    if current != document:
        _fail([*_short_diff(current, document, str(out)), f"{out} is stale: run `make openapi`"])
    typer.echo(f"{out} is up to date")


def _short_diff(current: str, document: str, name: str) -> list[str]:
    """The unified diff from ``current`` to ``document``, cut after :data:`DIFF_LINES` lines."""
    lines = list(
        difflib.unified_diff(
            current.splitlines(),
            document.splitlines(),
            fromfile=name,
            tofile="the API",
            lineterm="",
            n=1,
        )
    )
    if len(lines) <= DIFF_LINES:
        return lines
    return [*lines[:DIFF_LINES], f"... and {len(lines) - DIFF_LINES} more lines of diff"]


@keys_app.command("create")
def keys_create(
    role: Annotated[
        KeyRole,
        typer.Option(
            "--role", help="holder (reads a driver's data), third_party (under a grant), operator."
        ),
    ],
    subject: Annotated[
        str | None,
        typer.Option(
            "--subject",
            help="holder: its driver_pseudo_id; third_party: its organisation; operator: none.",
            show_default=False,
        ),
    ] = None,
    label: Annotated[str, typer.Option("--label", help="What the key is for.")] = "",
    expires_days: Annotated[
        int | None,
        typer.Option(
            "--expires-days",
            min=1,
            max=MAX_EXPIRES_DAYS,
            help="Days the key lasts; default: until revoked.",
            show_default=False,
        ),
    ] = None,
) -> None:
    """Create a key and print it, once: only its HMAC is kept, so nobody can show it again."""
    with _key_store(audits=True) as store:
        expires_at = None
        if expires_days is not None:
            expires_at = SystemClock().now() + timedelta(days=expires_days)
        try:
            key, record = store.create(role, subject, label, expires_at=expires_at)
        except ValueError as error:
            # The subject does not fit the role; the store's message never quotes it.
            raise typer.BadParameter(str(error), param_hint="'--subject'") from None
    # The key alone on stdout, for a script to take; what it is on stderr.
    typer.echo(str(key))
    typer.echo(
        f"key {record.key_id}: {record.role}, expires {_time(record.expires_at, 'never')}."
        " Keep it now: it is not shown again.",
        err=True,
    )


@keys_app.command("revoke")
def keys_revoke(
    key_id: Annotated[
        str,
        typer.Argument(
            help="The id of the key: the 16 hex digits after shk_ (keys list shows them).",
            show_default=False,
        ),
    ],
) -> None:
    """Revoke a key: from now on it authenticates nothing. The revocation is audited."""
    if _KEY_ID.fullmatch(key_id) is None:
        # Never quoted: a whole key pasted here would put its secret on the screen.
        raise typer.BadParameter(
            "a key id is the 16 hex digits after shk_ (keys list shows them)",
            param_hint="'KEY_ID'",
        )
    with _key_store(audits=True) as store:
        revoked = store.revoke(key_id)
    if not revoked:
        _fail([f"no active key with id {key_id}"])
    typer.echo(f"revoked {key_id}")


@keys_app.command("list")
def keys_list() -> None:
    """List every key, revoked and expired ones too, oldest first; never a secret."""
    with _key_store() as store:
        records = store.list()
    if not records:
        typer.echo("no API keys", err=True)
        return
    now = SystemClock().now()
    rows = [
        ("KEY_ID", "ROLE", "STATE", "CREATED", "EXPIRES", "SUBJECT", "LABEL"),
        *(_row(record, now) for record in records),
    ]
    widths = [max(len(cell) for cell in column) for column in zip(*rows, strict=True)]
    for row in rows:
        cells = (cell.ljust(width) for cell, width in zip(row, widths, strict=True))
        typer.echo("  ".join(cells).rstrip())


@keys_app.command("demo")
def keys_demo(
    holder: Annotated[
        str | None,
        typer.Option(
            "--holder",
            help="The driver_pseudo_id of the holder key; default: the driver with most sessions"
            " in charging_sessions (ties: the lowest).",
            show_default=False,
        ),
    ] = None,
) -> None:
    """Create a holder, a third-party (demo-partner) and an operator key, labelled demo.

    Each key is printed once, on stdout, as ``<role> <key>``, and never written to a file: only
    its HMAC is kept, so nobody can show it again. All three or none: if one cannot be made, the
    ones made before it are revoked and no key is printed.
    """
    errors: list[str] = []
    settings = load_settings(ApiSettings, errors)
    database = load_settings(DatabaseSettings, errors)
    if holder is None:
        s3 = load_settings(S3Settings, errors)
        location = load_settings(StreamingLocationSettings, errors)
        if settings is None or database is None or s3 is None or location is None:
            _fail(errors)
        holder = _busiest_holder(settings, s3, location)
    elif settings is None or database is None:
        _fail(errors)
    with _key_store_of(settings, database, audits=True) as store:
        try:
            keys = _demo_keys(store, holder)
        except ValueError as error:
            # Not a pseudonym (the first key, so none was made); the message never quotes it.
            raise typer.BadParameter(str(error), param_hint="'--holder'") from None
    for role, key in keys.items():
        typer.echo(f"{role} {key}")
    typer.echo(
        f"keys labelled {DEMO_LABEL}: holder {holder}, third_party {DEMO_ORGANISATION} and an"
        " operator. Keep them now: they are not shown again.",
        err=True,
    )


def _demo_keys(store: KeyStore, holder: str) -> dict[str, ApiKey]:
    """The three demo keys by role, or none: should one fail, the ones made before it are revoked.

    A key that cannot be revoked either (the database went away) is named on stderr, with the
    command that revokes it; the error goes on.
    """
    from sqlalchemy.exc import SQLAlchemyError

    subjects: tuple[tuple[KeyRole, str | None], ...] = (
        ("holder", holder),
        ("third_party", DEMO_ORGANISATION),
        ("operator", None),
    )
    made: dict[str, ApiKey] = {}
    try:
        for role, subject in subjects:
            made[role], _ = store.create(role, subject, DEMO_LABEL)
    except Exception:
        for key in made.values():
            try:
                store.revoke(key.key_id)
            except SQLAlchemyError:
                typer.echo(
                    f"key {key.key_id} was made but not revoked: run"
                    f" `streamhouse api keys revoke {key.key_id}`",
                    err=True,
                )
        raise
    return made


def _busiest_holder(
    settings: ApiSettings, s3: S3Settings, location: StreamingLocationSettings
) -> str:
    """The driver with most sessions in the streaming bucket of ``location``.

    The sessions are read as the API reads them (its DuckDB settings, in UTC). A read that fails,
    or a connection that cannot be set up, ends the command with one line (the type and the first
    line of the error), and so do no sessions at all.
    """
    import duckdb

    from streamhouse.api.context import duckdb_factory
    from streamhouse.api.error_text import describe
    from streamhouse.api.portability.query import busiest_holder
    from streamhouse.api.portability.sources import DataSources, relation_sql
    from streamhouse.lakehouse.duck import DuckDBSetupError

    uri = DataSources.from_settings(location).sessions
    try:
        con = duckdb_factory(settings, s3)()
        try:
            holder = busiest_holder(con, relation_sql(uri), [uri])
        finally:
            con.close()
    except (duckdb.Error, DuckDBSetupError) as error:
        _fail([f"the sessions could not be read: {describe(error)}"])
    if holder is None:
        _fail([f"no sessions in {uri} to choose a holder from: name one with --holder"])
    return holder


def _row(record: KeyRecord, now: datetime) -> tuple[str, ...]:
    if record.revoked_at is not None:
        state = "revoked"
    elif record.expires_at is not None and now >= record.expires_at:
        state = "expired"
    else:
        state = "active"
    return (
        record.key_id,
        record.role,
        state,
        _time(record.created_at, "-"),
        _time(record.expires_at, "never"),
        record.subject or "-",
        record.label,
    )


def _time(value: datetime | None, missing: str) -> str:
    return missing if value is None else value.strftime(_TIME_FORMAT)


@audit_app.command("verify")
def audit_verify(
    as_json: Annotated[
        bool, typer.Option("--json", help="Print the result as one JSON object.")
    ] = False,
) -> None:
    """Walk the whole audit chain and check it against its newest anchor: exit 0 if it is whole
    and holds the anchor, 1 if it breaks, with every break counted, or does not hold the anchor.

    The rows found whole from its start and the hash of the last are printed either way. The
    anchor, kept by the sweep in the quality bucket, reveals what the chain cannot, rows cut from
    its end. A broken chain names its first break and how many there are in all. Without an
    anchor, or without the object store's settings, the chain is checked alone (the latter said on
    stderr); a store that cannot be read is said in the log. The line ends with "no anchor yet"
    when the store answered with none, and "anchor not consulted" when there was no store to ask
    or it could not be read (``anchor_consulted`` in the JSON).
    """
    database = _database_settings()
    store_errors: list[str] = []
    s3 = load_settings(S3Settings, store_errors)

    from streamhouse.api import audit_anchors
    from streamhouse.api.audit import AuditLog

    anchors = None if s3 is None else audit_anchors.S3AuditAnchors(s3)
    with _engine(database) as engine:
        result = AuditLog(SystemClock()).verify(engine, anchors=anchors)
    if s3 is None:
        typer.echo(f"the chain is checked without its anchor: {'; '.join(store_errors)}", err=True)
    if as_json:
        document = {**asdict(result), "anchor_date": _iso(result.anchor_date)}
        typer.echo(json.dumps(document, sort_keys=True))
    else:
        typer.echo(_verification_line(result))
    if not result.ok:
        raise typer.Exit(code=1)


def _verification_line(result: VerifyResult) -> str:
    """The line that ``audit verify`` prints of ``result``."""
    head = result.head_hash or "-"
    if not result.anchor_consulted:
        anchor = "anchor not consulted"
    elif result.anchor_ok is None:
        anchor = "no anchor yet"
    else:
        anchor = (
            f"anchor of {result.anchor_date} {'holds' if result.anchor_ok else 'does not hold'}"
        )
    if result.ok:
        return f"audit chain whole: {result.rows} rows, head {head}; {anchor}"
    if result.first_broken_id is None and result.reason == "anchor_unreadable":
        return (
            f"audit chain whole but its anchor of {result.anchor_date} cannot be read"
            f" ({result.reason}): {result.rows} rows, head {head}"
        )
    if result.first_broken_id is None:  # whole, but short of its anchor
        return (
            f"audit chain whole but not as its anchor of {result.anchor_date} says"
            f" ({result.reason}): {result.rows} rows, head {head}"
        )
    breaks = f"{result.breaks} break{'' if result.breaks == 1 else 's'} in all"
    return (
        f"audit chain broken at row {result.first_broken_id} ({result.reason}), {breaks}:"
        f" {result.rows} rows whole before it, head {head}; {anchor}"
    )


def _iso(day: date | None) -> str | None:
    return None if day is None else day.isoformat()
