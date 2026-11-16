"""The Alembic migrations of the API database, run without ``alembic.ini``.

The scripts live in the package (``streamhouse.api:migrations``), so the wheel carries them and
``streamhouse api migrate`` needs nothing beside the installed package. They run online only, on
the connection :func:`upgrade` hands to ``env.py``: there is no offline (``--sql``) mode.

Revisions are four digits, numbered from ``0001`` in the order they were written, and compared as
numbers (:func:`standing`). Each change of the schema only adds (tables, columns that take a null
or have a default, indexes), so the code of a revision runs on a database one revision ahead of
it: an older image can start on a database that a newer one migrated, which is how a release is
rolled back. Nothing is ever migrated down.

The statements only Postgres understands are built here rather than in the revisions, so a
revision runs the same code on Postgres and on the SQLite of the unit tests, and those tests
cover the statements too. Each revision has a function of its own for them
(:func:`postgres_ddl_0001`…), frozen once the revision is published.
"""

from __future__ import annotations

import re
from enum import StrEnum

from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, Engine, column, inspect, select, table

#: The newest revision of this code: ``/ready`` fails on a database behind it.
HEAD = "0003"
#: The least-privileged Postgres role the running ``api`` service connects as in production.
APP_ROLE = "streamhouse_app"
SCRIPT_LOCATION = "streamhouse.api:migrations"
#: Where Alembic keeps the revision of the database: its default table, one row per head.
_VERSION = table("alembic_version", column("version_num"))
#: The id of a revision: four ASCII digits.
_REVISION_ID = re.compile(r"[0-9]{4}")
#: The key of the transaction advisory lock that serialises the appends to the audit chain.
AUDIT_CHAIN_LOCK = 7243
#: How long an append waits for that lock before it gives up, in milliseconds: a transaction that
#: holds the lock and does not end fails each audited request in seconds instead of hanging it.
CHAIN_LOCK_TIMEOUT_MS = 5_000


class Standing(StrEnum):
    """Where a database stands against the revisions of this code."""

    #: Never migrated, or at an older revision: migrating brings it to :data:`HEAD`.
    BEHIND = "behind"
    AT_HEAD = "at_head"
    #: Migrated by newer code: this code runs on it and leaves it as it is.
    AHEAD = "ahead"


class UnknownRevision(ValueError):
    """A database at a revision that no code has: not four digits, or ``0000``."""


def standing(revision: str | None) -> Standing:
    """Where a database at ``revision`` (``None``: never migrated) stands against :data:`HEAD`.

    The revisions run from ``0001`` to :data:`HEAD` with no gap (a unit test checks it), so
    every number in between is one of this code's: :class:`UnknownRevision` for one that is not
    four digits or is ``0000``, without asking Alembic.
    """
    if revision is None:
        return Standing.BEHIND
    if _REVISION_ID.fullmatch(revision) is None:
        raise UnknownRevision(f"revision {revision!r} is not four digits")
    number, head = int(revision), int(HEAD)
    if number < 1:
        raise UnknownRevision(f"revision {revision!r} is none: they are numbered from 0001")
    if number < head:
        return Standing.BEHIND
    return Standing.AT_HEAD if number == head else Standing.AHEAD


def upgrade(engine: Engine, revision: str = "head") -> None:
    """Migrate the database of ``engine`` to ``revision``, in one transaction where it can.

    A database ahead of :data:`HEAD` is left as it is: later code migrated it, and this code runs
    on it. One at a revision that no code has (:func:`standing`) raises :class:`UnknownRevision`
    and is left as it is too. Any error of Alembic's own (a target it cannot find, among others)
    raises its :class:`~alembic.util.CommandError`.
    """
    with engine.begin() as connection:
        if standing(_revision_of(connection)) is Standing.AHEAD:
            return
        config = Config()
        config.set_main_option("script_location", SCRIPT_LOCATION)
        config.attributes["connection"] = connection
        command.upgrade(config, revision)


def current_revision(engine: Engine) -> str | None:
    """Return the revision the database is at, or ``None`` if it was never migrated.

    It reads Alembic's version table itself: a ``MigrationContext`` logs two INFO lines each time
    one is made, and the Postgres probe of ``/ready`` asks for the revision on every run.
    """
    with engine.connect() as connection:
        return _revision_of(connection)


def _revision_of(connection: Connection) -> str | None:
    if not inspect(connection).has_table(_VERSION.name):
        return None
    revision: str | None = connection.execute(select(_VERSION.c.version_num)).scalar_one_or_none()
    return revision


def chain_lock_sql(dialect: str, timeout_ms: int = CHAIN_LOCK_TIMEOUT_MS) -> list[str]:
    """Return the statements that take the audit chain's lock; none for another dialect.

    ``pg_advisory_xact_lock`` waits for the lock and holds it until the transaction ends, so the
    appends of concurrent transactions read the head of the chain one after another, as long as
    each statement reads what was committed before it (``READ COMMITTED``, which
    :func:`streamhouse.api.db.make_engine` sets; the unique ``prev_hash`` refuses a fork if not).
    The wait lasts ``timeout_ms`` at most: past it Postgres cancels the statement with
    ``LockNotAvailable`` (SQLSTATE ``55P03``), an operational error, and the transaction rolls
    back. The deadline covers taking the lock alone; the rest of the transaction gets the default
    ``lock_timeout`` back (the server's, the database's or the role's). SQLite gets none: it only
    serves tests that append from a single thread. :class:`ValueError` if ``timeout_ms`` is below
    1, on any dialect: a ``lock_timeout`` of 0 means no deadline at all.
    """
    if timeout_ms < 1:
        raise ValueError(f"the wait for the chain lock is at least 1 ms, not {timeout_ms}")
    if dialect != "postgresql":
        return []
    return [
        f"SET LOCAL lock_timeout = '{int(timeout_ms)}ms'",
        f"SELECT pg_advisory_xact_lock({AUDIT_CHAIN_LOCK})",
        "SET LOCAL lock_timeout = DEFAULT",
    ]


# --- What each revision runs on Postgres alone: frozen once published -------------------------
#
# A revision that was published has migrated databases already, and they hold what it ran then:
# changing what it runs would leave them unlike the databases it migrates afterwards, with nothing
# to tell them apart. So each revision has a function of its own below, never changed once the
# revision is published, and a later change of the schema is a new revision with a new function.
# A unit test pins what each revision runs on Postgres, its tables included, against a snapshot.

_APPEND_ONLY_MESSAGE = "audit_log is append-only"

_APPEND_ONLY_FUNCTION = f"""
CREATE FUNCTION audit_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '{_APPEND_ONLY_MESSAGE}';
END;
$$
"""

_APPEND_ONLY_ROWS = """
CREATE TRIGGER audit_log_append_only BEFORE UPDATE OR DELETE ON audit_log
FOR EACH ROW EXECUTE FUNCTION audit_log_append_only()
"""

# A row trigger never fires on TRUNCATE, which empties the table without visiting its rows.
_APPEND_ONLY_TRUNCATE = """
CREATE TRIGGER audit_log_append_only_truncate BEFORE TRUNCATE ON audit_log
FOR EACH STATEMENT EXECUTE FUNCTION audit_log_append_only()
"""


def postgres_ddl_0001(dialect: str) -> list[str]:
    """Return the statements of revision 0001 that only Postgres runs; none for another dialect.

    They make ``audit_log`` append-only: a row trigger refuses ``UPDATE`` and ``DELETE`` and a
    statement trigger refuses ``TRUNCATE``, all with ``audit_log is append-only``. The owner of
    the table can still drop the triggers: they stop mistakes and the application's own role,
    while the hash chain is what exposes a deliberate edit.
    """
    if dialect != "postgresql":
        return []
    return [_APPEND_ONLY_FUNCTION, _APPEND_ONLY_ROWS, _APPEND_ONLY_TRUNCATE]


_GRANT_EXPIRY_CHECK = """
ALTER TABLE grants ADD CONSTRAINT grants_expires_at_check
CHECK (expires_at > created_at AND expires_at <= created_at + interval '2160 hours')
"""


def postgres_ddl_0002(dialect: str) -> list[str]:
    """Return the statements of revision 0002 that only Postgres runs; none for another dialect.

    A grant ends after it was made and 90 days after it at most, in ``interval`` arithmetic that
    SQLite does not have, so the grant store checks the same before it writes. The 90 days are
    written as 2160 hours: hours of an ``interval`` are elapsed time, while its days are days of
    the calendar of the session's time zone, one hour short or long across a change of the
    clocks. Postgres checks the row again on every ``UPDATE``, in whatever zone that session is.
    """
    if dialect != "postgresql":
        return []
    return [_GRANT_EXPIRY_CHECK]


_SERVICE_ROLE_REVOKE = """
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'streamhouse_app') THEN
        REVOKE UPDATE, DELETE, TRUNCATE ON audit_log FROM streamhouse_app;
        REVOKE INSERT, UPDATE, DELETE ON alembic_version FROM streamhouse_app;
    END IF;
END;
$$
"""


def postgres_ddl_0003(dialect: str) -> list[str]:
    """Return the statements of revision 0003 that only Postgres runs; none for another dialect.

    When the least-privileged service role (:data:`APP_ROLE`, created by ``02-app-role.sh`` with
    default ``SELECT, INSERT, UPDATE, DELETE`` privileges on future tables) is present, strip its
    mutation rights on ``audit_log`` (append-only, not owned by the role so it cannot drop the
    triggers either) and on ``alembic_version`` (read-only for ``/ready``).
    """
    if dialect != "postgresql":
        return []
    return [_SERVICE_ROLE_REVOKE]
