"""The Alembic migrations of the API database, run without ``alembic.ini``.

The scripts live in the package (``streamhouse.api:migrations``), so the wheel carries them and
``streamhouse api migrate`` needs nothing beside the installed package. They run online only, on
the connection :func:`upgrade` hands to ``env.py``: there is no offline (``--sql``) mode.

The statements only Postgres understands are built here rather than in the revisions, so a
revision runs the same code on Postgres and on the SQLite of the unit tests, and those tests
cover the statements too.
"""

from __future__ import annotations

from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, column, inspect, select, table

#: The newest revision: ``/ready`` fails on a database at any other.
HEAD = "0001"
SCRIPT_LOCATION = "streamhouse.api:migrations"
#: Where Alembic keeps the revision of the database: its default table, one row per head.
_VERSION = table("alembic_version", column("version_num"))
#: The key of the transaction advisory lock that serialises the appends to the audit chain.
AUDIT_CHAIN_LOCK = 7243
#: How long an append waits for that lock before it gives up, in milliseconds: a transaction that
#: holds the lock and does not end fails each audited request in seconds instead of hanging it.
CHAIN_LOCK_TIMEOUT_MS = 5_000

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


def upgrade(engine: Engine, revision: str = "head") -> None:
    """Migrate the database of ``engine`` to ``revision``, in one transaction where it can."""
    with engine.begin() as connection:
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
        if not inspect(connection).has_table(_VERSION.name):
            return None
        revision: str | None = connection.execute(
            select(_VERSION.c.version_num)
        ).scalar_one_or_none()
        return revision


def postgres_only_ddl(dialect: str) -> list[str]:
    """Return the statements of revision 0001 that only Postgres runs; none for another dialect.

    They make ``audit_log`` append-only: a row trigger refuses ``UPDATE`` and ``DELETE`` and a
    statement trigger refuses ``TRUNCATE``, all with ``audit_log is append-only``. The owner of
    the table can still drop the triggers: they stop mistakes and the application's own role,
    while the hash chain is what exposes a deliberate edit.
    """
    if dialect != "postgresql":
        return []
    return [_APPEND_ONLY_FUNCTION, _APPEND_ONLY_ROWS, _APPEND_ONLY_TRUNCATE]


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
