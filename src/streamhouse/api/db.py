"""The tables of the API database (SQLAlchemy Core, no ORM) and the engine that reaches them.

``metadata`` is what the code queries; the Alembic revisions in ``migrations/versions`` build the
same tables on their own, as each revision must keep the schema it had when it was written, and
a unit test compares the two. Every column type has a SQLite form, so the unit tests run the same
migrations on an in-memory SQLite database; what only Postgres has (the append-only triggers, the
advisory lock of the audit chain) lives in :mod:`streamhouse.api.migrate`.
"""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import (
    CHAR,
    JSON,
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Engine,
    Identity,
    Integer,
    LargeBinary,
    MetaData,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
    create_engine,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import make_url

from streamhouse.config import DatabaseSettings

POOL_SIZE = 5
#: Seconds to open a connection to Postgres, and to wait for one from a full pool, before the
#: request fails as ``database_unavailable`` rather than hang.
CONNECT_TIMEOUT_S = 5
POOL_TIMEOUT_S = 5

metadata = MetaData()

#: One row per API key: its role, its subject and the HMAC of its secret, never the secret.
api_keys = Table(
    "api_keys",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("key_id", CHAR(16), nullable=False),
    Column("secret_hash", LargeBinary, nullable=False),
    Column("role", Text, nullable=False),
    Column("subject", Text),
    Column("label", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True)),
    Column("revoked_at", DateTime(timezone=True)),
    UniqueConstraint("key_id", name="api_keys_key_id_key"),
    CheckConstraint("role IN ('holder', 'third_party', 'operator')", name="api_keys_role_check"),
    CheckConstraint(
        "(role = 'operator' AND subject IS NULL) OR (role <> 'operator' AND subject IS NOT NULL)",
        name="api_keys_subject_check",
    ),
)

#: The audit chain (:mod:`streamhouse.api.audit`). The id always comes from the identity, so the
#: order of the ids is the order in which the rows joined the chain. ``prev_hash`` is unique: in a
#: chain each row, and :data:`~streamhouse.api.audit.GENESIS`, is followed by one row at most, so
#: an append that read a stale head fails instead of forking the chain.
audit_log = Table(
    "audit_log",
    metadata,
    Column(
        "id",
        BigInteger().with_variant(Integer(), "sqlite"),  # SQLite numbers only INTEGER keys
        Identity(always=True),
        primary_key=True,
    ),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("request_id", Text),
    Column("actor_key_id", Text),
    Column("actor_role", Text),
    Column("action", Text, nullable=False),
    Column("holder", Text),
    Column("grant_id", Uuid),
    Column("outcome", Text, nullable=False),
    Column("details", JSON().with_variant(JSONB(), "postgresql"), nullable=False),
    Column("prev_hash", LargeBinary, nullable=False),
    Column("row_hash", LargeBinary, nullable=False),
    UniqueConstraint("prev_hash", name="audit_log_prev_hash_key"),
    UniqueConstraint("row_hash", name="audit_log_row_hash_key"),
    CheckConstraint("outcome IN ('allowed', 'denied', 'error')", name="audit_log_outcome_check"),
)


def make_engine(settings: DatabaseSettings) -> Engine:
    """Return a pooled engine on the Postgres of ``settings``, through psycopg.

    Every session runs in UTC whatever the server's default, so ``timestamptz`` values come back
    in UTC and date arithmetic in SQL means the same everywhere. Every transaction runs in ``READ
    COMMITTED`` whatever the server's default, as the audit chain's lock needs: each statement
    then reads what was committed before it, so an append that waited for the lock reads the head
    the previous one left. ``pool_pre_ping`` replaces a connection the server closed (a restart,
    an idle timeout) before handing it out. Opening a connection gives up after
    :data:`CONNECT_TIMEOUT_S` and waiting for one from a full pool after :data:`POOL_TIMEOUT_S`,
    so a database that does not answer fails a request in seconds instead of holding its thread.
    An error of a statement never shows its parameters (``hide_parameters``): those of the key
    store carry the HMAC of a secret, a subject and a label, and the text of an error reaches
    tracebacks and logs.
    """
    url = make_url(settings.dsn()).set(drivername="postgresql+psycopg")
    return create_engine(
        url,
        pool_size=POOL_SIZE,
        pool_timeout=POOL_TIMEOUT_S,
        pool_pre_ping=True,
        isolation_level="READ COMMITTED",
        hide_parameters=True,
        connect_args={"options": "-c TimeZone=UTC", "connect_timeout": CONNECT_TIMEOUT_S},
    )


def as_utc(value: datetime) -> datetime:
    """Return ``value`` as an aware UTC time; a naive one (SQLite returns those) is UTC already."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)
