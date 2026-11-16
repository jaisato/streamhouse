"""The tables of the API database (SQLAlchemy Core, no ORM) and the engine that reaches them.

``metadata`` is what the code queries; the Alembic revisions in ``migrations/versions`` build the
same tables on their own, as each revision must keep the schema it had when it was written, and
a unit test compares the two. Every column type has a SQLite form, so the unit tests run the same
migrations on an in-memory SQLite database; what only Postgres has (the append-only triggers, the
advisory lock of the audit chain, the 90-day check of a grant) lives in
:mod:`streamhouse.api.migrate`.
"""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import (
    CHAR,
    JSON,
    BigInteger,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Engine,
    Identity,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import make_url

from streamhouse.config import DatabaseSettings

POOL_SIZE = 5
#: Seconds to open a connection to Postgres, and to wait for one from a full pool, before the
#: request fails as ``database_unavailable`` rather than hang.
CONNECT_TIMEOUT_S = 5
POOL_TIMEOUT_S = 5
#: Per-statement deadline (ms) on API connections; above ``CHAIN_LOCK_TIMEOUT_MS`` (5 000 ms).
STATEMENT_TIMEOUT_MS = 15_000
#: Maximum time (ms) a session may stay ``idle in transaction`` before Postgres aborts it.
IDLE_IN_TRANSACTION_TIMEOUT_MS = 60_000
#: TCP keepalive ``(idle_s, interval_s, count)`` and ``TCP_USER_TIMEOUT`` (ms) on libpq sockets.
KEEPALIVES = (10, 5, 3)
TCP_USER_TIMEOUT_MS = 30_000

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

#: A JSON document: JSONB in Postgres.
_JSON = JSON().with_variant(JSONB(), "postgresql")

#: The audit chain (:mod:`streamhouse.api.audit`). The id always comes from the identity, so the
#: order of the ids is the order in which the rows joined the chain. ``prev_hash`` is unique: in a
#: chain each row, and :data:`~streamhouse.api.audit.GENESIS`, is followed by one row at most, so
#: an append that read a stale head fails instead of forking the chain. It is searched by who
#: acted, whose data it was and which grant it was under, with the action (the sweep's
#: ``grant.expired`` of each grant).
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
    Column("details", _JSON, nullable=False),
    Column("prev_hash", LargeBinary, nullable=False),
    Column("row_hash", LargeBinary, nullable=False),
    UniqueConstraint("prev_hash", name="audit_log_prev_hash_key"),
    UniqueConstraint("row_hash", name="audit_log_row_hash_key"),
    CheckConstraint("outcome IN ('allowed', 'denied', 'error')", name="audit_log_outcome_check"),
    Index("audit_log_actor_key_id_idx", "actor_key_id"),
    Index("audit_log_holder_idx", "holder"),
    Index("audit_log_grant_id_action_idx", "grant_id", "action"),
)

#: The grants of holders to organisations (:mod:`streamhouse.api.sharing.grants`). ``scope`` is
#: the list of record types it covers; ``purpose`` has 10 to 500 characters, as the store checks
#: first. In Postgres a check also refuses a grant that does not end after ``created_at`` and
#: within 90 days of it; it is not declared here because SQLite cannot write it
#: (:func:`streamhouse.api.migrate.postgres_ddl_0002`).
grants = Table(
    "grants",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("holder", Text, nullable=False),
    Column("grantee", Text, nullable=False),
    Column("scope", _JSON, nullable=False),
    Column("purpose", Text, nullable=False),
    Column("data_since", Date),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("revoked_at", DateTime(timezone=True)),
    CheckConstraint("length(purpose) BETWEEN 10 AND 500", name="grants_purpose_check"),
    Index("grants_holder_idx", "holder"),
    Index("grants_grantee_idx", "grantee"),
)

#: The queue of exports (:mod:`streamhouse.api.sharing.exports`), one row per job. The partial
#: index holds the pending jobs alone, in the order they are claimed. ``files_deleted_at`` is
#: when the objects of an expired or failed job were known to be gone from the bucket.
export_jobs = Table(
    "export_jobs",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("holder", Text, nullable=False),
    Column("requested_by", Text, nullable=False),
    Column("format", Text, nullable=False),
    Column("record_types", _JSON, nullable=False),
    Column("status", Text, nullable=False),
    Column("attempts", Integer, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("started_at", DateTime(timezone=True)),
    Column("finished_at", DateTime(timezone=True)),
    Column("expires_at", DateTime(timezone=True)),
    Column("object_prefix", Text),
    Column("manifest", _JSON),
    Column("error", Text),
    Column("files_deleted_at", DateTime(timezone=True)),
    Column("heartbeat_at", DateTime(timezone=True)),
    CheckConstraint("format IN ('parquet', 'csv')", name="export_jobs_format_check"),
    CheckConstraint(
        "status IN ('pending', 'running', 'succeeded', 'failed', 'expired')",
        name="export_jobs_status_check",
    ),
    Index("export_jobs_holder_idx", "holder"),
    Index(
        "export_jobs_pending_idx",
        "created_at",
        postgresql_where=text("status = 'pending'"),
        sqlite_where=text("status = 'pending'"),
    ),
)


def make_engine(
    settings: DatabaseSettings, *, statement_timeout_ms: int | None = STATEMENT_TIMEOUT_MS
) -> Engine:
    """Return a pooled engine on the Postgres of ``settings``, through psycopg.

    Every session runs in UTC whatever the server's default, bounds idle-in-transaction sessions
    to :data:`IDLE_IN_TRANSACTION_TIMEOUT_MS`, and—unless ``statement_timeout_ms`` is ``None`` (as
    during schema migrations)—bounds every statement to ``statement_timeout_ms``. TCP keepalives
    (:data:`KEEPALIVES`) and :data:`TCP_USER_TIMEOUT_MS` drop dead peer sockets quickly. Every
    transaction runs in ``READ COMMITTED`` whatever the server's default, as the audit chain's
    lock needs, ``pool_pre_ping`` replaces closed connections before checkout, and
    ``hide_parameters`` keeps secrets, HMACs and subjects out of error messages and logs.
    """
    url = make_url(settings.dsn()).set(drivername="postgresql+psycopg")
    options = ["-c TimeZone=UTC"]
    if statement_timeout_ms is not None:
        options.append(f"-c statement_timeout={int(statement_timeout_ms)}")
    options.append(f"-c idle_in_transaction_session_timeout={IDLE_IN_TRANSACTION_TIMEOUT_MS}")
    idle_s, interval_s, count = KEEPALIVES
    return create_engine(
        url,
        pool_size=POOL_SIZE,
        pool_timeout=POOL_TIMEOUT_S,
        pool_pre_ping=True,
        isolation_level="READ COMMITTED",
        hide_parameters=True,
        connect_args={
            "options": " ".join(options),
            "connect_timeout": CONNECT_TIMEOUT_S,
            "keepalives": 1,
            "keepalives_idle": idle_s,
            "keepalives_interval": interval_s,
            "keepalives_count": count,
            "tcp_user_timeout": TCP_USER_TIMEOUT_MS,
        },
    )


def as_utc(value: datetime) -> datetime:
    """Return ``value`` as an aware UTC time; a naive one (SQLite returns those) is UTC already."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)
