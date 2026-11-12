"""Grants to third parties, the queue of exports and the indexes the audit log is searched by.

Revision ID: 0002
Revises: 0001
Create Date: 2026-11-11

The tables are written out here, not taken from ``streamhouse.api.db.metadata``: a revision keeps
the schema of its day while the metadata moves on with the later ones. It only adds, so code at
0001 runs on a database at 0002, and ``audit_log`` only gains indexes: what its chain hashes is
the same.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from streamhouse.api.migrate import postgres_ddl_0002

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_JSON = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")
_PENDING = sa.text("status = 'pending'")


def upgrade() -> None:
    op.create_index("audit_log_actor_key_id_idx", "audit_log", ["actor_key_id"])
    op.create_index("audit_log_holder_idx", "audit_log", ["holder"])
    # By grant and action: the sweep looks for the grant.expired row of every grant ever expired,
    # each time, and a grant leaves a row of the log for each of its reads.
    op.create_index("audit_log_grant_id_action_idx", "audit_log", ["grant_id", "action"])
    op.create_table(
        "grants",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("holder", sa.Text(), nullable=False),
        sa.Column("grantee", sa.Text(), nullable=False),
        sa.Column("scope", _JSON, nullable=False),
        sa.Column("purpose", sa.Text(), nullable=False),
        sa.Column("data_since", sa.Date()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint("length(purpose) BETWEEN 10 AND 500", name="grants_purpose_check"),
    )
    op.create_index("grants_holder_idx", "grants", ["holder"])
    op.create_index("grants_grantee_idx", "grants", ["grantee"])
    op.create_table(
        "export_jobs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("holder", sa.Text(), nullable=False),
        sa.Column("requested_by", sa.Text(), nullable=False),
        sa.Column("format", sa.Text(), nullable=False),
        sa.Column("record_types", _JSON, nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("expires_at", sa.DateTime(timezone=True)),
        sa.Column("object_prefix", sa.Text()),
        sa.Column("manifest", _JSON),
        sa.Column("error", sa.Text()),
        sa.Column("files_deleted_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint("format IN ('parquet', 'csv')", name="export_jobs_format_check"),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'succeeded', 'failed', 'expired')",
            name="export_jobs_status_check",
        ),
    )
    op.create_index("export_jobs_holder_idx", "export_jobs", ["holder"])
    # SQLite has partial indexes too, so this one is the same on both and the metadata declares it.
    op.create_index(
        "export_jobs_pending_idx",
        "export_jobs",
        ["created_at"],
        postgresql_where=_PENDING,
        sqlite_where=_PENDING,
    )
    for statement in postgres_ddl_0002(op.get_bind().dialect.name):
        op.execute(statement)


def downgrade() -> None:
    # Nothing is migrated down: code at 0001 runs on this schema as it is (streamhouse.api.migrate).
    raise NotImplementedError("revisions are never downgraded: older code runs on 0002 as it is")
