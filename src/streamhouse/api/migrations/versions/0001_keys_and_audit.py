"""API keys and the audit chain.

Revision ID: 0001
Revises:
Create Date: 2026-11-10

The tables are written out here, not taken from ``streamhouse.api.db.metadata``: a revision keeps
the schema of its day while the metadata moves on with the later ones.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from streamhouse.api.migrate import postgres_only_ddl

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "api_keys",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("key_id", sa.CHAR(16), nullable=False),
        sa.Column("secret_hash", sa.LargeBinary(), nullable=False),
        sa.Column("role", sa.Text(), nullable=False),
        sa.Column("subject", sa.Text()),
        sa.Column("label", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True)),
        sa.Column("revoked_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("key_id", name="api_keys_key_id_key"),
        sa.CheckConstraint(
            "role IN ('holder', 'third_party', 'operator')", name="api_keys_role_check"
        ),
        sa.CheckConstraint(
            "(role = 'operator' AND subject IS NULL)"
            " OR (role <> 'operator' AND subject IS NOT NULL)",
            name="api_keys_subject_check",
        ),
    )
    op.create_table(
        "audit_log",
        sa.Column(
            "id",
            sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
            sa.Identity(always=True),
            primary_key=True,
        ),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("request_id", sa.Text()),
        sa.Column("actor_key_id", sa.Text()),
        sa.Column("actor_role", sa.Text()),
        sa.Column("action", sa.Text(), nullable=False),
        sa.Column("holder", sa.Text()),
        sa.Column("grant_id", sa.Uuid()),
        sa.Column("outcome", sa.Text(), nullable=False),
        sa.Column(
            "details", sa.JSON().with_variant(postgresql.JSONB(), "postgresql"), nullable=False
        ),
        sa.Column("prev_hash", sa.LargeBinary(), nullable=False),
        sa.Column("row_hash", sa.LargeBinary(), nullable=False),
        sa.UniqueConstraint("prev_hash", name="audit_log_prev_hash_key"),
        sa.UniqueConstraint("row_hash", name="audit_log_row_hash_key"),
        sa.CheckConstraint(
            "outcome IN ('allowed', 'denied', 'error')", name="audit_log_outcome_check"
        ),
    )
    for statement in postgres_only_ddl(op.get_bind().dialect.name):
        op.execute(statement)


def downgrade() -> None:
    # Going below 0001 would drop the audit log, whose whole point is that rows never go away.
    raise NotImplementedError("revision 0001 holds the audit log: it is never downgraded")
