"""Export worker heartbeats and least-privilege revocations on the service role.

Revision ID: 0003
Revises: 0002
Create Date: 2026-11-15

Adds ``heartbeat_at`` (nullable ``TIMESTAMPTZ``) to ``export_jobs`` so long-running exports keep
proving liveness while ``requeue_stale`` measures inactivity from ``coalesce(heartbeat_at,
started_at)``. On Postgres, revokes mutation rights on ``audit_log`` and ``alembic_version`` from
``streamhouse_app`` when that role exists. Only additive: code at 0002 runs on 0003 unchanged.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from streamhouse.api.migrate import postgres_ddl_0003

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("export_jobs", sa.Column("heartbeat_at", sa.DateTime(timezone=True)))
    for statement in postgres_ddl_0003(op.get_bind().dialect.name):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("revisions are never downgraded: older code runs on 0003 as it is")
