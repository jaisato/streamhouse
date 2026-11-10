"""Alembic's environment: runs the revisions on the connection that ``migrate.upgrade`` passes."""

from __future__ import annotations

from alembic import context

from streamhouse.api.db import metadata

context.configure(connection=context.config.attributes["connection"], target_metadata=metadata)

with context.begin_transaction():
    context.run_migrations()
