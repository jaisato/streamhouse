"""What every query that writes Delta through ``foreachBatch`` shares: checkpoint and idempotency.

Each query keeps its checkpoint under ``<checkpoint_prefix>/<name>`` and tags every Delta append
with ``txnAppId`` (tied to that checkpoint) and ``txnVersion`` (the micro-batch id). Delta then
skips an append it already committed, so a micro-batch replayed after a failure adds nothing.
"""

from __future__ import annotations

from pyspark.sql import DataFrame

from streamhouse.lakehouse.specs import TableSpec
from streamhouse.streaming.context import StreamingContext


def checkpoint_location(ctx: StreamingContext, name: str) -> str:
    """Where the query whose checkpoint is called ``name`` keeps it."""
    return ctx.checkpoint(name)


def txn_app_id(ctx: StreamingContext, name: str, *, checkpoint_name: str | None = None) -> str:
    """The ``txnAppId`` of the writes of the query ``name``: ``<name>@<checkpoint location>``.

    The checkpoint is ``checkpoint_name`` if given (Silver's can be renamed), else ``name``. A new
    checkpoint location restarts the batch ids at 0 and also changes the id, so Delta does not
    skip the new query's writes as old ones.
    """
    return f"{name}@{checkpoint_location(ctx, checkpoint_name or name)}"


def append_idempotent(
    rows: DataFrame, ctx: StreamingContext, spec: TableSpec, *, app_id: str, batch_id: int
) -> None:
    """Append ``rows`` to ``spec``; Delta skips it if ``app_id`` already wrote ``batch_id``.

    The caller makes sure ``rows`` is not empty: an empty append would still add a commit.
    """
    (
        rows.write.format("delta")
        .mode("append")
        .option("txnAppId", app_id)
        .option("txnVersion", batch_id)
        .save(ctx.uri(spec))
    )
