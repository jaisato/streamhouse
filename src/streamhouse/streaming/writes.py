"""What every query that writes Delta through ``foreachBatch`` shares: checkpoint, idempotency
and the files of an append.

Each query keeps its checkpoint under ``<checkpoint_prefix>/<name>`` and tags every Delta append
with ``txnAppId`` (tied to that checkpoint) and ``txnVersion`` (the micro-batch id). Delta then
skips an append it already committed, so a micro-batch replayed after a failure adds nothing.

Every append is also an optimized write (the writer option :data:`OPTIMIZE_WRITE_OPTION`). A
micro-batch reaches the writer split in several Spark partitions (Silver's deduplication and the
window aggregations shuffle it into ``shuffle_partitions``, four by default), and a plain append
writes one file per Spark partition and table partition: small files that the log and every
reader carry until a compaction. With the option, Delta shuffles the rows by partition before
writing and leaves one file per table partition and commit. The price is one more shuffle per
append, whose map stage rereads the persisted micro-batch, and one writing task per partition
value instead of one per Spark partition. The option belongs to the append that sets it: unlike
the table property ``delta.autoOptimize.optimizeWrite`` it is not stored in the table (the commit
has no ``metaData`` action and the protocol does not change), and unlike the session conf
``spark.databricks.delta.optimizeWrite.enabled`` it reaches no other write of the session.

The appends through here are Silver's (one per event type, and the quarantine), ``cp_metrics_1m``'s
and ``site_power_15m``'s. Three writes do not come through here: Bronze has the table property
already; the ``MERGE`` of ``charging_sessions`` writes one file per partition it touches on its
own; and the backfill, which appends once per event type and run, leaves its files of today and
yesterday to the compaction of the recent partitions and those of older days to the scheduled
``OPTIMIZE``.
"""

from __future__ import annotations

from pyspark.sql import DataFrame

from streamhouse.lakehouse.specs import TableSpec
from streamhouse.streaming.context import StreamingContext

#: The ``DataFrameWriter`` option that makes a Delta append an optimized write.
OPTIMIZE_WRITE_OPTION = "optimizeWrite"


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
    """Append ``rows`` to ``spec``: one file per partition value and commit.

    The optimized write (:data:`OPTIMIZE_WRITE_OPTION`) shuffles the rows by the table's partition
    values before writing them. Delta skips the append if ``app_id`` already wrote ``batch_id``
    (``txnAppId`` and ``txnVersion``). The caller makes sure ``rows`` is not empty: an empty append
    would still add a commit.
    """
    (
        rows.write.format("delta")
        .mode("append")
        .option("txnAppId", app_id)
        .option("txnVersion", batch_id)
        .option(OPTIMIZE_WRITE_OPTION, "true")
        .save(ctx.uri(spec))
    )
