"""Windowed aggregations of Silver: 1-minute metrics per connector, 15-minute power per site.

``cp_metrics_1m`` reads ``silver_meter_values`` as a Delta stream; ``site_power_15m`` reads the
1-minute rows ``cp_metrics_1m`` writes, as Silver reads Bronze. Both emit a window once, in
append mode, when the watermark passes its end, and write it with
:func:`~streamhouse.streaming.writes.append_idempotent`. Resetting ``cp_metrics_1m`` (its
checkpoint or its table) requires resetting ``site_power_15m`` too, which reads that table.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from streamhouse.lakehouse.specs import TableSpec
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.writes import append_idempotent, txn_app_id


def delta_stream(
    spark: SparkSession, ctx: StreamingContext, spec: TableSpec, *, max_files: int | None = None
) -> DataFrame:
    """The table ``spec`` as a stream, at most ``max_files`` files per batch.

    ``max_files`` defaults to ``settings.silver_max_files_per_trigger``.
    ``ignoreDeletes`` lets a retention job drop whole ``event_date`` partitions without stopping
    the stream, as Silver's source does with Bronze.
    """
    return (
        spark.readStream.format("delta")
        .option("ignoreDeletes", "true")
        .option("maxFilesPerTrigger", str(max_files or ctx.settings.silver_max_files_per_trigger))
        .load(ctx.uri(spec))
    )


def write_closed_windows(
    batch: DataFrame, batch_id: int, ctx: StreamingContext, spec: TableSpec, name: str
) -> None:
    """Append the windows ``batch`` closes to ``spec``, idempotently; nothing if it closes none.

    Most micro-batches close no window (a 1-minute bucket closes once a minute), so most write
    nothing and add no commit. The batch is persisted for the two actions on it: the emptiness
    check and the write.
    """
    batch.persist()
    try:
        if batch.isEmpty():
            return
        append_idempotent(batch, ctx, spec, app_id=txn_app_id(ctx, name), batch_id=batch_id)
    finally:
        batch.unpersist()
