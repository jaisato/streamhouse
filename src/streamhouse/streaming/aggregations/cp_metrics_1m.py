"""``cp_metrics_1m``: one row per connector and minute of ``silver_meter_values``.

The minute and the watermark run on the earlier of ``event_time`` and ``kafka_timestamp``, as in
Silver: an event is never newer than its ingestion, so a charge point whose clock runs ahead
neither advances the watermark (which would close windows early and drop later readings as
late) nor lands in a future minute; it only counts in the minute it was ingested.

Exact energy by double assignment. The meter is a monotone counter, so the energy of a minute is
its last reading minus the last reading of the previous minute: taking only the readings inside
the minute (max - min) would lose the increase between the last reading of one minute and the
first of the next (about a sixth of it with a reading every 10 s). Instead of a second stateful
operator, every reading is assigned twice before the window: to its own minute as ``cur`` and to
the next minute as ``prev`` (one minute later). A bucket's ``energy_wh`` is then its last ``cur``
reading minus its latest ``prev`` one, and the buckets of a session add up exactly to its last
reading minus its first. Without a ``prev`` reading (the first minute of a session) or with one
above the minute's last reading (a counter reset) it falls back to the increase within the minute,
so it is never negative. A minute with only ``prev`` readings (the connector went idle) has no
row. ``explode`` over a two-element array does the assignment in one pass over the source (a union
of two projections would read the stream twice).

The watermark is ``settings.watermark`` (1 hour) on the assigned time. The ``prev`` copies are a
minute ahead of their readings, so the watermark follows the latest reading plus one minute: a
reading up to the watermark minus one minute late still joins its minute. A minute is written
once, when the watermark passes its end, so it appears about an hour after it.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery

from streamhouse.lakehouse.specs import CP_METRICS_1M, SILVER_METER_VALUES
from streamhouse.streaming.aggregations import delta_stream, write_closed_windows
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.writes import checkpoint_location

QUERY_NAME = "cp_metrics_1m"
#: The two assignments of a reading: to its own minute and, as its previous reading, to the next.
_CUR = "cur"
_PREV = "prev"


def meter_source(spark: SparkSession, ctx: StreamingContext) -> DataFrame:
    """``silver_meter_values`` as a Delta stream."""
    return delta_stream(spark, ctx, SILVER_METER_VALUES)


def cp_metrics(df: DataFrame, watermark: str) -> DataFrame:
    """The 1-minute buckets of the meter readings ``df``, with the columns of ``cp_metrics_1m``.

    Every reading is assigned to its own minute (``cur``) and to the next one (``prev``), see the
    module. ``samples``, ``meter_start_wh``, ``meter_end_wh``, ``avg_power_w`` and
    ``max_power_w`` come from the ``cur`` readings; ``energy_wh`` is ``meter_end_wh`` minus the
    latest ``prev`` reading, or ``meter_end_wh - meter_start_wh`` without one (or after a counter
    reset). ``last_soc_pct`` is the state of charge of the latest ``cur`` reading that has one
    (the simulator sends readings without it), NULL if none does.
    """
    ts = F.least("event_time", "kafka_timestamp")
    assignments = F.array(
        F.struct(F.lit(_CUR).alias("role"), ts.alias("assigned_ts")),
        F.struct(
            F.lit(_PREV).alias("role"), (ts + F.expr("INTERVAL 1 MINUTE")).alias("assigned_ts")
        ),
    )
    cur = F.col("role") == _CUR
    prev = F.col("role") == _PREV
    meter_end = F.max(F.when(cur, F.col("meter_wh")))
    meter_start = F.min(F.when(cur, F.col("meter_wh")))
    prev_end = F.max(F.when(prev, F.col("meter_wh")))
    energy = F.when(prev_end.isNotNull() & (prev_end <= meter_end), meter_end - prev_end).otherwise(
        meter_end - meter_start
    )
    return (
        df.select(
            "charge_point_id",
            "connector_id",
            "meter_wh",
            "power_w",
            "soc_pct",
            F.explode(assignments).alias("assignment"),
        )
        .select("*", "assignment.role", "assignment.assigned_ts")
        .withWatermark("assigned_ts", watermark)
        .groupBy("charge_point_id", "connector_id", F.window("assigned_ts", "1 minute"))
        .agg(
            F.count(F.when(cur, 1)).cast("int").alias("samples"),
            meter_start.alias("meter_start_wh"),
            meter_end.alias("meter_end_wh"),
            energy.alias("energy_wh"),
            F.avg(F.when(cur, F.col("power_w"))).alias("avg_power_w"),
            F.max(F.when(cur, F.col("power_w"))).alias("max_power_w"),
            F.max_by(
                "soc_pct", F.when(cur & F.col("soc_pct").isNotNull(), F.col("assigned_ts"))
            ).alias("last_soc_pct"),
        )
        .filter(F.col("samples") > 0)
        .select(
            "charge_point_id",
            "connector_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "samples",
            "meter_start_wh",
            "meter_end_wh",
            "energy_wh",
            "avg_power_w",
            "max_power_w",
            "last_soc_pct",
            F.to_date(F.col("window.start")).alias("event_date"),
        )
    )


def write_cp_metrics_batch(batch: DataFrame, batch_id: int, ctx: StreamingContext) -> None:
    """Append the minutes ``batch`` closes to ``cp_metrics_1m``; nothing when it closes none."""
    write_closed_windows(batch, batch_id, ctx, CP_METRICS_1M, QUERY_NAME)


def start_cp_metrics(spark: SparkSession, ctx: StreamingContext) -> StreamingQuery:
    """Start the ``silver_meter_values`` to ``cp_metrics_1m`` query (the tables must exist)."""
    return (
        cp_metrics(meter_source(spark, ctx), ctx.settings.watermark)
        .writeStream.outputMode("append")
        .foreachBatch(lambda batch, batch_id: write_cp_metrics_batch(batch, batch_id, ctx))
        .queryName(QUERY_NAME)
        .option("checkpointLocation", checkpoint_location(ctx, QUERY_NAME))
        .trigger(processingTime=f"{ctx.settings.trigger_seconds} seconds")
        .start()
    )
