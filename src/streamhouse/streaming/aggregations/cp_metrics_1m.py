"""``cp_metrics_1m``: one row per connector and minute of ``silver_meter_values``.

The window and the watermark run on the earlier of ``event_time`` and ``kafka_timestamp``, as in
Silver: an event is never newer than its ingestion, so a charge point whose clock runs ahead
neither advances the watermark (which would close windows early and drop later readings as
late) nor lands in a future minute; it only counts in the minute it was ingested. The watermark
is ``settings.watermark`` (1 hour): a reading up to an hour late still joins its minute, and a
minute is written once, when the watermark passes its end, so it appears about an hour after it.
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


def meter_source(spark: SparkSession, ctx: StreamingContext) -> DataFrame:
    """``silver_meter_values`` as a Delta stream."""
    return delta_stream(spark, ctx, SILVER_METER_VALUES)


def cp_metrics(df: DataFrame, watermark: str) -> DataFrame:
    """The 1-minute buckets of the meter readings ``df``, with the columns of ``cp_metrics_1m``.

    ``energy_wh`` is the difference between the highest and lowest meter reading of the minute:
    the meter is a counter, so this is the energy measured, never a sum of powers.
    ``last_soc_pct`` is the state of charge of the latest reading that has one (the simulator
    sends readings without it), NULL if none does. ``avg_power_w`` and ``max_power_w`` are those
    of the readings; ``samples`` counts them.
    """
    ts = F.col("watermark_ts")
    return (
        df.withColumn("watermark_ts", F.least("event_time", "kafka_timestamp"))
        .withWatermark("watermark_ts", watermark)
        .groupBy("charge_point_id", "connector_id", F.window("watermark_ts", "1 minute"))
        .agg(
            F.count(F.lit(1)).cast("int").alias("samples"),
            (F.max("meter_wh") - F.min("meter_wh")).alias("energy_wh"),
            F.avg("power_w").alias("avg_power_w"),
            F.max("power_w").alias("max_power_w"),
            F.max_by("soc_pct", F.when(F.col("soc_pct").isNotNull(), ts)).alias("last_soc_pct"),
        )
        .select(
            "charge_point_id",
            "connector_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "samples",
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
