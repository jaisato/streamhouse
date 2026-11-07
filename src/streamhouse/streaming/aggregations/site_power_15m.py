"""``site_power_15m``: power and energy per site over 15-minute windows sliding every 5 minutes.

The source is ``cp_metrics_1m`` as a Delta stream, not Silver: the energy of a site is the sum of
the per-connector energy of each minute, which ``cp_metrics_1m`` computes by assigning every reading
to its own minute and, as the previous reading, to the next one (see
:mod:`~streamhouse.streaming.aggregations.cp_metrics_1m`); summing those buckets gives the meters'
increase over the window, including what straddles two minutes: exact over the readings received as
long as every minute of the series has at least one (the simulator reads every 10 s). Two chained
stateful aggregations in one query would be harder to reason about than reading the 1-minute rows as
Silver reads Bronze. Those rows are written when their minute closes, in time order, and each
micro-batch reads whole ``cp_metrics_1m`` commits of up to :data:`AGGREGATION_MAX_FILES_PER_TRIGGER`
files, so the watermark here only has to absorb their spread across a few micro-batches.

Watermarks of the streaming job, all on times that ingestion bounds:

* ``settings.watermark`` (1 hour): Silver's deduplication of events;
* ``settings.window_watermark`` (10 minutes): ``cp_metrics_1m``, the lateness a reading may have
  and still join its minute; a minute is written about that long after its end;
* ``settings.aggregation_watermark`` (1 minute): this query. A 15-minute window is written a minute
  or two after the last of its 1-minute rows appears, about ``window_watermark`` after its end.

The site and region of each charge point come from the ``charge_points`` reference table, plain
Parquet the producer exports when it starts (``<reference_prefix>/charge_points``).
"""

from __future__ import annotations

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery

from streamhouse.lakehouse.specs import CP_METRICS_1M, SITE_POWER_15M
from streamhouse.streaming.aggregations import delta_stream, write_closed_windows
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.writes import checkpoint_location

QUERY_NAME = "site_power_15m"
#: Files of ``cp_metrics_1m`` per micro-batch, far above any commit (a few files per closed minute)
#: or a long catch-up: a micro-batch must contain whole commits. Delta still splits a commit of more
#: files than this across micro-batches, so whole commits are guaranteed up to 10 000 files. Windows
#: close in order, so there is no disorder across commits, and within a commit late rows are
#: filtered with the previous batch's watermark; a commit split across two batches (as Silver's
#: 200-file cap could do after a backlog) would let its first part advance the watermark and drop
#: the rest as late.
AGGREGATION_MAX_FILES_PER_TRIGGER = 10_000
#: The reference table that maps a charge point to its site.
CHARGE_POINTS = "charge_points"
#: The columns the join takes from the reference.
_REFERENCE_COLUMNS = ("charge_point_id", "site_id", "region")
#: What Spark reports for a directory that does not exist, or holds no Parquet file yet.
_MISSING_CONDITIONS = frozenset({"PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"})


class MissingReferenceError(FileNotFoundError):
    """The reference table is not there yet: the producer writes it when it starts."""


def metrics_source(spark: SparkSession, ctx: StreamingContext) -> DataFrame:
    """``cp_metrics_1m`` as a Delta stream of whole commits of up to 10 000 files."""
    return delta_stream(spark, ctx, CP_METRICS_1M, max_files=AGGREGATION_MAX_FILES_PER_TRIGGER)


def charge_points_reference(spark: SparkSession, ctx: StreamingContext) -> DataFrame:
    """``charge_point_id``, ``site_id`` and ``region`` of every charge point of the network.

    Raises :class:`MissingReferenceError`, naming the location, when the table is absent (the
    driver retries it), and ``ValueError`` when it lacks one of those columns (not retried: waiting
    would not add it).
    """
    uri = ctx.reference_uri(CHARGE_POINTS)
    try:
        reference = spark.read.parquet(uri)
        missing = [name for name in _REFERENCE_COLUMNS if name not in reference.columns]
        if missing:
            raise ValueError(
                f"the reference table {uri} lacks the column(s) {', '.join(missing)}: "
                "re-export it with the current producer"
            )
        return reference.select(*_REFERENCE_COLUMNS)
    except AnalysisException as error:
        if error.getCondition() not in _MISSING_CONDITIONS:
            raise
        raise MissingReferenceError(
            f"the reference table {uri} does not exist: the producer writes it when it starts "
            "(streamhouse produce)"
        ) from None


def check_reference(spark: SparkSession, ctx: StreamingContext) -> None:
    """Raise :class:`MissingReferenceError` if the reference is absent (a driver start-up check)."""
    charge_points_reference(spark, ctx)


def site_power(df: DataFrame, charge_points: DataFrame, watermark: str) -> DataFrame:
    """The 15-minute windows (sliding by 5) per site of the 1-minute rows ``df``.

    ``df`` has the columns of ``cp_metrics_1m``; ``charge_points`` those of
    :func:`charge_points_reference`. The join is inner: a charge point absent from the reference
    does not count for any site. ``active_connectors`` is the approximate number of distinct
    connectors with readings in the window, ``avg_power_w`` the average power of their readings
    (each bucket weighted by its samples) and ``energy_wh`` the sum of their energy.
    """
    connector = F.concat_ws("/", "charge_point_id", F.col("connector_id").cast("string"))
    weighted = F.sum(F.col("avg_power_w") * F.col("samples")) / F.sum("samples")
    return (
        df.withWatermark("window_start", watermark)
        .join(F.broadcast(charge_points), "charge_point_id")
        .groupBy(
            "site_id",
            "region",
            F.window("window_start", "15 minutes", "5 minutes").alias("window"),
        )
        .agg(
            F.approx_count_distinct(connector).cast("int").alias("active_connectors"),
            weighted.alias("avg_power_w"),
            F.sum("energy_wh").alias("energy_wh"),
        )
        .select(
            "site_id",
            "region",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "active_connectors",
            "avg_power_w",
            "energy_wh",
            F.to_date(F.col("window.start")).alias("event_date"),
        )
    )


def write_site_power_batch(batch: DataFrame, batch_id: int, ctx: StreamingContext) -> None:
    """Append the windows ``batch`` closes to ``site_power_15m``; nothing when it closes none."""
    write_closed_windows(batch, batch_id, ctx, SITE_POWER_15M, QUERY_NAME)


def start_site_power(spark: SparkSession, ctx: StreamingContext) -> StreamingQuery:
    """Start the ``cp_metrics_1m`` to ``site_power_15m`` query (the tables must exist).

    Raises :class:`MissingReferenceError` before starting anything if the reference is absent.
    """
    reference = charge_points_reference(spark, ctx)
    return (
        site_power(metrics_source(spark, ctx), reference, ctx.settings.aggregation_watermark)
        .writeStream.outputMode("append")
        .foreachBatch(lambda batch, batch_id: write_site_power_batch(batch, batch_id, ctx))
        .queryName(QUERY_NAME)
        .option("checkpointLocation", checkpoint_location(ctx, QUERY_NAME))
        .trigger(processingTime=f"{ctx.settings.trigger_seconds} seconds")
        .start()
    )
