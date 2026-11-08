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
Parquet the producer exports when it starts (``<reference_prefix>/charge_points``), always under
the same file name. The query is split in two stages so that the reference is read again by every
micro-batch that closes windows: a static DataFrame in the streaming plan would keep the file
listing (path and length) of the start, and a reference re-exported larger under the same name
(the producer restarted with a higher ``--rate``) would then join nothing, silently, from then on.

1. :func:`site_power`, in the stream: the 15-minute windows per charge point, with the sums the
   site needs (``energy_wh``, ``power_num`` = ``avg_power_w * samples``, ``samples``) and the set
   of its connectors with readings. The state is three open windows per charge point.
2. :func:`site_rows`, in ``foreachBatch`` (:func:`write_site_power_batch`): the reference as it is
   now, an inner join and the sums per site. A charge point the reference lacks counts for no site
   in that batch, and counts from the next batch that reads a reference with it.
   ``active_connectors`` is exact: connectors belong to one charge point, so the sum of the sizes
   of the per-charge-point sets is the number of distinct connectors of the site.

A reference that disappears while the query runs fails the batch, and with it the query and the
driver; the driver's start-up check then waits for it again (see the driver's ``STARTUP_CHECKS``).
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


def site_power(df: DataFrame, watermark: str) -> DataFrame:
    """The 15-minute windows (sliding by 5) per charge point of the 1-minute rows ``df``.

    The streaming stage of the query (see the module). ``df`` has the columns of
    ``cp_metrics_1m``. One row per charge point and window: ``window_start``, ``window_end``,
    ``energy_wh`` (the sum of its buckets), ``power_num`` (the sum of ``avg_power_w * samples``),
    ``samples`` and ``connectors``, the set of its connectors with readings in the window.
    """
    return (
        df.withWatermark("window_start", watermark)
        .groupBy(
            "charge_point_id",
            F.window("window_start", "15 minutes", "5 minutes").alias("window"),
        )
        .agg(
            F.sum("energy_wh").alias("energy_wh"),
            F.sum(F.col("avg_power_w") * F.col("samples")).alias("power_num"),
            F.sum("samples").alias("samples"),
            F.collect_set("connector_id").alias("connectors"),
        )
        .select(
            "charge_point_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "energy_wh",
            "power_num",
            "samples",
            "connectors",
        )
    )


def site_rows(per_cp: DataFrame, charge_points: DataFrame) -> DataFrame:
    """The ``site_power_15m`` rows of the per-charge-point windows ``per_cp``.

    The batch stage of the query (see the module). ``per_cp`` has the columns of
    :func:`site_power`; ``charge_points`` those of :func:`charge_points_reference`. The join is
    inner: a charge point absent from the reference counts for no site. ``active_connectors`` is
    the number of distinct connectors with readings in the window, ``avg_power_w`` the average
    power of their readings (each bucket weighted by its samples) and ``energy_wh`` the sum of
    their energy.
    """
    sites = charge_points.dropDuplicates(["charge_point_id"])
    return (
        per_cp.join(F.broadcast(sites), "charge_point_id")
        .groupBy("site_id", "region", "window_start", "window_end")
        .agg(
            F.sum(F.size("connectors")).cast("int").alias("active_connectors"),
            (F.sum("power_num") / F.sum("samples")).alias("avg_power_w"),
            F.sum("energy_wh").alias("energy_wh"),
        )
        .select(
            "site_id",
            "region",
            "window_start",
            "window_end",
            "active_connectors",
            "avg_power_w",
            "energy_wh",
            F.to_date("window_start").alias("event_date"),
        )
    )


def write_site_power_batch(
    batch: DataFrame,
    batch_id: int,
    ctx: StreamingContext,
    charge_points: DataFrame | None = None,
) -> None:
    """Append the site rows of the windows ``batch`` closes; nothing when it closes none.

    ``batch`` has the columns of :func:`site_power`. ``charge_points`` defaults to the reference
    as it is now, read only for a non-empty batch. The write is idempotent per ``batch_id``
    (:func:`~streamhouse.streaming.writes.append_idempotent`). The batch is persisted for the two
    actions on it: the emptiness check and the write.
    """
    batch.persist()
    try:
        if batch.isEmpty():
            return
        if charge_points is None:
            charge_points = charge_points_reference(batch.sparkSession, ctx)
        rows = site_rows(batch, charge_points)
        write_closed_windows(rows, batch_id, ctx, SITE_POWER_15M, QUERY_NAME)
    finally:
        batch.unpersist()


def start_site_power(spark: SparkSession, ctx: StreamingContext) -> StreamingQuery:
    """Start the ``cp_metrics_1m`` to ``site_power_15m`` query (the tables must exist).

    The reference is checked by the driver before the start (``STARTUP_CHECKS``) and read again
    by every micro-batch that closes windows.
    """
    return (
        site_power(metrics_source(spark, ctx), ctx.settings.aggregation_watermark)
        .writeStream.outputMode("append")
        .foreachBatch(lambda batch, batch_id: write_site_power_batch(batch, batch_id, ctx))
        .queryName(QUERY_NAME)
        .option("checkpointLocation", checkpoint_location(ctx, QUERY_NAME))
        .trigger(processingTime=f"{ctx.settings.trigger_seconds} seconds")
        .start()
    )
