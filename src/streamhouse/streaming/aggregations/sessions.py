"""``charging_sessions``: one row per charging session, merged from Silver as its events arrive.

The source is the union of ``silver_session_started``, ``silver_session_ended`` and
``silver_payment_receipts`` as Delta streams, each row tagged with its ``kind``. The query keeps no
state and has no watermark: every micro-batch is collapsed to one row per ``session_id`` and merged
into the table by ``session_id``. A row appears with the first event of its session to arrive and
the others complete it: an update only fills what is still NULL (``coalesce(target, source)``), so
the first known value of a column wins and a replayed or late event never overwrites one.
``updated_at`` is the only column an update always sets. An end that arrives before its start, or
whose start never comes (the start predates a warm start of the stack), inserts a partial row with
``started_at`` from the end event itself; the start fills the rest when it arrives. A receipt that
arrives before both (the three tables are separate streams) inserts a row with its charge point,
connector, region and site but no ``started_at``, in the NULL ``start_date`` partition. The
partition is filled like the other columns: set once, when ``started_at`` is first known (the
merge then rewrites the row into its date's partition), and never changed after (the start's
``event_time`` and the end's ``started_at`` are the same instant).

Idempotency. ``DataFrameWriter`` options ``txnAppId``/``txnVersion`` apply to appends only, not to
``MERGE``; the session confs ``spark.databricks.delta.write.txnAppId`` and ``...txnVersion`` do:
Delta's ``MergeIntoCommand`` skips a merge whose (app id, version) the table already committed.
:func:`merge_sessions` sets them on the micro-batch's session right before the merge, with the app
id tied to the query's checkpoint (:func:`~streamhouse.streaming.writes.txn_app_id`) and the batch
id as the version, and unsets them afterwards, also on failure, so no other write of that session
inherits them. A micro-batch replayed after a failure is merged at most once.

Concurrent maintenance. The maintenance operations run from another thread of the same driver while
the query merges. Both the hourly compaction
(:meth:`~streamhouse.streaming.maintenance.MaintenanceOps.compact`) and the nightly ``optimize``
(:meth:`~streamhouse.streaming.maintenance.MaintenanceOps.optimize`) rewrite partitions of this
table that the merges also read and rewrite: left to Delta's conflict checks, maintenance would
lose, and be skipped, whenever it took longer than the time between two merges, and each time it
won, a merge would lose and retry. So they exclude each other: every merge holds
:data:`SESSIONS_MERGE_LOCK`, taken once the confs are set and held across the retries, and so do
``compact`` and ``optimize`` on this table; they never commit at once. A merge that waited
:data:`MERGE_WAIT_LOG_S` or longer for the lock logs ``merge_waited_for_compaction`` (for both
operations; the event name stays fixed). If a commit still hits one of Delta's conflict exceptions
(:data:`CONFLICTS`), the merge is retried up to :data:`MERGE_ATTEMPTS` times with the waits of
:data:`MERGE_RETRY_WAITS_S`, the confs still set (nothing was committed, so the retry is as safe as
a replay); any other error fails at once. A ``ConcurrentTransactionException`` (another writer with
the same ``txnAppId``) is logged as an error and raised without a retry, which would be skipped as
already committed.

The site of each charge point comes from the ``charge_points`` reference, read once per non-empty
micro-batch (the producer re-exports it when it starts); a charge point it lacks gives a NULL
``site_id`` and the session is kept.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import cast

from delta.exceptions import (
    ConcurrentAppendException,
    ConcurrentDeleteDeleteException,
    ConcurrentDeleteReadException,
    ConcurrentTransactionException,
    ConcurrentWriteException,
    DeltaConcurrentModificationException,
    MetadataChangedException,
    ProtocolChangedException,
)
from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.types import StructType

from streamhouse.lakehouse.specs import (
    CHARGING_SESSIONS,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_SESSION_ENDED,
    SILVER_SESSION_STARTED,
)
from streamhouse.logging import get_logger
from streamhouse.streaming.aggregations import delta_stream
from streamhouse.streaming.aggregations.site_power_15m import charge_points_reference
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.writes import checkpoint_location, txn_app_id

QUERY_NAME = "charging_sessions"
#: The session confs Delta's ``MERGE`` reads to skip a transaction it already committed.
TXN_APP_ID_CONF = "spark.databricks.delta.write.txnAppId"
TXN_VERSION_CONF = "spark.databricks.delta.write.txnVersion"
#: Delta's commit conflicts a retry resolves. In Python they are siblings, not subclasses of the
#: first one. ``ConcurrentTransactionException`` is not one of them: it means another commit with
#: the same ``txnAppId`` won (a second instance of the query, or a write that inherited the confs),
#: and a retry would find that (app id, version) committed and skip this merge without a word.
CONFLICTS: tuple[type[Exception], ...] = (
    DeltaConcurrentModificationException,
    ConcurrentWriteException,
    MetadataChangedException,
    ProtocolChangedException,
    ConcurrentAppendException,
    ConcurrentDeleteReadException,
    ConcurrentDeleteDeleteException,
)
#: Seconds to wait before each retry of a merge that hit a conflict: three attempts, two waits.
MERGE_RETRY_WAITS_S: tuple[float, ...] = (1, 2)
MERGE_ATTEMPTS = len(MERGE_RETRY_WAITS_S) + 1
#: Held by every merge of the query, and by ``compact`` and ``optimize`` on this table, so that
#: they never commit at once (see the module). A lock of the process is enough: ``foreachBatch``
#: calls the merges back from the JVM into the driver's Python process, where the control plane's
#: request threads run the maintenance operations.
SESSIONS_MERGE_LOCK = threading.Lock()
#: A merge that waited at least this many seconds for :data:`SESSIONS_MERGE_LOCK` logs it.
MERGE_WAIT_LOG_S = 1.0
_merge_lock_waits_lock = threading.Lock()
_merge_lock_waits = [0]


def merge_lock_waits() -> int:
    """How many merges waited at least :data:`MERGE_WAIT_LOG_S` for :data:`SESSIONS_MERGE_LOCK`."""
    with _merge_lock_waits_lock:
        return _merge_lock_waits[0]


STARTED, ENDED, RECEIPT = "started", "ended", "receipt"
#: Columns an update does not fill: the key, and ``updated_at``, which every update sets. The
#: partition ``start_date`` is filled like any other column: set once, when first known.
_NOT_FILLED = frozenset({"session_id", "updated_at"})

_log = get_logger(__name__)


def _schema() -> StructType:
    """The table's schema (parsing DDL needs the JVM, so not at import time)."""
    return cast(StructType, StructType.fromDDL(CHARGING_SESSIONS.schema_ddl))


def union_kinds(started: DataFrame, ended: DataFrame, receipts: DataFrame) -> DataFrame:
    """The rows of the three Silver session tables in one frame, with their ``kind``."""
    return (
        started.withColumn("kind", F.lit(STARTED))
        .unionByName(ended.withColumn("kind", F.lit(ENDED)), allowMissingColumns=True)
        .unionByName(receipts.withColumn("kind", F.lit(RECEIPT)), allowMissingColumns=True)
    )


def sessions_source(spark: SparkSession, ctx: StreamingContext) -> DataFrame:
    """The three Silver session tables as one stream (no watermark, no state)."""
    return union_kinds(
        *(
            delta_stream(spark, ctx, spec)
            for spec in (SILVER_SESSION_STARTED, SILVER_SESSION_ENDED, SILVER_PAYMENT_RECEIPTS)
        )
    )


def _of(column: str, *kinds: str) -> Column:
    """The first non-null ``column`` of the session's events of ``kinds``."""
    return F.first(F.when(F.col("kind").isin(*kinds), F.col(column)), ignorenulls=True)


def session_rows(batch: DataFrame, charge_points: DataFrame) -> DataFrame:
    """One row per ``session_id`` of ``batch``, with the columns of ``charging_sessions``.

    ``batch`` has the columns of :func:`union_kinds`; ``charge_points`` those of
    :func:`~streamhouse.streaming.aggregations.site_power_15m.charge_points_reference`. The
    events of a session agree on what they share, so any non-null value is the value; the
    envelope (charge point, connector, region) comes from any of them, a receipt included.
    ``started_at`` prefers the start's ``event_time`` to the end's copy of it, and
    ``driver_pseudo_id`` the start's pseudonym, then the end's, then the receipt's (after a pepper
    rotation it stays the one ``pepper_version`` describes). That preference holds within a
    batch: across batches the first value merged stays (fill-only), so a receipt merged before
    its start keeps its pseudonym while ``pepper_version`` comes from the start. MERGE rejects two
    source rows for one target row, hence the collapse and a reference with each charge point once.
    """
    collapsed = batch.groupBy("session_id").agg(
        _of("charge_point_id", STARTED, ENDED, RECEIPT).alias("charge_point_id"),
        _of("connector_id", STARTED, ENDED, RECEIPT).alias("connector_id"),
        _of("region", STARTED, ENDED, RECEIPT).alias("region"),
        F.coalesce(
            _of("driver_pseudo_id", STARTED),
            _of("driver_pseudo_id", ENDED),
            _of("driver_pseudo_id", RECEIPT),
        ).alias("driver_pseudo_id"),
        _of("pepper_version", STARTED).alias("pepper_version"),
        _of("id_tag_type", STARTED).alias("id_tag_type"),
        _of("tariff_id", STARTED, RECEIPT).alias("tariff_id"),
        F.coalesce(_of("event_time", STARTED), _of("started_at", ENDED)).alias("started_at"),
        _of("event_time", ENDED).alias("ended_at"),
        _of("stop_reason", ENDED).alias("stop_reason"),
        _of("meter_start_wh", STARTED).alias("meter_start_wh"),
        _of("meter_stop_wh", ENDED).alias("meter_stop_wh"),
        *(
            _of(name, RECEIPT).alias(name)
            for name in (
                "energy_kwh",
                "price_energy",
                "price_time",
                "price_total",
                "vat_rate",
                "payment_method",
            )
        ),
        _of("status", RECEIPT).alias("payment_status"),
        _of("receipt_id", RECEIPT).alias("receipt_id"),
    )
    sites = charge_points.select("charge_point_id", "site_id").dropDuplicates(["charge_point_id"])
    rows = (
        collapsed.join(F.broadcast(sites), "charge_point_id", "left")
        .withColumn("updated_at", F.current_timestamp())
        .withColumn("start_date", F.to_date("started_at"))
    )
    return rows.select(*(F.col(f.name).cast(f.dataType).alias(f.name) for f in _schema().fields))


def _merge(spark: SparkSession, ctx: StreamingContext, source: DataFrame) -> None:
    fill = {
        name: F.coalesce(F.col(f"t.{name}"), F.col(f"s.{name}"))
        for name in _schema().fieldNames()
        if name not in _NOT_FILLED
    }
    (
        DeltaTable.forPath(spark, ctx.uri(CHARGING_SESSIONS))
        .alias("t")
        .merge(source.alias("s"), "t.session_id = s.session_id")
        .whenMatchedUpdate(set={**fill, "updated_at": F.col("s.updated_at")})
        .whenNotMatchedInsertAll()
        .execute()
    )


def merge_sessions(
    batch: DataFrame,
    batch_id: int,
    ctx: StreamingContext,
    charge_points: DataFrame | None = None,
    *,
    sleep: Callable[[float], None] = time.sleep,
    lock: threading.Lock = SESSIONS_MERGE_LOCK,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Merge the sessions of ``batch`` into ``charging_sessions``, at most once per ``batch_id``.

    An empty batch merges nothing and adds no commit. ``charge_points`` defaults to the reference
    as it is now (read only for a non-empty batch). The idempotency confs (see the module) are set
    on the batch's session for the merge and its retries and unset afterwards, also on failure;
    ``sleep`` waits between the retries of a commit conflict. ``lock`` is held across the merge
    and its retries, and released also on failure; ``clock`` (monotonic, in seconds) measures how
    long the merge waited for it.
    """
    batch.persist()
    try:
        if batch.isEmpty():
            return
        spark = batch.sparkSession
        if charge_points is None:
            charge_points = charge_points_reference(spark, ctx)
        source = session_rows(batch, charge_points)
        try:
            spark.conf.set(TXN_APP_ID_CONF, txn_app_id(ctx, QUERY_NAME))
            spark.conf.set(TXN_VERSION_CONF, str(batch_id))
            asked = clock()
            with lock:
                waited = clock() - asked
                if waited >= MERGE_WAIT_LOG_S:
                    with _merge_lock_waits_lock:
                        _merge_lock_waits[0] += 1
                    _log.info(
                        "merge_waited_for_compaction",
                        query=QUERY_NAME,
                        batch_id=batch_id,
                        waited_ms=round(waited * 1000),
                    )
                _merge_with_retries(spark, ctx, source, batch_id, sleep)
        finally:
            spark.conf.unset(TXN_APP_ID_CONF)
            spark.conf.unset(TXN_VERSION_CONF)
    finally:
        batch.unpersist()


def _merge_with_retries(
    spark: SparkSession,
    ctx: StreamingContext,
    source: DataFrame,
    batch_id: int,
    sleep: Callable[[float], None],
) -> None:
    try:
        for attempt, wait in enumerate(MERGE_RETRY_WAITS_S, start=1):
            try:
                _merge(spark, ctx, source)
                return
            except CONFLICTS as error:
                _log.warning(
                    "merge_conflict_retry",
                    query=QUERY_NAME,
                    batch_id=batch_id,
                    attempt=attempt,
                    error=type(error).__name__,
                )
                sleep(wait)
        _merge(spark, ctx, source)  # the last attempt: a conflict now is raised
    except ConcurrentTransactionException:
        _log.error(
            "merge_duplicate_writer",
            query=QUERY_NAME,
            batch_id=batch_id,
            detail=(
                "another writer uses the same txnAppId (a duplicate instance of the query or "
                "leaked txn confs); the merge was not retried"
            ),
        )
        raise


def start_sessions(spark: SparkSession, ctx: StreamingContext) -> StreamingQuery:
    """Start the Silver to ``charging_sessions`` query (the tables must exist).

    The reference is checked by the driver before the start (``STARTUP_CHECKS``) and read again
    by every non-empty micro-batch.
    """
    return (
        sessions_source(spark, ctx)
        .writeStream.outputMode("append")
        .foreachBatch(lambda batch, batch_id: merge_sessions(batch, batch_id, ctx))
        .queryName(QUERY_NAME)
        .option("checkpointLocation", checkpoint_location(ctx, QUERY_NAME))
        .trigger(processingTime=f"{ctx.settings.trigger_seconds} seconds")
        .start()
    )
