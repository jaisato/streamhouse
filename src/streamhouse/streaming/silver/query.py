"""Silver: Bronze validated with the event contract, deduplicated, and split into typed tables.

The query reads Bronze as a Delta stream, decodes every record in the executors
(:func:`~streamhouse.streaming.silver.decode.decode_arrow_batches`) and deduplicates in one
branch: valid events by ``event_id``, rejected records by their Kafka coordinates, so rejected
records never collapse into each other. The watermark runs on the earlier of ``event_time`` and
the Kafka timestamp (only the Kafka timestamp for a rejected record): the ingestion clock bounds it,
so a charge point whose clock runs ahead can never push it forward. A record older than the
watermark (``settings.watermark`` behind the newest one seen) is dropped here: the hourly backfill
recovers late events from Bronze. Spark filters late rows with the watermark of the previous
micro-batch (eviction uses the current one), so the cut-off lags one micro-batch behind; there is
no separate late filter.

Each micro-batch goes through :func:`write_silver_batch`: one Delta append per event type present
and one to the quarantine, run concurrently (:func:`run_writes`), then the rejected records to the
dead-letter topic.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Protocol

from py4j.clientserver import ClientServer  # type: ignore[import-untyped]  # no stubs
from pyspark import SparkContext
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.types import ArrayType, BinaryType, StringType, StructField, StructType

from streamhouse.contracts.enums import EventType
from streamhouse.contracts.topics import DLQ_TOPIC
from streamhouse.lakehouse.specs import (
    BRONZE_EVENTS,
    SILVER_BY_TYPE,
    SILVER_QUARANTINE,
    TableSpec,
)
from streamhouse.streaming.context import StreamingContext, kafka_client_options
from streamhouse.streaming.silver.decode import decode_arrow_batches, decoded_schema
from streamhouse.streaming.silver.tables import quarantine_rows, typed_payload
from streamhouse.streaming.writes import append_idempotent
from streamhouse.streaming.writes import checkpoint_location as _checkpoint_location
from streamhouse.streaming.writes import txn_app_id as _txn_app_id

QUERY_NAME = "silver"
#: The header that tells a dead-letter consumer why the record was rejected.
DLQ_REASON_HEADER = "x-dlq-reason"
#: The header with the record's Bronze coordinates, ``topic/partition/offset``: unique per record,
#: so a consumer can drop the copies an at-least-once republish sends.
DLQ_SOURCE_HEADER = "x-dlq-source"

#: The ``headers`` column the Kafka sink accepts.
DLQ_HEADERS = ArrayType(
    StructType([StructField("key", StringType()), StructField("value", BinaryType())])
)

DlqPublisher = Callable[[DataFrame, StreamingContext], None]

#: Most Delta appends of one micro-batch that run at once: one per event type plus the quarantine
#: would be seven, but the worker has two cores and each commit is mostly waiting on the store.
MAX_PARALLEL_WRITES = 4
#: The FAIR scheduler pool of the writes: the query's own (the driver runs each query in a pool
#: named after it).
SILVER_POOL = QUERY_NAME
#: Thread-local Spark properties of the micro-batch's thread that every writer thread takes too:
#: the job group Structured Streaming sets, so ``query.stop()`` also cancels their jobs, and the
#: description and tags that name the batch in the UI. Never ``spark.sql.execution.id``: each
#: write sets its own.
INHERITED_PROPERTIES: tuple[str, ...] = (
    "spark.jobGroup.id",
    "spark.job.description",
    "spark.job.interruptOnCancel",
    "spark.job.tags",
)


class LocalProperties(Protocol):
    """The part of a ``SparkContext`` :func:`run_writes` uses: its thread-local properties."""

    def getLocalProperty(self, key: str) -> str | None: ...

    def setLocalProperty(self, key: str, value: str) -> None: ...


def checkpoint_location(ctx: StreamingContext) -> str:
    """Where the Silver query keeps its checkpoint: ``settings.silver_checkpoint_name`` under the
    common prefix, so Silver can be reset under a new name without touching Bronze's."""
    return _checkpoint_location(ctx, ctx.settings.silver_checkpoint_name)


def txn_app_id(ctx: StreamingContext) -> str:
    """The ``txnAppId`` of every Silver write, tied to the query's checkpoint.

    With the batch id as ``txnVersion``, Delta skips a write it already committed, so a replayed
    micro-batch adds nothing. A new checkpoint location (another ``checkpoint_prefix`` or
    ``silver_checkpoint_name``) restarts the batch ids at 0 and also changes the id, so Delta
    does not skip its writes as old ones.
    """
    return _txn_app_id(ctx, QUERY_NAME, checkpoint_name=ctx.settings.silver_checkpoint_name)


def bronze_source(spark: SparkSession, ctx: StreamingContext) -> DataFrame:
    """The Bronze table as a stream, at most ``silver_max_files_per_trigger`` files per batch.

    ``ignoreDeletes`` lets the retention job drop whole ``ingest_date`` partitions of Bronze
    without stopping the stream; a delete that is not aligned with partitions still stops it.
    """
    return (
        spark.readStream.format("delta")
        .option("ignoreDeletes", "true")
        .option("maxFilesPerTrigger", str(ctx.settings.silver_max_files_per_trigger))
        .load(ctx.uri(BRONZE_EVENTS))
    )


def decoded_stream(source: DataFrame, watermark: str) -> DataFrame:
    """Decode ``source`` (Bronze rows) and drop duplicates and late records.

    Adds ``dedup_key`` (``event_id``, or ``topic/partition/offset`` for a rejected record) and
    ``watermark_ts``, the earlier of ``event_time`` and ``kafka_timestamp`` (``least`` skips the
    NULL ``event_time`` of a rejected record, which gets ``kafka_timestamp``). The invariant is
    ``watermark_ts <= kafka_timestamp``: an event can never be newer than its ingestion, so a device
    clock set in the future neither advances the watermark (which would drop every later row,
    valid and rejected, as late) nor gets its own event dropped. ``event_time`` itself is kept as
    sent. A row whose ``watermark_ts`` is older than the watermark of the previous micro-batch is
    dropped, and so is a second row with the same ``dedup_key`` within ``watermark`` of the first.
    """
    decoded = source.mapInArrow(decode_arrow_batches, decoded_schema())
    return (
        decoded.withColumn("dedup_key", F.coalesce("event_id", _coordinates()))
        .withColumn("watermark_ts", F.least("event_time", "kafka_timestamp"))
        .withWatermark("watermark_ts", watermark)
        .dropDuplicatesWithinWatermark(["dedup_key"])
    )


def dlq_rows(rejected: DataFrame) -> DataFrame:
    """The rejected rows as the Kafka sink takes them: ``key``, ``value`` and ``headers``.

    The original key and value go back unchanged; the headers are the original ones (their values
    encoded to bytes again) followed by ``x-dlq-reason`` with the contract reason and
    ``x-dlq-source`` with the record's ``topic/partition/offset``. The topic is not a column:
    :func:`publish_dlq_kafka` sets it.
    """
    original = F.transform(
        "headers",
        lambda h: F.struct(h["key"].alias("key"), F.encode(h["value"], "UTF-8").alias("value")),
    )
    added = F.array(
        _header(DLQ_REASON_HEADER, F.col("reason")), _header(DLQ_SOURCE_HEADER, _coordinates())
    )
    # A record without headers (NULL) still gets the added ones.
    headers = F.concat(F.coalesce(original, F.array().cast(DLQ_HEADERS)), added)
    return rejected.select("key", "value", headers.alias("headers"))


def _coordinates() -> Column:
    """``topic/partition/offset``: what identifies a Kafka record, and so a Bronze row."""
    return F.concat_ws(
        "/", "topic", F.col("partition").cast("string"), F.col("offset").cast("string")
    )


def _header(key: str, value: Column) -> Column:
    return F.struct(F.lit(key).alias("key"), F.encode(value, "UTF-8").alias("value"))


def publish_dlq_kafka(rows: DataFrame, ctx: StreamingContext) -> None:
    """Write ``rows`` (from :func:`dlq_rows`) to the dead-letter topic with a batch Kafka write."""
    (
        rows.write.format("kafka")
        .options(**kafka_client_options(ctx))
        .option("topic", DLQ_TOPIC.name)
        .save()
    )


def write_silver_batch(
    batch: DataFrame,
    batch_id: int,
    ctx: StreamingContext,
    *,
    publish_dlq: DlqPublisher = publish_dlq_kafka,
) -> None:
    """Write one decoded micro-batch: the tables at once, then the dead-letter topic.

    The batch is persisted first: it feeds up to eight sinks, and the cache keeps them from
    decoding it again each time (``processed_at`` and ``quarantined_at`` are still fixed per write,
    so each table has its own). One job counts the rows by validity and event type (it also fills
    the cache); only the event types present are written, and the quarantine only when something
    was rejected, so a batch never adds an empty Delta commit. The appends run concurrently
    (:func:`run_writes`): each Delta commit to the object store takes seconds, mostly waiting.
    Every append carries ``txnAppId``/``txnVersion`` (:func:`txn_app_id`/``batch_id``), so a
    micro-batch replayed after a failure is skipped by the tables that already committed it, and
    a failed write fails the batch. The dead-letter publish comes after the quarantine committed
    and is at least once (a replay sends again).
    """
    batch.persist()
    try:
        valid_row = F.col("reason").isNull()
        groups = batch.groupBy(valid_row.alias("valid"), "event_type").count().collect()
        present = sorted({row.event_type for row in groups if row.valid})
        rejected_rows = any(not row.valid for row in groups)
        valid = batch.filter(valid_row)
        writes: list[Callable[[], None]] = []
        for name in present:
            event_type = EventType(name)
            rows = typed_payload(valid.filter(F.col("event_type") == name), event_type)
            writes.append(partial(_append, rows, ctx, SILVER_BY_TYPE[event_type], batch_id))
        rejected = batch.filter(~valid_row)
        if rejected_rows:
            quarantine = quarantine_rows(rejected)
            writes.append(partial(_append, quarantine, ctx, SILVER_QUARANTINE, batch_id))
        run_writes(batch.sparkSession.sparkContext, writes)
        if rejected_rows:
            publish_dlq(dlq_rows(rejected), ctx)
    finally:
        batch.unpersist()


def run_writes(
    context: LocalProperties,
    writes: Sequence[Callable[[], None]],
    *,
    pool: str = SILVER_POOL,
    max_workers: int = MAX_PARALLEL_WRITES,
) -> None:
    """Run ``writes`` on up to ``max_workers`` threads; the first failure is raised.

    PySpark pins each Python thread to a JVM thread, and Spark's thread-local properties belong to
    the JVM thread: a writer thread starts without the micro-batch's. Each one sets the scheduler
    ``pool`` and the :data:`INHERITED_PROPERTIES` the calling thread has before it writes. Only
    those thread-local properties change: each write goes through its DataFrame's ``write``, so
    it runs on the session the DataFrame belongs to (in ``foreachBatch``, the micro-batch's
    cloned session, with its SQL conf), whatever thread calls it. When a
    write fails, the writes not started yet are skipped, the running ones finish (an append is all
    or nothing, and the replay skips what committed) and the first failure, in the order of
    ``writes``, is raised.

    All this needs PySpark's pinned-thread mode (``PYSPARK_PIN_THREAD`` unset or ``true``, a
    ``ClientServer`` gateway): without it the writer threads would share JVM threads and their
    properties would leak between them, so ``RuntimeError`` is raised before any write.
    """
    _require_pinned_threads()
    if not writes:
        return
    inherited = {
        key: value
        for key in INHERITED_PROPERTIES
        if (value := context.getLocalProperty(key)) is not None
    }

    failed = threading.Event()

    def write_in_pool(write: Callable[[], None]) -> None:
        if failed.is_set():  # another write failed: the batch fails anyway
            return
        for key, value in inherited.items():
            context.setLocalProperty(key, value)
        context.setLocalProperty("spark.scheduler.pool", pool)
        try:
            write()
        except BaseException:
            failed.set()
            raise

    workers = min(len(writes), max_workers)
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="silver-write") as executor:
        futures = [executor.submit(write_in_pool, write) for write in writes]
    # Every future is done here: the executor waits for its threads on exit.
    errors = [error for future in futures if (error := future.exception()) is not None]
    if errors:
        raise errors[0]


def _require_pinned_threads() -> None:
    """Raise unless PySpark pins each Python thread to its own JVM thread (no gateway yet is fine:
    PySpark starts it in that mode unless ``PYSPARK_PIN_THREAD`` is ``false``)."""
    gateway = SparkContext._gateway
    off = os.environ.get("PYSPARK_PIN_THREAD", "true").lower() == "false"
    if off or (gateway is not None and not isinstance(gateway, ClientServer)):
        raise RuntimeError(
            "the concurrent Silver writes need PySpark's pinned-thread mode: unset "
            "PYSPARK_PIN_THREAD or set it to true"
        )


def _append(rows: DataFrame, ctx: StreamingContext, spec: TableSpec, batch_id: int) -> None:
    append_idempotent(rows, ctx, spec, app_id=txn_app_id(ctx), batch_id=batch_id)


def start_silver(spark: SparkSession, ctx: StreamingContext) -> StreamingQuery:
    """Start the Bronze to Silver query.

    The tables must exist: the driver runs ``ensure_table`` and ``assert_compatible`` first. The
    checkpoint holds the Bronze files read and the dedup state (the state store of the session).
    """
    return (
        decoded_stream(bronze_source(spark, ctx), ctx.settings.watermark)
        .writeStream.foreachBatch(lambda batch, batch_id: write_silver_batch(batch, batch_id, ctx))
        .queryName(QUERY_NAME)
        .option("checkpointLocation", checkpoint_location(ctx))
        .trigger(processingTime=f"{ctx.settings.trigger_seconds} seconds")
        .start()
    )
