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

Each micro-batch goes through :func:`write_silver_batch`: one Delta append per event type present,
the rejected records to the quarantine and then to the dead-letter topic.
"""

from __future__ import annotations

from collections.abc import Callable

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
    """Write one decoded micro-batch: typed tables, quarantine, dead-letter topic, in that order.

    The batch is persisted first: it feeds up to eight sinks, and the cache keeps them from
    decoding it again each time (``processed_at`` and ``quarantined_at`` are still fixed per write,
    so each table has its own). Only the event types present are written, and the quarantine only
    when something was rejected, so a batch never adds an empty Delta commit. Every Delta append
    carries ``txnAppId``/``txnVersion`` (:func:`txn_app_id`/``batch_id``), so a micro-batch
    replayed after a failure is skipped by the tables that already committed it; the dead-letter
    publish is at least once (a replay sends again).
    """
    batch.persist()
    try:
        valid = batch.filter(F.col("reason").isNull())
        present = [row.event_type for row in valid.select("event_type").distinct().collect()]
        for name in present:
            event_type = EventType(name)
            rows = valid.filter(F.col("event_type") == name)
            _append(typed_payload(rows, event_type), ctx, SILVER_BY_TYPE[event_type], batch_id)
        rejected = batch.filter(F.col("reason").isNotNull())
        if not rejected.isEmpty():
            _append(quarantine_rows(rejected), ctx, SILVER_QUARANTINE, batch_id)
            publish_dlq(dlq_rows(rejected), ctx)
    finally:
        batch.unpersist()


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
