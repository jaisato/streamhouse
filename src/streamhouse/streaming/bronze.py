"""Bronze: every Kafka record of the event topics, appended unchanged to a Delta table.

Nothing is parsed here. The value stays binary, so a record that breaks the contract is kept as
it arrived and the Silver layer decides what to do with it.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streamhouse.contracts.topics import TOPICS, TopicSpec
from streamhouse.lakehouse.tables import BRONZE_EVENTS
from streamhouse.streaming.context import StreamingContext, kafka_client_options

QUERY_NAME = "bronze"


def kafka_options(
    ctx: StreamingContext, topics: Sequence[TopicSpec], *, min_partitions: int
) -> dict[str, str]:
    """The options of the Kafka source: the client options shared with the DLQ sink, then its own.

    ``failOnDataLoss`` (``fail_on_data_loss``, on by default) makes the query stop, instead of
    skipping records, when retention deletes offsets it had not read. ``minPartitions`` splits
    large partitions so every core gets work.
    """
    return {
        **kafka_client_options(ctx),
        "subscribe": ",".join(topic.name for topic in topics),
        "startingOffsets": "earliest",
        "maxOffsetsPerTrigger": str(ctx.settings.max_offsets_per_trigger),
        "includeHeaders": "true",
        "failOnDataLoss": str(ctx.settings.fail_on_data_loss).lower(),
        "minPartitions": str(min_partitions),
    }


def read_kafka_schema() -> StructType:
    """The schema of the Kafka source with ``includeHeaders`` on."""
    header = StructType([StructField("key", StringType()), StructField("value", BinaryType())])
    return StructType(
        [
            StructField("key", BinaryType()),
            StructField("value", BinaryType()),
            StructField("topic", StringType()),
            StructField("partition", IntegerType()),
            StructField("offset", LongType()),
            StructField("timestamp", TimestampType()),
            StructField("timestampType", IntegerType()),
            StructField("headers", ArrayType(header)),
        ]
    )


def to_bronze(df: DataFrame) -> DataFrame:
    """Select the Kafka columns as the Bronze table stores them (``BRONZE_DDL``, same order).

    ``value`` is kept as bytes. The key and the header values are text by contract, so they are
    decoded as UTF-8. ``ingested_at`` is the processing time of the micro-batch
    (``current_timestamp()`` is fixed per batch): a batch replayed after a restart gets a new one.
    """
    return df.select(
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("timestampType").alias("timestamp_type"),
        F.col("key").cast("string").alias("key"),
        "value",
        F.transform(
            "headers",
            lambda header: F.struct(
                header["key"].alias("key"), header["value"].cast("string").alias("value")
            ),
        ).alias("headers"),
        F.current_timestamp().alias("ingested_at"),
    ).withColumn("ingest_date", F.to_date("ingested_at"))


def bronze_stream(spark: SparkSession, ctx: StreamingContext) -> DataFrame:
    """The streaming DataFrame of Bronze rows: the Kafka source through :func:`to_bronze`."""
    options = kafka_options(ctx, TOPICS, min_partitions=spark.sparkContext.defaultParallelism)
    return to_bronze(spark.readStream.format("kafka").options(**options).load())


def start_bronze(spark: SparkSession, ctx: StreamingContext) -> StreamingQuery:
    """Start the Kafka to Delta query.

    The Delta table must exist: the caller runs ``ensure_table`` and ``assert_compatible`` first.
    The checkpoint makes a restart resume at the next offset, so no record is written twice.
    Each batch is grouped by the table partitions before the sink: a task per Kafka partition
    would write one small file per table partition each, grouped it is one file per topic.
    """
    return (
        bronze_stream(spark, ctx)
        .repartition(*BRONZE_EVENTS.partition_by)
        .writeStream.format("delta")
        .outputMode("append")
        .queryName(QUERY_NAME)
        .option("checkpointLocation", ctx.checkpoint("bronze"))
        .trigger(processingTime=f"{ctx.settings.trigger_seconds} seconds")
        .partitionBy(*BRONZE_EVENTS.partition_by)
        .start(ctx.uri(BRONZE_EVENTS))
    )
