"""Bronze keeps what Kafka delivered, byte for byte, in the columns of ``BRONZE_DDL``."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
from streamhouse.contracts.topics import TOPICS
from streamhouse.lakehouse.tables import BRONZE_DDL, BRONZE_EVENTS
from streamhouse.streaming import bronze
from streamhouse.streaming.bronze import bronze_stream, kafka_options, read_kafka_schema, to_bronze
from streamhouse.streaming.context import StreamingContext, kafka_client_options

NOT_UTF8 = b"\xff\xfe\x00{not json"


@pytest.fixture
def ctx(streaming_settings: StreamingSettings, s3_settings: S3Settings) -> StreamingContext:
    return StreamingContext(
        settings=streaming_settings.model_copy(update={"max_offsets_per_trigger": 1234}),
        kafka=KafkaSettings(bootstrap_servers="broker:9092", _env_file=None),
        s3=s3_settings,
    )


def test_kafka_options_for_the_five_event_topics(ctx: StreamingContext) -> None:
    assert kafka_options(ctx, TOPICS, min_partitions=4) == {
        **kafka_client_options(ctx),
        "subscribe": (
            "ev.telemetry.meter_values,ev.telemetry.status,ev.telemetry.heartbeat,"
            "ev.transactions.sessions,ev.transactions.payments"
        ),
        "startingOffsets": "earliest",
        "maxOffsetsPerTrigger": "1234",
        "includeHeaders": "true",
        "failOnDataLoss": "true",
        "minPartitions": "4",
    }


def test_fail_on_data_loss_follows_the_settings(ctx: StreamingContext) -> None:
    # The runbook's way out after Kafka retention deleted offsets Bronze had not read.
    lenient = StreamingContext(
        ctx.settings.model_copy(update={"fail_on_data_loss": False}), ctx.kafka, ctx.s3
    )

    assert kafka_options(lenient, TOPICS, min_partitions=4)["failOnDataLoss"] == "false"


def test_the_kafka_source_schema_has_the_columns_spark_documents() -> None:
    assert read_kafka_schema().simpleString() == (
        "struct<key:binary,value:binary,topic:string,partition:int,offset:bigint,"
        "timestamp:timestamp,timestampType:int,headers:array<struct<key:string,value:binary>>>"
    )


def _kafka_rows(spark: SparkSession) -> list[tuple]:  # type: ignore[type-arg]
    stamp = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    return [
        (
            b"CP-1",
            NOT_UTF8,
            "ev.telemetry.status",
            3,
            41,
            stamp,
            0,
            [("schema_version", b"1"), ("producer_id", bytes([0xC3, 0xA9]))],
        ),
        (None, b"{}", "ev.telemetry.heartbeat", 0, 0, stamp, 1, None),
    ]


def test_to_bronze_has_the_bronze_columns_and_types_in_order(spark: SparkSession) -> None:
    df = spark.createDataFrame(_kafka_rows(spark), schema=read_kafka_schema())

    out = to_bronze(df)

    # Nullability is ignored: the Delta table declares every column nullable.
    expected = StructType.fromDDL(BRONZE_DDL)
    assert [(f.name, f.dataType.simpleString()) for f in out.schema.fields] == [
        (f.name, f.dataType.simpleString()) for f in expected.fields
    ]


def test_to_bronze_keeps_the_bytes_and_converts_key_and_headers(spark: SparkSession) -> None:
    df = spark.createDataFrame(_kafka_rows(spark), schema=read_kafka_schema())

    first, second = to_bronze(df).orderBy("partition").collect()[::-1]

    assert bytes(first.value) == NOT_UTF8
    assert first.key == "CP-1"
    assert (first.topic, first.partition, first.offset, first.timestamp_type) == (
        "ev.telemetry.status",
        3,
        41,
        0,
    )
    # collect() returns naive datetimes in the machine's zone; astimezone reads them as such.
    assert first.kafka_timestamp.astimezone(UTC) == datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    assert [(h.key, h.value) for h in first.headers] == [
        ("schema_version", "1"),
        ("producer_id", "é"),
    ]
    assert second.key is None
    assert second.headers is None


def test_ingest_date_is_the_utc_date_of_ingested_at(spark: SparkSession) -> None:
    df = spark.createDataFrame(_kafka_rows(spark), schema=read_kafka_schema())

    rows = to_bronze(df).collect()

    for row in rows:
        assert row.ingested_at is not None
        assert row.ingest_date == row.ingested_at.astimezone(UTC).date()


def test_bronze_stream_is_a_streaming_dataframe_with_the_bronze_columns(
    spark: SparkSession, ctx: StreamingContext
) -> None:
    # Building the plan does not connect to the broker; only starting the query does.
    stream = bronze_stream(spark, ctx)

    assert stream.isStreaming
    assert [f.name for f in stream.schema.fields] == [
        f.name for f in StructType.fromDDL(BRONZE_DDL).fields
    ]


def test_start_bronze_groups_each_batch_by_table_partition_before_the_delta_sink(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    # One task per Kafka partition would write one file per table partition each; grouped by
    # (ingest_date, topic), a batch writes one file per topic even before auto compaction.
    stream = MagicMock(name="bronze_stream")
    monkeypatch.setattr(bronze, "bronze_stream", lambda _spark, _ctx: stream)

    query = bronze.start_bronze(MagicMock(name="spark"), ctx)

    stream.repartition.assert_called_once_with("ingest_date", "topic")
    writer = stream.repartition.return_value.writeStream
    writer.format.assert_called_once_with("delta")
    chain = writer.format.return_value.outputMode
    chain.assert_called_once_with("append")
    chain = chain.return_value.queryName
    chain.assert_called_once_with("bronze")
    chain = chain.return_value.option
    chain.assert_called_once_with("checkpointLocation", ctx.checkpoint("bronze"))
    chain = chain.return_value.trigger
    chain.assert_called_once_with(processingTime=f"{ctx.settings.trigger_seconds} seconds")
    chain = chain.return_value.partitionBy
    chain.assert_called_once_with(*BRONZE_EVENTS.partition_by)
    chain.return_value.start.assert_called_once_with(ctx.uri(BRONZE_EVENTS))
    assert query is chain.return_value.start.return_value
