"""Bronze against real Kafka, SeaweedFS and local Spark: once per record, even after a restart."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

import pytest
from pydantic import SecretStr
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
from streamhouse.contracts.serde import ContractError, decode_event
from streamhouse.contracts.topics import ALL_TOPICS, TOPICS
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.tables import BRONZE_EVENTS, assert_compatible, ensure_table
from streamhouse.ops.topics import ensure_topics
from streamhouse.streaming.bronze import start_bronze
from streamhouse.streaming.context import StreamingContext
from tests.integration.containers import ApacheKafkaContainer, SeaweedFSContainer
from tests.integration.producing import BACKFILL_START, produce_backfill
from tests.integration.streaming_helpers import drain, jvm_heap_mb

pytestmark = pytest.mark.integration

log = logging.getLogger(__name__)

#: A virtual window of 120 s at 20 events per second gives about 2 400 records; 25 s about 500.
FIRST_WINDOW_S = 120
SECOND_WINDOW_S = 25
MIN_FIRST = 2_000
MIN_SECOND = 400
CONTRACT_HEADERS = {"schema_version", "event_type", "content_type", "producer_id"}


@pytest.fixture(scope="module")
def bronze_kafka() -> Iterator[ApacheKafkaContainer]:
    """A broker of its own.

    Bronze reads the event topics from the beginning, so it must not share them with the tests
    that fill the session broker (and expect it empty).
    """
    with ApacheKafkaContainer() as container:
        yield container


@contextmanager
def _bronze_run(spark: SparkSession, ctx: StreamingContext) -> Iterator[StreamingQuery]:
    """Start Bronze, let the caller drain it with :func:`drain`, and always stop it."""
    query = start_bronze(spark, ctx)
    try:
        yield query
    finally:
        query.stop()


def test_bronze_ingests_every_record_once_and_resumes_after_a_restart(
    spark_s3: SparkSession,
    seaweedfs_container: SeaweedFSContainer,
    s3_settings: S3Settings,
    bronze_kafka: ApacheKafkaContainer,
    tmp_path: Path,
) -> None:
    bucket = f"bronze-{uuid.uuid4().hex[:8]}"
    seaweedfs_container.create_buckets([bucket])
    kafka_bootstrap = bronze_kafka.get_bootstrap_server()
    ctx = StreamingContext(
        settings=StreamingSettings(
            bucket=bucket,
            control_token=SecretStr(uuid.uuid4().hex),
            master="local[2]",
            trigger_seconds=1,
            _env_file=None,
        ),
        kafka=KafkaSettings(bootstrap_servers=kafka_bootstrap, _env_file=None),
        s3=s3_settings,
    )
    uri = ctx.uri(BRONZE_EVENTS)

    ensure_topics(kafka_bootstrap, ALL_TOPICS)
    first = produce_backfill(kafka_bootstrap, tmp_path / "first", window_s=FIRST_WINDOW_S)
    assert first.delivered >= MIN_FIRST
    assert first.failed == 0

    ensure_table(spark_s3, uri, BRONZE_EVENTS)
    assert_compatible(spark_s3, uri)
    with _bronze_run(spark_s3, ctx) as query:
        drain(query, "first run")

    expected = first.delivered
    bronze = spark_s3.read.format("delta").load(uri)
    assert bronze.count() == expected
    assert bronze.filter(F.col("topic").isNull() | F.col("offset").isNull()).count() == 0
    assert bronze.filter(F.col("key").isNull() | (F.length("key") == 0)).count() == 0
    # Only the five event topics: the dead-letter topic is not consumed.
    assert {row.topic for row in bronze.select("topic").distinct().collect()} <= {
        spec.name for spec in TOPICS
    }

    rejected = 0
    for row in bronze.collect():
        assert {header.key for header in row.headers} >= CONTRACT_HEADERS
        try:
            decode_event(bytes(row.value))
        except ContractError:
            rejected += 1
    assert 0 < rejected < expected
    assert_compatible(spark_s3, uri)

    con = duck.connect(s3_settings)
    try:
        assert duck.count_rows(con, uri) == expected
    finally:
        con.close()

    # Restart with the same checkpoint: only the 500 new records may arrive, none twice.
    second = produce_backfill(
        kafka_bootstrap,
        tmp_path / "second",
        window_s=SECOND_WINDOW_S,
        seed=43,
        run_id="itest-restart",
        start=BACKFILL_START + timedelta(hours=1),
    )
    assert second.delivered >= MIN_SECOND
    assert second.failed == 0
    with _bronze_run(spark_s3, ctx) as query:
        drain(query, "restart")

    after = spark_s3.read.format("delta").load(uri)
    total = after.count()
    assert total == expected + second.delivered
    distinct = after.select("topic", "partition", "offset").distinct().count()
    assert distinct == total, f"{total - distinct} records were written twice after the restart"
    heap_used, heap_max = jvm_heap_mb(spark_s3)
    log.info("JVM heap after the test: %d MiB used of %d MiB", heap_used, heap_max)
