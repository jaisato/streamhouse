"""Silver against real Kafka, SeaweedFS and local Spark: the manifest, the tables and the DLQ agree.

A backfill goes through Bronze and then Silver, and every table is compared with the manifest the
producer wrote. Silver is forced to read all of Bronze in ONE micro-batch
(``silver_max_files_per_trigger`` above the number of files), which makes the expectations exact:
the first micro-batch runs with no watermark, so nothing is late, and the dedup state starts
empty, so every duplicate collapses into its first copy. The watermark itself cannot be exercised
deterministically here: Bronze writes one file per topic and micro-batch, and a backfill produced
in one go would move the watermark with whichever topic's file came first. The semantics
across micro-batches (duplicates in a later batch, events older than the watermark) are pinned
in ``tests/unit/streaming/silver/test_query.py`` by
``test_duplicates_collapse_and_events_older_than_the_watermark_drop_across_micro_batches``.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow.dataset as ds
import pytest
from confluent_kafka import Consumer, Message
from pydantic import SecretStr
from pyspark.sql import SparkSession

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
from streamhouse.contracts.serde import ContractErrorReason
from streamhouse.contracts.topics import ALL_TOPICS, DLQ_TOPIC
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.reconcile import reconcile
from streamhouse.lakehouse.specs import (
    KNOWN_TABLES,
    SILVER_BY_TYPE,
    SILVER_METER_VALUES,
    SILVER_QUARANTINE,
)
from streamhouse.lakehouse.tables import assert_compatible, ensure_table
from streamhouse.ops.topics import ensure_topics
from streamhouse.producer.faults import FaultKind
from streamhouse.producer.sinks import epoch_ms
from streamhouse.streaming.bronze import start_bronze
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.silver.query import DLQ_REASON_HEADER, DLQ_SOURCE_HEADER, start_silver
from tests.integration.containers import ApacheKafkaContainer, SeaweedFSContainer
from tests.integration.producing import produce_backfill
from tests.integration.streaming_helpers import drain, jvm_heap_mb

pytestmark = pytest.mark.integration

log = logging.getLogger(__name__)

#: A virtual window of 180 s at 20 events per second gives about 3 600 records.
WINDOW_S = 180
MIN_RECORDS = 3_000
#: Far more than the Bronze files of one backfill: Silver reads them in one micro-batch.
ALL_FILES = 10_000
DLQ_TIMEOUT_S = 60.0


@pytest.fixture(scope="module")
def silver_kafka() -> Iterator[ApacheKafkaContainer]:
    """A broker of its own: Bronze reads the event topics from the beginning, and Silver's DLQ
    must hold only what this test rejects."""
    with ApacheKafkaContainer() as container:
        yield container


def _consume_dlq(bootstrap: str, expected: int) -> list[Message]:
    """Read ``ev.dlq`` from the beginning until ``expected`` messages, then once more briefly."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"test-silver-dlq-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    messages: list[Message] = []
    deadline = time.monotonic() + DLQ_TIMEOUT_S
    try:
        consumer.subscribe([DLQ_TOPIC.name])
        while len(messages) < expected and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            assert message.error() is None, message.error()
            messages.append(message)
        # A short extra wait would expose records beyond the expected ones.
        extra = consumer.poll(2.0)
        if extra is not None and extra.error() is None:
            messages.append(extra)
    finally:
        consumer.close()
    return messages


def test_silver_matches_the_manifest_and_the_dlq_matches_the_quarantine(
    spark_s3: SparkSession,
    seaweedfs_container: SeaweedFSContainer,
    s3_settings: S3Settings,
    silver_kafka: ApacheKafkaContainer,
    tmp_path: Path,
) -> None:
    bucket = f"silver-{uuid.uuid4().hex[:8]}"
    seaweedfs_container.create_buckets([bucket])
    kafka_bootstrap = silver_kafka.get_bootstrap_server()
    ctx = StreamingContext(
        settings=StreamingSettings(
            bucket=bucket,
            control_token=SecretStr(uuid.uuid4().hex),
            master="local[2]",
            trigger_seconds=1,
            silver_max_files_per_trigger=ALL_FILES,
            _env_file=None,
        ),
        kafka=KafkaSettings(bootstrap_servers=kafka_bootstrap, _env_file=None),
        s3=s3_settings,
    )

    ensure_topics(kafka_bootstrap, ALL_TOPICS)
    stats = produce_backfill(kafka_bootstrap, tmp_path / "manifest", window_s=WINDOW_S)
    assert stats.delivered >= MIN_RECORDS
    assert stats.failed == 0
    for spec in KNOWN_TABLES:
        ensure_table(spark_s3, ctx.uri(spec), spec)

    bronze = start_bronze(spark_s3, ctx)
    try:
        drain(bronze, "backfill")
    finally:
        bronze.stop()
    silver = start_silver(spark_s3, ctx)
    try:
        drain(silver, "backfill")
    finally:
        silver.stop()

    with_rows = [p for p in silver.recentProgress if p["numInputRows"] > 0]
    assert len(with_rows) == 1, "Silver must read all of Bronze in one micro-batch"
    assert with_rows[0]["numInputRows"] == stats.delivered

    manifest = ds.dataset(tmp_path / "manifest" / "itest", format="parquet").to_table()
    delivered = [row for row in manifest.to_pylist() if row["delivered"]]
    assert len(delivered) == stats.delivered
    emitted: defaultdict[str, list[int]] = defaultdict(list)
    for row in delivered:
        if row["fault"] != FaultKind.MALFORMED.value:
            emitted[str(row["event_id"])].append(epoch_ms(row["emitted_at"]))
    assert any(len(copies) == 2 for copies in emitted.values()), "the backfill had no duplicate"

    for event_type, spec in SILVER_BY_TYPE.items():
        table = spark_s3.read.format("delta").load(ctx.uri(spec))
        rows: list[dict[str, Any]] = (
            table.select("event_id", "kafka_timestamp").toArrow().to_pylist()
        )
        ids = [row["event_id"] for row in rows]
        expected_ids = {
            str(row["event_id"])
            for row in delivered
            if row["event_type"] == event_type.value and row["fault"] != FaultKind.MALFORMED.value
        }
        assert set(ids) == expected_ids, event_type
        assert len(ids) == len(set(ids)), f"{spec.name}: an event_id appears twice"
        # The Kafka timestamp is the emission time (a duplicate's copy is a few seconds later,
        # and either copy may be the one kept).
        for row in rows:
            assert epoch_ms(row["kafka_timestamp"]) in emitted[row["event_id"]], row["event_id"]

    malformed = sum(row["fault"] == FaultKind.MALFORMED.value for row in delivered)
    quarantine = spark_s3.read.format("delta").load(ctx.uri(SILVER_QUARANTINE))
    quarantined = {
        (
            row["key"],
            row["value"],
            row["reason"],
            f"{row['topic']}/{row['partition']}/{row['offset']}",
        )
        for row in quarantine.select("key", "value", "reason", "topic", "partition", "offset")
        .toArrow()
        .to_pylist()
    }
    assert quarantine.count() == len(quarantined) == malformed > 0
    reasons = {reason for _, _, reason, _ in quarantined}
    # Seed 42 yields 18 malformed records with all four reasons (VALIDATION_FAILED 9,
    # UNSUPPORTED_SCHEMA_VERSION 4, INVALID_JSON 3, UNKNOWN_EVENT_TYPE 2), whatever the start.
    assert reasons
    assert reasons <= {reason.value for reason in ContractErrorReason}
    assert reasons == {reason.value for reason in ContractErrorReason}

    messages = _consume_dlq(kafka_bootstrap, malformed)
    assert len(messages) == malformed
    dead_letters = set()
    for message in messages:
        headers = dict(message.headers() or [])
        key = message.key()
        value = message.value()
        assert key is not None
        assert value is not None
        assert DLQ_REASON_HEADER in headers
        assert DLQ_SOURCE_HEADER in headers
        source = headers[DLQ_SOURCE_HEADER].decode()
        dead_letters.add((key.decode(), value, headers[DLQ_REASON_HEADER].decode(), source))
    assert dead_letters == quarantined

    for spec in KNOWN_TABLES:
        assert_compatible(spark_s3, ctx.uri(spec))
    con = duck.connect(s3_settings)
    try:
        for spec in (SILVER_METER_VALUES, SILVER_QUARANTINE):
            spark_count = spark_s3.read.format("delta").load(ctx.uri(spec)).count()
            assert duck.count_rows(con, ctx.uri(spec)) == spark_count, spec.name
        # The reconciler (DuckDB, no Spark) agrees with the exact comparisons above.
        uris = {event_type.value: ctx.uri(spec) for event_type, spec in SILVER_BY_TYPE.items()}
        uris["quarantine"] = ctx.uri(SILVER_QUARANTINE)
        reconciled = reconcile(con, str(tmp_path / "manifest"), "itest", uris, producer_id="test")
        assert reconciled.ok, reconciled.render()
        assert reconciled.missing == []
        assert reconciled.duplicated == []
        assert reconciled.pending_late == 0
        assert reconciled.quarantined_expected == malformed
        assert reconciled.quarantined_found == reconciled.quarantined_expected
        assert sum(reconciled.expected_by_type.values()) == len(emitted)
        assert reconciled.found_by_type == reconciled.expected_by_type
    finally:
        con.close()
    heap_used, heap_max = jvm_heap_mb(spark_s3)
    log.info("JVM heap after the test: %d MiB used of %d MiB", heap_used, heap_max)
