"""The simulator's producer against a real broker: topics, delivery, headers and manifest.

The unit tests drive the runner with a memory sink; this makes sure the real idempotent producer,
the topics ``topics init`` creates and the manifest agree on what was sent: every record the
manifest calls delivered is in Kafka, once per copy, and every malformed value is one the
contract rejects.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.dataset as ds
import pytest
from confluent_kafka import Consumer, Message

from streamhouse.contracts.serde import ContractError, decode_event
from streamhouse.contracts.topics import ALL_TOPICS, key_for
from streamhouse.ops.topics import ensure_topics
from streamhouse.producer.faults import FaultConfig, FaultKind
from streamhouse.producer.manifest import ManifestWriter
from streamhouse.producer.runner import RunConfig, SystemClock, run
from streamhouse.producer.sinks import DeliveryCallback, EventSink, KafkaSink, kafka_producer_config

pytestmark = pytest.mark.integration

#: Virtual window of the backfill: 20 events per second for two minutes, about 2 400 records.
TARGET_EPS = 20
WINDOW_S = 120
MIN_RECORDS = 2_000
CONSUME_TIMEOUT_S = 45.0
PEPPER = "-".join(["pepper", "de", "prueba", "solo", "para", "tests"]).encode()


def test_ensure_topics_creates_the_six_topics_and_a_second_call_creates_none(
    kafka_bootstrap: str,
) -> None:
    first = ensure_topics(kafka_bootstrap, ALL_TOPICS)
    second = ensure_topics(kafka_bootstrap, ALL_TOPICS)

    assert len(ALL_TOPICS) == 6
    assert sorted(first) == sorted(spec.name for spec in ALL_TOPICS)
    assert second == []


def _consume_everything(bootstrap: str, expected: int) -> list[Message]:
    """Read the six topics from the beginning with a fresh group until ``expected`` messages."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"test-producer-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    messages: list[Message] = []
    deadline = time.monotonic() + CONSUME_TIMEOUT_S
    try:
        consumer.subscribe([spec.name for spec in ALL_TOPICS])
        while len(messages) < expected and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            assert message.error() is None, message.error()
            messages.append(message)
        if len(messages) < expected:
            pytest.fail(
                f"solo se leyeron {len(messages)} de {expected} mensajes en {CONSUME_TIMEOUT_S:g} s"
            )
        # A short extra wait would expose messages beyond the delivered ones.
        extra = consumer.poll(2.0)
        if extra is not None and extra.error() is None:
            messages.append(extra)
    finally:
        consumer.close()
    return messages


def test_a_backfill_lands_in_kafka_exactly_as_the_manifest_says(
    kafka_bootstrap: str, tmp_path: Path
) -> None:
    ensure_topics(kafka_bootstrap, ALL_TOPICS)
    start = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    config = RunConfig(
        target_eps=TARGET_EPS,
        duration_s=None,
        seed=42,
        faults=FaultConfig(),
        burst=None,
        backfill_from=start,
        backfill_to=start + timedelta(seconds=WINDOW_S),
        run_id="itest",
        producer_id="test",
        pepper=PEPPER,
    )

    def sink_factory(on_delivery: DeliveryCallback) -> EventSink:
        return KafkaSink(kafka_producer_config(kafka_bootstrap, "test"), on_delivery)

    manifest_dir = tmp_path / "manifest"
    stats = run(
        config,
        sink_factory,
        ManifestWriter("itest", str(manifest_dir)),
        SystemClock(),
        threading.Event(),
    )

    assert stats.produced >= MIN_RECORDS
    assert stats.produced == stats.delivered + stats.failed
    assert stats.failed == 0

    messages = _consume_everything(kafka_bootstrap, stats.delivered)
    assert len(messages) == stats.delivered

    consumed_ids: Counter[str] = Counter()
    rejected = 0
    for message in messages:
        headers = {name: value for name, value in message.headers() or []}
        assert headers["content_type"] == b"application/json"
        assert headers["producer_id"] == b"test"
        assert {"schema_version", "event_type"} <= headers.keys()
        value = message.value()
        assert value is not None
        try:
            event = decode_event(value)
        except ContractError:
            rejected += 1
            continue
        assert message.key() == key_for(event)
        assert headers["event_type"] == event.event_type.value.encode()
        assert headers["schema_version"] == event.schema_version.encode()
        consumed_ids[str(event.event_id)] += 1

    table = ds.dataset(manifest_dir / "itest", format="parquet").to_table()
    rows = table.to_pylist()
    assert len(rows) == stats.produced
    assert sum(row["delivered"] for row in rows) == len(messages)
    malformed = [row for row in rows if row["fault"] == FaultKind.MALFORMED.value]
    assert rejected == len(malformed) > 0
    # A malformed value no longer says its id: the others are compared one by one, copies included.
    manifest_ids = Counter(
        row["event_id"]
        for row in rows
        if row["delivered"] and row["fault"] != FaultKind.MALFORMED.value
    )
    assert manifest_ids == consumed_ids
    assert any(count == 2 for count in consumed_ids.values()), "no hubo duplicados"
