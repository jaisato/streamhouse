"""Publish a deterministic batch of events with the real producer, for the tests that need data."""

from __future__ import annotations

import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path

from streamhouse.producer.faults import FaultConfig
from streamhouse.producer.manifest import ManifestWriter
from streamhouse.producer.runner import RunConfig, RunStats, SystemClock, run
from streamhouse.producer.sinks import DeliveryCallback, EventSink, KafkaSink, kafka_producer_config

#: Events per second of the virtual clock: a window of ``w`` seconds yields about ``20 * w``.
TARGET_EPS = 20
PEPPER = "-".join(["pepper", "de", "prueba", "solo", "para", "tests"]).encode()
#: Six hours ago. The Kafka timestamp of each record is its emission time, which bounds the start
#: on both sides: records older than the shortest topic retention (two days, heartbeats) are
#: deleted by the broker, and records stamped more than 1 h ahead are rejected (Kafka 4's
#: ``message.timestamp.after.max.ms``; the sink clamps to now, see ``KafkaSink.send``). Six hours
#: keep a window plus its VERY_LATE tail (up to 3 h) in the past, so nothing here is clamped.
BACKFILL_START = datetime.now(UTC) - timedelta(hours=6)


def produce_backfill(
    bootstrap: str,
    manifest_dir: Path,
    *,
    window_s: int,
    seed: int = 42,
    run_id: str = "itest",
    start: datetime = BACKFILL_START,
) -> RunStats:
    """Publish a backfill of ``window_s`` virtual seconds to ``bootstrap`` and wait for delivery.

    The seed fixes the events, the faults (malformed values and duplicates among them) and the
    window; no burst schedule is used.
    """
    config = RunConfig(
        target_eps=TARGET_EPS,
        duration_s=None,
        seed=seed,
        faults=FaultConfig(burst=None),
        burst=None,
        backfill_from=start,
        backfill_to=start + timedelta(seconds=window_s),
        run_id=run_id,
        producer_id="test",
        pepper=PEPPER,
    )

    def sink_factory(on_delivery: DeliveryCallback) -> EventSink:
        return KafkaSink(kafka_producer_config(bootstrap, "test"), on_delivery)

    return run(
        config,
        sink_factory,
        ManifestWriter(run_id, str(manifest_dir)),
        SystemClock(),
        threading.Event(),
    )
