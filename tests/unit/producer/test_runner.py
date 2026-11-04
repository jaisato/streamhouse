"""The producer runner against a fake clock and in-memory sinks: no Kafka, S3 or real waiting."""

from __future__ import annotations

import threading
from collections import Counter
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import pyarrow.parquet as pq
import pytest

from streamhouse.producer.faults import BurstSchedule, FaultConfig, FaultKind, OutgoingRecord
from streamhouse.producer.manifest import ManifestWriter
from streamhouse.producer.runner import Clock, RunConfig, RunStats, SystemClock, run
from streamhouse.producer.simulator import SimulationConfig
from streamhouse.producer.sinks import DeliveryCallback, EventSink, MemorySink

# 2026-01-01T00:00:00Z is a multiple of every burst cycle used below (100 s).
START = datetime(2026, 1, 1, tzinfo=UTC)
PEPPER = bytes(range(32))
# A fleet that reaches its steady state within about a minute (the default one needs an hour of
# simulated time, because sessions last 45 minutes): sized for 100 ev/s it yields about 98 ev/s.
FAST_FLEET = SimulationConfig(
    meter_interval_s=10,
    heartbeat_interval_s=20,
    arrivals_per_connector_hour=360,
    mean_session_min=1,
)


class FakeClock:
    """A clock that moves only when the runner sleeps; ``on_sleep`` can observe or interfere."""

    def __init__(self, start: datetime = START) -> None:
        self._now = start
        self.sleeps: list[float] = []
        self.on_sleep: Callable[[FakeClock], None] | None = None

    def now(self) -> datetime:
        return self._now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self._now += timedelta(seconds=seconds)
        if self.on_sleep is not None:
            self.on_sleep(self)


class TimedSink(MemorySink):
    """A MemorySink that remembers when (by the fake clock) each record was sent."""

    def __init__(
        self,
        clock: FakeClock,
        on_delivery: DeliveryCallback | None,
        fail_when: Callable[[OutgoingRecord], bool] | None = None,
    ) -> None:
        super().__init__(on_delivery, fail_when)
        self._clock = clock
        self.sent_at: list[datetime] = []

    def send(self, record: OutgoingRecord) -> None:
        self.sent_at.append(self._clock.now())
        super().send(record)


def _config(**overrides: object) -> RunConfig:
    values: dict[str, object] = {
        "target_eps": 100.0,
        "duration_s": 10.0,
        "seed": 42,
        "faults": FaultConfig(burst=None),
        "burst": None,
        "backfill_from": None,
        "backfill_to": None,
        "run_id": "run-1",
        "producer_id": "test-simulator",
        "pepper": PEPPER,
        "sim": FAST_FLEET,
        "heartbeat_path": None,
    }
    values.update(overrides)
    return RunConfig(**values)  # type: ignore[arg-type]


def _manifest(tmp_path: Path) -> ManifestWriter:
    return ManifestWriter("run-1", str(tmp_path / "manifests"))


def _entries(tmp_path: Path) -> list[dict[str, object]]:
    directory = tmp_path / "manifests" / "run-1"
    if not directory.exists():
        return []
    rows: list[dict[str, object]] = []
    for part in sorted(directory.glob("part-*.parquet")):
        rows.extend(pq.read_table(part).to_pylist())
    return rows


def _go(
    tmp_path: Path,
    config: RunConfig,
    clock: FakeClock | None = None,
    stop: threading.Event | None = None,
) -> tuple[RunStats, TimedSink, FakeClock]:
    clock = clock or FakeClock()
    sinks: list[TimedSink] = []

    def factory(on_delivery: DeliveryCallback) -> EventSink:
        sinks.append(TimedSink(clock, on_delivery))
        return sinks[0]

    stats = run(config, factory, _manifest(tmp_path), clock, stop or threading.Event())
    return stats, sinks[0], clock


def _assert_consistent(stats: RunStats, sink: MemorySink, tmp_path: Path) -> None:
    assert stats.produced == len(sink.records)
    assert stats.produced == stats.delivered + stats.failed
    assert sum(stats.by_fault.values()) == stats.produced
    assert len(_entries(tmp_path)) == stats.produced


# --- real time ---------------------------------------------------------------------------------


def test_a_warm_fleet_sized_for_100_events_per_second_produces_about_6000_in_a_minute(
    tmp_path: Path,
) -> None:
    stats, sink, _ = _go(tmp_path, _config(duration_s=120))

    # The first minute is the fleet's cold start (sessions still ramping up); measure the second.
    window = [
        t
        for t in sink.sent_at
        if START + timedelta(seconds=60) <= t < START + timedelta(seconds=120)
    ]
    assert 5400 <= len(window) <= 6600, len(window)
    _assert_consistent(stats, sink, tmp_path)
    assert stats.failed == 0


def test_the_run_is_deterministic_for_a_seed(tmp_path: Path) -> None:
    first = _go(tmp_path / "a", _config())[1].records
    second = _go(tmp_path / "b", _config())[1].records

    assert [(r.topic, r.key, r.value, r.emit_at) for r in first] == [
        (r.topic, r.key, r.value, r.emit_at) for r in second
    ]


def test_every_record_is_sent_when_due_and_never_before(tmp_path: Path) -> None:
    _, sink, _ = _go(tmp_path, _config(faults=FaultConfig(burst=None, late_rate=0.2)))

    assert all(
        sent >= record.emit_at for sent, record in zip(sink.sent_at, sink.records, strict=True)
    )


def test_by_fault_counts_what_the_injector_produced(tmp_path: Path) -> None:
    faults = FaultConfig(burst=None, duplicate_rate=0.1, malformed_rate=0.05)

    stats, sink, _ = _go(tmp_path, _config(faults=faults))

    assert stats.by_fault == dict(Counter(r.fault.value for r in sink.records))
    assert stats.by_fault[FaultKind.DUPLICATE.value] > 0


def test_duration_zero_returns_at_once_with_an_empty_closed_manifest(tmp_path: Path) -> None:
    stats, sink, clock = _go(tmp_path, _config(duration_s=0))

    assert stats == RunStats(produced=0, delivered=0, failed=0, by_fault={})
    assert sink.records == []
    assert clock.sleeps == []


def test_a_stop_set_before_the_first_tick_produces_nothing(tmp_path: Path) -> None:
    stop = threading.Event()
    stop.set()

    stats, sink, clock = _go(tmp_path, _config(duration_s=None), stop=stop)

    assert stats.produced == 0
    assert sink.records == []
    assert clock.sleeps == []


def test_stop_set_while_sleeping_cuts_the_run_cleanly(tmp_path: Path) -> None:
    clock = FakeClock()
    stop = threading.Event()

    def stop_after_five_seconds(c: FakeClock) -> None:
        if c.now() >= START + timedelta(seconds=5):
            stop.set()

    clock.on_sleep = stop_after_five_seconds

    stats, sink, _ = _go(tmp_path, _config(duration_s=None), clock=clock, stop=stop)

    assert 5 <= (clock.now() - START).total_seconds() < 5.5  # honoured within one tick
    assert stats.produced > 0
    _assert_consistent(stats, sink, tmp_path)


def test_the_loop_sleeps_instead_of_spinning(tmp_path: Path) -> None:
    _, _, clock = _go(tmp_path, _config(duration_s=10))

    assert clock.sleeps
    assert all(0 < pause <= 0.25 for pause in clock.sleeps)


def test_the_run_ends_when_the_duration_has_elapsed(tmp_path: Path) -> None:
    _, _, clock = _go(tmp_path, _config(duration_s=10))

    assert timedelta(seconds=10) <= clock.now() - START < timedelta(seconds=10.5)


# --- delivery accounting and shutdown ------------------------------------------------------------


def test_records_whose_delivery_is_never_confirmed_are_closed_as_not_delivered(
    tmp_path: Path,
) -> None:
    sinks: list[MemorySink] = []

    def silent(_on_delivery: DeliveryCallback) -> EventSink:
        sinks.append(MemorySink())  # never calls the callback
        return sinks[0]

    config = _config(duration_s=5)
    stats = run(config, silent, _manifest(tmp_path), FakeClock(), threading.Event())

    assert stats.produced == len(sinks[0].records) > 0
    assert stats.delivered == 0
    assert stats.failed == stats.produced
    entries = _entries(tmp_path)
    assert len(entries) == stats.produced
    assert not any(entry["delivered"] for entry in entries)


def test_failed_deliveries_are_counted_and_written_as_not_delivered(tmp_path: Path) -> None:
    def failing(on_delivery: DeliveryCallback) -> EventSink:
        return MemorySink(on_delivery, fail_when=lambda r: r.topic == "ev.telemetry.heartbeat")

    stats = run(_config(duration_s=5), failing, _manifest(tmp_path), FakeClock(), threading.Event())

    entries = _entries(tmp_path)
    assert stats.failed == sum(1 for e in entries if not e["delivered"]) > 0
    assert stats.delivered == sum(1 for e in entries if e["delivered"]) > 0
    assert stats.produced == stats.delivered + stats.failed
    assert {e["topic"] for e in entries if not e["delivered"]} == {"ev.telemetry.heartbeat"}


def test_the_manifest_entry_describes_the_record(tmp_path: Path) -> None:
    stats, sink, _ = _go(tmp_path, _config(duration_s=5))

    by_id = {r.event_id: r for r in sink.records if r.fault is FaultKind.NONE and r.event_id}
    entries = [e for e in _entries(tmp_path) if e["fault"] == FaultKind.NONE.value]
    assert entries
    for entry in entries:
        record = by_id[UUID(str(entry["event_id"]))]
        assert entry["run_id"] == "run-1"
        assert entry["event_type"] == record.event_type
        assert entry["topic"] == record.topic
        assert entry["emitted_at"] == record.emit_at
        assert entry["delivered"] is True
    assert stats.produced > 0


def test_a_delivery_reported_twice_is_counted_once(tmp_path: Path) -> None:
    class Twice(MemorySink):
        def send(self, record: OutgoingRecord) -> None:
            super().send(record)
            if self._on_delivery is not None:
                self._on_delivery(record, False)

    stats = run(
        _config(duration_s=3),
        lambda cb: Twice(cb),
        _manifest(tmp_path),
        FakeClock(),
        threading.Event(),
    )

    assert stats.failed == 0
    assert stats.produced == stats.delivered
    assert len(_entries(tmp_path)) == stats.produced


class SpySink(MemorySink):
    """Records the order of flush/close and what the manifest held at that moment."""

    def __init__(self, on_delivery: DeliveryCallback, calls: list[str], pending: int = 0) -> None:
        super().__init__(on_delivery)
        self.calls = calls
        self.pending = pending
        self.flush_timeout: float | None = None

    def flush(self, timeout_s: float) -> int:
        self.calls.append("flush")
        self.flush_timeout = timeout_s
        return self.pending

    def close(self) -> None:
        self.calls.append("close")


def test_shutdown_flushes_with_a_bound_then_closes_the_sink_then_the_manifest(
    tmp_path: Path,
) -> None:
    calls: list[str] = []
    sinks: list[SpySink] = []

    class SpyManifest(ManifestWriter):
        def close(self) -> list[str]:
            calls.append("manifest.close")
            return super().close()

    def factory(on_delivery: DeliveryCallback) -> EventSink:
        sinks.append(SpySink(on_delivery, calls))
        return sinks[0]

    manifest = SpyManifest("run-1", str(tmp_path / "manifests"))
    run(_config(duration_s=2), factory, manifest, FakeClock(), threading.Event())

    assert calls == ["flush", "close", "manifest.close"]
    assert sinks[0].flush_timeout is not None
    assert 0 < sinks[0].flush_timeout <= 60


def test_an_error_from_the_sink_still_closes_everything_and_accounts_the_record(
    tmp_path: Path,
) -> None:
    class Exploding(MemorySink):
        def send(self, record: OutgoingRecord) -> None:
            if len(self.records) == 3:
                raise BufferError("local queue full")
            super().send(record)

    sinks: list[Exploding] = []

    def factory(cb: DeliveryCallback) -> EventSink:
        sinks.append(Exploding(cb))
        return sinks[0]

    with pytest.raises(BufferError):
        run(_config(duration_s=10), factory, _manifest(tmp_path), FakeClock(), threading.Event())

    entries = _entries(tmp_path)
    assert len(entries) == 4  # three delivered, and the one that could not be sent
    assert [e["delivered"] for e in entries] == [True, True, True, False]


# --- the heartbeat file --------------------------------------------------------------------------


def test_the_heartbeat_file_is_refreshed_every_interval(tmp_path: Path) -> None:
    heartbeat = tmp_path / "heartbeat"
    clock = FakeClock()
    seen: list[str] = []
    clock.on_sleep = lambda _c: seen.append(heartbeat.read_text())

    _go(
        tmp_path,
        _config(duration_s=25, heartbeat_path=heartbeat, heartbeat_every_s=10),
        clock=clock,
    )

    stamps = [datetime.fromisoformat(text) for text in dict.fromkeys(seen)]
    assert [(t - START).total_seconds() for t in stamps][:3] == pytest.approx([0, 10, 20], abs=0.3)
    assert all(t.tzinfo is not None for t in stamps)


def test_no_heartbeat_file_is_written_without_a_path(tmp_path: Path) -> None:
    _go(tmp_path, _config(duration_s=3, heartbeat_path=None))

    assert not (tmp_path / "heartbeat").exists()


# --- bursts --------------------------------------------------------------------------------------

BURST = BurstSchedule(every_s=100, duration_s=10, multiplier=5)  # 0.0 in [60, 100), x5 in [0, 10)


def test_while_the_multiplier_is_zero_nothing_is_emitted_and_the_queue_retains(
    tmp_path: Path,
) -> None:
    # Start inside the silent phase [60, 100); run 60 s: 40 s of silence, then the burst.
    config = _config(duration_s=60, burst=BURST)
    clock = FakeClock(START + timedelta(seconds=60))

    stats, sink, _ = _go(tmp_path, config, clock=clock)

    silent = [t for t in sink.sent_at if t < START + timedelta(seconds=100)]
    burst = [
        t
        for t in sink.sent_at
        if START + timedelta(seconds=100) <= t < START + timedelta(seconds=110)
    ]
    assert silent == []
    # What was held (about 40 s of the fleet) leaves in the burst, at 100 x 5 = 500 per second.
    assert len(burst) > 1000
    assert len(burst) <= 100 * 5 * 10 + 100 * 5  # the bucket never holds more than one second
    assert stats.produced == len(sink.records)


def test_the_burst_drains_no_faster_than_the_scaled_rate(tmp_path: Path) -> None:
    clock = FakeClock(START + timedelta(seconds=60))
    _, sink, _ = _go(tmp_path, _config(duration_s=45, burst=BURST), clock=clock)

    per_second = Counter(int((t - START).total_seconds()) for t in sink.sent_at)
    in_burst = [count for second, count in per_second.items() if 100 <= second < 110]
    assert in_burst
    assert max(in_burst) <= 100 * 5 + 100 * 5  # one second's worth of tokens plus one tick


def test_outside_the_burst_everything_due_is_sent_without_a_cap(tmp_path: Path) -> None:
    clock = FakeClock(START + timedelta(seconds=20))  # phase 20 of 100: multiplier 1.0
    stats, sink, _ = _go(tmp_path, _config(duration_s=30, burst=BURST), clock=clock)

    assert stats.produced > 0
    assert all(
        sent - record.emit_at < timedelta(seconds=0.3)
        for sent, record in zip(sink.sent_at, sink.records, strict=True)
    )


# --- backfill ------------------------------------------------------------------------------------


def _backfill(hours: float = 1) -> RunConfig:
    return _config(
        duration_s=None,
        backfill_from=START,
        backfill_to=START + timedelta(hours=hours),
        faults=FaultConfig(burst=BurstSchedule()),  # the burst is ignored in backfill
        burst=BurstSchedule(),
        target_eps=20.0,
    )


def test_a_backfill_of_an_hour_finishes_without_sleeping(tmp_path: Path) -> None:
    stats, sink, clock = _go(tmp_path, _backfill())

    assert clock.sleeps == []
    assert stats.produced > 1000
    _assert_consistent(stats, sink, tmp_path)
    assert stats.failed == 0


def test_a_backfill_emits_in_order_and_includes_the_late_records(tmp_path: Path) -> None:
    faults = FaultConfig(burst=None, very_late_rate=0.01, late_rate=0.05)
    config = replace(_backfill(), faults=faults, burst=None)

    _, sink, _ = _go(tmp_path, config)

    late = [r for r in sink.records if r.fault in (FaultKind.LATE, FaultKind.VERY_LATE)]
    assert late
    # Late records may be due after the end of the interval; they are still sent, at the end.
    assert max(r.emit_at for r in late) > START + timedelta(hours=1)
    emitted = [r.emit_at for r in sink.records]
    assert emitted == sorted(emitted)


def test_a_backfill_over_an_empty_interval_produces_nothing(tmp_path: Path) -> None:
    config = replace(_backfill(), backfill_to=START)

    stats, sink, clock = _go(tmp_path, config)

    assert stats == RunStats(produced=0, delivered=0, failed=0, by_fault={})
    assert sink.records == []
    assert clock.sleeps == []


def test_a_stop_during_a_backfill_ends_it_early_and_consistently(tmp_path: Path) -> None:
    stop = threading.Event()
    config = _backfill()

    def stopping(on_delivery: DeliveryCallback) -> EventSink:
        class StopAfter(MemorySink):
            def send(self, record: OutgoingRecord) -> None:
                super().send(record)
                if len(self.records) >= 50:
                    stop.set()

        return StopAfter(on_delivery)

    stats = run(config, stopping, _manifest(tmp_path), FakeClock(), stop)

    assert 50 <= stats.produced < 1000
    assert stats.produced == stats.delivered + stats.failed
    assert len(_entries(tmp_path)) == stats.produced


# --- configuration -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "overrides",
    [
        {"backfill_from": START},
        {"backfill_to": START},
        {"backfill_from": START + timedelta(hours=1), "backfill_to": START},
        {"backfill_from": datetime(2026, 1, 1), "backfill_to": START},
        {"target_eps": 0.0},
        {"duration_s": -1.0},
        {"heartbeat_every_s": 0.0},
    ],
    ids=[
        "only_from",
        "only_to",
        "to_before_from",
        "naive_datetime",
        "zero_rate",
        "negative_duration",
        "zero_heartbeat",
    ],
)
def test_invalid_run_configurations_are_rejected(overrides: dict[str, object]) -> None:
    with pytest.raises(ValueError, match=r"\w"):
        _config(**overrides)


def test_the_system_clock_is_aware_utc_and_sleeps_for_real(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []
    monkeypatch.setattr("streamhouse.producer.runner.time.sleep", slept.append)
    clock: Clock = SystemClock()

    assert clock.now().tzinfo is UTC
    assert abs((datetime.now(UTC) - clock.now()).total_seconds()) < 5
    clock.sleep(0.5)
    assert slept == [0.5]
