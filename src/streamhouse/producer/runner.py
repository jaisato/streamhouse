"""Run the simulator: in real time at a target rate, or as a fast backfill of a past interval.

:func:`run` wires the pieces of the producer package together (network, fleet simulation, fault
injection, emission queue) and hands every record to an
:class:`~streamhouse.producer.sinks.EventSink`. It also keeps the books: each record is counted
when it is handed to the sink and again when the sink reports its fate, and the manifest
receives one entry per record, so that ``produced == delivered + failed`` always holds, whatever
the sink does or fails to do.

Real time. The fleet is simulated up to the current instant on every tick; the records that fell
due are sent. A burst schedule (``RunConfig.burst``) holds records back (multiplier 0) and then
releases them at ``target_eps x multiplier`` with a token bucket. The fleet starts warm (see
``SimulationConfig.warm_start``), in its steady state: the rate is around the nominal one (within
about 5 %) from the first minutes. On reaching the deadline the fleet is advanced to it and what
fell due is sent, so a run of ``duration_s`` sends exactly the records due by its end.

Health. Every ``heartbeat_every_s`` the runner logs one progress line (counters only) and touches
``heartbeat_path``, but only if, since the previous beat, at least one delivery succeeded or nothing
was sent: an idle interval (a burst's hold window) is healthy, while sending for a whole interval
without a single confirmed delivery (Kafka gone) leaves the file stale, so the container healthcheck
turns unhealthy.

Backfill. The interval ``[backfill_from, backfill_to]`` is simulated in chunks of virtual time and
sent as fast as the sink accepts it; the clock is never slept on. The burst is ignored: it shapes
the pace against a real clock, and a backfill has none to hold. The progress line is logged every
``_BACKFILL_LOG_EVERY`` records (checked at the end of each chunk); there is no heartbeat file.

Nothing the runner logs carries a payload, a key or the pepper: counters, the mode, the rate, the
fleet size, ``run_id`` and ``producer_id``.
"""

from __future__ import annotations

import math
import random
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.fs as pafs

from streamhouse.clock import Clock as Clock  # re-exported: they used to live here
from streamhouse.clock import SystemClock as SystemClock
from streamhouse.logging import get_logger
from streamhouse.producer.faults import (
    BurstSchedule,
    EmissionQueue,
    FaultConfig,
    FaultInjector,
    OutgoingRecord,
)
from streamhouse.producer.manifest import ManifestEntry, ManifestWriter
from streamhouse.producer.network import (
    MAX_CHARGE_POINTS_PER_REGION,
    Region,
    build_network,
    charge_points_per_region,
)
from streamhouse.producer.reference import export_reference
from streamhouse.producer.simulator import FleetSimulator, SimulationConfig, size_network_for_rate
from streamhouse.producer.sinks import DeliveryCallback, EventSink
from streamhouse.producer.tariffs import TARIFFS

#: Longest pause of the real-time loop: how long a ``stop`` can go unnoticed.
_TICK_S = 0.25
#: Shortest pause, so that records due microseconds apart do not turn the loop into a spin.
_MIN_PAUSE_S = 0.001
#: Virtual time simulated per step of a backfill.
_BACKFILL_CHUNK = timedelta(seconds=60)
#: Records between two progress lines of a backfill.
_BACKFILL_LOG_EVERY = 50_000
_FAR_FUTURE = datetime.max.replace(tzinfo=UTC)
_CPS_PER_SITE = 4

SinkFactory = Callable[[DeliveryCallback], EventSink]

_log = get_logger(__name__)


class ReferenceExportError(OSError):
    """The reference tables could not be written; the run was aborted before producing."""


@dataclass(frozen=True)
class RunConfig:
    """What to simulate and how.

    ``target_eps`` is the events per second the fleet is sized for (and the pace of a burst);
    ``duration_s`` ends a real-time run (``None``: until stopped). Setting both ``backfill_from``
    and ``backfill_to`` (aware datetimes) selects the backfill, and ``duration_s`` and ``burst``
    are then ignored. ``pepper`` pseudonymises the drivers (UTF-8 bytes of the secret; kept out
    of the ``repr``). ``heartbeat_path`` is written with the current ISO time every
    ``heartbeat_every_s`` seconds of a real-time run (``None`` disables it), but only when, since
    the previous beat, a delivery succeeded or nothing was sent; the container healthcheck reads
    it, so a producer that sends and never gets a delivery confirmed goes unhealthy.
    ``producer_id`` is the origin the events carry. ``sim`` is the pace of the simulation.
    ``reference_uri`` (``None``: no export) is where the run writes the reference tables of its
    network once, before producing (see :mod:`streamhouse.producer.reference`); with
    ``reference_filesystem`` it is the path inside that filesystem, as for the manifest.
    """

    target_eps: float
    duration_s: float | None
    seed: int
    faults: FaultConfig
    burst: BurstSchedule | None
    backfill_from: datetime | None
    backfill_to: datetime | None
    run_id: str
    producer_id: str
    pepper: bytes = field(repr=False)
    sim: SimulationConfig = field(default_factory=SimulationConfig)
    heartbeat_path: Path | None = Path("/tmp/heartbeat")  # noqa: S108 - the container's tmpfs
    heartbeat_every_s: float = 10
    reference_uri: str | None = None
    reference_filesystem: pafs.FileSystem | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if self.target_eps <= 0:
            raise ValueError(f"target_eps must be positive, got {self.target_eps}")
        if self.duration_s is not None and self.duration_s < 0:
            raise ValueError(f"duration_s must not be negative, got {self.duration_s}")
        if self.heartbeat_every_s <= 0:
            raise ValueError(f"heartbeat_every_s must be positive, got {self.heartbeat_every_s}")
        if (self.backfill_from is None) != (self.backfill_to is None):
            raise ValueError("backfill_from and backfill_to must be given together")
        if self.backfill_from is not None and self.backfill_to is not None:
            for name, value in (("from", self.backfill_from), ("to", self.backfill_to)):
                if value.utcoffset() is None:
                    raise ValueError(f"backfill_{name} must be an aware datetime")
            if self.backfill_to < self.backfill_from:
                raise ValueError("backfill_to must not be before backfill_from")


@dataclass(frozen=True, slots=True)
class RunStats:
    """What a run did: records handed to the sink, and how each one ended."""

    produced: int
    delivered: int
    failed: int
    by_fault: dict[str, int] = field(default_factory=dict)


class _Ledger:
    """Counts the records and writes the manifest; ``produced == delivered + failed`` at the end.

    The sink calls :meth:`on_delivery` from the thread that calls ``send``, ``flush`` or
    ``close`` (confluent-kafka serves delivery callbacks from ``poll`` and ``flush``), so no
    locking is needed.
    """

    def __init__(self, run_id: str, manifest: ManifestWriter) -> None:
        self._run_id = run_id
        self._manifest = manifest
        self._in_flight: dict[int, OutgoingRecord] = {}
        self.produced = 0
        self.delivered = 0
        self.failed = 0
        self.by_fault: dict[str, int] = {}

    def sending(self, record: OutgoingRecord) -> None:
        """Count ``record`` as produced and in flight, before it is given to the sink."""
        self.produced += 1
        self.by_fault[record.fault.value] = self.by_fault.get(record.fault.value, 0) + 1
        self._in_flight[id(record)] = record

    def on_delivery(self, record: OutgoingRecord, ok: bool) -> None:
        """Settle ``record``; a second report for the same record is ignored."""
        if self._in_flight.pop(id(record), None) is None:
            return
        self._write(record, ok)
        if ok:
            self.delivered += 1
        else:
            self.failed += 1

    def abandon_in_flight(self) -> None:
        """Settle every record whose fate the sink never reported as not delivered."""
        for record in list(self._in_flight.values()):
            self.on_delivery(record, False)

    @property
    def in_flight(self) -> int:
        """Records handed to the sink whose fate it has not reported yet."""
        return len(self._in_flight)

    def stats(self) -> RunStats:
        return RunStats(self.produced, self.delivered, self.failed, dict(self.by_fault))

    def counters(self) -> dict[str, object]:
        """The counters of the progress line: never a payload, a key or a secret."""
        return {
            "produced": self.produced,
            "delivered": self.delivered,
            "failed": self.failed,
            "in_flight": self.in_flight,
            "by_fault": dict(self.by_fault),
        }

    def _write(self, record: OutgoingRecord, ok: bool) -> None:
        self._manifest.record(
            ManifestEntry(
                self._run_id,
                record.event_id,
                record.event_type,
                record.topic,
                record.fault,
                ok,
                record.emit_at,
            )
        )


def _fleet_shape(config: RunConfig) -> tuple[int, int]:
    """Return the sites and the charge points of the fleet sized for ``config``."""
    cps = size_network_for_rate(config.target_eps, config.sim)
    sites = math.ceil(cps / _CPS_PER_SITE)
    return sites, sites * _CPS_PER_SITE


def charge_points_in_busiest_region(config: RunConfig) -> int:
    """Return how many charge points the fleet of ``config`` puts in its most populated region.

    Above :data:`~streamhouse.producer.network.MAX_CHARGE_POINTS_PER_REGION` the network cannot
    be built, so callers check this before running. When the fleet is so large that some region
    exceeds the maximum whatever the draw, the even share (a lower bound) is returned instead of
    drawing every site.
    """
    sites, cps = _fleet_shape(config)
    if cps > len(Region) * MAX_CHARGE_POINTS_PER_REGION:
        return math.ceil(cps / len(Region))
    return max(charge_points_per_region(config.seed, sites, _CPS_PER_SITE).values())


class RunSource:
    """The fleet, the fault injector and the emission queue of one run.

    :func:`build_source` makes the one :func:`run` uses, so a test can replay what a run sends.
    """

    def __init__(self, config: RunConfig, start: datetime) -> None:
        sites, cps = _fleet_shape(config)
        network = build_network(config.seed, sites, _CPS_PER_SITE, max(500, 10 * cps))
        self.network = network
        self.charge_points = len(network.charge_points)
        # Two generators: changing the fault settings never changes the fleet.
        self._fleet = FleetSimulator(
            network, config.sim, random.Random(config.seed), start, config.pepper
        )
        self._injector = FaultInjector(
            config.faults, random.Random(config.seed * 1_000_003 + 1), config.producer_id
        )
        self.queue = EmissionQueue()

    def advance(self, until: datetime) -> None:
        """Simulate up to ``until`` and queue the records of the events."""
        self.queue.push(self._injector.apply(self._fleet.advance(until)))


def build_source(config: RunConfig, start: datetime) -> RunSource:
    """Return the fleet, injector and queue that :func:`run` builds for ``config`` at ``start``."""
    return RunSource(config, start)


class _Beat:
    """The heartbeat file and the progress line of a real-time run, every ``heartbeat_every_s``.

    The file is written only when, since the previous beat, a delivery succeeded or nothing was
    sent; the first beat (nothing sent yet) always writes it.
    """

    def __init__(self, config: RunConfig, ledger: _Ledger, start: datetime) -> None:
        self._path = config.heartbeat_path
        self._every = timedelta(seconds=config.heartbeat_every_s)
        self._ledger = ledger
        self._next = start
        self._produced = ledger.produced
        self._delivered = ledger.delivered

    def maybe(self, now: datetime, queued: int) -> None:
        """Beat if one is due at ``now``; ``queued`` is the depth of the emission queue."""
        if now < self._next:
            return
        ledger = self._ledger
        healthy = ledger.delivered > self._delivered or ledger.produced == self._produced
        if self._path is not None and healthy:
            self._path.write_text(now.isoformat(), encoding="utf-8")
        _log.info("producer_progress", **ledger.counters(), queued=queued)
        self._produced, self._delivered = ledger.produced, ledger.delivered
        while self._next <= now:  # after a stall, the next beat is the next one ahead
            self._next += self._every


def _emit(
    records: Iterable[OutgoingRecord], sink: EventSink, ledger: _Ledger, stop: threading.Event
) -> None:
    """Give ``records`` to the sink, counting each one first; stop at once when asked to."""
    for record in records:
        if stop.is_set():
            return
        ledger.sending(record)
        sink.send(record)


def _export_reference(config: RunConfig, source: RunSource) -> None:
    """Write the reference tables of the network once, if asked; a failure aborts the run."""
    if config.reference_uri is None:
        return
    try:
        paths = export_reference(
            source.network,
            tuple(TARIFFS.values()),
            config.reference_uri,
            config.reference_filesystem,
        )
    except OSError as error:
        raise ReferenceExportError(
            f"no se pudo exportar la referencia a {config.reference_uri}: {error}"
        ) from error
    _log.info("reference_exported", paths=paths)


def _started(config: RunConfig, source: RunSource, mode: str) -> None:
    _log.info(
        "producer_started",
        mode=mode,
        target_eps=config.target_eps,
        charge_points=source.charge_points,
        run_id=config.run_id,
        producer_id=config.producer_id,
    )


def _run_real_time(
    config: RunConfig, sink: EventSink, ledger: _Ledger, clock: Clock, stop: threading.Event
) -> None:
    start = clock.now()
    source = build_source(config, start)
    _export_reference(config, source)
    _started(config, source, "real_time")
    deadline = None if config.duration_s is None else start + timedelta(seconds=config.duration_s)
    beat = _Beat(config, ledger, start)
    last = start
    tokens = 0.0
    while not stop.is_set():
        now = clock.now()
        # The last tick stops at the deadline: what fell due by then is still sent.
        final = False
        if deadline is not None and now >= deadline:
            now, final = deadline, True
        beat.maybe(now, len(source.queue))
        source.advance(now)

        multiplier = 1.0 if config.burst is None else config.burst.multiplier_at(now)
        elapsed_s = (now - last).total_seconds()
        last = now
        if multiplier == 0.0:
            tokens = 0.0  # devices offline: the queue retains everything
            due: list[OutgoingRecord] = []
        elif multiplier == 1.0:
            tokens = 0.0
            due = source.queue.pop_due(now)
        else:
            # Token bucket at the scaled rate; it never holds more than one second's worth.
            rate = config.target_eps * multiplier
            tokens = min(tokens + rate * elapsed_s, rate)
            due = source.queue.pop_due(now, limit=int(tokens))
            tokens -= len(due)
        _emit(due, sink, ledger, stop)
        if final:
            break

        pause = _TICK_S
        next_due = source.queue.next_due()
        if multiplier != 0.0 and next_due is not None and next_due > now:
            pause = min(pause, (next_due - now).total_seconds())
        pause = max(pause, _MIN_PAUSE_S)
        if deadline is not None:
            pause = min(pause, (deadline - now).total_seconds())
        clock.sleep(pause)


def _run_backfill(
    config: RunConfig, sink: EventSink, ledger: _Ledger, stop: threading.Event
) -> None:
    assert config.backfill_from is not None  # noqa: S101
    assert config.backfill_to is not None  # noqa: S101
    source = build_source(config, config.backfill_from)
    _export_reference(config, source)
    _started(config, source, "backfill")
    logged = 0
    t = config.backfill_from
    while t < config.backfill_to and not stop.is_set():
        t = min(t + _BACKFILL_CHUNK, config.backfill_to)
        source.advance(t)
        _emit(source.queue.pop_due(t), sink, ledger, stop)
        if ledger.produced - logged >= _BACKFILL_LOG_EVERY:
            _log.info("producer_progress", **ledger.counters(), queued=len(source.queue))
            logged = ledger.produced
    # What is left (late records, due after the interval) goes out in emission order.
    _emit(source.queue.pop_due(_FAR_FUTURE), sink, ledger, stop)


def run(
    config: RunConfig,
    sink_factory: SinkFactory,
    manifest: ManifestWriter,
    clock: Clock,
    stop: threading.Event,
) -> RunStats:
    """Run the simulator until the duration elapses, the backfill ends or ``stop`` is set.

    The sink is built by ``sink_factory`` from the delivery callback of this run, because the
    callback is what keeps the books and writes the manifest: the sink reports each record's fate
    to it. ``stop`` is honoured within one tick; records still queued at that moment are dropped
    (they were never produced).

    Shutdown always runs, also when the loop or the sink raises: the sink is closed (its close
    flushes once, bounded to 30 s), every record whose delivery was never reported is counted as
    failed and written to the manifest as not delivered, the manifest is closed and one last line
    logs the final counters.
    """
    ledger = _Ledger(config.run_id, manifest)
    sink = sink_factory(ledger.on_delivery)
    try:
        if config.backfill_from is None:
            _run_real_time(config, sink, ledger, clock, stop)
        else:
            _run_backfill(config, sink, ledger, stop)
    finally:
        try:
            sink.close()
        finally:
            ledger.abandon_in_flight()
            manifest.close()
            _log.info("producer_stopped", **ledger.counters())
    return ledger.stats()
