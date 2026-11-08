"""Fault injection between the simulator and the Kafka sink.

:class:`FaultInjector` turns contract events into :class:`OutgoingRecord` (encoded bytes, topic,
key, headers and the instant to send them) and perturbs a configurable share of them the way real
chargers misbehave: late, reordered, duplicated, malformed, with a wrong clock or with odd values.
:class:`EmissionQueue` holds the records until their ``emit_at`` and :class:`BurstSchedule` shapes
the pace of the runner. The defaults and their rationale are in ADR-0004; ``config/faults.yaml``
overrides them.

**How a record is drawn.** Each event gets exactly one :class:`FaultKind`, from a single uniform
draw ``u`` laid over consecutive intervals in the order of precedence ``MALFORMED > DUPLICATE >
VERY_LATE > LATE > OUT_OF_ORDER > CLOCK_SKEW > POWER_OUTLIER > SOC_NULL > NONE``. An interval is as
wide as its rate, so the kinds are exclusive and every rate is reproduced as configured over the
events it applies to: ``POWER_OUTLIER`` and ``SOC_NULL`` only exist for ``MeterValues`` and their
rates are measured over those; the rest apply to every event type. ``CLOCK_SKEW`` is a property of
the device, not of the draw: whether a charge point runs five minutes ahead is decided with the RNG
the first time its id is seen and remembered, and the records of such a device that no higher
fault claimed carry that tag (and take the place of the two value faults). The gaussian jitter of
the clock is added to every record whatever its tag.

Timing is relative to the instant the event really happened, so ``NONE`` records leave at their
``event_time`` and a skewed ``event_time`` can lie ahead of ``emit_at``: that is the fault. All
randomness comes from the injected ``random.Random``, so a seed reproduces the same records however
the events are split into :meth:`FaultInjector.apply` calls.
"""

import heapq
import json
import math
import random
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, fields, replace
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

from streamhouse.contracts.events import Event, MeterValues, SessionEnded
from streamhouse.contracts.headers import build_headers
from streamhouse.contracts.serde import encode_event
from streamhouse.contracts.topics import key_for, topic_for

#: What a malformed record claims as its ``schema_version``: a major that no reader understands.
_UNSUPPORTED_VERSION = "9.0"
#: What a malformed record claims as its ``event_type``: a real OCPP message outside the contract.
_UNKNOWN_EVENT_TYPE = "BootNotification"
#: Envelope fields whose removal is a validation error (not an unknown event type or version).
_REMOVABLE_FIELDS = ("charge_point_id", "event_id", "event_time", "produced_at", "payload")
_MAX_POWER_W = 400_000.0
_OUTLIER_FACTOR = (1.5, 3.0)


class FaultKind(StrEnum):
    """What the injector did to a record; ``NONE`` for an untouched one."""

    NONE = "NONE"
    LATE = "LATE"
    VERY_LATE = "VERY_LATE"
    OUT_OF_ORDER = "OUT_OF_ORDER"
    DUPLICATE = "DUPLICATE"
    MALFORMED = "MALFORMED"
    CLOCK_SKEW = "CLOCK_SKEW"
    SOC_NULL = "SOC_NULL"
    POWER_OUTLIER = "POWER_OUTLIER"


def _number(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number, got {value!r}")
    return float(value)


def _positive(name: str, value: object) -> None:
    if _number(name, value) <= 0:
        raise ValueError(f"{name} must be positive, got {value!r}")


@dataclass(frozen=True)
class BurstSchedule:
    """A periodic reconnection storm: devices hold their records and then send them in a burst.

    In every cycle of ``every_s`` seconds, aligned to the Unix epoch, the multiplier of the emission
    rate is ``multiplier`` during the first ``duration_s`` seconds (the burst), ``0.0`` during the
    ``duration_s x (multiplier - 1)`` seconds before the burst (devices offline, records held) and
    ``1.0`` the rest of the time. What is held is exactly what the burst sends beyond the normal
    pace, so the mean rate is unchanged, and no ``event_time`` ever lies in the future. The
    multiplier is at least 1 (a burst never slows the pace down).
    """

    every_s: int = 600
    duration_s: int = 30
    multiplier: float = 10

    def __post_init__(self) -> None:
        for name in ("every_s", "duration_s", "multiplier"):
            _positive(name, getattr(self, name))
        if self.multiplier < 1:
            raise ValueError(f"multiplier must be at least 1, got {self.multiplier!r}")
        if self.duration_s * self.multiplier > self.every_s:
            raise ValueError(
                "duration_s x multiplier must not exceed every_s, got "
                f"{self.duration_s} x {self.multiplier} > {self.every_s}"
            )

    def multiplier_at(self, t: datetime) -> float:
        """Return the factor of the emission rate at ``t``: ``0.0``, ``1.0`` or ``multiplier``.

        ``t`` must be aware: a naive instant would be read in the local time zone.
        """
        if t.utcoffset() is None:
            raise ValueError("multiplier_at needs an aware datetime")
        phase = t.timestamp() % self.every_s
        if phase < self.duration_s:
            return float(self.multiplier)
        if phase >= self.every_s - self.duration_s * (self.multiplier - 1):
            return 0.0
        return 1.0


_RATES = (
    "malformed_rate",
    "duplicate_rate",
    "very_late_rate",
    "late_rate",
    "out_of_order_rate",
    "power_outlier_rate",
    "soc_null_rate",
)
_BURST_KEYS = ("enabled", "every_s", "duration_s", "multiplier")


@dataclass(frozen=True)
class FaultConfig:
    """Rates and sizes of the faults; the defaults are the ones documented in ADR-0004.

    Rates are probabilities in ``[0, 1]`` over the events the fault applies to, and the ones of a
    ``MeterValues`` must add up to at most 1. Delays are ``(min, max)`` pairs in seconds.
    ``skew_sigma_s`` is the standard deviation of the jitter of every record's clock, and
    ``skew_device_share`` the share of charge points that run ``skew_device_offset_s`` ahead.
    ``burst`` is the pace schedule for the runner, or ``None`` for none.
    """

    late_rate: float = 0.02
    late_delay_s: tuple[float, float] = (60, 1800)
    very_late_rate: float = 0.003
    very_late_delay_s: tuple[float, float] = (3600, 10800)
    out_of_order_rate: float = 0.05
    out_of_order_max_s: float = 60
    duplicate_rate: float = 0.01
    duplicate_max_delay_s: float = 5
    malformed_rate: float = 0.005
    skew_sigma_s: float = 2
    skew_device_share: float = 0.005
    skew_device_offset_s: float = 300
    soc_null_rate: float = 0.30
    power_outlier_rate: float = 0.001
    burst: BurstSchedule | None = BurstSchedule()

    def __post_init__(self) -> None:
        for name in (*_RATES, "skew_device_share"):
            if not 0 <= _number(name, getattr(self, name)) <= 1:
                raise ValueError(f"{name} must be in [0, 1], got {getattr(self, name)!r}")
        total = sum(getattr(self, name) for name in _RATES)
        if total > 1:
            raise ValueError(f"{', '.join(_RATES)} add up to {total:.4f}, more than 1")
        for name in ("late_delay_s", "very_late_delay_s"):
            low, high = self._pair(name)
            if low < 0 or high < low:
                raise ValueError(
                    f"{name} must be (min, max) with 0 <= min <= max, got {(low, high)}"
                )
        for name in ("out_of_order_max_s", "duplicate_max_delay_s", "skew_sigma_s"):
            if _number(name, getattr(self, name)) < 0:
                raise ValueError(f"{name} must not be negative, got {getattr(self, name)!r}")
        _number("skew_device_offset_s", self.skew_device_offset_s)

    def _pair(self, name: str) -> tuple[float, float]:
        value = getattr(self, name)
        if not isinstance(value, tuple) or len(value) != 2:
            raise ValueError(f"{name} must be a (min, max) pair, got {value!r}")
        return _number(name, value[0]), _number(name, value[1])

    @classmethod
    def from_yaml(cls, path: str | Path) -> "FaultConfig":
        """Read the overrides of the defaults from a YAML mapping.

        Only the keys present change; an unknown key, here or in ``burst``, is a ``ValueError`` that
        names it. A ``burst`` section (``enabled``, ``every_s``, ``duration_s``, ``multiplier``)
        overrides the default schedule, or removes it with ``enabled: false`` (or ``burst: null``).
        """
        # Imported here, defensively: importing this module needs no PyYAML (the ``producer``
        # extra), which the Spark image lacks. The reconciler no longer imports it (its fault
        # name comes from ``contracts.enums``), but nothing else should break on that import.
        import yaml

        with Path(path).open(encoding="utf-8") as handle:
            document = yaml.safe_load(handle)
        if document is None:
            document = {}
        if not isinstance(document, Mapping):
            raise ValueError(f"{path}: the faults file must be a mapping of settings")
        allowed = {f.name for f in fields(cls)}
        unknown = sorted(str(key) for key in document if key not in allowed)
        if unknown:
            raise ValueError(f"{path}: unknown fault setting(s): {', '.join(unknown)}")
        values: dict[str, Any] = {
            key: tuple(value) if isinstance(value, list) else value
            for key, value in document.items()
            if key != "burst"
        }
        if "burst" in document:
            values["burst"] = _burst_from(document["burst"])
        return cls(**values)


def _burst_from(section: object) -> BurstSchedule | None:
    if section is None:  # ``burst: null``: no schedule, like ``enabled: false``
        return None
    if not isinstance(section, Mapping):
        raise ValueError("burst must be a mapping of settings")
    unknown = sorted(str(key) for key in section if key not in _BURST_KEYS)
    if unknown:
        raise ValueError(f"unknown burst setting(s): {', '.join(unknown)}")
    enabled = section.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ValueError("burst.enabled must be true or false")
    if not enabled:
        return None
    return BurstSchedule(**{key: value for key, value in section.items() if key != "enabled"})


@dataclass(frozen=True, slots=True)
class OutgoingRecord:
    """A message ready for the sink: bytes, routing, headers and when to send it.

    ``event_id`` and ``event_type`` are those of the source event, also for a malformed value that
    no longer says them, so a manifest can be reconciled with what the dead-letter topic receives.
    ``emit_at`` is an aware UTC instant.
    """

    topic: str
    key: bytes
    value: bytes
    headers: Sequence[tuple[str, bytes]]
    event_id: UUID | None
    event_type: str | None
    fault: FaultKind
    emit_at: datetime


class FaultInjector:
    """Encodes events as records and perturbs a configured share of them, deterministically."""

    def __init__(self, config: FaultConfig, rng: random.Random, producer_id: str) -> None:
        self._config, self._rng, self._producer_id = config, rng, producer_id
        self._skewed: dict[str, bool] = {}
        c = config
        # Consecutive intervals of the draw, in the order of precedence. The skew slot (decided per
        # device) sits between the two groups.
        timing = (
            (FaultKind.MALFORMED, c.malformed_rate),
            (FaultKind.DUPLICATE, c.duplicate_rate),
            (FaultKind.VERY_LATE, c.very_late_rate),
            (FaultKind.LATE, c.late_rate),
            (FaultKind.OUT_OF_ORDER, c.out_of_order_rate),
        )
        values = (
            (FaultKind.POWER_OUTLIER, c.power_outlier_rate),
            (FaultKind.SOC_NULL, c.soc_null_rate),
        )
        self._event_cuts = _cumulative(timing, 0.0)
        self._value_cuts = _cumulative(values, self._event_cuts[-1][0])

    def apply(self, events: Iterable[Event]) -> list[OutgoingRecord]:
        """Return the records of ``events``, in order, each duplicate right after its original.

        Emission times derive from the events' own times, so splitting a run into batches never
        changes the result.
        """
        records: list[OutgoingRecord] = []
        for event in events:
            records.extend(self._records_for(event))
        return records

    def _records_for(self, event: Event) -> list[OutgoingRecord]:
        c, rng = self._config, self._rng
        skewed = self._is_skewed(event.charge_point_id)
        kind = self._draw_kind(event, skewed)
        shift = timedelta(
            seconds=rng.gauss(0, c.skew_sigma_s) + (c.skew_device_offset_s if skewed else 0)
        )
        emit_at = event.event_time
        updates: dict[str, Any] = {"event_time": event.event_time + shift}
        payload: dict[str, Any] = {}
        if isinstance(event, SessionEnded):
            payload["started_at"] = event.payload.started_at + shift
        if kind is FaultKind.LATE or kind is FaultKind.VERY_LATE:
            low, high = c.late_delay_s if kind is FaultKind.LATE else c.very_late_delay_s
            emit_at += timedelta(seconds=rng.uniform(low, high))
            updates["produced_at"] = emit_at  # the device sends when it reconnects
        elif kind is FaultKind.OUT_OF_ORDER:
            emit_at += timedelta(seconds=rng.uniform(0, c.out_of_order_max_s))
        elif kind is FaultKind.POWER_OUTLIER and isinstance(event, MeterValues):
            factor = rng.uniform(*_OUTLIER_FACTOR)
            payload["power_w"] = min(_MAX_POWER_W, event.payload.power_w * factor)
        elif kind is FaultKind.SOC_NULL:
            payload["soc_pct"] = None
        if payload:
            updates["payload"] = event.payload.model_copy(update=payload)
        sent = event.model_copy(update=updates)
        value, headers = encode_event(sent), build_headers(sent, self._producer_id)
        if kind is FaultKind.MALFORMED:
            value, headers = self._corrupt(value, sent, headers)
        record = OutgoingRecord(
            topic=topic_for(event.event_type).name,
            key=key_for(event),
            value=value,
            headers=tuple(headers),
            event_id=event.event_id,
            event_type=event.event_type.value,
            fault=FaultKind.NONE if kind is FaultKind.DUPLICATE else kind,
            emit_at=emit_at,
        )
        if kind is not FaultKind.DUPLICATE:
            return [record]
        delay = timedelta(seconds=rng.uniform(0, c.duplicate_max_delay_s))
        return [record, replace(record, fault=FaultKind.DUPLICATE, emit_at=emit_at + delay)]

    def _is_skewed(self, charge_point_id: str) -> bool:
        if charge_point_id not in self._skewed:
            self._skewed[charge_point_id] = self._rng.random() < self._config.skew_device_share
        return self._skewed[charge_point_id]

    def _draw_kind(self, event: Event, skewed: bool) -> FaultKind:
        u = self._rng.random()
        for cut, kind in self._event_cuts:
            if u < cut:
                return kind
        if skewed:
            return FaultKind.CLOCK_SKEW
        if isinstance(event, MeterValues):
            for cut, kind in self._value_cuts:
                if u < cut:
                    return kind
        return FaultKind.NONE

    def _corrupt(
        self, value: bytes, sent: Event, headers: list[tuple[str, bytes]]
    ) -> tuple[bytes, list[tuple[str, bytes]]]:
        """Break ``value`` in one of five ways and return it with the ``headers`` it should carry.

        The five variants are chosen uniformly, one per :class:`ContractErrorReason` the
        dead-letter topic records (two for ``VALIDATION_FAILED``): truncated JSON
        (``INVALID_JSON``), a required field removed and a field of the wrong JSON type (both
        ``VALIDATION_FAILED``), a ``schema_version`` of ``"9.0"`` (``UNSUPPORTED_SCHEMA_VERSION``)
        and an ``event_type`` of ``"BootNotification"`` (``UNKNOWN_EVENT_TYPE``). The headers
        repeat what the body claims, so the last two say ``9.0`` and ``BootNotification``.
        """
        rng = self._rng
        variant = rng.randrange(5)
        if variant == 0:
            # A proper prefix of a JSON object never closes it, so it never parses.
            return value[: rng.randint(1, len(value) - 1)], headers
        document = json.loads(value)
        if variant == 1:
            del document[rng.choice(_REMOVABLE_FIELDS)]
        elif variant == 2:
            target = rng.choice(("event_time", "charge_point_id", "meter_wh"))
            if target == "event_time":
                document["event_time"] = int(sent.event_time.timestamp())
            elif target == "charge_point_id" or not isinstance(sent, MeterValues):
                document["charge_point_id"] = 42
            else:
                document["payload"]["meter_wh"] = str(sent.payload.meter_wh)
        elif variant == 3:
            document["schema_version"] = _UNSUPPORTED_VERSION
            headers = _with_header(headers, "schema_version", _UNSUPPORTED_VERSION)
        else:
            document["event_type"] = _UNKNOWN_EVENT_TYPE
            headers = _with_header(headers, "event_type", _UNKNOWN_EVENT_TYPE)
        return json.dumps(document, separators=(",", ":")).encode("utf-8"), headers


def _with_header(headers: list[tuple[str, bytes]], name: str, text: str) -> list[tuple[str, bytes]]:
    """Return ``headers`` with the value of ``name`` replaced by the UTF-8 bytes of ``text``."""
    return [(key, text.encode("utf-8") if key == name else value) for key, value in headers]


def _cumulative(
    rates: Sequence[tuple[FaultKind, float]], start: float
) -> tuple[tuple[float, FaultKind], ...]:
    """Return ``(upper bound, kind)`` pairs: consecutive intervals as wide as the rates."""
    cuts: list[tuple[float, FaultKind]] = []
    edge = start
    for kind, rate in rates:
        edge += rate
        cuts.append((edge, kind))
    return tuple(cuts)


class EmissionQueue:
    """Holds records until their ``emit_at``; equal times leave in insertion order."""

    def __init__(self) -> None:
        self._heap: list[tuple[datetime, int, OutgoingRecord]] = []
        self._seq = 0

    def __len__(self) -> int:
        return len(self._heap)

    def push(self, records: Iterable[OutgoingRecord]) -> None:
        """Add ``records``."""
        for record in records:
            self._seq += 1
            heapq.heappush(self._heap, (record.emit_at, self._seq, record))

    def pop_due(self, now: datetime, limit: int | None = None) -> list[OutgoingRecord]:
        """Remove and return the records due at ``now``, oldest first.

        With ``limit``, at most that many leave (the oldest by ``emit_at``) and the rest stay.
        """
        due: list[OutgoingRecord] = []
        while self._heap and self._heap[0][0] <= now and (limit is None or len(due) < limit):
            due.append(heapq.heappop(self._heap)[2])
        return due

    def next_due(self) -> datetime | None:
        """Return the earliest ``emit_at`` in the queue, or ``None`` if it is empty."""
        return self._heap[0][0] if self._heap else None
