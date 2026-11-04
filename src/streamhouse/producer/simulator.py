"""Deterministic simulation of a charging network: sessions, telemetry, heartbeats and payments.

The simulator is a discrete-event engine: a heap of pending transitions ordered by time, so the cost
of :meth:`FleetSimulator.advance` grows with the events it produces and not with the fleet size. All
randomness comes from the injected ``random.Random`` (event ids included), so a seed reproduces the
same events however the time axis is split into ``advance`` calls.

Lifecycle of a connector, which starts ``Available``: an arrival after an exponential gap, then
``Preparing``; a few seconds later ``SessionStarted`` and ``Charging``; ``MeterValues`` every
``meter_interval_s``; ``SessionEnded`` and ``Finishing``; ``Available`` 10-40 s later. The
``PaymentReceipt`` is issued by the billing backend 5-60 s after ``SessionEnded``, scheduled
independently of the ``Available`` transition: it may come before or after it. Per session it is
always strictly after ``SessionEnded`` and the last of its events. The next arrival is drawn when
the connector becomes ``Available`` again, so a connector is busy ``S / (S + A)`` of the time (S the
session and A the mean gap), not ``S / A``.

Warm start (``warm_start``, on by default): a fleet that begins empty needs about an hour to reach
its nominal rate, so at ``start`` each connector is already mid-session with probability
``S / (S + A)``, the occupancy model of :func:`size_network_for_rate`. Such a session began up to
its length before ``start``: its ``SessionStarted`` is never emitted, and its ``SessionEnded``
carries the true earlier ``started_at``. With ``warm_start=False`` every connector starts idle.

Defaults that the configuration does not expose:

* Session length is log-normal (sigma 0.5) around ``mean_session_min``, bounded to 5-240 minutes; DC
  sessions use 40 % of the mean, since a fast charger refills in minutes.
* A driver arrives from their home region 80 % of the time (and from anywhere otherwise), so each
  region's traffic is mostly local, which the Art. 10 representativeness report relies on.
* Preparing lasts 5-45 s, Finishing 10-40 s and the receipt follows the end by 5-60 s.
* Heartbeats go every ``heartbeat_interval_s`` +- 1 s, each charge point with its own random phase.
* Stop reasons are 90 % ``EVDisconnected`` and ``Local``; payments are 96 % ``CAPTURED``.
"""

import heapq
import math
import random
import statistics
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, TypedDict
from uuid import UUID

from streamhouse.contracts.enums import (
    ChargePointErrorCode,
    ChargePointStatus,
    EventType,
    PaymentMethod,
    PaymentStatus,
    StopReason,
)
from streamhouse.contracts.events import (
    SCHEMA_VERSION,
    Event,
    Heartbeat,
    HeartbeatPayload,
    MeterValues,
    MeterValuesPayload,
    PaymentReceipt,
    PaymentReceiptPayload,
    SessionEnded,
    SessionEndedPayload,
    SessionStarted,
    SessionStartedPayload,
    StatusNotification,
    StatusNotificationPayload,
)
from streamhouse.producer.network import (
    MODELS,
    ChargePoint,
    ChargePointModel,
    Driver,
    Network,
    Region,
)
from streamhouse.producer.pseudonym import PEPPER_VERSION, pseudonymize
from streamhouse.producer.tariffs import TARIFFS, price_session

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_HOME_AFFINITY = 0.8
_PREPARING_S = (5.0, 45.0)
_FINISHING_S = (10.0, 40.0)
_RECEIPT_S = (5.0, 60.0)
_MIN_SESSION_MIN, _MAX_SESSION_MIN = 5.0, 240.0
_DC_SESSION_FACTOR = 0.4
_SESSION_SIGMA = 0.5
_MAX_POWER_W = 400_000.0
_MAX_CURRENT_A = 600.0
_AC_VOLTAGE_V = 230.0
_DC_TAPER_FROM_SOC = 80.0
_DC_MIN_TAPER = 0.2
_DRAW_TRIES = 8
_WARM_STEPS = 12
#: Events of one session besides its meter readings: Preparing, Started, Charging, Ended,
#: Finishing, Available and the receipt.
_SESSION_EVENTS = 7

_STOP_REASONS = (
    (StopReason.EVDisconnected, 70),
    (StopReason.Local, 20),
    (StopReason.Remote, 5),
    (StopReason.DeAuthorized, 2),
    (StopReason.PowerLoss, 1),
    (StopReason.EmergencyStop, 1),
    (StopReason.Other, 1),
)
_PAYMENT_METHODS = (
    (PaymentMethod.CARD, 40),
    (PaymentMethod.APP_WALLET, 35),
    (PaymentMethod.RFID_CONTRACT, 25),
)
_PAYMENT_STATUSES = (
    (PaymentStatus.CAPTURED, 96),
    (PaymentStatus.FAILED, 3),
    (PaymentStatus.REFUNDED, 1),
)

(_ARRIVAL, _START, _METER, _END, _AVAILABLE, _RECEIPT, _HEARTBEAT) = range(7)


@dataclass(frozen=True)
class SimulationConfig:
    """Pace of the simulation; every value must be positive and finite."""

    meter_interval_s: int = 10
    heartbeat_interval_s: int = 60
    arrivals_per_connector_hour: float = 0.8
    mean_session_min: float = 45
    warm_start: bool = True

    def __post_init__(self) -> None:
        for name, value in vars(self).items():
            if name != "warm_start" and not (math.isfinite(value) and value > 0):
                raise ValueError(f"{name} must be positive and finite, got {value}")


class _Common(TypedDict):
    event_id: UUID
    schema_version: str
    event_time: datetime
    produced_at: datetime
    charge_point_id: str


@dataclass(eq=False)
class _Session:
    cp: ChargePoint
    connector: int
    driver: Driver
    pseudo_id: str
    session_id: UUID
    capacity_kwh: float
    accept: float
    soc: float
    start_s: float = 0.0
    end_s: float = 0.0
    last_s: float = 0.0
    energy_wh: float = 0.0
    power_w: float = 0.0
    meter_start_wh: int = 0
    meter_stop_wh: int = 0
    stop_reason: StopReason = StopReason.EVDisconnected
    key: tuple[str, int] = field(init=False)

    def __post_init__(self) -> None:
        self.key = (self.cp.charge_point_id, self.connector)


def _weighted[T](rng: random.Random, options: tuple[tuple[T, int], ...]) -> T:
    return rng.choices([o for o, _ in options], [w for _, w in options])[0]


def _mean_session_s(config: SimulationConfig, model: ChargePointModel) -> float:
    factor = _DC_SESSION_FACTOR if model.current == "DC" else 1.0
    return config.mean_session_min * factor * 60


def _cp_event_rate(config: SimulationConfig, model: ChargePointModel) -> float:
    """Steady-state events per second of one charge point of ``model``."""
    session_s = _mean_session_s(config, model)
    cycle_s = (
        3600 / config.arrivals_per_connector_hour
        + statistics.fmean(_PREPARING_S)
        + session_s
        + statistics.fmean(_FINISHING_S)
    )
    meters = max(0.0, session_s / config.meter_interval_s - 0.5)  # ticks strictly inside a session
    return 1 / config.heartbeat_interval_s + model.connectors * (_SESSION_EVENTS + meters) / cycle_s


def size_network_for_rate(target_eps: float, config: SimulationConfig) -> int:
    """Return how many charge points produce at least ``target_eps`` events/s, as few as possible.

    It is the analytic steady-state rate of this simulator (heartbeats, meter readings of busy
    connectors and the per-session events) for the mix of ``MODELS`` that ``build_network`` draws.
    A cold start ramps up over about one connector cycle, so measure after that.
    """
    if target_eps <= 0:
        raise ValueError(f"target_eps must be positive, got {target_eps}")
    per_cp = statistics.fmean(_cp_event_rate(config, m) for m in MODELS)
    return max(1, math.ceil(target_eps / per_cp))


class FleetSimulator:
    """Generates the events of a fleet in time order, on demand, from a seeded RNG."""

    def __init__(
        self,
        network: Network,
        config: SimulationConfig,
        rng: random.Random,
        start: datetime,
        pepper: bytes,
    ) -> None:
        if start.utcoffset() is None:
            raise ValueError("start must be an aware datetime")
        self._network, self._config, self._rng = network, config, rng
        self._start = start.astimezone(UTC)
        self._now = self._start
        self._pepper = pepper
        self._heap: list[tuple[float, int, int, object]] = []
        self._seq = 0
        self._busy: set[str] = set()
        self._pseudonyms = {d.id_tag: pseudonymize(d.id_tag, pepper) for d in network.drivers}
        self._by_region: dict[Region, tuple[Driver, ...]] = {
            region: tuple(d for d in network.drivers if d.home_region == region)
            for region in {d.home_region for d in network.drivers}
        }
        self._meter_wh: dict[tuple[str, int], int] = {}
        self._handlers: tuple[Callable[[float, Any], list[Event]], ...] = (
            self._arrival, self._begin, self._meter, self._end, self._available, self._receipt,
            self._heartbeat,
        )  # fmt: skip
        hb = config.heartbeat_interval_s
        for cp in network.charge_points:
            self._push(rng.uniform(0, hb), _HEARTBEAT, cp)
            for connector in range(1, cp.model.connectors + 1):
                self._meter_wh[(cp.charge_point_id, connector)] = rng.randrange(5_000_000)
                if not (config.warm_start and self._seed_warm_session(cp, connector)):
                    self._schedule_arrival(0.0, (cp, connector))

    def advance(self, until: datetime) -> list[Event]:
        """Return the events with ``event_time`` in ``(previous until, until]``, in time order.

        ``until`` must be aware, like the start: a naive instant would be read as local time.
        """
        if until.utcoffset() is None:
            raise ValueError("until must be an aware datetime")
        until = until.astimezone(UTC)
        if until <= self._now:
            return []
        horizon = (until - self._start).total_seconds()
        events: list[Event] = []
        while self._heap and self._heap[0][0] <= horizon:
            t, _, kind, arg = heapq.heappop(self._heap)
            events.extend(self._handlers[kind](t, arg))
        self._now = until
        return events

    # --- scheduling and shared helpers ---------------------------------------------------------

    def _push(self, t: float, kind: int, arg: object) -> None:
        self._seq += 1
        heapq.heappush(self._heap, (t, self._seq, kind, arg))

    def _schedule_arrival(self, t: float, target: tuple[ChargePoint, int]) -> None:
        gap = self._rng.expovariate(self._config.arrivals_per_connector_hour / 3600)
        self._push(t + gap, _ARRIVAL, target)

    def _at(self, t: float) -> datetime:
        return self._start + timedelta(seconds=t)

    def _uuid7(self, at: datetime) -> UUID:
        ms = (at - _EPOCH) // timedelta(milliseconds=1)
        rand_a, rand_b = self._rng.getrandbits(12), self._rng.getrandbits(62)
        return UUID(int=(ms << 80) | (0x7 << 76) | (rand_a << 64) | (0b10 << 62) | rand_b)

    def _common(self, t: float, cp: ChargePoint) -> _Common:
        at = self._at(t)
        return {
            "event_id": self._uuid7(at),
            "schema_version": SCHEMA_VERSION,
            "event_time": at,
            "produced_at": at,
            "charge_point_id": cp.charge_point_id,
        }

    def _status(
        self, t: float, cp: ChargePoint, connector: int, status: ChargePointStatus
    ) -> Event:
        return StatusNotification(
            **self._common(t, cp),
            event_type=EventType.StatusNotification,
            connector_id=connector,
            payload=StatusNotificationPayload(
                status=status, error_code=ChargePointErrorCode.NoError
            ),
        )

    def _pick_driver(self, region: Region) -> Driver | None:
        """Draw a driver without an active session, preferring ``region`` (home affinity)."""
        local = self._by_region.get(region, ())
        pool = local if local and self._rng.random() < _HOME_AFFINITY else self._network.drivers
        for _ in range(_DRAW_TRIES):
            driver = self._rng.choice(pool) if pool else None
            if driver is None or driver.id_tag not in self._busy:
                return driver
        free = [d for d in self._network.drivers if d.id_tag not in self._busy]
        return self._rng.choice(free) if free else None

    # --- physics -------------------------------------------------------------------------------

    def _power_w(self, s: _Session) -> float:
        """Power the car draws now: DC tapers above 80 % SoC (down to 20 %), AC stays flat."""
        cap = min(s.cp.model.max_power_kw * 1000, _MAX_POWER_W)
        taper = 1.0
        if s.cp.model.current == "DC" and s.soc > _DC_TAPER_FROM_SOC:
            slope = (s.soc - _DC_TAPER_FROM_SOC) / (100 - _DC_TAPER_FROM_SOC)
            taper = max(_DC_MIN_TAPER, 1 - slope * (1 - _DC_MIN_TAPER))
        power = cap * s.accept * taper * self._rng.uniform(0.97, 1.0)
        return min(power, self._voltage_v(s) * _MAX_CURRENT_A)

    @staticmethod
    def _voltage_v(s: _Session) -> float:
        """DC pack voltage grows with SoC (360-740 V); AC is 230 V per phase."""
        return 360 + 3.8 * s.soc if s.cp.model.current == "DC" else _AC_VOLTAGE_V

    def _integrate(self, s: _Session, t: float) -> None:
        """Move the session to ``t``: add the energy of the last step and raise the SoC."""
        s.energy_wh += s.power_w * (t - s.last_s) / 3600
        s.soc = min(100.0, s.soc + s.power_w * (t - s.last_s) / 3600 / (s.capacity_kwh * 10))
        s.last_s = t
        self._meter_wh[s.key] = s.meter_start_wh + int(s.energy_wh)
        s.power_w = self._power_w(s)

    def _reading(self, t: float, s: _Session) -> Event:
        # DC is one circuit; AC is single-phase up to 7.4 kW and three-phase above.
        phases = 3 if s.cp.model.current == "AC" and s.cp.model.max_power_kw > 7.4 else 1
        voltage = self._voltage_v(s)
        power = round(s.power_w, 1)
        current = power / voltage / phases
        temperature = 20 + 30 * power / (s.cp.model.max_power_kw * 1000) + self._rng.gauss(0, 1)
        return MeterValues(
            **self._common(t, s.cp),
            event_type=EventType.MeterValues,
            connector_id=s.connector,
            payload=MeterValuesPayload(
                session_id=s.session_id,
                driver_pseudo_id=s.pseudo_id,
                meter_wh=self._meter_wh[s.key],
                power_w=power,
                voltage_v=round(voltage, 1),
                current_a=round(current, 2),
                soc_pct=round(s.soc, 1),
                temperature_c=round(temperature, 1),
            ),
        )

    # --- transitions ---------------------------------------------------------------------------

    def _arrival(self, t: float, target: tuple[ChargePoint, int]) -> list[Event]:
        cp, connector = target
        driver = self._pick_driver(cp.region)
        if driver is None:
            self._schedule_arrival(t, (cp, connector))
            return []
        session = self._new_session(t, cp, connector, driver)
        self._push(t + self._rng.uniform(*_PREPARING_S), _START, session)
        return [self._status(t, cp, connector, ChargePointStatus.Preparing)]

    def _new_session(self, t: float, cp: ChargePoint, connector: int, driver: Driver) -> _Session:
        """Open a session for ``driver``: the driver is busy until it ends."""
        self._busy.add(driver.id_tag)
        rng = self._rng
        return _Session(
            cp=cp,
            connector=connector,
            driver=driver,
            pseudo_id=self._pseudonyms[driver.id_tag],
            session_id=self._uuid7(self._at(t)),
            capacity_kwh=rng.uniform(40, 90),
            accept=rng.uniform(0.5, 1.0) if cp.model.current == "DC" else rng.uniform(0.6, 1.0),
            soc=rng.uniform(5, 60),
        )

    def _draw_session_s(self, s: _Session, in_progress: bool = False) -> float:
        """Draw the length of a session: log-normal around the mean of its model, bounded.

        ``in_progress`` draws the length of a session found under way at a random instant, which
        is length-biased (a long session is more likely to be caught): for the log-normal that is
        the same law with ``mu + sigma**2``. It consumes the RNG exactly like the plain draw.
        """
        mean_min = _mean_session_s(self._config, s.cp.model) / 60
        mu = math.log(mean_min) - _SESSION_SIGMA**2 / 2
        if in_progress:
            mu += _SESSION_SIGMA**2
        lognormal = self._rng.lognormvariate(mu, _SESSION_SIGMA)
        return min(_MAX_SESSION_MIN, max(_MIN_SESSION_MIN, lognormal)) * 60

    def _seed_warm_session(self, cp: ChargePoint, connector: int) -> bool:
        """Maybe start the simulation with this connector mid-session; say whether it did.

        The connector is busy with the stationary probability ``S / (S + A)``. Its length is drawn
        length-biased, as the session in progress at a random instant is, and it began ``elapsed``
        seconds before the start (uniform over that length); the energy of that time
        is integrated in a few steps, so the SoC and the taper are those of a session in progress.
        Nothing is emitted for the past: the first sign of it is a reading or its ``SessionEnded``.
        """
        session_s = _mean_session_s(self._config, cp.model)
        busy_probability = session_s / (session_s + 3600 / self._config.arrivals_per_connector_hour)
        if self._rng.random() >= busy_probability:
            return False
        driver = self._pick_driver(cp.region)
        if driver is None:
            return False
        s = self._new_session(0.0, cp, connector, driver)
        planned = self._draw_session_s(s, in_progress=True)
        elapsed = self._rng.uniform(0, planned)
        s.start_s = s.last_s = -elapsed
        s.end_s = planned - elapsed
        s.session_id = self._uuid7(self._at(s.start_s))
        s.meter_start_wh = self._meter_wh[s.key]
        s.power_w = self._power_w(s)
        for step in range(1, _WARM_STEPS + 1):
            self._integrate(s, s.start_s + elapsed * step / _WARM_STEPS)
        # The first reading falls within the next interval, and never after the end.
        first_reading_s = self._rng.uniform(0, min(self._config.meter_interval_s, s.end_s))
        self._push(first_reading_s, _METER, s)
        self._push(s.end_s, _END, s)
        return True

    def _begin(self, t: float, s: _Session) -> list[Event]:
        seconds = self._draw_session_s(s)
        s.start_s = s.last_s = t
        s.end_s = t + seconds
        s.meter_start_wh = self._meter_wh[s.key]
        s.power_w = self._power_w(s)
        self._schedule_meter(t, s)
        self._push(s.end_s, _END, s)
        started = SessionStarted(
            **self._common(t, s.cp),
            event_type=EventType.SessionStarted,
            connector_id=s.connector,
            payload=SessionStartedPayload(
                session_id=s.session_id,
                driver_pseudo_id=s.pseudo_id,
                pepper_version=PEPPER_VERSION,
                id_tag_type=s.driver.id_tag_type,
                meter_start_wh=s.meter_start_wh,
                tariff_id=s.driver.tariff_id,
            ),
        )
        return [started, self._status(t, s.cp, s.connector, ChargePointStatus.Charging)]

    def _schedule_meter(self, t: float, s: _Session) -> None:
        if t + self._config.meter_interval_s < s.end_s:
            self._push(t + self._config.meter_interval_s, _METER, s)

    def _meter(self, t: float, s: _Session) -> list[Event]:
        self._integrate(s, t)
        self._schedule_meter(t, s)
        return [self._reading(t, s)]

    def _end(self, t: float, s: _Session) -> list[Event]:
        self._integrate(s, t)
        s.meter_stop_wh = self._meter_wh[s.key]
        s.stop_reason = _weighted(self._rng, _STOP_REASONS)
        self._busy.discard(s.driver.id_tag)
        self._push(t + self._rng.uniform(*_FINISHING_S), _AVAILABLE, s)
        self._push(t + self._rng.uniform(*_RECEIPT_S), _RECEIPT, s)
        ended = SessionEnded(
            **self._common(t, s.cp),
            event_type=EventType.SessionEnded,
            connector_id=s.connector,
            payload=SessionEndedPayload(
                session_id=s.session_id,
                driver_pseudo_id=s.pseudo_id,
                meter_stop_wh=s.meter_stop_wh,
                stop_reason=s.stop_reason,
                started_at=self._at(s.start_s),
            ),
        )
        return [ended, self._status(t, s.cp, s.connector, ChargePointStatus.Finishing)]

    def _available(self, t: float, s: _Session) -> list[Event]:
        self._schedule_arrival(t, (s.cp, s.connector))
        return [self._status(t, s.cp, s.connector, ChargePointStatus.Available)]

    def _receipt(self, t: float, s: _Session) -> list[Event]:
        energy = (Decimal(s.meter_stop_wh - s.meter_start_wh) / 1000).quantize(Decimal("0.001"))
        tariff = TARIFFS[s.driver.tariff_id]
        price = price_session(tariff, energy, Decimal(round(s.end_s - s.start_s)) / 60)
        return [
            PaymentReceipt(
                **self._common(t, s.cp),
                event_type=EventType.PaymentReceipt,
                connector_id=s.connector,
                payload=PaymentReceiptPayload(
                    receipt_id=self._uuid7(self._at(t)),
                    session_id=s.session_id,
                    driver_pseudo_id=s.pseudo_id,
                    energy_kwh=energy,
                    tariff_id=tariff.tariff_id,
                    price_energy=price.energy,
                    price_time=price.time,
                    price_total=price.total,
                    currency="EUR",
                    vat_rate=tariff.vat_rate,
                    payment_method=_weighted(self._rng, _PAYMENT_METHODS),
                    status=_weighted(self._rng, _PAYMENT_STATUSES),
                ),
            )
        ]

    def _heartbeat(self, t: float, cp: ChargePoint) -> list[Event]:
        gap = self._config.heartbeat_interval_s + self._rng.uniform(-1, 1)
        self._push(t + gap, _HEARTBEAT, cp)
        return [
            Heartbeat(
                **self._common(t, cp),
                event_type=EventType.Heartbeat,
                payload=HeartbeatPayload(
                    firmware_version=cp.firmware_version,
                    uptime_s=int(t),
                    signal_dbm=self._rng.randint(-95, -55),
                ),
            )
        ]
