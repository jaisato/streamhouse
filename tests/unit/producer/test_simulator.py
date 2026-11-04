import hashlib
import itertools
import math
import random
import statistics
from collections import defaultdict
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from streamhouse.contracts.enums import ChargePointErrorCode, ChargePointStatus
from streamhouse.contracts.events import (
    SCHEMA_VERSION,
    Event,
    Heartbeat,
    MeterValues,
    PaymentReceipt,
    SessionEnded,
    SessionStarted,
    StatusNotification,
)
from streamhouse.producer.network import (
    ChargePoint,
    ChargePointModel,
    Driver,
    Network,
    Region,
    Site,
    build_network,
)
from streamhouse.producer.pseudonym import PEPPER_VERSION, pseudonymize
from streamhouse.producer.simulator import (
    FleetSimulator,
    SimulationConfig,
    size_network_for_rate,
)
from streamhouse.producer.tariffs import TARIFFS, price_session

START = datetime(2026, 11, 3, 8, 0, tzinfo=UTC)
PEPPER = bytes(range(32))
CONFIG = SimulationConfig(arrivals_per_connector_hour=2.0, mean_session_min=20, warm_start=False)
WARM_CONFIG = SimulationConfig(arrivals_per_connector_hour=2.0, mean_session_min=20)
TWO_HOURS = START + timedelta(hours=2)


def make_sim(
    seed: int = 1, network: Network | None = None, config: SimulationConfig = CONFIG
) -> FleetSimulator:
    net = network or build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    return FleetSimulator(net, config, random.Random(seed), START, PEPPER)


@pytest.fixture(scope="module")
def events() -> list[Event]:
    return make_sim().advance(TWO_HOURS)


@pytest.fixture(scope="module")
def warm_events() -> list[Event]:
    return make_sim(1, config=WARM_CONFIG).advance(TWO_HOURS)


def key_of(event: Event) -> tuple[str, int | None]:
    return (event.charge_point_id, event.connector_id)


# --- determinism and the time axis -----------------------------------------------------------


def test_same_seed_same_events_ids_included(events: list[Event]) -> None:
    assert make_sim(1).advance(TWO_HOURS) == events


def test_different_seed_different_events(events: list[Event]) -> None:
    assert make_sim(2).advance(TWO_HOURS) != events


def test_splitting_the_time_axis_does_not_change_the_events(events: list[Event]) -> None:
    sim = make_sim(1)
    chunks: list[Event] = []
    for minutes in (7, 30, 31, 90, 120):
        chunks += sim.advance(START + timedelta(minutes=minutes))
    assert chunks == events


def test_advance_does_not_repeat_or_look_back(events: list[Event]) -> None:
    sim = make_sim(1)
    assert sim.advance(START - timedelta(minutes=5)) == []
    assert sim.advance(START) == []
    assert sim.advance(TWO_HOURS) == events
    assert sim.advance(TWO_HOURS) == []
    assert sim.advance(TWO_HOURS - timedelta(minutes=1)) == []


def test_events_are_sorted_and_inside_the_requested_window(events: list[Event]) -> None:
    times = [e.event_time for e in events]
    assert times == sorted(times)
    assert times[0] > START
    assert times[-1] <= TWO_HOURS


def test_every_event_is_a_real_utc_contract_event(events: list[Event]) -> None:
    for e in events:
        assert e.event_time.utcoffset() == timedelta(0)
        assert e.produced_at == e.event_time
        assert e.schema_version == SCHEMA_VERSION
    assert {type(e) for e in events} == {
        MeterValues,
        StatusNotification,
        Heartbeat,
        SessionStarted,
        SessionEnded,
        PaymentReceipt,
    }


def test_start_in_another_timezone_is_normalised_to_utc() -> None:
    net = build_network(7)
    local_start = START.astimezone(timezone(timedelta(hours=2)))
    in_local = FleetSimulator(net, CONFIG, random.Random(1), local_start, PEPPER)
    in_utc = FleetSimulator(net, CONFIG, random.Random(1), START, PEPPER)
    until = START + timedelta(minutes=5)
    assert in_local.advance(until) == in_utc.advance(until)


def test_event_ids_are_unique_uuid7_with_the_event_time(events: list[Event]) -> None:
    assert len({e.event_id for e in events}) == len(events)
    for e in events:
        assert e.event_id.version == 7
        assert e.event_id.int >> 80 == int(e.event_time.timestamp() * 1000)


# --- sessions, meter and payments ------------------------------------------------------------


def test_meter_counter_never_decreases_per_connector(events: list[Event]) -> None:
    assert_meter_never_decreases(events)


def assert_meter_never_decreases(events: list[Event]) -> None:
    last: dict[tuple[str, int | None], int] = {}
    for e in events:
        if isinstance(e, MeterValues):
            reading = e.payload.meter_wh
        elif isinstance(e, SessionStarted):
            reading = e.payload.meter_start_wh
        elif isinstance(e, SessionEnded):
            reading = e.payload.meter_stop_wh
        else:
            continue
        assert reading >= last.get(key_of(e), 0)
        last[key_of(e)] = reading


def group_by_session(events: list[Event]) -> dict[Any, list[Event]]:
    by_session: dict[Any, list[Event]] = defaultdict(list)
    for e in events:
        session_id = getattr(e.payload, "session_id", None)
        if session_id is not None:
            by_session[session_id].append(e)
    return by_session


def test_each_session_runs_started_meters_ended_receipt(events: list[Event]) -> None:
    complete = 0
    for sequence in group_by_session(events).values():
        kinds = [type(e) for e in sequence]
        assert kinds[0] is SessionStarted
        n_meters = kinds.count(MeterValues)
        assert kinds[1 : 1 + n_meters] == [MeterValues] * n_meters
        assert kinds[1 + n_meters :] in ([], [SessionEnded], [SessionEnded, PaymentReceipt])
        if kinds[-1] is PaymentReceipt:
            complete += 1
            check_receipt(sequence)
    assert complete > 20


def check_receipt(sequence: list[Event]) -> None:
    started, ended, receipt = sequence[0], sequence[-2], sequence[-1]
    assert isinstance(started, SessionStarted)
    assert isinstance(ended, SessionEnded)
    assert isinstance(receipt, PaymentReceipt)
    assert ended.payload.started_at == started.event_time
    # Guaranteed order: the receipt is strictly after the end and closes the session. Its order
    # relative to the connector's Available status is deliberately not fixed.
    assert receipt.event_time > ended.event_time
    assert all(e.event_time < receipt.event_time for e in sequence[:-1])
    readings = [e.payload.meter_wh for e in sequence[1:-2] if isinstance(e, MeterValues)]
    assert started.payload.meter_start_wh <= min(readings, default=ended.payload.meter_stop_wh)
    assert max(readings, default=0) <= ended.payload.meter_stop_wh
    energy = Decimal(ended.payload.meter_stop_wh - started.payload.meter_start_wh) / 1000
    assert receipt.payload.energy_kwh == energy.quantize(Decimal("0.001"))
    assert receipt.payload.energy_kwh > 0
    tariff = TARIFFS[started.payload.tariff_id]
    minutes = Decimal(round((ended.event_time - started.event_time).total_seconds())) / 60
    price = price_session(tariff, receipt.payload.energy_kwh, minutes)
    assert (receipt.payload.price_energy, receipt.payload.price_time) == (price.energy, price.time)
    assert receipt.payload.price_total == price.total
    assert receipt.payload.currency == "EUR"
    assert receipt.payload.vat_rate == tariff.vat_rate
    assert receipt.payload.tariff_id == started.payload.tariff_id
    assert {e.payload.driver_pseudo_id for e in sequence} == {started.payload.driver_pseudo_id}
    assert started.payload.pepper_version == PEPPER_VERSION


def test_pseudonyms_come_from_the_pepper_and_never_expose_the_id_tag(events: list[Event]) -> None:
    net = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    expected = {pseudonymize(d.id_tag, PEPPER) for d in net.drivers}
    seen = {e.payload.driver_pseudo_id for e in events if isinstance(e, SessionStarted)}
    assert seen
    assert seen <= expected
    assert not any(d.id_tag in repr(e) for e in events[:2000] for d in net.drivers[:20])


def test_session_start_matches_the_driver(events: list[Event]) -> None:
    net = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    drivers = {pseudonymize(d.id_tag, PEPPER): d for d in net.drivers}
    for e in events:
        if isinstance(e, SessionStarted):
            driver = drivers[e.payload.driver_pseudo_id]
            assert (e.payload.tariff_id, e.payload.id_tag_type) == (
                driver.tariff_id,
                driver.id_tag_type,
            )


def test_a_driver_has_one_session_at_a_time(events: list[Event]) -> None:
    open_sessions: set[str] = set()
    for e in events:
        if isinstance(e, SessionStarted):
            assert e.payload.driver_pseudo_id not in open_sessions
            open_sessions.add(e.payload.driver_pseudo_id)
        elif isinstance(e, SessionEnded):
            open_sessions.remove(e.payload.driver_pseudo_id)


def test_drivers_prefer_their_home_region(events: list[Event]) -> None:
    net = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    drivers = {pseudonymize(d.id_tag, PEPPER): d for d in net.drivers}
    starts = [e for e in events if isinstance(e, SessionStarted)]
    home = sum(
        drivers[e.payload.driver_pseudo_id].home_region == e.charge_point_id.split("-")[2]
        for e in starts
    )
    assert home / len(starts) > 0.75


def test_session_length_is_bounded_and_dc_is_shorter(events: list[Event]) -> None:
    net = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    current = {cp.charge_point_id: cp.model.current for cp in net.charge_points}
    minutes: dict[str, list[float]] = {"AC": [], "DC": []}
    for e in events:
        if isinstance(e, SessionEnded):
            length = (e.event_time - e.payload.started_at).total_seconds() / 60
            assert 5 <= length <= 240
            minutes[current[e.charge_point_id]].append(length)
    assert sum(minutes["DC"]) / len(minutes["DC"]) < sum(minutes["AC"]) / len(minutes["AC"])


# --- connector status ------------------------------------------------------------------------

NEXT = {
    ChargePointStatus.Available: ChargePointStatus.Preparing,
    ChargePointStatus.Preparing: ChargePointStatus.Charging,
    ChargePointStatus.Charging: ChargePointStatus.Finishing,
    ChargePointStatus.Finishing: ChargePointStatus.Available,
}


def test_status_follows_the_session_and_meters_only_while_charging(events: list[Event]) -> None:
    state: dict[tuple[str, int | None], ChargePointStatus] = defaultdict(
        lambda: ChargePointStatus.Available
    )
    for e in events:
        if isinstance(e, StatusNotification):
            assert e.payload.error_code is ChargePointErrorCode.NoError
            assert e.connector_id >= 1
            assert e.payload.status is NEXT[state[key_of(e)]]
            state[key_of(e)] = e.payload.status
        elif isinstance(e, MeterValues):
            assert state[key_of(e)] is ChargePointStatus.Charging
        elif isinstance(e, SessionStarted):
            assert state[key_of(e)] is ChargePointStatus.Preparing
        elif isinstance(e, SessionEnded):
            assert state[key_of(e)] is ChargePointStatus.Charging


def test_meter_values_arrive_every_meter_interval(events: list[Event]) -> None:
    times: dict[Any, list[datetime]] = defaultdict(list)
    for e in events:
        if isinstance(e, MeterValues):
            times[e.payload.session_id].append(e.event_time)
    gaps = [b - a for series in times.values() for a, b in itertools.pairwise(series)]
    assert gaps
    assert all(
        abs(g - timedelta(seconds=CONFIG.meter_interval_s)) < timedelta(milliseconds=1)
        for g in gaps
    )


# --- heartbeats ------------------------------------------------------------------------------


def test_heartbeats_every_interval_plus_minus_one_second(events: list[Event]) -> None:
    times: dict[str, list[datetime]] = defaultdict(list)
    for e in events:
        if isinstance(e, Heartbeat):
            times[e.charge_point_id].append(e.event_time)
    net = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    assert set(times) == {cp.charge_point_id for cp in net.charge_points}
    for series in times.values():
        assert len(series) >= 118
        for a, b in itertools.pairwise(series):
            assert 59 - 1e-5 <= (b - a).total_seconds() <= 61 + 1e-5


def test_heartbeats_have_their_own_phase_and_carry_uptime_and_firmware(
    events: list[Event],
) -> None:
    net = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    firmware = {cp.charge_point_id: cp.firmware_version for cp in net.charge_points}
    first: dict[str, datetime] = {}
    for e in events:
        if isinstance(e, Heartbeat):
            first.setdefault(e.charge_point_id, e.event_time)
            assert e.connector_id is None
            assert e.payload.firmware_version == firmware[e.charge_point_id]
            assert abs(e.payload.uptime_s - (e.event_time - START).total_seconds()) <= 1
    assert len({t.replace(microsecond=0) for t in first.values()}) > 6


# --- electrical model ------------------------------------------------------------------------


def one_cp_network(model: ChargePointModel, n_drivers: int = 30) -> Network:
    cp = ChargePoint("CP-ES-MAD-0001", "SITE-001", Region.MAD, model, "3.1.4")
    drivers = tuple(
        Driver(f"{i:020X}", build_network(1).drivers[0].id_tag_type, Region.MAD, "DC_FAST")
        for i in range(n_drivers)
    )
    return Network((Site("SITE-001", Region.MAD),), (cp,), drivers)


def readings(model: ChargePointModel, minutes: int, mean_min: float) -> list[MeterValues]:
    config = SimulationConfig(arrivals_per_connector_hour=6.0, mean_session_min=mean_min)
    sim = make_sim(3, one_cp_network(model), config)
    out = sim.advance(START + timedelta(minutes=minutes))
    return [e for e in out if isinstance(e, MeterValues)]


def test_dc_power_tapers_with_soc_and_respects_every_limit() -> None:
    model = ChargePointModel("ABB", "Test 150", 150.0, 2, "DC")
    values = readings(model, 600, 90)
    early = [e.payload.power_w for e in values if (e.payload.soc_pct or 0) < 60]
    late = [e.payload.power_w for e in values if (e.payload.soc_pct or 0) > 95]
    assert early
    assert late
    assert sum(late) / len(late) < 0.5 * sum(early) / len(early)
    for e in values:
        p = e.payload
        assert 0 < p.power_w <= 150_000
        assert p.power_w == pytest.approx(p.voltage_v * p.current_a, rel=0.01)
        assert p.current_a <= 600
        assert 300 < p.voltage_v < 800


def test_soc_rises_within_a_session_and_stays_plausible() -> None:
    values = readings(ChargePointModel("ABB", "Test 50", 50.0, 2, "DC"), 300, 40)
    by_session: dict[Any, list[float]] = defaultdict(list)
    for e in values:
        assert e.payload.soc_pct is not None
        assert e.payload.temperature_c is not None
        assert 0 <= e.payload.soc_pct <= 100
        assert -20 < e.payload.temperature_c < 90
        by_session[e.payload.session_id].append(e.payload.soc_pct)
    assert any(s[-1] > s[0] for s in by_session.values())
    assert all(a <= b for s in by_session.values() for a, b in itertools.pairwise(s))


@pytest.mark.parametrize(("kw", "phases"), [(7.4, 1), (22.0, 3)])
def test_ac_power_is_flat_and_current_matches_the_phases(kw: float, phases: int) -> None:
    values = readings(ChargePointModel("Wallbox", "Test AC", kw, 2, "AC"), 300, 40)
    assert values
    for e in values:
        p = e.payload
        assert p.voltage_v == 230
        assert p.power_w <= kw * 1000
        assert p.power_w == pytest.approx(phases * p.voltage_v * p.current_a, rel=0.01)
    spread = defaultdict(list)
    for e in values:
        spread[e.payload.session_id].append(e.payload.power_w)
    assert all(max(s) / min(s) < 1.1 for s in spread.values())


def test_power_never_exceeds_the_contract_limit_for_huge_chargers() -> None:
    values = readings(ChargePointModel("X", "Mega", 1000.0, 2, "DC"), 300, 40)
    assert values
    assert all(e.payload.power_w <= 400_000 and e.payload.current_a <= 600 for e in values)


# --- edge cases ------------------------------------------------------------------------------


def test_a_fleet_without_drivers_only_sends_heartbeats() -> None:
    net = build_network(7, n_sites=2, cps_per_site=2, n_drivers=0)
    out = make_sim(1, net).advance(TWO_HOURS)
    assert out
    assert {type(e) for e in out} == {Heartbeat}


def test_with_one_driver_there_is_never_more_than_one_session() -> None:
    net = build_network(7, n_sites=3, cps_per_site=4, n_drivers=1)
    out = make_sim(1, net).advance(TWO_HOURS)
    starts = sum(isinstance(e, SessionStarted) for e in out)
    ends = sum(isinstance(e, SessionEnded) for e in out)
    assert starts >= 3
    assert starts - ends in (0, 1)


class StubbornRandom(random.Random):
    """Always draws the first candidate, so the busy driver keeps being drawn."""

    def choice(self, seq: Any) -> Any:
        return seq[0]

    def random(self) -> float:
        return 0.0


def test_falls_back_to_the_free_drivers_when_the_random_draws_hit_busy_ones() -> None:
    net = build_network(7, n_sites=1, cps_per_site=1, n_drivers=3)
    sim = FleetSimulator(net, CONFIG, StubbornRandom(1), START, PEPPER)
    busy = net.drivers[0]
    sim._busy.add(busy.id_tag)
    picked = sim._pick_driver(busy.home_region)
    assert picked is not None
    assert picked.id_tag != busy.id_tag


# --- configuration and sizing ----------------------------------------------------------------


@pytest.mark.parametrize(
    "field",
    ["meter_interval_s", "heartbeat_interval_s", "arrivals_per_connector_hour", "mean_session_min"],
)
def test_the_configuration_rejects_non_positive_values(field: str) -> None:
    with pytest.raises(ValueError, match=field):
        SimulationConfig(**{field: 0})


@pytest.mark.parametrize("value", [float("nan"), float("inf")], ids=["nan", "inf"])
@pytest.mark.parametrize("field", ["arrivals_per_connector_hour", "mean_session_min"])
def test_the_configuration_rejects_values_that_are_not_finite(field: str, value: float) -> None:
    with pytest.raises(ValueError, match=field):
        SimulationConfig(**{field: value})


def test_a_naive_start_or_horizon_is_an_error() -> None:
    net = build_network(7, n_sites=1, cps_per_site=1, n_drivers=10)
    naive = datetime(2026, 11, 3, 8, 0)  # naive on purpose
    with pytest.raises(ValueError, match="start must be an aware datetime"):
        FleetSimulator(net, CONFIG, random.Random(1), naive, PEPPER)
    sim = make_sim()
    with pytest.raises(ValueError, match="until must be an aware datetime"):
        sim.advance(naive)


def test_default_configuration() -> None:
    assert SimulationConfig() == SimulationConfig(10, 60, 0.8, 45)


def test_size_network_for_rate_rejects_a_non_positive_target() -> None:
    with pytest.raises(ValueError, match="target_eps"):
        size_network_for_rate(0, SimulationConfig())


def test_size_network_for_rate_grows_with_the_target() -> None:
    config = SimulationConfig()
    sizes = [size_network_for_rate(t, config) for t in (0.001, 10, 100, 1000)]
    assert sizes[0] == 1
    assert sizes == sorted(sizes)
    assert sizes[-1] > 10 * sizes[1] * 0.9


def test_a_short_meter_interval_needs_fewer_charge_points() -> None:
    slow = size_network_for_rate(50, SimulationConfig(meter_interval_s=30))
    fast = size_network_for_rate(50, SimulationConfig(meter_interval_s=5))
    assert fast < slow


def test_the_sized_fleet_produces_the_target_rate_in_steady_state() -> None:
    config = SimulationConfig(arrivals_per_connector_hour=12.0, mean_session_min=20)
    target = 20.0
    n_cps = size_network_for_rate(target, config)
    net = build_network(11, n_sites=n_cps, cps_per_site=1, n_drivers=max(500, 10 * n_cps))
    sim = FleetSimulator(net, config, random.Random(5), START, PEPPER)
    sim.advance(START + timedelta(minutes=45))
    window = sim.advance(START + timedelta(minutes=90))
    rate = len(window) / (45 * 60)
    assert math.isclose(rate, target, rel_tol=0.2)


# --- warm start ------------------------------------------------------------------------------


def test_warm_sessions_without_an_observed_start_began_before_the_simulation(
    warm_events: list[Event],
) -> None:
    complete = unseen = 0
    for sequence in group_by_session(warm_events).values():
        kinds = [type(e) for e in sequence]
        if kinds[0] is SessionStarted:
            n_meters = kinds.count(MeterValues)
            assert kinds[1 : 1 + n_meters] == [MeterValues] * n_meters
            assert kinds[1 + n_meters :] in ([], [SessionEnded], [SessionEnded, PaymentReceipt])
            complete += kinds[-1] is PaymentReceipt
            continue
        n_meters = kinds.count(MeterValues)
        assert kinds[:n_meters] == [MeterValues] * n_meters
        assert kinds[n_meters:] in ([], [SessionEnded], [SessionEnded, PaymentReceipt])
        if SessionEnded in kinds:
            unseen += 1
            ended = sequence[n_meters]
            assert isinstance(ended, SessionEnded)
            assert ended.payload.started_at < START
    assert complete > 20
    assert unseen > 10


def test_a_warm_session_in_progress_is_drawn_length_biased() -> None:
    # A connector found busy at a random instant is more likely to be in a long session: the
    # lengths in progress follow L f(L) / E[L], whose mean is E[L] exp(sigma**2) for the
    # log-normal (about 1.28 x the mean with sigma 0.5). Unbiased draws would make the warm
    # sessions as long as the cold ones and the fleet would under-deliver for its first hour.
    ac = ChargePointModel("Wallbox", "Pulsar Max", 11.0, 2, "AC")
    sites = tuple(Site(f"SITE-{i:03d}", Region.MAD) for i in range(1, 101))
    cps = tuple(
        ChargePoint(f"CP-ES-MAD-{i:04d}", site.site_id, Region.MAD, ac, "3.2.1")
        for i, site in enumerate(sites, start=1)
    )
    drivers = build_network(3, n_sites=1, cps_per_site=1, n_drivers=2000).drivers
    sim = FleetSimulator(Network(sites, cps, drivers), WARM_CONFIG, random.Random(9), START, PEPPER)
    warm: list[float] = []
    cold: list[float] = []
    for sequence in group_by_session(sim.advance(START + timedelta(hours=8))).values():
        ended = next((e for e in sequence if isinstance(e, SessionEnded)), None)
        if ended is None:
            continue
        minutes = (ended.event_time - ended.payload.started_at).total_seconds() / 60
        (cold if isinstance(sequence[0], SessionStarted) else warm).append(minutes)
    assert len(warm) > 50
    assert len(cold) > 500
    ratio = statistics.fmean(warm) / statistics.fmean(cold)
    assert 1.15 < ratio < 1.45, ratio


def test_warm_start_keeps_the_meter_monotonic(warm_events: list[Event]) -> None:
    assert_meter_never_decreases(warm_events)


def test_warm_start_status_begins_with_the_busy_connectors_charging(
    warm_events: list[Event],
) -> None:
    first_meter: dict[tuple[str, int | None], datetime] = {}
    first_status: dict[tuple[str, int | None], StatusNotification] = {}
    for e in warm_events:
        if isinstance(e, MeterValues):
            first_meter.setdefault(key_of(e), e.event_time)
        elif isinstance(e, StatusNotification):
            first_status.setdefault(key_of(e), e)
    # A connector whose first sign of life is a meter reading was Charging from the start, and its
    # first status is then the end of that session.
    warm = [
        k for k, t in first_meter.items() if k not in first_status or first_status[k].event_time > t
    ]
    assert len(warm) > 5
    for k in warm:
        if k in first_status:
            assert first_status[k].payload.status is ChargePointStatus.Finishing


def test_warm_receipts_are_priced_on_the_whole_session(warm_events: list[Event]) -> None:
    sessions = group_by_session(warm_events)
    checked = 0
    for sequence in sessions.values():
        if isinstance(sequence[0], SessionStarted) or not isinstance(sequence[-1], PaymentReceipt):
            continue
        ended, receipt = sequence[-2], sequence[-1]
        assert isinstance(ended, SessionEnded)
        assert isinstance(receipt, PaymentReceipt)
        readings = [e.payload.meter_wh for e in sequence if isinstance(e, MeterValues)]
        assert ended.payload.meter_stop_wh >= max(readings, default=0)
        # The whole session charged at least what the meter shows after its first reading.
        assert receipt.payload.energy_kwh * 1000 >= ended.payload.meter_stop_wh - min(
            readings, default=ended.payload.meter_stop_wh
        )
        assert receipt.payload.energy_kwh > 0
        minutes = Decimal(round((ended.event_time - ended.payload.started_at).total_seconds())) / 60
        price = price_session(
            TARIFFS[receipt.payload.tariff_id], receipt.payload.energy_kwh, minutes
        )
        assert receipt.payload.price_total == price.total
        checked += 1
    assert checked > 5


def test_warm_start_is_deterministic(warm_events: list[Event]) -> None:
    assert make_sim(1, config=WARM_CONFIG).advance(TWO_HOURS) == warm_events
    assert make_sim(2, config=WARM_CONFIG).advance(TWO_HOURS) != warm_events


def test_warm_start_with_no_drivers_stays_idle() -> None:
    net = build_network(7, n_sites=2, cps_per_site=2, n_drivers=0)
    out = make_sim(1, net, WARM_CONFIG).advance(START + timedelta(minutes=30))
    assert {type(e) for e in out} == {Heartbeat}


def test_cold_start_output_is_pinned() -> None:
    """Pin the cold-start output of a seed, so an unintended change of RNG consumption shows up.

    The hashes can only be regenerated from the code, never verified independently: regenerate
    them only when a change is meant to alter the events of a seed (a new draw, a new field), say so
    in the commit, and never just to make this test pass after an unexplained difference.
    """
    out = make_sim(1).advance(START + timedelta(minutes=20))
    ids = hashlib.sha256("".join(str(e.event_id) for e in out).encode()).hexdigest()
    body = hashlib.sha256("".join(e.model_dump_json() for e in out).encode()).hexdigest()
    assert len(out) == 684
    assert ids == "bb5b209ac8a3e2aba06e63aa78691f4d92e394cba7c188809b35a18055f2b373"
    assert body == "51ae1e412b98a37d13024d877d2181052fad6b74c21d6b0a92bb07d8133d3605"


def test_the_default_configuration_starts_warm_and_reaches_the_rate_at_once() -> None:
    config = SimulationConfig()
    assert config.warm_start
    target = 20.0
    n_cps = size_network_for_rate(target, config)
    net = build_network(11, n_sites=n_cps, cps_per_site=1, n_drivers=max(500, 10 * n_cps))
    sim = FleetSimulator(net, config, random.Random(5), START, PEPPER)
    rate = len(sim.advance(START + timedelta(minutes=10))) / 600
    assert math.isclose(rate, target, rel_tol=0.2)
