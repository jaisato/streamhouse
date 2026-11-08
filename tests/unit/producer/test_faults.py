import json
import math
import random
from collections import Counter
from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from streamhouse.contracts.events import (
    SCHEMA_VERSION,
    Event,
    Heartbeat,
    MeterValues,
    SessionEnded,
)
from streamhouse.contracts.headers import build_headers
from streamhouse.contracts.serde import ContractError, ContractErrorReason, decode_event
from streamhouse.contracts.topics import key_for, topic_for
from streamhouse.producer.faults import (
    BurstSchedule,
    EmissionQueue,
    FaultConfig,
    FaultInjector,
    FaultKind,
    OutgoingRecord,
)
from streamhouse.producer.network import build_network
from streamhouse.producer.simulator import FleetSimulator, SimulationConfig

START = datetime(2026, 11, 3, 8, 0, tzinfo=UTC)
NOW = START + timedelta(hours=2)
PRODUCER_ID = "producer-test"
SEED = 2026
NO_FAULTS = FaultConfig(
    late_rate=0,
    very_late_rate=0,
    out_of_order_rate=0,
    duplicate_rate=0,
    malformed_rate=0,
    skew_sigma_s=0,
    skew_device_share=0,
    soc_null_rate=0,
    power_outlier_rate=0,
)
REPO_ROOT = Path(__file__).resolve().parents[3]


def injector(config: FaultConfig, seed: int = SEED) -> FaultInjector:
    return FaultInjector(config, random.Random(seed), PRODUCER_ID)


def only(**rates: float) -> FaultConfig:
    return replace(NO_FAULTS, **rates)


@pytest.fixture(scope="module")
def sim_events() -> list[Event]:
    network = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    config = SimulationConfig(arrivals_per_connector_hour=2.0, mean_session_min=20)
    sim = FleetSimulator(network, config, random.Random(1), START, bytes(range(32)))
    return sim.advance(NOW)


def charge_point_id(i: int) -> str:
    return f"CP-A{chr(65 + i // 10_000)}-MAD-{i % 10_000:04d}"


def population(templates: list[Event], n: int, n_cps: int) -> list[Event]:
    """``n`` events with the type mix of ``templates``, spread over ``n_cps`` charge points."""
    out: list[Event] = []
    for i in range(n):
        template = templates[i % len(templates)]
        out.append(
            template.model_copy(
                update={
                    "event_id": UUID(int=i + 1),
                    "charge_point_id": charge_point_id(i % n_cps),
                }
            )
        )
    return out


@pytest.fixture(scope="module")
def big() -> list[Event]:
    network = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    config = SimulationConfig(arrivals_per_connector_hour=2.0, mean_session_min=20)
    sim = FleetSimulator(network, config, random.Random(1), START, bytes(range(32)))
    return population(sim.advance(NOW), 100_000, 60_000)


@pytest.fixture(scope="module")
def big_records(big: list[Event]) -> list[OutgoingRecord]:
    return injector(FaultConfig()).apply(big)


def of_type[T: Event](events: list[Event], cls: type[T]) -> list[T]:
    return [e for e in events if isinstance(e, cls)]


def first(events: list[Event], cls: type[Event]) -> Event:
    return next(e for e in events if isinstance(e, cls))


# --- configuration ---------------------------------------------------------------------------


def test_default_configuration_is_the_documented_one() -> None:
    config = FaultConfig()
    assert config.late_rate == 0.02
    assert config.late_delay_s == (60, 1800)
    assert config.very_late_rate == 0.003
    assert config.very_late_delay_s == (3600, 10800)
    assert config.out_of_order_rate == 0.05
    assert config.out_of_order_max_s == 60
    assert config.duplicate_rate == 0.01
    assert config.duplicate_max_delay_s == 5
    assert config.malformed_rate == 0.005
    assert config.skew_sigma_s == 2
    assert config.skew_device_share == 0.005
    assert config.skew_device_offset_s == 300
    assert config.soc_null_rate == 0.30
    assert config.power_outlier_rate == 0.001
    assert config.burst == BurstSchedule(every_s=600, duration_s=30, multiplier=10)


def test_the_configuration_is_immutable() -> None:
    with pytest.raises(FrozenInstanceError):
        FaultConfig().late_rate = 0.5  # type: ignore[misc]


def test_the_shipped_faults_yaml_is_the_default_configuration() -> None:
    assert FaultConfig.from_yaml(REPO_ROOT / "config" / "faults.yaml") == FaultConfig()


def test_the_steady_faults_yaml_is_the_default_without_bursts() -> None:
    """``config/faults-steady.yaml`` (``make chaos``): the same defects, under sustained load."""
    steady = FaultConfig.from_yaml(REPO_ROOT / "config" / "faults-steady.yaml")

    assert steady == replace(FaultConfig(), burst=None)
    assert FaultConfig().burst is not None


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "faults.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_yaml_overrides_only_the_keys_it_has(tmp_path: Path) -> None:
    path = write(tmp_path, "late_rate: 0.5\nlate_delay_s: [10, 20]\nsoc_null_rate: 0\n")
    config = FaultConfig.from_yaml(path)
    assert config == replace(FaultConfig(), late_rate=0.5, late_delay_s=(10, 20), soc_null_rate=0)


def test_an_empty_yaml_is_the_default_configuration(tmp_path: Path) -> None:
    assert FaultConfig.from_yaml(write(tmp_path, "# nothing\n")) == FaultConfig()


def test_yaml_burst_section_overrides_and_can_be_disabled(tmp_path: Path) -> None:
    custom = FaultConfig.from_yaml(write(tmp_path, "burst:\n  every_s: 300\n  multiplier: 5\n"))
    assert custom.burst == BurstSchedule(every_s=300, duration_s=30, multiplier=5)
    off = FaultConfig.from_yaml(write(tmp_path, "burst:\n  enabled: false\n"))
    assert off.burst is None
    on = FaultConfig.from_yaml(write(tmp_path, "burst:\n  enabled: true\n"))
    assert on.burst == BurstSchedule()
    null = FaultConfig.from_yaml(write(tmp_path, "burst: null\n"))
    assert null.burst is None


@pytest.mark.parametrize("value", ['"no"', "0", "1", "[]"])
def test_yaml_burst_enabled_must_be_a_boolean(tmp_path: Path, value: str) -> None:
    with pytest.raises(ValueError, match=r"burst\.enabled must be true or false"):
        FaultConfig.from_yaml(write(tmp_path, f"burst:\n  enabled: {value}\n"))


@pytest.mark.parametrize(
    ("text", "name"),
    [
        ("late_rat: 0.1\n", "late_rat"),
        ("burst:\n  every: 5\n", "every"),
    ],
)
def test_yaml_unknown_keys_are_named(tmp_path: Path, text: str, name: str) -> None:
    with pytest.raises(ValueError, match=name):
        FaultConfig.from_yaml(write(tmp_path, text))


@pytest.mark.parametrize("text", ["- 1\n- 2\n", "just text\n", "burst: 5\n"])
def test_yaml_must_be_a_mapping(tmp_path: Path, text: str) -> None:
    with pytest.raises(ValueError, match="mapping"):
        FaultConfig.from_yaml(write(tmp_path, text))


def test_yaml_ranges_must_have_two_numbers(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="late_delay_s"):
        FaultConfig.from_yaml(write(tmp_path, "late_delay_s: [1, 2, 3]\n"))


@pytest.mark.parametrize(
    "overrides",
    [
        {"late_rate": -0.1},
        {"late_rate": 1.5},
        {"soc_null_rate": float("nan")},
        {"malformed_rate": "0.1"},
        {"duplicate_rate": True},
        {"late_delay_s": (30, 10)},
        {"very_late_delay_s": (-1, 10)},
        {"late_delay_s": (1, float("inf"))},
        {"out_of_order_max_s": -1},
        {"duplicate_max_delay_s": float("nan")},
        {"skew_sigma_s": -1},
        {"skew_device_offset_s": float("inf")},
        {"late_rate": 0.6, "soc_null_rate": 0.5},
    ],
)
def test_invalid_configuration_is_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="|".join(overrides)):
        FaultConfig(**overrides)


# --- burst schedule --------------------------------------------------------------------------


def at(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, UTC)


def test_burst_phases_hold_then_burst_then_normal() -> None:
    burst = BurstSchedule(every_s=600, duration_s=30, multiplier=10)
    cycle = 6000  # a multiple of every_s, so the phases line up with the Unix epoch
    assert burst.multiplier_at(at(cycle + 0)) == 10
    assert burst.multiplier_at(at(cycle + 29.9)) == 10
    assert burst.multiplier_at(at(cycle + 30)) == 1
    assert burst.multiplier_at(at(cycle + 300)) == 1
    # The hold lasts duration_s x (multiplier - 1) = 270 s before each burst window.
    assert burst.multiplier_at(at(cycle + 329.9)) == 1
    assert burst.multiplier_at(at(cycle + 330)) == 0
    assert burst.multiplier_at(at(cycle + 599.9)) == 0
    assert burst.multiplier_at(at(cycle + 600)) == 10


def test_burst_preserves_the_mean_rate() -> None:
    burst = BurstSchedule(every_s=600, duration_s=30, multiplier=10)
    total = sum(burst.multiplier_at(at(1_000_000_200 + s)) for s in range(600))
    assert total == 600


def test_burst_with_multiplier_one_never_holds() -> None:
    burst = BurstSchedule(every_s=60, duration_s=10, multiplier=1)
    assert {burst.multiplier_at(at(s)) for s in range(120)} == {1}


def test_burst_accepts_the_tightest_schedule() -> None:
    burst = BurstSchedule(every_s=100, duration_s=10, multiplier=10)
    assert burst.multiplier_at(at(100)) == 10
    assert burst.multiplier_at(at(10)) == 0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"every_s": 0},
        {"duration_s": -1},
        {"multiplier": 0},
        {"multiplier": 0.5},
        {"multiplier": float("nan")},
        {"multiplier": float("inf")},
        {"every_s": 100, "duration_s": 30, "multiplier": 10},  # 300 > 100
    ],
)
def test_invalid_burst_schedule_is_rejected(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match=r"every_s|duration_s|multiplier"):
        BurstSchedule(**kwargs)


def test_the_burst_multiplier_of_a_naive_instant_is_an_error() -> None:
    with pytest.raises(ValueError, match="aware datetime"):
        BurstSchedule().multiplier_at(datetime(2026, 1, 1))  # naive on purpose


# --- the record of an untouched event --------------------------------------------------------


def test_without_faults_the_record_carries_the_event_unchanged(sim_events: list[Event]) -> None:
    records = injector(NO_FAULTS).apply(sim_events)
    assert len(records) == len(sim_events)
    for event, record in zip(sim_events, records, strict=True):
        assert record.fault is FaultKind.NONE
        assert decode_event(record.value) == event
        assert record.topic == topic_for(event.event_type).name
        assert record.key == key_for(event)
        assert list(record.headers) == build_headers(event, PRODUCER_ID)
        assert record.event_id == event.event_id
        assert record.event_type == event.event_type.value
        assert record.emit_at == event.event_time
        assert record.emit_at.tzinfo is UTC


def test_an_empty_batch_gives_no_records() -> None:
    assert injector(FaultConfig()).apply([]) == []


def test_the_same_seed_gives_the_same_records(sim_events: list[Event]) -> None:
    a = injector(FaultConfig(), 5).apply(sim_events)
    b = injector(FaultConfig(), 5).apply(sim_events)
    c = injector(FaultConfig(), 6).apply(sim_events)
    assert a == b
    assert a != c


def test_results_do_not_depend_on_how_the_batches_are_split(sim_events: list[Event]) -> None:
    whole = injector(FaultConfig()).apply(sim_events)
    inj = injector(FaultConfig())
    half = len(sim_events) // 2
    parts = inj.apply(sim_events[:half]) + inj.apply(sim_events[half:])
    assert parts == whole


def test_records_are_immutable(sim_events: list[Event]) -> None:
    record = injector(NO_FAULTS).apply(sim_events[:1])[0]
    with pytest.raises(FrozenInstanceError):
        record.fault = FaultKind.LATE  # type: ignore[misc]


# --- statistics ------------------------------------------------------------------------------


def by_source(
    events: list[Event], records: list[OutgoingRecord]
) -> list[tuple[Event, OutgoingRecord]]:
    """Pair each non-duplicate record with its source event (records keep the input order)."""
    originals = [r for r in records if r.fault is not FaultKind.DUPLICATE]
    return list(zip(events, originals, strict=True))


def assert_rate(count: int, population: int, expected: float) -> None:
    """Check ``count`` of ``population`` against the configured rate, with a binomial tolerance.

    The tolerance is ``max(15 % of the expected count, 4 standard deviations)``: the first is the
    plan's, the second keeps rare faults (0.1 % of the meter values) from failing on sampling noise.
    """
    mean = population * expected
    tolerance = max(0.15 * mean, 4 * math.sqrt(population * expected * (1 - expected)))
    assert abs(count - mean) <= tolerance, f"{count} of {population}, expected {mean:.1f}"


def count_of(records: list[OutgoingRecord], kind: FaultKind) -> int:
    return sum(r.fault is kind for r in records)


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        (FaultKind.LATE, 0.02),
        (FaultKind.VERY_LATE, 0.003),
        (FaultKind.OUT_OF_ORDER, 0.05),
        (FaultKind.DUPLICATE, 0.01),
        (FaultKind.MALFORMED, 0.005),
    ],
)
def test_every_event_rate_is_reproduced_over_100k_events(
    big: list[Event], big_records: list[OutgoingRecord], kind: FaultKind, expected: float
) -> None:
    assert len(big) == 100_000
    assert_rate(count_of(big_records, kind), len(big), expected)


@pytest.mark.parametrize(
    ("kind", "expected"),
    [(FaultKind.SOC_NULL, 0.30), (FaultKind.POWER_OUTLIER, 0.001)],
)
def test_meter_value_rates_are_measured_over_meter_values_only(
    big: list[Event], big_records: list[OutgoingRecord], kind: FaultKind, expected: float
) -> None:
    pairs = by_source(big, big_records)
    meters = [r for e, r in pairs if isinstance(e, MeterValues)]
    assert len(meters) > 50_000
    assert_rate(count_of(meters, kind), len(meters), expected)
    others = [r for e, r in pairs if not isinstance(e, MeterValues)]
    assert all(r.fault not in (FaultKind.SOC_NULL, FaultKind.POWER_OUTLIER) for r in others)


def test_clock_skew_hits_half_a_percent_of_the_charge_points(
    big: list[Event], big_records: list[OutgoingRecord]
) -> None:
    n_cps = 60_000
    skewed = {
        e.charge_point_id for e, r in by_source(big, big_records) if r.fault is FaultKind.CLOCK_SKEW
    }
    assert_rate(len(skewed), n_cps, 0.005)


def test_the_duplicates_are_extra_records(
    big: list[Event], big_records: list[OutgoingRecord]
) -> None:
    duplicates = sum(r.fault is FaultKind.DUPLICATE for r in big_records)
    assert len(big_records) == len(big) + duplicates


# --- timing ----------------------------------------------------------------------------------


def test_late_events_leave_1_to_30_minutes_after_and_are_produced_then(
    sim_events: list[Event],
) -> None:
    records = injector(only(late_rate=1.0)).apply(sim_events)
    for event, record in by_source(sim_events, records):
        assert record.fault is FaultKind.LATE
        delay = record.emit_at - event.event_time
        assert timedelta(minutes=1) <= delay <= timedelta(minutes=30)
        assert decode_event(record.value).produced_at == record.emit_at
    delays = [r.emit_at - e.event_time for e, r in by_source(sim_events, records)]
    assert max(delays) > timedelta(minutes=25)
    assert min(delays) < timedelta(minutes=6)


def test_very_late_events_leave_1_to_3_hours_after(sim_events: list[Event]) -> None:
    records = injector(only(very_late_rate=1.0)).apply(sim_events)
    for event, record in by_source(sim_events, records):
        assert record.fault is FaultKind.VERY_LATE
        assert timedelta(hours=1) <= record.emit_at - event.event_time <= timedelta(hours=3)
        assert decode_event(record.value).produced_at == record.emit_at


def test_out_of_order_events_are_delayed_up_to_a_minute_but_keep_produced_at(
    sim_events: list[Event],
) -> None:
    records = injector(only(out_of_order_rate=1.0)).apply(sim_events)
    for event, record in by_source(sim_events, records):
        assert record.fault is FaultKind.OUT_OF_ORDER
        assert timedelta(0) <= record.emit_at - event.event_time <= timedelta(seconds=60)
        assert decode_event(record.value) == event


def test_a_duplicate_is_a_byte_identical_copy_sent_up_to_5_seconds_later(
    sim_events: list[Event],
) -> None:
    records = injector(only(duplicate_rate=1.0)).apply(sim_events)
    assert len(records) == 2 * len(sim_events)
    pairs = zip(records[::2], records[1::2], strict=True)
    for event, (original, copy) in zip(sim_events, pairs, strict=True):
        assert original.fault is FaultKind.NONE
        assert copy.fault is FaultKind.DUPLICATE
        assert original.emit_at == event.event_time
        assert timedelta(0) <= copy.emit_at - original.emit_at <= timedelta(seconds=5)
        assert (copy.topic, copy.key, copy.value, tuple(copy.headers)) == (
            original.topic,
            original.key,
            original.value,
            tuple(original.headers),
        )
        assert copy.event_id == original.event_id == event.event_id


# --- malformed records -----------------------------------------------------------------------

REQUIRED = {
    "event_id",
    "event_type",
    "schema_version",
    "event_time",
    "produced_at",
    "charge_point_id",
    "payload",
}
UNKNOWN_TYPE = "BootNotification"


def classify(value: bytes) -> str:
    try:
        document = json.loads(value)
    except ValueError:
        return "truncated"
    if document["schema_version"] == "9.0":
        return "version"
    if document["event_type"] == UNKNOWN_TYPE:
        return "unknown_type"
    if not document.keys() >= REQUIRED:
        return "missing"
    return "wrong_type"


EXPECTED_REASON = {
    "truncated": ContractErrorReason.INVALID_JSON,
    "missing": ContractErrorReason.VALIDATION_FAILED,
    "wrong_type": ContractErrorReason.VALIDATION_FAILED,
    "version": ContractErrorReason.UNSUPPORTED_SCHEMA_VERSION,
    "unknown_type": ContractErrorReason.UNKNOWN_EVENT_TYPE,
}


def test_malformed_records_use_five_variants_with_their_own_contract_error(
    sim_events: list[Event],
) -> None:
    records = injector(only(malformed_rate=1.0)).apply(sim_events * 3)
    seen = Counter[str]()
    for record in records:
        assert record.fault is FaultKind.MALFORMED
        variant = classify(record.value)
        seen[variant] += 1
        with pytest.raises(ContractError) as info:
            decode_event(record.value)
        assert info.value.reason is EXPECTED_REASON[variant]
    # Every reason the dead-letter topic can record is exercised.
    assert set(seen) == set(EXPECTED_REASON)
    assert {EXPECTED_REASON[v] for v in seen} == set(ContractErrorReason)
    assert min(seen.values()) > 0.12 * len(records)  # chosen uniformly: each is about a fifth


def test_malformed_records_keep_the_source_identity_and_routing(sim_events: list[Event]) -> None:
    records = injector(only(malformed_rate=1.0)).apply(sim_events)
    for event, record in zip(sim_events, records, strict=True):
        assert record.event_id == event.event_id
        assert record.event_type == event.event_type.value
        assert record.topic == topic_for(event.event_type).name
        assert record.key == key_for(event)
        assert record.emit_at == event.event_time


def test_the_version_and_type_headers_mirror_what_the_body_claims(sim_events: list[Event]) -> None:
    records = injector(only(malformed_rate=1.0)).apply(sim_events * 3)
    for record in records:
        headers = dict(record.headers)
        variant = classify(record.value)
        if variant == "version":
            assert headers["schema_version"] == b"9.0"
        else:
            assert headers["schema_version"] == SCHEMA_VERSION.encode()
        if variant == "unknown_type":
            assert headers["event_type"] == UNKNOWN_TYPE.encode()
        else:
            assert headers["event_type"] == (record.event_type or "").encode()


def test_the_wrong_type_variant_can_hit_meter_wh(sim_events: list[Event]) -> None:
    meters = of_type(sim_events, MeterValues)[:300]
    wrong = [
        json.loads(r.value)
        for r in injector(only(malformed_rate=1.0)).apply(list(meters))
        if classify(r.value) == "wrong_type"
    ]
    assert any(isinstance(d["payload"]["meter_wh"], str) for d in wrong)
    assert any(not isinstance(d["event_time"], str) for d in wrong)


# --- value faults ----------------------------------------------------------------------------


def test_power_outliers_stay_inside_the_contract(sim_events: list[Event]) -> None:
    meters = [m for m in of_type(sim_events, MeterValues) if m.payload.power_w > 0]
    records = injector(only(power_outlier_rate=1.0)).apply(list(meters))
    ratios = []
    for meter, record in zip(meters, records, strict=True):
        assert record.fault is FaultKind.POWER_OUTLIER
        decoded = decode_event(record.value)  # still passes the contract
        assert isinstance(decoded, MeterValues)
        assert decoded.payload.power_w <= 400_000
        assert decoded.payload.power_w <= 3 * meter.payload.power_w
        assert decoded.payload.model_copy(update={"power_w": meter.payload.power_w}) == (
            meter.payload
        )
        ratios.append(decoded.payload.power_w / meter.payload.power_w)
    assert all(1.5 - 1e-9 <= ratio <= 3.0 + 1e-9 for ratio in ratios)
    assert max(ratios) > 2.5
    assert min(ratios) < 1.7


def test_power_outliers_are_capped_at_400_kw(sim_events: list[Event]) -> None:
    meter = first(sim_events, MeterValues)
    huge = meter.model_copy(
        update={"payload": meter.payload.model_copy(update={"power_w": 390_000.0})}
    )
    record = injector(only(power_outlier_rate=1.0)).apply([huge])[0]
    decoded = decode_event(record.value)
    assert isinstance(decoded, MeterValues)
    assert decoded.payload.power_w == 400_000


def test_soc_null_empties_the_state_of_charge_of_meter_values(sim_events: list[Event]) -> None:
    meters = [m for m in of_type(sim_events, MeterValues) if m.payload.soc_pct is not None]
    assert meters
    records = injector(only(soc_null_rate=1.0)).apply(list(meters))
    for meter, record in zip(meters, records, strict=True):
        assert record.fault is FaultKind.SOC_NULL
        decoded = decode_event(record.value)
        assert isinstance(decoded, MeterValues)
        assert decoded.payload.soc_pct is None
        assert decoded.payload == meter.payload.model_copy(update={"soc_pct": None})


def test_a_meter_value_without_soc_is_still_tagged_soc_null(sim_events: list[Event]) -> None:
    meter = first(sim_events, MeterValues)
    bare = meter.model_copy(update={"payload": meter.payload.model_copy(update={"soc_pct": None})})
    record = injector(only(soc_null_rate=1.0)).apply([bare])[0]
    assert record.fault is FaultKind.SOC_NULL
    assert decode_event(record.value) == bare


def test_value_faults_leave_other_event_types_alone(sim_events: list[Event]) -> None:
    others = [e for e in sim_events if not isinstance(e, MeterValues)]
    records = injector(only(soc_null_rate=1.0, power_outlier_rate=0.0)).apply(others)
    assert all(r.fault is FaultKind.NONE for r in records)
    assert [decode_event(r.value) for r in records] == others


# --- clock skew ------------------------------------------------------------------------------


def test_every_record_gets_gaussian_jitter_without_changing_its_tag(
    sim_events: list[Event],
) -> None:
    config = replace(NO_FAULTS, skew_sigma_s=2.0)
    records = injector(config).apply(sim_events)
    deltas = []
    for event, record in zip(sim_events, records, strict=True):
        assert record.fault is FaultKind.NONE
        decoded = decode_event(record.value)
        assert decoded.produced_at == event.produced_at
        assert record.emit_at == event.event_time  # the device sends at the real time
        deltas.append((decoded.event_time - event.event_time).total_seconds())
    mean = sum(deltas) / len(deltas)
    std = (sum((d - mean) ** 2 for d in deltas) / len(deltas)) ** 0.5
    assert abs(mean) < 0.3
    assert 1.8 < std < 2.2


def test_skewed_devices_run_five_minutes_ahead_and_are_tagged(sim_events: list[Event]) -> None:
    config = only(skew_device_share=1.0)
    records = injector(config).apply(sim_events)
    for event, record in zip(sim_events, records, strict=True):
        assert record.fault is FaultKind.CLOCK_SKEW
        decoded = decode_event(record.value)
        assert decoded.event_time - event.event_time == timedelta(seconds=300)
        assert decoded.produced_at == event.produced_at
        assert record.emit_at == event.event_time


def test_a_charge_point_is_skewed_for_good_once_decided(sim_events: list[Event]) -> None:
    config = only(skew_device_share=0.4)
    inj = injector(config)
    first_pass = inj.apply(sim_events)
    second_pass = inj.apply(sim_events)
    for event, a, b in zip(sim_events, first_pass, second_pass, strict=True):
        assert (a.fault is FaultKind.CLOCK_SKEW) == (b.fault is FaultKind.CLOCK_SKEW), event
    tagged = {e.charge_point_id for e, r in zip(sim_events, first_pass, strict=True)
              if r.fault is FaultKind.CLOCK_SKEW}  # fmt: skip
    clean = {e.charge_point_id for e, r in zip(sim_events, first_pass, strict=True)
             if r.fault is FaultKind.NONE}  # fmt: skip
    assert tagged
    assert clean
    assert not tagged & clean


def test_skew_moves_started_at_with_event_time_so_a_session_never_starts_after_it_ends(
    sim_events: list[Event],
) -> None:
    ended = of_type(sim_events, SessionEnded)
    assert ended
    config = replace(NO_FAULTS, skew_sigma_s=100_000.0)  # shifts of a day, in both directions
    records = injector(config).apply(list(ended))
    negative = 0
    for event, record in zip(ended, records, strict=True):
        decoded = decode_event(record.value)  # SessionEnded rejects started_at > event_time
        assert isinstance(decoded, SessionEnded)
        delta = decoded.event_time - event.event_time
        assert decoded.payload.started_at - event.payload.started_at == delta
        negative += delta < timedelta(0)
    assert 0 < negative < len(ended)


def test_heartbeats_without_connector_survive_every_fault(sim_events: list[Event]) -> None:
    beats = of_type(sim_events, Heartbeat)[:200]
    config = FaultConfig(malformed_rate=0.0)
    for record in injector(config).apply(list(beats)):
        decode_event(record.value)


# --- precedence ------------------------------------------------------------------------------


class FixedDraw(random.Random):
    """An RNG whose uniform draw is a fixed number, to pick a spot on the precedence axis."""

    def __init__(self, value: float) -> None:
        super().__init__(0)
        self.value = value

    def random(self) -> float:
        return self.value


# Seven rates of 0.1 lay the intervals of one draw end to end: MALFORMED [0, .1), DUPLICATE
# [.1, .2), VERY_LATE, LATE, OUT_OF_ORDER [.4, .5), then (after a skewed device) POWER_OUTLIER
# [.5, .6) and SOC_NULL [.6, .7).
PRECEDENCE = [
    (0.05, FaultKind.MALFORMED),
    (0.15, FaultKind.DUPLICATE),
    (0.25, FaultKind.VERY_LATE),
    (0.35, FaultKind.LATE),
    (0.45, FaultKind.OUT_OF_ORDER),
    (0.55, FaultKind.POWER_OUTLIER),
    (0.65, FaultKind.SOC_NULL),
    (0.95, FaultKind.NONE),
]
TEN_PERCENT = FaultConfig(
    malformed_rate=0.1,
    duplicate_rate=0.1,
    very_late_rate=0.1,
    late_rate=0.1,
    out_of_order_rate=0.1,
    power_outlier_rate=0.1,
    soc_null_rate=0.1,
    skew_sigma_s=0,
    skew_device_share=0,
)


@pytest.mark.parametrize(("draw", "kind"), PRECEDENCE)
def test_one_draw_picks_one_kind_in_the_order_of_precedence(
    sim_events: list[Event], draw: float, kind: FaultKind
) -> None:
    meter = first(sim_events, MeterValues)
    records = FaultInjector(TEN_PERCENT, FixedDraw(draw), PRODUCER_ID).apply([meter])
    # A duplicate leaves two records (the original goes out untouched); the others leave one.
    assert records[-1].fault is kind


@pytest.mark.parametrize("draw", [0.55, 0.65, 0.95])
def test_a_skewed_device_takes_the_slot_of_the_value_faults(
    sim_events: list[Event], draw: float
) -> None:
    config = replace(TEN_PERCENT, skew_device_share=1.0)
    meter = first(sim_events, MeterValues)
    record = FaultInjector(config, FixedDraw(draw), PRODUCER_ID).apply([meter])[0]
    assert record.fault is FaultKind.CLOCK_SKEW


def test_the_value_faults_do_not_apply_to_other_event_types(sim_events: list[Event]) -> None:
    beat = first(sim_events, Heartbeat)
    for draw in (0.55, 0.65):
        record = FaultInjector(TEN_PERCENT, FixedDraw(draw), PRODUCER_ID).apply([beat])[0]
        assert record.fault is FaultKind.NONE


def test_a_skewed_device_keeps_its_higher_precedence_tag(sim_events: list[Event]) -> None:
    records = injector(only(skew_device_share=1.0, out_of_order_rate=1.0)).apply(sim_events)
    assert {r.fault for r in records} == {FaultKind.OUT_OF_ORDER}
    for event, record in zip(sim_events, records, strict=True):  # the offset still applies
        assert decode_event(record.value).event_time - event.event_time == timedelta(seconds=300)


# --- emission queue --------------------------------------------------------------------------


def record_at(seconds: float, tag: str = "") -> OutgoingRecord:
    return OutgoingRecord(
        topic="t",
        key=tag.encode(),
        value=b"{}",
        headers=(),
        event_id=None,
        event_type=None,
        fault=FaultKind.NONE,
        emit_at=START + timedelta(seconds=seconds),
    )


def test_the_queue_returns_due_records_in_emit_order() -> None:
    queue = EmissionQueue()
    queue.push([record_at(5, "e"), record_at(1, "a"), record_at(3, "c")])
    queue.push([record_at(2, "b"), record_at(4, "d")])
    assert len(queue) == 5
    due = queue.pop_due(START + timedelta(seconds=3))
    assert [r.key for r in due] == [b"a", b"b", b"c"]
    assert len(queue) == 2
    assert queue.pop_due(START + timedelta(seconds=3)) == []
    assert [r.key for r in queue.pop_due(START + timedelta(days=1))] == [b"d", b"e"]
    assert len(queue) == 0


def test_records_with_the_same_emit_time_keep_their_insertion_order() -> None:
    queue = EmissionQueue()
    queue.push([record_at(1, str(i)) for i in range(20)])
    assert [r.key for r in queue.pop_due(START + timedelta(seconds=1))] == [
        str(i).encode() for i in range(20)
    ]


def test_pop_due_with_a_limit_returns_the_oldest_and_keeps_the_rest() -> None:
    queue = EmissionQueue()
    queue.push([record_at(s, str(s)) for s in (4, 1, 3, 2, 5)])
    now = START + timedelta(seconds=10)
    assert [r.key for r in queue.pop_due(now, limit=2)] == [b"1", b"2"]
    assert len(queue) == 3
    assert queue.pop_due(now, limit=0) == []
    assert len(queue) == 3
    assert [r.key for r in queue.pop_due(now, limit=99)] == [b"3", b"4", b"5"]


def test_pop_due_with_a_limit_ignores_records_not_yet_due() -> None:
    queue = EmissionQueue()
    queue.push([record_at(1, "a"), record_at(100, "z")])
    assert [r.key for r in queue.pop_due(START + timedelta(seconds=50), limit=5)] == [b"a"]


def test_next_due_is_the_earliest_emit_time_or_none() -> None:
    queue = EmissionQueue()
    assert queue.next_due() is None
    queue.push([record_at(9), record_at(4)])
    assert queue.next_due() == START + timedelta(seconds=4)
    queue.pop_due(START + timedelta(seconds=5))
    assert queue.next_due() == START + timedelta(seconds=9)


def test_the_queue_orders_what_the_injector_produced(sim_events: list[Event]) -> None:
    records = injector(FaultConfig(late_rate=0.3, duplicate_rate=0.3)).apply(sim_events)
    queue = EmissionQueue()
    queue.push(records)
    out = queue.pop_due(NOW + timedelta(days=1))
    assert len(out) == len(records)
    assert [r.emit_at for r in out] == sorted(r.emit_at for r in records)
