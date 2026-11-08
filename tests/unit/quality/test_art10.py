"""The Art. 10 metrics and report: pure functions over already-loaded inputs.

The known-shift PSI values are written as the formula's own arithmetic on the hand-counted bin
proportions, so these tests do not reuse the implementation. The report snapshots are literal
strings built from a report with literal metrics, independent of how the metrics are computed.
"""

from __future__ import annotations

import dataclasses
import json
import math
from datetime import UTC, date, datetime
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from streamhouse.quality import art10
from streamhouse.quality.art10 import (
    MALFORMED_DRIFT_FACTOR,
    MALFORMED_RATE_MAX,
    MIN_CURRENT_ROWS,
    MIN_REFERENCE_ROWS,
    MISSINGNESS_THRESHOLD,
    PSI_BINS,
    PSI_EPSILON,
    PSI_THRESHOLD,
    PSI_VARIABLES,
    REFERENCE_DAYS,
    REGION_SHARE_TOLERANCE_PP,
    Art10Inputs,
    Art10Report,
    Metric,
    build_report,
    psi,
    quantile_edges,
    region_share_gaps,
)

GENERATED = datetime(2026, 11, 4, 4, 30, tzinfo=UTC)
#: 500 values with 10 rows of each of 0..49: the nearest-rank cuts are 4, 9, ..., 44.
REFERENCE = [float(i % 50) for i in range(500)]
#: The same distribution as ``REFERENCE``, with 2 rows of each value: every bin holds 10 %.
CURRENT = [float(i % 50) for i in range(100)]
SESSION_VARIABLES = ("energy_kwh", "duration_min", "price_total")
#: Days of data per source when the seven days of the window are covered by all three.
FULL_WINDOW = {"sessions": 7, "readings": 7, "bronze": 7}


def _inputs(**changes: Any) -> Art10Inputs:
    """A day that passes every metric, exactly at the minimum sizes."""
    base = Art10Inputs(
        report_date=date(2026, 11, 3),
        reference_start=date(2026, 10, 27),
        reference_end=date(2026, 11, 2),
        current=dict.fromkeys(PSI_VARIABLES, CURRENT),
        reference=dict.fromkeys(PSI_VARIABLES, REFERENCE),
        sessions_by_region={"MAD": 50, "BCN": 50},
        connectors_by_region={"MAD": 10, "BCN": 10},
        null_rates={"energy_kwh": (0.0, 100), "price_total": (0.0, 100), "site_key": (0.0, 100)},
        malformed_current=(0, 1000),
        malformed_reference=(0, 7000),
    )
    return dataclasses.replace(base, **changes)


def _report(**changes: Any) -> Art10Report:
    return build_report(_inputs(**changes), generated_at=GENERATED)


def _metric(report: Art10Report, name: str) -> Metric:
    return next(metric for metric in report.metrics if metric.name == name)


def _session_metrics(report: Art10Report) -> list[Metric]:
    names = [f"psi_{v}" for v in SESSION_VARIABLES]
    names += ["region_share_max_gap_pp", "missing_energy_kwh", "missing_price_total"]
    names += ["unknown_site_key"]
    return [_metric(report, name) for name in names]


# --- constants ------------------------------------------------------------------------------------


def test_the_constants_are_the_adr_defaults() -> None:
    assert PSI_THRESHOLD == 0.2
    assert PSI_BINS == 10
    assert PSI_EPSILON == 1e-4
    assert REGION_SHARE_TOLERANCE_PP == 10.0
    assert MISSINGNESS_THRESHOLD == 0.01
    assert MALFORMED_RATE_MAX == 0.01
    assert MALFORMED_DRIFT_FACTOR == 2.0
    assert MIN_CURRENT_ROWS == 100
    assert MIN_REFERENCE_ROWS == 500
    assert REFERENCE_DAYS == 7


# --- quantile edges -------------------------------------------------------------------------------


def test_the_edges_are_the_interior_nearest_rank_cuts() -> None:
    assert quantile_edges([float(v) for v in range(1, 101)]) == [
        10.0,
        20.0,
        30.0,
        40.0,
        50.0,
        60.0,
        70.0,
        80.0,
        90.0,
    ]


def test_repeated_cuts_collapse_and_the_maximum_is_never_a_cut() -> None:
    assert quantile_edges([0.0] * 90 + [1.0] * 10) == [0.0]


def test_a_constant_reference_has_no_edges() -> None:
    assert quantile_edges([7.0] * 50) == []


def test_a_single_value_has_no_edges() -> None:
    assert quantile_edges([3.0]) == []


def test_the_edges_ignore_missing_values_and_the_input_order() -> None:
    values = [float("nan"), 3.0, None, 1.0, 2.0, float("inf"), 4.0]
    assert quantile_edges(values, bins=2) == [2.0]  # type: ignore[arg-type]


def test_the_edges_of_an_empty_sample_are_an_error() -> None:
    with pytest.raises(ValueError, match="finite"):
        quantile_edges([float("nan")])


# --- PSI ------------------------------------------------------------------------------------------


def test_the_psi_of_two_equal_samples_is_zero() -> None:
    sample = [float(v) for v in range(1, 201)]
    assert psi(sample, sample) == pytest.approx(0.0, abs=1e-12)


def test_a_known_shift_gives_the_hand_computed_psi() -> None:
    # Edges 10, 20, ..., 90; each reference bin holds 10 %. Shifting by 10 empties the first bin
    # (floored at 1e-4) and puts 20 % in the last; the eight bins in between are unchanged.
    reference = [float(v) for v in range(1, 101)]
    current = [float(v) for v in range(11, 111)]
    expected = (1e-4 - 0.1) * math.log(1e-4 / 0.1) + (0.2 - 0.1) * math.log(0.2 / 0.1)
    assert psi(reference, current) == pytest.approx(expected, abs=1e-9)


def test_a_current_value_outside_the_reference_range_falls_in_the_outer_bins() -> None:
    reference = [float(v) for v in range(1, 101)]
    current = [-1000.0] * 50 + [1000.0] * 50
    expected = 2 * (0.5 - 0.1) * math.log(0.5 / 0.1) + 8 * (1e-4 - 0.1) * math.log(1e-4 / 0.1)
    assert psi(reference, current) == pytest.approx(expected, abs=1e-9)


def test_an_empty_bin_does_not_give_an_infinite_psi() -> None:
    reference = [float(v) for v in range(1, 101)]
    result = psi(reference, [5.0] * 100)
    assert math.isfinite(result)
    assert result > PSI_THRESHOLD


def test_a_constant_reference_has_one_bin_and_a_psi_of_zero() -> None:
    assert psi([7.0] * 50, [7.0] * 20) == 0.0
    assert psi([7.0] * 50, [1.0, 2.0, 900.0]) == 0.0


def test_missing_values_are_dropped_before_the_psi() -> None:
    reference: list[Any] = [float(v) for v in range(1, 101)]
    current: list[Any] = [float(v) for v in range(11, 111)]
    dirty_reference = [*reference, float("nan"), None]
    dirty_current = [float("nan"), *current, None, float("-inf")]
    assert psi(dirty_reference, dirty_current) == psi(reference, current)


def test_the_epsilon_and_bins_can_be_set() -> None:
    reference = [float(v) for v in range(1, 101)]
    current = [float(v) for v in range(1, 51)]
    # Two bins (cut at 50): every current value is in the first; the second is floored at epsilon.
    expected = (1.0 - 0.5) * math.log(1.0 / 0.5) + (0.01 - 0.5) * math.log(0.01 / 0.5)
    assert psi(reference, current, bins=2, epsilon=0.01) == pytest.approx(expected, abs=1e-9)


@pytest.mark.parametrize(
    ("reference", "current"),
    [([], [1.0]), ([1.0], []), ([float("nan")], [1.0]), ([1.0], [None])],
)
def test_the_psi_of_an_empty_sample_is_an_error(reference: list[Any], current: list[Any]) -> None:
    with pytest.raises(ValueError, match="finite"):
        psi(reference, current)


_finite = st.floats(allow_nan=False, allow_infinity=False)
_junk: st.SearchStrategy[Any] = st.sampled_from([float("nan"), float("inf"), float("-inf"), None])
_constant = _finite.flatmap(lambda value: st.lists(st.just(value), min_size=1, max_size=50))
_tiny = st.lists(_finite, min_size=1, max_size=3)
_skewed = st.builds(
    lambda common, rare, count: [common] * count + rare,
    _finite,
    st.lists(_finite, max_size=5),
    st.integers(min_value=20, max_value=200),
)
_values = st.one_of(_constant, _tiny, _skewed, st.lists(_finite, min_size=1, max_size=200))
_samples = st.tuples(_values, st.lists(_junk, max_size=5))


@given(reference=_samples, current=_samples)
def test_the_psi_is_finite_and_non_negative_for_any_non_empty_sample(
    reference: tuple[list[float], list[Any]], current: tuple[list[float], list[Any]]
) -> None:
    result = psi(reference[0] + reference[1], current[1] + current[0])
    assert math.isfinite(result)
    assert result >= 0.0


# --- region shares --------------------------------------------------------------------------------


def test_the_gaps_are_percentage_points_over_the_union_of_regions() -> None:
    gaps = region_share_gaps({"MAD": 60, "BCN": 40}, {"MAD": 50, "VLC": 50})
    assert gaps == pytest.approx({"BCN": 40.0, "MAD": 10.0, "VLC": -50.0})
    assert list(gaps) == ["BCN", "MAD", "VLC"]


def test_a_region_without_reference_counts_against_zero() -> None:
    assert region_share_gaps({"MAD": 80, "ZAZ": 20}, {"MAD": 96})["ZAZ"] == pytest.approx(20.0)


def test_no_observations_or_no_reference_give_shares_of_zero() -> None:
    assert region_share_gaps({}, {"MAD": 10}) == pytest.approx({"MAD": -100.0})
    assert region_share_gaps({"MAD": 10}, {}) == pytest.approx({"MAD": 100.0})
    assert region_share_gaps({}, {}) == {}


def test_a_gap_of_twelve_points_is_a_breach() -> None:
    metric = _metric(_report(sessions_by_region={"MAD": 62, "BCN": 38}), "region_share_max_gap_pp")
    assert metric.status == "breach"
    assert metric.value == pytest.approx(12.0)
    assert metric.threshold == 10.0
    assert metric.detail["gaps_pp"] == pytest.approx({"BCN": -12.0, "MAD": 12.0})


def test_a_gap_of_nine_point_nine_points_passes() -> None:
    metric = _metric(
        _report(sessions_by_region={"MAD": 599, "BCN": 401}), "region_share_max_gap_pp"
    )
    assert metric.status == "pass"
    assert metric.value == pytest.approx(9.9)


def test_a_gap_of_exactly_the_tolerance_passes() -> None:
    metric = _metric(_report(sessions_by_region={"MAD": 60, "BCN": 40}), "region_share_max_gap_pp")
    assert metric.value == 10.0
    assert metric.status == "pass"


def test_float_noise_at_the_tolerance_is_not_a_breach(monkeypatch: pytest.MonkeyPatch) -> None:
    sessions, connectors = {"A": 10, "B": 20}, {"A": 7, "B": 23}
    # The case is only worth testing while the raw difference really is above the tolerance.
    assert max(abs(gap) for gap in region_share_gaps(sessions, connectors).values()) > 10.0
    monkeypatch.setattr(art10, "MIN_CURRENT_ROWS", 30)
    metric = _metric(
        _report(sessions_by_region=sessions, connectors_by_region=connectors),
        "region_share_max_gap_pp",
    )
    assert metric.value == 10.0
    assert metric.status == "pass"


def test_a_gap_just_above_the_tolerance_after_rounding_is_a_breach() -> None:
    metric = _metric(
        _report(
            sessions_by_region={"MAD": 600_001, "BCN": 399_999},
            connectors_by_region={"MAD": 50, "BCN": 50},
        ),
        "region_share_max_gap_pp",
    )
    assert metric.value == pytest.approx(10.0001)
    assert metric.status == "breach"


def test_a_large_region_without_connectors_is_a_breach_against_zero() -> None:
    metric = _metric(
        _report(sessions_by_region={"MAD": 80, "ZAZ": 20}, connectors_by_region={"MAD": 96}),
        "region_share_max_gap_pp",
    )
    assert metric.status == "breach"
    assert metric.value == pytest.approx(20.0)
    assert metric.detail["gaps_pp"]["ZAZ"] == pytest.approx(20.0)
    assert metric.detail["regions_without_connectors"] == ["ZAZ"]


def test_a_small_region_without_connectors_is_never_a_pass() -> None:
    metric = _metric(
        _report(
            sessions_by_region={"MAD": 95, "ZAZ": 5},
            connectors_by_region={"MAD": 96},
        ),
        "region_share_max_gap_pp",
    )
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail["reason"] == "region_without_connectors"
    assert metric.detail["regions_without_connectors"] == ["ZAZ"]
    assert metric.detail["gaps_pp"]["ZAZ"] == pytest.approx(5.0)


def test_a_region_with_zero_connectors_is_a_region_without_connectors() -> None:
    metric = _metric(
        _report(
            sessions_by_region={"MAD": 95, "ZAZ": 5},
            connectors_by_region={"MAD": 96, "ZAZ": 0},
        ),
        "region_share_max_gap_pp",
    )
    assert metric.status == "insufficient_data"


def test_a_region_with_connectors_but_no_sessions_is_only_a_negative_gap() -> None:
    metric = _metric(
        _report(
            sessions_by_region={"MAD": 96, "BCN": 4},
            connectors_by_region={"MAD": 90, "BCN": 5, "VLC": 5},
        ),
        "region_share_max_gap_pp",
    )
    assert metric.status == "pass"
    assert metric.detail["gaps_pp"]["VLC"] == pytest.approx(-5.0)
    assert metric.detail["regions_without_connectors"] == []


@pytest.mark.parametrize("sessions", [{"MAD": 99}, {"MAD": 50, "BCN": 49}, {}])
def test_fewer_than_100_sessions_is_insufficient_for_the_region_share(
    sessions: dict[str, int],
) -> None:
    metric = _metric(_report(sessions_by_region=sessions), "region_share_max_gap_pp")
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail["reason"] == "too_few_current_rows"


def test_an_empty_connector_reference_is_insufficient_for_the_region_share() -> None:
    metric = _metric(_report(connectors_by_region={}), "region_share_max_gap_pp")
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail["reason"] == "no_connectors_in_reference"


def test_the_connector_census_is_not_held_to_the_sample_minimum() -> None:
    connectors = {"MAD": 48, "BCN": 48}
    assert sum(connectors.values()) < MIN_REFERENCE_ROWS
    metric = _metric(_report(connectors_by_region=connectors), "region_share_max_gap_pp")
    assert metric.status == "pass"
    assert metric.value == pytest.approx(0.0)


# --- PSI metrics ----------------------------------------------------------------------------------


def test_the_report_has_one_psi_metric_per_variable() -> None:
    report = _report()
    names = {metric.name for metric in report.metrics}
    assert {f"psi_{variable}" for variable in PSI_VARIABLES} <= names
    assert PSI_VARIABLES == ("energy_kwh", "duration_min", "price_total", "avg_power_w")


def test_a_stable_distribution_passes_with_its_sizes_in_the_detail() -> None:
    metric = _metric(_report(), "psi_energy_kwh")
    assert metric.status == "pass"
    assert metric.value == pytest.approx(0.0)
    assert metric.threshold == 0.2
    assert metric.detail["current_rows"] == 100
    assert metric.detail["reference_rows"] == 500
    assert metric.detail["bins"] == 10


def test_a_shifted_distribution_is_a_breach() -> None:
    current = {**_inputs().current, "price_total": [1000.0] * 100}
    report = _report(current=current)
    metric = _metric(report, "psi_price_total")
    assert metric.status == "breach"
    assert metric.value is not None
    assert metric.value > PSI_THRESHOLD
    assert report.status == "breach"


@pytest.mark.parametrize(
    ("value", "status"),
    [(PSI_THRESHOLD, "pass"), (math.nextafter(PSI_THRESHOLD, 1.0), "breach")],
)
def test_a_psi_is_a_breach_only_above_the_threshold(
    monkeypatch: pytest.MonkeyPatch, value: float, status: str
) -> None:
    monkeypatch.setattr(art10, "psi", lambda *_args, **_kwargs: value)
    assert _metric(_report(), "psi_avg_power_w").status == status


@pytest.mark.parametrize(
    ("current", "reference", "reason"),
    [
        (CURRENT[:99], REFERENCE, "too_few_current_rows"),
        (CURRENT, REFERENCE[:499], "too_few_reference_rows"),
        (CURRENT[:99], REFERENCE[:499], "too_few_current_rows"),
        ([], REFERENCE, "too_few_current_rows"),
        (CURRENT, [], "too_few_reference_rows"),
    ],
)
def test_too_few_rows_are_insufficient_for_the_psi(
    current: list[float], reference: list[float], reason: str
) -> None:
    report = _report(
        current={**_inputs().current, "energy_kwh": current},
        reference={**_inputs().reference, "energy_kwh": reference},
    )
    metric = _metric(report, "psi_energy_kwh")
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail["reason"] == reason
    assert metric.detail["current_rows"] == len(current)
    assert metric.detail["reference_rows"] == len(reference)


def test_the_row_minimums_count_only_the_values_that_are_present() -> None:
    padded: list[Any] = [*CURRENT[:99], float("nan"), None]
    report = _report(current={**_inputs().current, "energy_kwh": padded})
    metric = _metric(report, "psi_energy_kwh")
    assert metric.status == "insufficient_data"
    assert metric.detail["current_rows"] == 99


def test_a_variable_missing_from_the_inputs_is_insufficient() -> None:
    report = _report(current={}, reference={})
    for variable in PSI_VARIABLES:
        assert _metric(report, f"psi_{variable}").status == "insufficient_data"


def test_a_reference_window_with_fewer_days_of_data_is_insufficient() -> None:
    report = _report(reference_days={**FULL_WINDOW, "sessions": 6})
    metric = _metric(report, "psi_energy_kwh")
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail["reason"] == "incomplete_reference_window"
    assert metric.detail["reference_days_observed"] == 6
    assert metric.detail["reference_days_expected"] == 7
    assert metric.detail["reference_source"] == "sessions"
    assert report.status == "insufficient_data"


def test_a_reference_window_with_every_day_of_data_passes() -> None:
    assert _report(reference_days=FULL_WINDOW).status == "pass"


def test_the_days_observed_can_be_unknown() -> None:
    assert _report(reference_days={}).status == "pass"


def test_a_source_absent_from_the_days_observed_is_unknown_for_its_own_metrics() -> None:
    report = _report(reference_days={"sessions": 7})
    assert report.status == "pass"


@pytest.mark.parametrize(
    ("source", "voided"),
    [
        ("sessions", {"psi_energy_kwh", "psi_duration_min", "psi_price_total"}),
        ("readings", {"psi_avg_power_w"}),
        ("bronze", {"malformed_rate"}),
    ],
)
def test_a_short_source_voids_only_the_metrics_read_from_it(source: str, voided: set[str]) -> None:
    # Bronze partitions by ingest_date: a backfill's whole history lands on one day, and that
    # says nothing about the session PSIs; and meter readings on one day must not pass.
    report = _report(reference_days={**FULL_WINDOW, source: 1})
    for metric in report.metrics:
        if metric.name in voided:
            assert metric.status == "insufficient_data", metric.name
            assert metric.value is None, metric.name
            assert metric.detail["reason"] == "incomplete_reference_window", metric.name
            assert metric.detail["reference_days_observed"] == 1, metric.name
            assert metric.detail["reference_source"] == source, metric.name
        else:
            assert metric.status == "pass", metric.name


def test_the_window_rule_does_not_apply_to_the_metrics_without_a_window() -> None:
    report = _report(reference_days={"sessions": 1, "readings": 1, "bronze": 1})
    assert _metric(report, "region_share_max_gap_pp").status == "pass"
    assert _metric(report, "missing_energy_kwh").status == "pass"


# --- null rates -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "key"),
    [
        ("missing_energy_kwh", "energy_kwh"),
        ("missing_price_total", "price_total"),
        ("unknown_site_key", "site_key"),
    ],
)
def test_the_null_rates_compare_against_one_percent(name: str, key: str) -> None:
    def rate_is(value: float) -> Metric:
        rates = {**_inputs().null_rates, key: (value, 1000)}
        return _metric(_report(null_rates=rates), name)

    above, at = rate_is(0.011), rate_is(0.01)
    assert above.status == "breach"
    assert above.value == 0.011
    assert above.threshold == 0.01
    assert above.detail == {"rows": 1000}
    assert at.status == "pass"


@pytest.mark.parametrize("rows", [0, 99])
def test_too_few_sessions_are_insufficient_for_a_null_rate(rows: int) -> None:
    rates = {**_inputs().null_rates, "site_key": (0.5, rows)}
    metric = _metric(_report(null_rates=rates), "unknown_site_key")
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail == {"reason": "too_few_current_rows", "rows": rows, "minimum": 100}


def test_a_null_rate_that_is_not_a_number_is_never_a_pass() -> None:
    rates = {**_inputs().null_rates, "energy_kwh": (float("nan"), 1000)}
    metric = _metric(_report(null_rates=rates), "missing_energy_kwh")
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail == {"reason": "rate_not_a_number", "rows": 1000}


def test_a_null_rate_missing_from_the_inputs_is_insufficient() -> None:
    assert _metric(_report(null_rates={}), "unknown_site_key").status == "insufficient_data"


# --- malformed rate -------------------------------------------------------------------------------


def _malformed(current: tuple[int, int], reference: tuple[int, int]) -> Metric:
    report = _report(malformed_current=current, malformed_reference=reference)
    return _metric(report, "malformed_rate")


def test_a_malformed_rate_above_both_limits_is_a_breach() -> None:
    metric = _malformed((15, 1000), (5, 1000))
    assert metric.status == "breach"
    assert metric.value == pytest.approx(0.015)
    assert metric.threshold == 0.01
    assert metric.detail["reference_rate"] == pytest.approx(0.005)
    assert metric.detail["current_rows"] == 1000


def test_a_malformed_rate_that_has_not_doubled_passes() -> None:
    metric = _malformed((15, 1000), (10, 1000))
    assert metric.status == "pass"
    assert metric.value == pytest.approx(0.015)


def test_a_malformed_rate_of_exactly_double_the_reference_passes() -> None:
    metric = _malformed((20, 1000), (10, 1000))
    assert metric.value == pytest.approx(0.02)
    assert metric.detail["reference_rate"] == pytest.approx(0.01)
    assert metric.status == "pass"


def test_a_malformed_rate_under_the_maximum_passes_even_if_it_doubled() -> None:
    assert _malformed((10, 1000), (1, 1000)).status == "pass"


def test_a_malformed_rate_with_a_clean_reference_breaches_above_the_maximum() -> None:
    assert _malformed((11, 1000), (0, 1000)).status == "breach"


@pytest.mark.parametrize(
    ("current", "reference", "reason"),
    [
        ((0, 99), (0, 500), "too_few_current_rows"),
        ((0, 0), (0, 500), "too_few_current_rows"),
        ((0, 100), (0, 499), "too_few_reference_rows"),
        ((0, 100), (0, 0), "too_few_reference_rows"),
    ],
)
def test_too_few_bronze_records_are_insufficient_for_the_malformed_rate(
    current: tuple[int, int], reference: tuple[int, int], reason: str
) -> None:
    metric = _malformed(current, reference)
    assert metric.status == "insufficient_data"
    assert metric.value is None
    assert metric.detail["reason"] == reason


def test_an_incomplete_window_is_insufficient_for_the_malformed_rate() -> None:
    report = _report(reference_days={**FULL_WINDOW, "bronze": 3})
    metric = _metric(report, "malformed_rate")
    assert metric.status == "insufficient_data"
    assert metric.detail["reason"] == "incomplete_reference_window"


# --- report status --------------------------------------------------------------------------------


def _report_of(*statuses: str) -> Art10Report:
    metrics = tuple(
        Metric(f"m{index}", None, 1.0, status, {})  # type: ignore[arg-type]
        for index, status in enumerate(statuses)
    )
    return Art10Report(
        report_date=date(2026, 11, 3),
        reference_start=date(2026, 10, 27),
        reference_end=date(2026, 11, 2),
        generated_at=GENERATED,
        metrics=metrics,
    )


@pytest.mark.parametrize(
    ("statuses", "expected"),
    [
        (("pass", "pass"), "pass"),
        (("pass", "insufficient_data"), "insufficient_data"),
        (("pass", "breach"), "breach"),
        (("insufficient_data", "breach", "pass"), "breach"),
    ],
)
def test_the_report_status_is_the_worst_of_its_metrics(
    statuses: tuple[str, ...], expected: str
) -> None:
    assert _report_of(*statuses).status == expected


def test_a_report_without_metrics_is_not_a_pass() -> None:
    assert _report_of().status == "insufficient_data"


def test_a_day_without_sessions_makes_every_session_metric_insufficient() -> None:
    current = {**_inputs().current, **{variable: [] for variable in SESSION_VARIABLES}}
    report = _report(
        current=current,
        sessions_by_region={},
        null_rates={"energy_kwh": (0.0, 0), "price_total": (0.0, 0), "site_key": (0.0, 0)},
    )
    for metric in _session_metrics(report):
        assert metric.status == "insufficient_data", metric.name
        assert metric.value is None, metric.name
    assert _metric(report, "psi_avg_power_w").status == "pass"
    assert report.status == "insufficient_data"


def test_a_passing_day_passes() -> None:
    report = _report()
    assert report.status == "pass"
    assert all(metric.status == "pass" for metric in report.metrics)
    assert (report.report_date, report.reference_start, report.reference_end) == (
        date(2026, 11, 3),
        date(2026, 10, 27),
        date(2026, 11, 2),
    )
    assert report.generated_at == GENERATED


def test_the_metrics_come_in_a_stable_order() -> None:
    assert [metric.name for metric in _report().metrics] == [
        "psi_energy_kwh",
        "psi_duration_min",
        "psi_price_total",
        "psi_avg_power_w",
        "region_share_max_gap_pp",
        "missing_energy_kwh",
        "missing_price_total",
        "unknown_site_key",
        "malformed_rate",
    ]


# --- serialisation --------------------------------------------------------------------------------


def _reject_special_number(constant: str) -> None:
    raise AssertionError(f"special number in the JSON: {constant}")


SNAPSHOT_REPORT = Art10Report(
    report_date=date(2026, 11, 3),
    reference_start=date(2026, 10, 27),
    reference_end=date(2026, 11, 2),
    generated_at=GENERATED,
    metrics=(
        Metric(
            "psi_energy_kwh",
            0.123456789,
            0.2,
            "pass",
            {"bins": 10, "current_rows": 100, "reference_rows": 500},
        ),
        Metric(
            "region_share_max_gap_pp",
            12.3456789,
            10.0,
            "breach",
            {
                "regions_without_connectors": [],
                "gaps_pp": {"MAD": 12.3456789, "BCN": -12.3456789},
                "sessions": 800,
            },
        ),
        Metric(
            "malformed_rate",
            None,
            0.01,
            "insufficient_data",
            {"reason": "too_few_current_rows", "current_rows": 99, "minimum": 100},
        ),
    ),
)

EXPECTED_JSON = """\
{
  "generated_at": "2026-11-04T04:30:00+00:00",
  "metrics": [
    {
      "detail": {
        "bins": 10,
        "current_rows": 100,
        "reference_rows": 500
      },
      "name": "psi_energy_kwh",
      "status": "pass",
      "threshold": 0.2,
      "value": 0.123457
    },
    {
      "detail": {
        "gaps_pp": {
          "BCN": -12.345679,
          "MAD": 12.345679
        },
        "regions_without_connectors": [],
        "sessions": 800
      },
      "name": "region_share_max_gap_pp",
      "status": "breach",
      "threshold": 10.0,
      "value": 12.345679
    },
    {
      "detail": {
        "current_rows": 99,
        "minimum": 100,
        "reason": "too_few_current_rows"
      },
      "name": "malformed_rate",
      "status": "insufficient_data",
      "threshold": 0.01,
      "value": null
    }
  ],
  "reference_end": "2026-11-02",
  "reference_start": "2026-10-27",
  "report_date": "2026-11-03",
  "status": "breach"
}"""

EXPECTED_MARKDOWN = """\
# Informe de representatividad y sesgo (Art. 10 del Reglamento de IA)

- **Día evaluado:** 2026-11-03
- **Ventana de referencia:** 2026-10-27 a 2026-11-02
- **Generado:** 2026-11-04T04:30:00+00:00
- **Estado:** incumple

| Métrica | Valor | Umbral | n | Estado | Motivo |
| --- | ---: | ---: | ---: | --- | --- |
| PSI de energy_kwh | 0,1235 | 0,2000 | 100 | cumple | — |
| Brecha máxima de cuota por región (pp) | 12,35 pp | 10,00 pp | 800 | incumple | — |
| Tasa de malformados | — | > 1 % y > 2 × referencia (—) | 99 | datos insuficientes | pocas filas en el día |

> Informe técnico generado automáticamente, sin valor de asesoramiento legal.
"""  # noqa: E501, RUF001


def test_the_json_is_the_snapshot() -> None:
    assert SNAPSHOT_REPORT.to_json() == EXPECTED_JSON


def test_the_markdown_is_the_snapshot() -> None:
    assert SNAPSHOT_REPORT.to_markdown() == EXPECTED_MARKDOWN


MALFORMED_CONDITION = "> 1 % y > 2 × referencia"  # noqa: RUF001


def _row(report: Art10Report, label: str) -> str:
    return next(
        line for line in report.to_markdown().splitlines() if line.startswith(f"| {label} |")
    )


def test_the_malformed_row_states_the_compound_condition_and_the_reference_rate() -> None:
    report = _report(malformed_current=(15, 1000), malformed_reference=(10, 1000))
    assert _row(report, "Tasa de malformados") == (
        f"| Tasa de malformados | 1,50 % | {MALFORMED_CONDITION} (1,00 %) | 1000 | cumple | — |"
    )


def test_the_malformed_row_of_a_breach_shows_why_it_is_one() -> None:
    report = _report(malformed_current=(15, 1000), malformed_reference=(5, 1000))
    assert _row(report, "Tasa de malformados") == (
        f"| Tasa de malformados | 1,50 % | {MALFORMED_CONDITION} (0,50 %) | 1000 | incumple | — |"
    )


@pytest.mark.parametrize(
    ("reason", "label"),
    [
        ("too_few_current_rows", "pocas filas en el día"),
        ("too_few_reference_rows", "pocas filas en la referencia"),
        ("incomplete_reference_window", "ventana de referencia incompleta"),
        ("no_connectors_in_reference", "referencia sin conectores"),
        ("region_without_connectors", "región sin conectores"),
        ("rate_not_a_number", "tasa no numérica"),
        ("no_marts", "Gold aún no existe"),
    ],
)
def test_the_markdown_gives_the_reason_of_insufficient_data(reason: str, label: str) -> None:
    metric = Metric("m", None, 1.0, "insufficient_data", {"reason": reason})
    report = dataclasses.replace(_report_of(), metrics=(metric,))
    assert _row(report, "m") == f"| m | — | 1,0000 | — | datos insuficientes | {label} |"


def test_the_reason_of_a_real_insufficient_metric_is_in_its_row() -> None:
    report = _report(reference_days={**FULL_WINDOW, "sessions": 6})
    assert _row(report, "PSI de energy_kwh").endswith(
        "| 100 | datos insuficientes | ventana de referencia incompleta |"
    )


def test_the_rates_are_percentages_the_gap_has_pp_and_the_psi_is_a_plain_number() -> None:
    report = _report(
        null_rates={
            "energy_kwh": (0.0263, 1000),
            "price_total": (0.0, 100),
            "site_key": (0.0, 100),
        },
        sessions_by_region={"MAD": 600, "BCN": 400},
    )
    assert _row(report, "Ausencias en energy_kwh") == (
        "| Ausencias en energy_kwh | 2,63 % | 1,00 % | 1000 | incumple | — |"
    )
    assert _row(report, "Brecha máxima de cuota por región (pp)") == (
        "| Brecha máxima de cuota por región (pp) | 10,00 pp | 10,00 pp | 1000 | cumple | — |"
    )
    assert _row(report, "PSI de energy_kwh") == (
        "| PSI de energy_kwh | 0,0000 | 0,2000 | 100 | cumple | — |"
    )


def test_n_is_the_rows_the_metric_used_and_a_dash_when_there_is_none() -> None:
    assert _row(_report(current={}, reference={}), "PSI de energy_kwh").split(" | ")[3] == "0"
    assert _row(_report(marts_present=False), "PSI de energy_kwh").split(" | ")[3] == "—"
    report = _report()
    assert _row(report, "Tasa de malformados").split(" | ")[3] == "1000"


def test_without_marts_every_gold_metric_says_so_and_malformed_reads_bronze() -> None:
    report = _report(
        current={}, reference={}, sessions_by_region={}, null_rates={}, marts_present=False
    )
    gold = [m for m in report.metrics if m.name != "malformed_rate"]
    assert len(gold) == 8
    assert {m.status for m in gold} == {"insufficient_data"}
    assert {m.value for m in gold} == {None}
    assert {m.detail["reason"] for m in gold} == {"no_marts"}
    assert _metric(report, "malformed_rate").status == "pass"
    assert _row(report, "Ausencias en price_total").endswith(
        "| — | datos insuficientes | Gold aún no existe |"
    )


def test_a_null_region_count_goes_to_the_detail_of_the_region_metric() -> None:
    assert _metric(_report(null_regions=3), "region_share_max_gap_pp").detail["null_regions"] == 3
    assert _metric(_report(), "region_share_max_gap_pp").detail["null_regions"] == 0


def test_a_reason_without_a_label_is_shown_as_it_is() -> None:
    metric = Metric("m", None, 1.0, "insufficient_data", {"reason": "something_new"})
    report = dataclasses.replace(_report_of(), metrics=(metric,))
    assert _row(report, "m").endswith("| something_new |")


def test_every_metric_of_a_real_report_has_a_spanish_label() -> None:
    table = _report().to_markdown()
    for label in (
        "PSI de energy_kwh",
        "PSI de duration_min",
        "PSI de price_total",
        "PSI de avg_power_w",
        "Brecha máxima de cuota por región (pp)",
        "Ausencias en energy_kwh",
        "Ausencias en price_total",
        "site_key desconocido",
        "Tasa de malformados",
    ):
        assert f"| {label} |" in table
    assert "psi_energy_kwh" not in table


def test_a_metric_without_a_label_keeps_its_name() -> None:
    assert "| m0 |" in _report_of("pass").to_markdown()


def test_the_json_of_a_real_report_parses_without_special_numbers() -> None:
    for report in (_report(), _report(sessions_by_region={}), _report(current={}, reference={})):
        payload = json.loads(report.to_json(), parse_constant=_reject_special_number)
        assert payload["status"] == report.status
        assert len(payload["metrics"]) == 9


def test_special_numbers_in_a_detail_become_null() -> None:
    metric = Metric(
        "m",
        float("nan"),
        float("inf"),
        "insufficient_data",
        {"a": float("nan"), "b": [float("inf"), 1.5], "c": {"d": float("-inf")}, "e": (1, 2)},
    )
    report = dataclasses.replace(_report_of(), metrics=(metric,))
    payload = json.loads(report.to_json(), parse_constant=_reject_special_number)
    assert payload["metrics"][0]["value"] is None
    assert payload["metrics"][0]["threshold"] is None
    assert payload["metrics"][0]["detail"] == {
        "a": None,
        "b": [None, 1.5],
        "c": {"d": None},
        "e": [1, 2],
    }


def test_a_tiny_negative_number_is_not_written_as_minus_zero() -> None:
    metric = Metric("m", -1e-9, 1.0, "pass", {})
    assert '"value": 0.0' in dataclasses.replace(_report_of(), metrics=(metric,)).to_json()
