"""The suites of ``streamhouse.quality.suites``, proved with good and bad frames and the fixtures.

Per suite: the good frame of ``datasets`` passes with nothing failed, and each expectation has a bad
frame that breaks only it, so the suite fails exactly that expectation under its own severity.
Every case of every suite runs in one ``run_suites`` call (one GX context, a few seconds), under
case names; the tests read the results. The fixtures of ``tests/fixtures/lakehouse`` loaded with
``load_layer`` must pass every ``critical`` expectation on the three days they hold.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from streamhouse.lakehouse import duck
from streamhouse.quality import frames, suites
from streamhouse.quality.frames import Layer, load_layer
from streamhouse.quality.runner import (
    MISSING_FRAME,
    SuiteResult,
    expectation_label,
    run_suites,
)
from streamhouse.quality.suites import SUITES
from tests.unit.quality import datasets
from tests.unit.quality.conftest import Gold
from tests.unit.quality.datasets import BAD, GOOD

PROFILE = frames.PROFILE_SUFFIX
FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "lakehouse"
DAYS = [date(2026, 11, 1) + timedelta(days=n) for n in range(3)]
LAYERS: tuple[Layer, ...] = ("bronze", "silver", "aggregates", "gold")
LOGICAL_SUITES = {
    "bronze_events",
    "silver_meter_values",
    "silver_payment_receipts",
    "silver_quarantine",
    "aggregates_cp_metrics_1m",
    "aggregates_charging_sessions",
    "gold_fact_charging_session",
    "gold_fact_meter_reading_1min",
}
BY_NAME = {spec.name: spec for spec in SUITES}
CASES = list(BAD)
DAY = DAYS[1]


def _severity(suite: str, label: str) -> str:
    (expectation,) = (e for e in BY_NAME[suite].expectations if expectation_label(e) == label)
    return str(expectation.severity.value)


# --- the catalogue ----------------------------------------------------------------------------


def test_the_suites_cover_the_four_layers_with_a_profile_beside_each_suite() -> None:
    names = [spec.name for spec in SUITES]
    assert len(names) == len(set(names))
    assert {spec.layer for spec in SUITES} == set(LAYERS)
    assert {name.removesuffix(PROFILE) for name in names} == LOGICAL_SUITES
    assert set(names) == LOGICAL_SUITES | {f"{name}{PROFILE}" for name in LOGICAL_SUITES}
    for spec in SUITES:
        sibling = BY_NAME[spec.name.removesuffix(PROFILE)]
        assert spec.layer == sibling.layer


def test_every_expectation_states_its_severity_and_has_a_distinct_label() -> None:
    for spec in SUITES:
        labels = [expectation_label(e) for e in spec.expectations]
        assert len(labels) == len(set(labels)), spec.name
        for expectation in spec.expectations:
            assert "severity" in expectation.__fields_set__, (spec.name, expectation)
            assert expectation.severity.value in {"critical", "warning"}


def test_there_is_a_bad_frame_for_every_expectation_and_a_good_frame_for_every_suite() -> None:
    declared = {(s.name, expectation_label(e)) for s in SUITES for e in s.expectations}
    assert set(BAD) == declared
    assert set(GOOD) == set(BY_NAME)


# --- good and bad frames ----------------------------------------------------------------------


@pytest.fixture(scope="module")
def good_run() -> dict[str, SuiteResult]:
    run = run_suites(GOOD, SUITES, day=DAY)
    return {result.suite: result for result in run.results}


@pytest.fixture(scope="module")
def bad_run() -> dict[tuple[str, str], SuiteResult]:
    """Every bad frame through its own suite, under a case name, in a single GX context."""
    names = {case: f"case{n}" for n, case in enumerate(CASES)}
    suites = [
        dataclasses.replace(BY_NAME[suite], name=names[(suite, label)]) for suite, label in CASES
    ]
    frames_by_name = {names[case]: frame for case, frame in BAD.items()}
    run = run_suites(frames_by_name, suites, day=DAY)
    by_name = {result.suite: result for result in run.results}
    return {case: by_name[names[case]] for case in CASES}


@pytest.mark.parametrize("suite", sorted(BY_NAME))
def test_the_good_frame_of_each_suite_passes_with_no_failures(
    good_run: dict[str, SuiteResult], suite: str
) -> None:
    result = good_run[suite]
    assert result.failed == ()
    assert (result.success, result.critical_failures, result.warning_failures) == (True, 0, 0)
    assert result.evaluated == len(BY_NAME[suite].expectations)


@pytest.mark.parametrize(("suite", "label"), CASES, ids=[f"{s}-{label}" for s, label in CASES])
def test_a_bad_frame_fails_only_its_expectation_with_that_expectations_severity(
    bad_run: dict[tuple[str, str], SuiteResult], suite: str, label: str
) -> None:
    result = bad_run[(suite, label)]
    assert result.failed == (label,)
    severity = _severity(suite, label)
    assert (result.critical_failures, result.warning_failures) == (
        (1, 0) if severity == "critical" else (0, 1)
    )


def test_exactly_the_expectations_of_the_brief_are_warnings() -> None:
    """Written out, not derived from the suites: a severity cannot drift unnoticed."""
    between = "expect_column_values_to_be_between"
    unknown = "expect_column_values_to_not_be_in_set"
    share = "expect_column_proportion_of_non_null_values_to_be_between"
    sessions_unknown = [
        "charge_point_key",
        "site_key",
        "driver_key",
        "tariff_key",
        "start_date_key",
        "start_time_key",
    ]
    expected = {
        ("silver_meter_values", f"{between}[power_w]"),
        ("silver_meter_values", f"{between}[soc_pct]"),
        ("silver_meter_values", f"{between}[voltage_v]"),
        ("silver_payment_receipts", f"{between}[vat_rate]"),
        ("silver_quarantine" + PROFILE, f"{between}[quarantine_rate]"),
        ("aggregates_cp_metrics_1m", f"{between}[energy_wh]"),
        ("aggregates_charging_sessions", f"{between}[energy_kwh]"),
        ("aggregates_charging_sessions", f"{share}[started_at]"),
        *(("gold_fact_charging_session", f"{unknown}[{c}]") for c in sessions_unknown),
        ("gold_fact_meter_reading_1min", f"{unknown}[charge_point_key]"),
        ("gold_fact_meter_reading_1min", f"{unknown}[site_key]"),
    }
    warnings = {case for case in BAD if _severity(*case) == "warning"}
    assert warnings == expected


# --- the fixtures -----------------------------------------------------------------------------


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duck.connect()
    yield connection
    connection.close()


@pytest.mark.parametrize("layer", LAYERS)
@pytest.mark.parametrize("day", DAYS, ids=[d.isoformat() for d in DAYS])
def test_the_fixtures_pass_every_critical_expectation(
    con: duckdb.DuckDBPyConnection, gold: Gold, layer: Layer, day: date
) -> None:
    assert gold.exit_code == 0, gold.output
    loaded: dict[str, pd.DataFrame] = load_layer(
        con, layer, lakehouse_uri=str(FIXTURES), gold_root=str(gold.root), day=day
    )
    suites = [spec for spec in SUITES if spec.layer == layer]
    run = run_suites(loaded, suites, day=day)
    assert [r.suite for r in run.results] == [s.name for s in suites]
    for result in run.results:
        assert MISSING_FRAME not in result.failed
        assert result.critical_failures == 0, result
        assert result.evaluated == len(BY_NAME[result.suite].expectations)
    assert run.ok


def test_the_unknown_key_is_the_md5_of_dbt_and_has_one_definition() -> None:
    row = duckdb.connect().execute("SELECT md5('__unknown__')").fetchone()
    assert row is not None
    assert row[0] == frames.UNKNOWN_KEY
    assert suites.UNKNOWN_KEY is frames.UNKNOWN_KEY
    assert datasets.UNKNOWN_KEY is frames.UNKNOWN_KEY
