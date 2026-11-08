"""``load_inputs`` over the versioned fixtures and the session's Gold build (day 2026-11-03).

The expected values are the fixtures' own, counted from ``tests/fixtures/lakehouse/README.md`` and
from the marts: nine sessions start on 2026-11-03, and ``receipt_first`` (no start, updated that
day) joins them, so the day has ten; the reference window 2026-10-27 .. 2026-11-02 only has data
on 2026-11-01 and 2026-11-02.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pytest

from streamhouse.lakehouse import duck
from streamhouse.quality import art10_inputs
from streamhouse.quality.art10 import Art10Inputs, build_report
from streamhouse.quality.art10_inputs import load_inputs
from streamhouse.quality.frames import load_layer
from tests.unit.quality.conftest import Gold

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "lakehouse"
DAY = date(2026, 11, 3)
REFERENCE_ROOT = str(FIXTURES / "reference")


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duck.connect()
    yield connection
    connection.close()


def _load(con: duckdb.DuckDBPyConnection, gold: Gold, **kwargs: object) -> Art10Inputs:
    parameters: dict[str, object] = {
        "gold_root": str(gold.root),
        "lakehouse_uri": str(FIXTURES),
        "reference_root": REFERENCE_ROOT,
        "report_date": DAY,
    }
    parameters.update(kwargs)
    return load_inputs(con, **parameters)  # type: ignore[arg-type]


def test_the_window_is_the_seven_days_before_the_report_date(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    inputs = _load(con, gold)
    assert inputs.report_date == DAY
    assert inputs.reference_start == date(2026, 10, 27)
    assert inputs.reference_end == date(2026, 11, 2)


def test_the_window_length_can_be_set(con: duckdb.DuckDBPyConnection, gold: Gold) -> None:
    inputs = _load(con, gold, reference_days=2)
    assert inputs.reference_start == date(2026, 11, 1)
    assert inputs.reference_end == date(2026, 11, 2)
    assert inputs.reference_days_observed == 2


def test_the_days_observed_are_the_days_of_the_window_with_sessions(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    assert _load(con, gold).reference_days_observed == 2


def test_the_sessions_by_region_are_the_days_own_regions(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    # One regular session in each region; BIO, MAD and ZAZ add a pinned one (late_completion,
    # zero_energy_minute, unknown_charge_point) and SVQ the receipt_first session of the same day.
    assert _load(con, gold).sessions_by_region == {
        "BCN": 1,
        "BIO": 2,
        "MAD": 2,
        "SVQ": 2,
        "VLC": 1,
        "ZAZ": 2,
    }


def test_a_session_without_start_is_loaded_only_on_the_day_of_its_last_update(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    previous = _load(con, gold, report_date=date(2026, 11, 2))
    # 2026-11-02 holds seven sessions, one of them orphan_end with a start taken from its end; the
    # receipt_first session arrived on 2026-11-02 but was last updated on 2026-11-03.
    assert sum(previous.sessions_by_region.values()) == 7
    assert previous.sessions_by_region["SVQ"] == 1


def test_the_sessions_are_those_of_the_gold_quality_frame(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    frame = load_layer(con, "gold", lakehouse_uri=str(FIXTURES), gold_root=str(gold.root), day=DAY)[
        "gold_fact_charging_session"
    ]
    regions = frame["region"].value_counts().to_dict()
    assert _load(con, gold).sessions_by_region == regions


def test_the_connectors_by_region_are_the_sum_of_the_reference_column(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    # Twelve sites of four charge points; ``export_reference`` over the fixture network.
    assert _load(con, gold).connectors_by_region == {
        "BCN": 8,
        "BIO": 8,
        "MAD": 32,
        "SVQ": 16,
        "VLC": 24,
        "ZAZ": 8,
    }


def test_the_null_rates_are_over_the_days_sessions(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    # The only unknown site of the day is CP-ES-ZAZ-0999, which the reference does not have.
    assert _load(con, gold).null_rates == {
        "energy_kwh": (0.0, 10),
        "price_total": (0.0, 10),
        "site_key": (0.1, 10),
    }


def test_a_session_without_a_receipt_counts_as_missing(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    # 2026-11-02 holds orphan_end: an end without a start, no receipt, so no energy and no price.
    inputs = _load(con, gold, report_date=date(2026, 11, 2))
    assert inputs.null_rates["energy_kwh"] == pytest.approx((1 / 7, 7))
    assert inputs.null_rates["price_total"] == pytest.approx((1 / 7, 7))


def test_a_day_without_sessions_has_empty_inputs(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    inputs = _load(con, gold, report_date=date(2026, 12, 25))
    assert inputs.sessions_by_region == {}
    assert inputs.null_rates == {
        "energy_kwh": (0.0, 0),
        "price_total": (0.0, 0),
        "site_key": (0.0, 0),
    }
    assert inputs.reference_days_observed == 0
    assert all(len(values) == 0 for values in inputs.current.values())


def test_the_malformed_counts_are_quarantine_over_bronze_by_ingest_date(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    inputs = _load(con, gold)
    assert inputs.malformed_current == (0, 90)
    # 66 + 75 records in Bronze, one quarantined record on each of the two days.
    assert inputs.malformed_reference == (2, 141)


def test_the_current_series_are_the_days_values_without_nulls(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    current = _load(con, gold).current
    assert sorted(current["energy_kwh"]) == pytest.approx(
        [0.36, 0.36, 0.36, 0.36, 1.6, 2.4, 2.4, 2.4, 2.4, 2.4]
    )
    assert sorted(current["price_total"]) == pytest.approx(
        [0.1, 0.14, 0.21, 0.21, 0.62, 0.7, 0.94, 0.94, 1.42, 1.42]
    )
    # receipt_first has no duration: nine values, not ten.
    assert current["duration_min"] == pytest.approx([3.0] * 9)
    assert len(current["avg_power_w"]) == 36
    assert all(isinstance(value, float) for value in current["avg_power_w"])


def test_the_reference_series_are_the_windows_values_without_nulls(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    reference = _load(con, gold).reference
    assert {name: len(values) for name, values in reference.items()} == {
        "energy_kwh": 13,
        "duration_min": 14,
        "price_total": 13,
        "avg_power_w": 56,
    }


def test_the_series_are_sampled_deterministically_above_the_row_limit(
    con: duckdb.DuckDBPyConnection, gold: Gold, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(art10_inputs, "ROW_SAMPLE_SIZE", 5)
    first = _load(con, gold).reference["avg_power_w"]
    second = _load(con, gold).reference["avg_power_w"]
    assert len(first) == 5
    assert list(first) == list(second)


def test_the_reference_root_is_used_for_the_connectors(
    con: duckdb.DuckDBPyConnection, gold: Gold, tmp_path: Path
) -> None:
    with pytest.raises(duckdb.IOException, match="charge_points"):
        _load(con, gold, reference_root=str(tmp_path / "elsewhere"))


def test_the_report_on_the_fixtures_is_insufficient(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    generated = datetime(2026, 11, 4, 4, 30, tzinfo=UTC)
    report = build_report(_load(con, gold), generated_at=generated)
    assert report.status == "insufficient_data"
    assert {metric.status for metric in report.metrics} == {"insufficient_data"}
    assert all(metric.value is None for metric in report.metrics)
