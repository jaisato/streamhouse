"""``load_inputs`` over the versioned fixtures and the session's Gold build (day 2026-11-03).

The expected values are the fixtures' own, counted from ``tests/fixtures/lakehouse/README.md`` and
from the marts: nine sessions start on 2026-11-03, and ``receipt_first`` (no start, updated that
day) joins them, so the day has ten; the reference window 2026-10-27 .. 2026-11-02 only has data
on 2026-11-01 and 2026-11-02.

The window's coverage is proved on a small synthetic lakehouse (``_lakehouse``), since the fixtures
cover the same two days in every source.
"""

# The SQL here interpolates only temporary paths and dates.
# ruff: noqa: S608

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import BRONZE_EVENTS, SILVER_QUARANTINE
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
    assert inputs.reference_days == {"sessions": 2, "readings": 2, "bronze": 2}


def test_the_days_observed_on_the_fixtures_are_the_two_days_of_the_window(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    assert _load(con, gold).reference_days == {"sessions": 2, "readings": 2, "bronze": 2}


# --- coverage of the reference window across the three sources ------------------------------------

WINDOW = [date(2026, 10, 27) + timedelta(days=n) for n in range(7)]
#: Rows per day and source: above both minimums even on a single day.
ROWS_PER_DAY = 600
SESSION_PSIS = ("psi_energy_kwh", "psi_duration_min", "psi_price_total")
WINDOW_METRICS = (*SESSION_PSIS, "psi_avg_power_w", "malformed_rate")


def _dates_sql(days: Sequence[date]) -> str:
    return ", ".join(f"DATE '{day}'" for day in days)


def _key_sql(column: str) -> str:
    return f"CAST(strftime({column}, '%Y%m%d') AS INTEGER)"


def _delta_table(
    con: duckdb.DuckDBPyConnection, root: Path, days: Sequence[date], rows: int
) -> None:
    """A minimal Delta table (protocol 1, 2) with one ``ingest_date`` column."""
    (root / "_delta_log").mkdir(parents=True)
    data = root / "part-00000.parquet"
    con.execute(
        f"COPY (SELECT d AS ingest_date FROM (SELECT unnest([{_dates_sql(days)}]) AS d), "
        f"range({rows})) TO '{data}' (FORMAT parquet)"
    )
    field = {"name": "ingest_date", "type": "date", "nullable": True, "metadata": {}}
    actions = [
        {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
        {
            "metaData": {
                "id": "00000000-0000-0000-0000-000000000000",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": [field]}),
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 0,
            }
        },
        {
            "add": {
                "path": data.name,
                "partitionValues": {},
                "size": data.stat().st_size,
                "modificationTime": 0,
                "dataChange": True,
            }
        },
    ]
    log = root / "_delta_log" / "00000000000000000000.json"
    log.write_text("".join(f"{json.dumps(action)}\n" for action in actions))


def _lakehouse(
    con: duckdb.DuckDBPyConnection,
    root: Path,
    *,
    sessions: Sequence[date] = WINDOW,
    meter: Sequence[date] = WINDOW,
    bronze: Sequence[date] = WINDOW,
    null_regions: int = 0,
) -> Art10Inputs:
    """The inputs of a lakehouse with data on the given window days, and always on ``DAY``.

    The first ``null_regions`` sessions of every day have no region.
    """
    marts = root / "gold"
    marts.mkdir()
    con.execute(
        f"COPY (SELECT {_key_sql('d')} AS start_date_key, "
        "TIMESTAMPTZ '2026-11-03 23:00:00+00' AS updated_at, "
        "CAST(i % 50 AS DOUBLE) AS energy_kwh, CAST(i % 50 AS DOUBLE) AS duration_min, "
        "CAST(i % 50 AS DOUBLE) AS price_total, "
        f"CASE WHEN i < {null_regions} THEN NULL ELSE 'MAD' END AS region, 'site' AS site_key "
        f"FROM (SELECT unnest([{_dates_sql([*sessions, DAY])}]) AS d), "
        f"range({ROWS_PER_DAY}) AS t(i)) TO '{marts / 'fact_charging_session.parquet'}' "
        "(FORMAT parquet)"
    )
    con.execute(
        f"COPY (SELECT {_key_sql('d')} AS date_key, CAST(i % 50 AS DOUBLE) AS avg_power_w "
        f"FROM (SELECT unnest([{_dates_sql([*meter, DAY])}]) AS d), "
        f"range({ROWS_PER_DAY}) AS t(i)) TO '{marts / 'fact_meter_reading_1min.parquet'}' "
        "(FORMAT parquet)"
    )
    streaming = root / "streaming"
    _delta_table(con, streaming / BRONZE_EVENTS.path, [*bronze, DAY], ROWS_PER_DAY)
    _delta_table(con, streaming / SILVER_QUARANTINE.path, [WINDOW[0]], 1)
    return load_inputs(
        con,
        gold_root=str(marts),
        lakehouse_uri=str(streaming),
        reference_root=REFERENCE_ROOT,
        report_date=DAY,
    )


def test_a_window_covered_by_the_three_sources_is_complete(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    inputs = _lakehouse(con, tmp_path)
    assert inputs.reference_days == {"sessions": 7, "readings": 7, "bronze": 7}
    report = build_report(inputs, generated_at=datetime(2026, 11, 4, tzinfo=UTC))
    statuses = {metric.name: metric.status for metric in report.metrics}
    assert {statuses[name] for name in WINDOW_METRICS} == {"pass"}


@pytest.mark.parametrize(
    ("window", "source", "kept", "voided"),
    [
        ("sessions", "sessions", 6, SESSION_PSIS),
        ("meter", "readings", 1, ("psi_avg_power_w",)),
        ("meter", "readings", 6, ("psi_avg_power_w",)),
        ("bronze", "bronze", 1, ("malformed_rate",)),
        ("bronze", "bronze", 6, ("malformed_rate",)),
    ],
)
def test_a_source_with_fewer_days_voids_only_the_metrics_read_from_it(
    con: duckdb.DuckDBPyConnection,
    tmp_path: Path,
    window: str,
    source: str,
    kept: int,
    voided: tuple[str, ...],
) -> None:
    inputs = _lakehouse(con, tmp_path, **{window: WINDOW[:kept]})  # type: ignore[arg-type]
    assert inputs.reference_days == {"sessions": 7, "readings": 7, "bronze": 7, source: kept}
    report = build_report(inputs, generated_at=datetime(2026, 11, 4, tzinfo=UTC))
    metrics = {metric.name: metric for metric in report.metrics}
    for name in voided:
        assert metrics[name].status == "insufficient_data", name
        assert metrics[name].value is None, name
        assert metrics[name].detail["reason"] == "incomplete_reference_window", name
        assert metrics[name].detail["reference_days_observed"] == kept, name
        assert metrics[name].detail["reference_source"] == source, name
    for name in set(WINDOW_METRICS) - set(voided):
        assert metrics[name].status == "pass", name


def test_each_source_counts_its_own_days(con: duckdb.DuckDBPyConnection, tmp_path: Path) -> None:
    inputs = _lakehouse(con, tmp_path, sessions=WINDOW[:5], meter=WINDOW[:3], bronze=WINDOW[:4])
    assert inputs.reference_days == {"sessions": 5, "readings": 3, "bronze": 4}


def test_the_loader_does_not_import_great_expectations() -> None:
    code = (
        "import sys; import streamhouse.quality.art10_inputs; "
        "sys.exit('great_expectations' in sys.modules)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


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
    # 2026-11-02 holds eleven sessions (four of them the holders'), one of them orphan_end with a
    # start taken from its end; the receipt_first session arrived on 2026-11-02 but was last updated
    # on 2026-11-03.
    assert sum(previous.sessions_by_region.values()) == 11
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
    # 2026-11-02 holds orphan_end: an end without a start, no receipt, so no energy and no price;
    # its ten other sessions are complete.
    inputs = _load(con, gold, report_date=date(2026, 11, 2))
    assert inputs.null_rates["energy_kwh"] == pytest.approx((1 / 11, 11))
    assert inputs.null_rates["price_total"] == pytest.approx((1 / 11, 11))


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
    assert inputs.reference_days == {"sessions": 0, "readings": 0, "bronze": 0}
    assert all(len(values) == 0 for values in inputs.current.values())


def test_the_malformed_counts_are_quarantine_over_bronze_by_ingest_date(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    inputs = _load(con, gold)
    # 90 records of the network and the 22 of the holder A's session that crosses midnight.
    assert inputs.malformed_current == (0, 112)
    # 76 + 230 records in Bronze, one quarantined record on each of the two days.
    assert inputs.malformed_reference == (2, 306)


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
    # 36 minutes of the day's sessions and 10 of the holder A's session that crosses midnight.
    assert len(current["avg_power_w"]) == 46
    assert all(isinstance(value, float) for value in current["avg_power_w"])


def test_the_reference_series_are_the_windows_values_without_nulls(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    reference = _load(con, gold).reference
    # 2026-11-01 and 2026-11-02: 14 sessions of the network (one without a receipt) and 5 of the
    # holders, all complete; 56 minutes of the network's readings and 77 on the holders' charge
    # points (3 of them of readings without a driver).
    assert {name: len(values) for name, values in reference.items()} == {
        "energy_kwh": 18,
        "duration_min": 19,
        "price_total": 18,
        "avg_power_w": 133,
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


# --- a fresh stack: Gold has not been built yet --------------------------------------------------


def test_a_lakehouse_without_marts_has_no_sessions_but_keeps_the_rest(
    con: duckdb.DuckDBPyConnection, gold: Gold, tmp_path: Path
) -> None:
    # On a stack just created the first `silver_to_gold_dbt` has not run: nothing to compare yet.
    inputs = _load(con, gold, gold_root=str(tmp_path / "empty"))
    assert inputs.current == {}
    assert inputs.reference == {}
    assert inputs.sessions_by_region == {}
    assert inputs.null_rates == {}
    assert inputs.marts_present is False
    assert inputs.reference_days == {"sessions": 0, "readings": 0, "bronze": 2}
    assert inputs.malformed_current == (0, 112)
    assert sum(inputs.connectors_by_region.values()) == 96


def test_a_lakehouse_without_marts_reports_insufficient_data(
    con: duckdb.DuckDBPyConnection, gold: Gold, tmp_path: Path
) -> None:
    inputs = _load(con, gold, gold_root=str(tmp_path / "empty"))
    report = build_report(inputs, generated_at=datetime(2026, 11, 4, tzinfo=UTC))
    assert report.status == "insufficient_data"
    assert {metric.status for metric in report.metrics} == {"insufficient_data"}
    reasons = {metric.name: metric.detail["reason"] for metric in report.metrics}
    # Every Gold metric says the marts are absent; the Bronze one reads its own source, where the
    # day has enough records (112) but the window too few (306, fewer than 500).
    assert reasons.pop("malformed_rate") == "too_few_reference_rows"
    assert set(reasons.values()) == {"no_marts"}
    assert len(reasons) == 8


def test_a_lakehouse_with_marts_says_so(con: duckdb.DuckDBPyConnection, gold: Gold) -> None:
    assert _load(con, gold).marts_present is True


def test_a_null_region_is_left_out_of_the_shares_and_counted(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    inputs = _lakehouse(con, tmp_path, null_regions=7)
    assert inputs.sessions_by_region == {"MAD": ROWS_PER_DAY - 7}
    assert inputs.null_regions == 7
    report = build_report(inputs, generated_at=datetime(2026, 11, 4, tzinfo=UTC))
    region = next(m for m in report.metrics if m.name == "region_share_max_gap_pp")
    assert region.detail["null_regions"] == 7
    assert region.detail["sessions"] == ROWS_PER_DAY - 7
    assert "null_regions" in report.to_json()


def test_the_marts_are_listed_with_a_wildcard_because_s3_globs_a_plain_path_blindly() -> None:
    # Over S3, glob('s3://b/x.parquet') answers one row whether or not the object exists.
    class Connection:
        def __init__(self) -> None:
            self.parameters: list[str] = []

        def execute(self, _query: str, parameters: list[str]) -> Connection:
            self.parameters = parameters
            return self

        def fetchone(self) -> tuple[int]:
            return (0,)

    connection = Connection()
    assert art10_inputs._exists(connection, "s3://b/gold/x.parquet") is False  # type: ignore[arg-type]
    assert connection.parameters == ["s3://b/gold/x.parquet*"]


def test_a_missing_store_is_still_an_error_and_not_a_fresh_stack(
    con: duckdb.DuckDBPyConnection, gold: Gold, tmp_path: Path
) -> None:
    # Only the marts may be missing: the Delta tables and the reference are the driver's own.
    with pytest.raises(duckdb.IOException):
        _load(
            con,
            gold,
            gold_root=str(tmp_path / "empty"),
            reference_root=str(tmp_path / "elsewhere"),
        )
