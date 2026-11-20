"""Unit tests for parity comparison tolerances and status classification."""

from __future__ import annotations

import copy

import pytest

from streamhouse.parity.compare import ParityResult, ParityRow, compare
from streamhouse.parity.metrics import MetricsDoc


def _doc(
    *,
    engine: str = "local",
    tables: dict[str, dict[str, int | float | str | None]] | None = None,
    by_day: dict[str, dict[str, int]] | None = None,
) -> MetricsDoc:
    return {
        "manifest_sha256": "deadbeef",
        "engine": engine,
        "computed_at": "2026-11-20T00:00:00Z",
        "tables": tables
        if tables is not None
        else {
            "cp_metrics_1m": {
                "rows": 10,
                "sum_energy_wh": 500,
                "sum_avg_power_w": 1000.0,
                "min_window_start": "2026-11-01T08:00:00Z",
                "nullable": None,
            }
        },
        "by_day": by_day if by_day is not None else {"cp_metrics_1m": {"2026-11-01": 10}},
    }


def test_compare_accepts_exact_matches_and_floats_within_tolerance() -> None:
    expected = _doc(engine="spark+duckdb")
    actual = copy.deepcopy(expected)
    actual["engine"] = "databricks"
    actual["tables"]["cp_metrics_1m"]["sum_avg_power_w"] = 1000.0 * (1.0 + 1e-12)

    result = compare(expected, actual)

    assert result.ok is True
    assert all(row.status == "ok" for row in result.rows)
    assert ParityResult.from_dict(result.to_dict()) == result


def test_compare_flags_float_drift_none_vs_zero_type_mismatch_and_day_diffs() -> None:
    expected = _doc()
    actual = copy.deepcopy(expected)
    actual["tables"]["cp_metrics_1m"]["sum_avg_power_w"] = 1000.0 * (1.0 + 1e-6)
    actual["tables"]["cp_metrics_1m"]["nullable"] = 0
    actual["tables"]["cp_metrics_1m"]["sum_energy_wh"] = "500"
    actual["by_day"]["cp_metrics_1m"]["2026-11-01"] = 9

    result = compare(expected, actual)
    statuses = {(row.table, row.metric): row.status for row in result.rows}

    assert result.ok is False
    assert statuses[("cp_metrics_1m", "sum_avg_power_w")] == "diff"
    assert statuses[("cp_metrics_1m", "nullable")] == "diff"
    assert statuses[("cp_metrics_1m", "sum_energy_wh")] == "diff"
    assert statuses[("cp_metrics_1m", "by_day.2026-11-01")] == "diff"


def test_compare_flags_float_vs_string_as_diff() -> None:
    expected = _doc(tables={"t": {"x": 1.0}}, by_day={})
    actual = _doc(tables={"t": {"x": "1.0"}}, by_day={})

    result = compare(expected, actual)

    assert result.ok is False
    assert result.rows == [ParityRow("t", "x", 1.0, "1.0", "diff")]


def test_compare_flags_missing_tables_metrics_and_days() -> None:
    expected = _doc(
        tables={"t1": {"rows": 1, "extra": 2}, "only_exp": {"rows": 3}},
        by_day={"t1": {"2026-11-01": 1}, "only_exp": {"2026-11-01": 3}},
    )
    actual = _doc(
        tables={"t1": {"rows": 1}, "only_act": {"rows": 4}},
        by_day={"t1": {"2026-11-02": 1}},
    )

    result = compare(expected, actual)
    statuses = {(row.table, row.metric): row.status for row in result.rows}

    assert result.ok is False
    assert statuses[("only_exp", "__table__")] == "missing"
    assert statuses[("only_act", "__table__")] == "missing"
    assert statuses[("t1", "extra")] == "missing"
    assert statuses[("only_exp", "by_day")] == "missing"
    assert statuses[("t1", "by_day.2026-11-01")] == "missing"
    assert statuses[("t1", "by_day.2026-11-02")] == "missing"


def test_parity_row_rejects_invalid_status() -> None:
    with pytest.raises(ValueError, match="Estado de paridad no válido"):
        ParityRow.from_dict(
            {"table": "t", "metric": "rows", "expected": 1, "actual": 1, "status": "bogus"}
        )
