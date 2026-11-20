"""Unit tests for parity metric specifications, SQL rendering and normalization."""

from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import yaml

from streamhouse.lakehouse.specs import AGGREGATE_TABLES
from streamhouse.parity.metrics import (
    METRIC_SPECS,
    METRIC_SPECS_BY_TABLE,
    collect_duckdb,
    normalize,
    normalize_value,
    render_sql,
)

ROOT = Path(__file__).resolve().parents[3]
MARTS_YML = ROOT / "dbt" / "models" / "marts" / "_marts.yml"


def test_metric_specs_cover_all_eleven_tables_without_updated_at() -> None:
    assert len(METRIC_SPECS) == 11
    agg_specs = {spec.name: spec for spec in AGGREGATE_TABLES}
    marts_doc = yaml.safe_load(MARTS_YML.read_text(encoding="utf-8"))
    mart_cols = {
        model["name"]: {col["name"] for col in model["columns"]} for model in marts_doc["models"]
    }

    assert set(METRIC_SPECS_BY_TABLE) == set(agg_specs) | set(mart_cols)
    for spec in METRIC_SPECS:
        cols = spec.columns()
        assert "updated_at" not in cols
        if spec.table in agg_specs:
            ddl = agg_specs[spec.table].schema_ddl
            defined = {part.strip().split()[0] for part in re.split(r",\s*(?![^()]*\))", ddl)}
        else:
            defined = mart_cols[spec.table]
        missing = set(cols) - defined
        assert not missing, f"{spec.table} references unknown columns: {missing}"


def test_render_sql_snapshots_for_fact_charging_session_and_dimensions() -> None:
    fact = METRIC_SPECS_BY_TABLE["fact_charging_session"]
    duck_sql = render_sql(fact, "read_parquet('fact.parquet')", "duckdb")
    spark_sql = render_sql(fact, "workspace.gold.fact_charging_session", "spark")

    assert duck_sql.summary == (
        "SELECT COUNT(*) AS rows, COUNT(DISTINCT session_key) AS distinct_keys, "
        "MIN(session_key) AS min_key, MAX(session_key) AS max_key, "
        "SUM(energy_kwh) AS sum_energy_kwh, SUM(meter_energy_kwh) AS sum_meter_energy_kwh, "
        "SUM(price_energy) AS sum_price_energy, SUM(price_time) AS sum_price_time, "
        "SUM(price_total) AS sum_price_total, "
        "SUM(CAST(duration_min AS DOUBLE)) AS sum_duration_min, "
        "COUNT(*) FILTER (WHERE is_complete) AS true_is_complete "
        "FROM read_parquet('fact.parquet')"
    )
    assert duck_sql.by_day == (
        "SELECT COALESCE(CAST(start_date_key AS VARCHAR), '__null__') AS day, "
        "COUNT(*) AS rows FROM read_parquet('fact.parquet') GROUP BY 1 ORDER BY 1"
    )

    assert spark_sql.summary == (
        "SELECT COUNT(*) AS rows, COUNT(DISTINCT session_key) AS distinct_keys, "
        "MIN(session_key) AS min_key, MAX(session_key) AS max_key, "
        "SUM(energy_kwh) AS sum_energy_kwh, SUM(meter_energy_kwh) AS sum_meter_energy_kwh, "
        "SUM(price_energy) AS sum_price_energy, SUM(price_time) AS sum_price_time, "
        "SUM(price_total) AS sum_price_total, "
        "SUM(CAST(duration_min AS DOUBLE)) AS sum_duration_min, "
        "COUNT_IF(is_complete) AS true_is_complete "
        "FROM workspace.gold.fact_charging_session"
    )
    assert spark_sql.by_day == (
        "SELECT COALESCE(CAST(start_date_key AS STRING), '__null__') AS day, "
        "COUNT(*) AS rows FROM workspace.gold.fact_charging_session GROUP BY 1 ORDER BY 1"
    )

    dim_sql = render_sql(METRIC_SPECS_BY_TABLE["dim_site"], "dim_site", "duckdb")
    assert dim_sql.by_day is None
    assert "COUNT(DISTINCT site_key)" in dim_sql.summary

    cp_sql = render_sql(METRIC_SPECS_BY_TABLE["cp_metrics_1m"], "cp_metrics_1m", "spark")
    assert "distinct_keys" not in cp_sql.summary
    assert "MIN(window_start) AS min_window_start" in cp_sql.summary


def test_normalize_handles_decimals_datetimes_dates_bools_and_scalars() -> None:
    assert normalize_value(Decimal("1.230")) == normalize_value(Decimal("1.23")) == "1.23"
    assert normalize_value(Decimal("1200.00")) == "1200"
    assert normalize_value(Decimal("-0.000")) == "0"
    assert normalize_value(None) is None
    assert normalize_value(True) == 1
    assert normalize_value(42) == 42
    assert normalize_value(3.5) == 3.5
    assert normalize_value("abc") == "abc"
    assert normalize_value(date(2026, 11, 2)) == "2026-11-02"

    madrid = datetime(2026, 11, 1, 1, 30, tzinfo=ZoneInfo("Europe/Madrid"))
    naive_utc = datetime(2026, 11, 1, 0, 30)
    assert normalize_value(madrid) == normalize_value(naive_utc) == "2026-11-01T00:30:00Z"

    row = normalize({"rows": 2, "sum_energy_kwh": Decimal("12.500"), "min_at": madrid})
    assert row == {"rows": 2, "sum_energy_kwh": "12.5", "min_at": "2026-11-01T00:30:00Z"}


def test_collect_duckdb_executes_summary_and_by_day() -> None:
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE dim_site (site_key VARCHAR)")
        con.execute("INSERT INTO dim_site VALUES ('a'), ('b')")
        con.execute(
            "CREATE TABLE site_power_15m ("
            "active_connectors INT, energy_wh BIGINT, avg_power_w DOUBLE, "
            "window_start TIMESTAMPTZ, window_end TIMESTAMPTZ, event_date DATE)"
        )
        con.execute(
            "INSERT INTO site_power_15m VALUES "
            "(2, 100, 7200.0, TIMESTAMPTZ '2026-11-01 08:00:00+00', "
            "TIMESTAMPTZ '2026-11-01 08:15:00+00', DATE '2026-11-01')"
        )
        doc = collect_duckdb(
            con,
            {"dim_site": "dim_site", "site_power_15m": "site_power_15m"},
            manifest_sha256="abc123",
            engine="duckdb-test",
            specs=(METRIC_SPECS_BY_TABLE["dim_site"], METRIC_SPECS_BY_TABLE["site_power_15m"]),
        )
    finally:
        con.close()

    assert doc["manifest_sha256"] == "abc123"
    assert doc["engine"] == "duckdb-test"
    assert doc["tables"]["dim_site"]["rows"] == 2
    assert doc["tables"]["site_power_15m"]["sum_energy_wh"] == 100
    assert doc["by_day"] == {"site_power_15m": {"2026-11-01": 1}}
