"""Unit tests for the local parity oracle (Spark batch + dbt-duckdb + DuckDB metrics)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from streamhouse.parity import expected as expected_mod
from streamhouse.parity.compare import compare
from streamhouse.parity.expected import compute_expected
from streamhouse.parity.metrics import METRIC_SPECS
from streamhouse.parity.sample import FIXTURES_END, FIXTURES_START, export_sample

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"


def test_compute_expected_matches_fixture_sessions_and_is_timezone_invariant(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sample_dir = tmp_path / "sample"
    manifest = export_sample(
        lakehouse_uri=str(FIXTURES),
        out=sample_dir,
        start=FIXTURES_START,
        end=FIXTURES_END,
        source="fixtures",
    )

    # First run with an explicit non-UTC session timezone and pre-set dbt env vars.
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "prev-target"))
    monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "prev-logs"))
    spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")
    out_madrid = tmp_path / "out_madrid"
    doc_madrid = compute_expected(sample_dir, out_madrid, spark=spark)
    assert spark.conf.get("spark.sql.session.timeZone") == "Europe/Madrid"

    # Second run with timezone unset: the same expected.json except computed_at.
    spark.conf.unset("spark.sql.session.timeZone")
    monkeypatch.delenv("DBT_TARGET_PATH")
    monkeypatch.delenv("DBT_LOG_PATH")
    out_utc = tmp_path / "out_utc"
    doc_utc = compute_expected(sample_dir, out_utc, spark=spark)

    # Not ``==``: DuckDB adds the doubles of a table on several threads, and the last bit of the
    # sum depends on the order they finish in. The parity check itself compares them like this.
    parity = compare(doc_madrid, doc_utc)
    assert parity.ok, [row for row in parity.rows if row.status != "ok"]
    assert doc_madrid["engine"] == doc_utc["engine"]
    assert doc_madrid["manifest_sha256"] == doc_utc["manifest_sha256"] == manifest.sha256()
    assert set(doc_utc["tables"]) == {spec.table for spec in METRIC_SPECS}

    on_disk = json.loads((out_utc / "expected.json").read_text(encoding="utf-8"))
    assert on_disk == doc_utc

    # Compare charging_sessions rows against the fixture table (everything except updated_at).
    from pyspark.sql.types import StructType

    cols = [
        name
        for name in StructType.fromDDL(CHARGING_SESSIONS.schema_ddl).fieldNames()
        if name != "updated_at"
    ]
    select_cols = ", ".join(cols)
    con = duck.connect()
    try:
        con.execute("SET TimeZone = 'UTC'")
        fixture_rows = con.execute(
            f"SELECT {select_cols} FROM delta_scan(?) ORDER BY session_id",  # noqa: S608
            [str(FIXTURES / CHARGING_SESSIONS.path)],
        ).fetchall()
        batch_rows = con.execute(
            f"SELECT {select_cols} FROM delta_scan(?) ORDER BY session_id",  # noqa: S608
            [str(out_utc / "_local" / CHARGING_SESSIONS.path)],
        ).fetchall()
    finally:
        con.close()

    assert batch_rows == fixture_rows


def test_compute_expected_raises_when_dbt_build_fails(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sample_dir = tmp_path / "sample"
    export_sample(
        lakehouse_uri=str(FIXTURES),
        out=sample_dir,
        start=FIXTURES_START,
        end=FIXTURES_END,
        source="fixtures",
    )
    monkeypatch.setattr(expected_mod, "build_gold", lambda **_kwargs: 1)

    with pytest.raises(RuntimeError, match="dbt build --target ci falló"):
        compute_expected(sample_dir, tmp_path / "out", spark=spark)
