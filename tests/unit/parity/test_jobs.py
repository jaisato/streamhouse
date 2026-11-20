"""End-to-end tests of ``streamhouse.parity.jobs`` on local Spark (``spark_catalog``)."""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from streamhouse.parity import jobs
from streamhouse.parity.expected import GOLD_MARTS, compute_expected
from streamhouse.parity.sample import (
    FIXTURES_END,
    FIXTURES_START,
    SampleManifest,
    TableEntry,
    export_sample,
)

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"


def test_jobs_imports_without_duckdb_or_delta(monkeypatch: pytest.MonkeyPatch) -> None:
    for prefix in ("duckdb", "delta"):
        for name in list(sys.modules):
            if name == prefix or name.startswith(f"{prefix}."):
                monkeypatch.delitem(sys.modules, name)
        monkeypatch.setitem(sys.modules, prefix, None)
    for mod in (
        "streamhouse.parity.jobs",
        "streamhouse.parity.metrics",
        "streamhouse.parity.sample",
    ):
        monkeypatch.delitem(sys.modules, mod, raising=False)

    reloaded = importlib.import_module("streamhouse.parity.jobs")
    assert callable(reloaded.main)


def test_probe_prints_utc_timezone_and_metadata(
    spark: SparkSession, capsys: pytest.CaptureFixture[str]
) -> None:
    spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")
    code = jobs.main(["probe"], spark=spark)
    out = capsys.readouterr().out
    payload = json.loads(out)

    assert code == 0
    assert payload["timezone"] == "UTC"
    assert payload["spark_version"] == spark.version
    assert payload["charging_sessions_columns"] == 24
    assert "aggregate_batch" in payload["transforms"]


def test_validation_rejects_empty_sample_id_and_invalid_identifier(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert jobs.main(["load", "--sample-id", "   "]) == 2
    assert "--sample-id" in capsys.readouterr().err

    assert jobs.main(["load", "--sample-id", "../escape"]) == 2
    assert "--sample-id" in capsys.readouterr().err

    assert jobs.main(["probe", "--catalog", "bad;drop"]) == 2
    assert "Identificador SQL no válido" in capsys.readouterr().err


def test_entrypoint_raises_system_exit_on_nonzero_and_returns_on_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(jobs, "main", lambda _argv=None: 0)
    jobs.entrypoint(["probe"])

    monkeypatch.setattr(jobs, "main", lambda _argv=None: 3)
    with pytest.raises(SystemExit) as exc:
        jobs.entrypoint(["parity"])
    assert exc.value.code == 3


def test_main_falls_back_to_spark_builder_when_spark_is_none(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    builder = MagicMock()
    builder.getOrCreate.return_value = spark
    monkeypatch.setattr(jobs.SparkSession, "builder", builder)

    assert jobs.main(["probe"]) == 0
    assert json.loads(capsys.readouterr().out)["timezone"] == "UTC"
    builder.getOrCreate.assert_called_once()


def test_load_aggregate_and_parity_lifecycle_on_local_spark(
    spark: SparkSession, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    volume_root = tmp_path / "volume"
    volume_root.mkdir()
    staging = tmp_path / "staging"
    manifest = export_sample(
        lakehouse_uri=str(FIXTURES),
        out=staging,
        start=FIXTURES_START,
        end=FIXTURES_END,
        source="fixtures",
    )
    sample_dir = volume_root / manifest.sample_id
    staging.rename(sample_dir)

    compute_expected(sample_dir, sample_dir, spark=spark)

    common = [
        "--catalog",
        "spark_catalog",
        "--sample-schema",
        "sh_sample",
        "--aggregates-schema",
        "sh_agg",
        "--gold-schema",
        "sh_gold",
        "--volume-root",
        str(volume_root),
        "--sample-id",
        manifest.sample_id,
    ]

    try:
        # 1. load: writes Silver and reference tables with COMPAT_PROPERTIES (no DVs).
        assert jobs.main(["load", *common], spark=spark) == 0
        for table_name, entry in manifest.tables.items():
            assert spark.table(f"spark_catalog.sh_sample.{table_name}").count() == entry.rows
        props = {
            row["key"]: row["value"]
            for row in spark.sql(
                "SHOW TBLPROPERTIES spark_catalog.sh_sample.silver_meter_values"
            ).collect()
        }
        assert props.get("delta.enableDeletionVectors") == "false"

        # 2. aggregate: composes the three aggregate tables in sh_agg.
        assert jobs.main(["aggregate", *common], spark=spark) == 0

        # Populate sh_gold from the local Gold Parquet outputs so parity checks all 11 tables.
        gold_dir = sample_dir / "_local" / "gold"
        for mart in GOLD_MARTS:
            df = spark.read.parquet(str(gold_dir / f"{mart}.parquet"))
            jobs.write_table(df, f"spark_catalog.sh_gold.{mart}", None)

        # 3. parity: all 11 tables match expected.json -> exit 0.
        assert jobs.main(["parity", *common], spark=spark) == 0
        parity_path = sample_dir / "results" / "parity.json"
        parity_doc = json.loads(parity_path.read_text(encoding="utf-8"))
        assert parity_doc["result"]["ok"] is True
        assert all(row["status"] == "ok" for row in parity_doc["result"]["rows"])

        # 4. parity detects a deleted aggregate row -> exit 1 with diff row.
        sessions_df = spark.table("spark_catalog.sh_agg.charging_sessions")
        first_row = sessions_df.agg(F.min("session_id").alias("sid")).first()
        assert first_row is not None
        trimmed = sessions_df.filter(F.col("session_id") != str(first_row["sid"])).cache()
        trimmed.count()
        try:
            jobs.write_table(trimmed, "spark_catalog.sh_agg.charging_sessions", CHARGING_SESSIONS)
        finally:
            trimmed.unpersist()
        assert jobs.main(["parity", *common], spark=spark) == 1
        diff_doc = json.loads(parity_path.read_text(encoding="utf-8"))
        assert diff_doc["result"]["ok"] is False
        assert any(
            row["table"] == "charging_sessions" and row["status"] == "diff"
            for row in diff_doc["result"]["rows"]
        )

        # 5. parity rejects mismatched manifest_sha256 -> exit 3.
        expected_path = sample_dir / "expected.json"
        expected_raw = json.loads(expected_path.read_text(encoding="utf-8"))
        expected_raw["manifest_sha256"] = "0" * 64
        expected_path.write_text(json.dumps(expected_raw), encoding="utf-8")
        assert jobs.main(["parity", *common], spark=spark) == 3
        assert "manifest_sha256" in capsys.readouterr().err

        # 6. load rejects manifest row-count mismatch in Silver and in Reference -> exit 1.
        bad_silver = SampleManifest(
            sample_id=manifest.sample_id,
            source=manifest.source,
            start=manifest.start,
            end=manifest.end,
            tables={
                **manifest.tables,
                "silver_meter_values": TableEntry(
                    rows=manifest.tables["silver_meter_values"].rows + 1,
                    files=manifest.tables["silver_meter_values"].files,
                ),
            },
        )
        bad_silver.write(sample_dir / "manifest.json")
        assert jobs.main(["load", *common], spark=spark) == 1
        assert "silver_meter_values" in capsys.readouterr().err

        bad_ref = SampleManifest(
            sample_id=manifest.sample_id,
            source=manifest.source,
            start=manifest.start,
            end=manifest.end,
            tables={
                **manifest.tables,
                "tariffs": TableEntry(
                    rows=manifest.tables["tariffs"].rows + 1,
                    files=manifest.tables["tariffs"].files,
                ),
            },
        )
        bad_ref.write(sample_dir / "manifest.json")
        assert jobs.main(["load", *common], spark=spark) == 1
        assert "tariffs" in capsys.readouterr().err
    finally:
        for schema in ("sh_sample", "sh_agg", "sh_gold"):
            spark.sql(f"DROP SCHEMA IF EXISTS spark_catalog.{schema} CASCADE")
