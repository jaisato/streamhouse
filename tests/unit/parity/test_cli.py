"""Unit tests for ``streamhouse parity`` CLI subcommands."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.parity import cli as parity_cli
from streamhouse.parity import expected as expected_mod
from streamhouse.parity import sample as sample_mod
from streamhouse.parity.compare import ParityResult, ParityRow
from streamhouse.parity.report import END_MARKER, START_MARKER
from streamhouse.parity.sample import SampleManifest, TableEntry

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"
runner = CliRunner()


def test_parity_sample_fixtures_creates_and_replaces_sample_dir(tmp_path: Path) -> None:
    out = tmp_path / "parity"
    args = [
        "parity",
        "sample",
        "--source",
        "fixtures",
        "--out",
        str(out),
        "--fixtures-dir",
        str(FIXTURES),
    ]

    first = runner.invoke(app, args)
    assert first.exit_code == 0, first.output
    sample_id = first.stdout.strip()
    assert sample_id.startswith("fixtures-20261101-")
    assert (out / sample_id / "manifest.json").is_file()

    second = runner.invoke(app, args)
    assert second.exit_code == 0, second.output
    assert second.stdout.strip() == sample_id


def test_parity_sample_lakehouse_validations_and_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    missing_bounds = runner.invoke(app, ["parity", "sample", "--source", "lakehouse"])
    assert missing_bounds.exit_code == 2
    assert "--from y --to" in missing_bounds.output

    missing_s3 = runner.invoke(
        app,
        [
            "parity",
            "sample",
            "--source",
            "lakehouse",
            "--from",
            "2026-11-01T00:00:00Z",
            "--to",
            "2026-11-02T00:00:00Z",
            "--out",
            str(tmp_path),
        ],
    )
    assert missing_s3.exit_code == 1
    assert "STREAMHOUSE_S3_ACCESS_KEY" in missing_s3.output

    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "ak")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "sk")
    fake_manifest = SampleManifest(
        sample_id="lakehouse-20261101-12345678",
        source="lakehouse",
        start="2026-11-01T00:00:00Z",
        end="2026-11-02T00:00:00Z",
        tables={"silver_meter_values": TableEntry(rows=1, files={"a.parquet": "0" * 64})},
    )
    monkeypatch.setattr(sample_mod, "export_sample", lambda **_kw: fake_manifest)

    ok = runner.invoke(
        app,
        [
            "parity",
            "sample",
            "--source",
            "lakehouse",
            "--from",
            "2026-11-01T00:00:00Z",
            "--to",
            "2026-11-02T00:00:00Z",
            "--out",
            str(tmp_path / "out"),
        ],
    )
    assert ok.exit_code == 0, ok.output
    assert ok.stdout.strip() == fake_manifest.sample_id

    def fail_value(**_kw: Any) -> SampleManifest:
        raise ValueError("ventana vacía")

    monkeypatch.setattr(sample_mod, "export_sample", fail_value)
    bad = runner.invoke(
        app,
        [
            "parity",
            "sample",
            "--source",
            "fixtures",
            "--from",
            "2026-11-02T00:00:00Z",
            "--to",
            "2026-11-01T00:00:00Z",
            "--out",
            str(tmp_path / "err"),
        ],
    )
    assert bad.exit_code == 1
    assert "ventana vacía" in bad.output

    def fail_runtime(**_kw: Any) -> SampleManifest:
        raise RuntimeError("boom")

    monkeypatch.setattr(sample_mod, "export_sample", fail_runtime)
    crash = runner.invoke(
        app, ["parity", "sample", "--source", "fixtures", "--out", str(tmp_path / "boom")]
    )
    assert crash.exit_code != 0
    assert isinstance(crash.exception, RuntimeError)


def test_parity_expected_cli_and_missing_pyspark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pyspark.sql import SparkSession

    sample_dir = tmp_path / "sample"
    sample_dir.mkdir()
    fake_spark = MagicMock(spec=SparkSession)
    seen: list[tuple[Path, Path]] = []

    def fake_compute(sample: Path, out: Path, *, spark: Any) -> dict[str, Any]:
        assert spark is fake_spark
        seen.append((sample, out))
        return {}

    monkeypatch.setattr(parity_cli, "_local_spark_session", lambda _work: fake_spark)
    monkeypatch.setattr(expected_mod, "compute_expected", fake_compute)

    result = runner.invoke(app, ["parity", "expected", "--sample", str(sample_dir)])
    assert result.exit_code == 0, result.output
    assert seen == [(sample_dir, sample_dir)]
    assert fake_spark.stop.call_count == 1
    assert result.stdout.strip() == str((sample_dir / "expected.json").resolve())

    # Without PySpark installed, exits 2 with a clear Spanish message.
    monkeypatch.setitem(sys.modules, "pyspark", None)
    monkeypatch.setitem(sys.modules, "pyspark.sql", None)
    missing = runner.invoke(app, ["parity", "expected", "--sample", str(sample_dir)])
    assert missing.exit_code == 2
    assert "extra streaming" in missing.output


def test_local_spark_session_helper_configures_snapshot_partitions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import session as session_mod

    fake_session = MagicMock()
    monkeypatch.setattr(session_mod, "build_spark_session", lambda *_a, **_kw: fake_session)

    built = parity_cli._local_spark_session(tmp_path)

    assert built is fake_session
    fake_session.conf.set.assert_called_once_with("spark.databricks.delta.snapshotPartitions", "2")


def test_parity_report_cli_prints_or_updates_doc(tmp_path: Path) -> None:
    manifest = SampleManifest(
        sample_id="fixtures-20261101-deadbeef",
        source="fixtures",
        start="2026-11-01T00:00:00Z",
        end="2026-11-04T00:00:00Z",
        tables={"silver_meter_values": TableEntry(rows=1, files={"a.parquet": "0" * 64})},
    )
    manifest_path = tmp_path / "manifest.json"
    manifest.write(manifest_path)

    result = ParityResult(
        ok=True,
        rows=[ParityRow("cp_metrics_1m", "rows", 1, 1, "ok")],
        expected_engine="local",
        actual_engine="databricks",
        manifest_sha256=manifest.sha256(),
    )
    parity_path = tmp_path / "parity.json"
    parity_path.write_text(json.dumps({"result": result.to_dict()}), encoding="utf-8")

    printed = runner.invoke(
        app, ["parity", "report", "--parity", str(parity_path), "--manifest", str(manifest_path)]
    )
    assert printed.exit_code == 0, printed.output
    assert "| `cp_metrics_1m` | 1 | 1 | `ok` |" in printed.stdout

    doc = tmp_path / "databricks.md"
    doc.write_text(f"{START_MARKER}\nold\n{END_MARKER}\n", encoding="utf-8")
    updated = runner.invoke(
        app,
        [
            "parity",
            "report",
            "--parity",
            str(parity_path),
            "--manifest",
            str(manifest_path),
            "--doc",
            str(doc),
            "--run-url",
            "https://example.test/run/42",
        ],
    )
    assert updated.exit_code == 0, updated.output
    assert "https://example.test/run/42" in doc.read_text(encoding="utf-8")

    wrong = ParityResult(
        ok=True,
        rows=[ParityRow("cp_metrics_1m", "rows", 1, 1, "ok")],
        expected_engine="local",
        actual_engine="databricks",
        manifest_sha256="0" * 64,
    )
    wrong_path = tmp_path / "wrong.json"
    wrong_path.write_text(json.dumps({"result": wrong.to_dict()}), encoding="utf-8")
    mismatch = runner.invoke(
        app, ["parity", "report", "--parity", str(wrong_path), "--manifest", str(manifest_path)]
    )
    assert mismatch.exit_code == 3
    assert "manifest_sha256" in mismatch.output
