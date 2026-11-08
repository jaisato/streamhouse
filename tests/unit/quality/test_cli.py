"""``streamhouse quality validate`` and ``art10-report`` over the versioned fixtures.

``--source ci`` reads ``tests/fixtures/lakehouse`` and the marts in ``target/gold`` of the working
directory (here, a copy of the session's one real ``gold build``) and writes ``target/quality``.
``--source prod`` is exercised with the loaders replaced, to check what it resolves and uploads.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import shutil
import signal
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from streamhouse.cli import app
from streamhouse.lakehouse import duck
from streamhouse.quality import art10_inputs, docs, frames
from streamhouse.quality import cli as quality_cli
from streamhouse.quality.art10 import PSI_VARIABLES, REFERENCE_DAYS, Art10Inputs
from streamhouse.quality.suites import SUITES
from tests.unit.quality.conftest import Gold

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"
_ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
DAY = "2026-11-02"
SUITE_NAMES = {
    "bronze_events",
    "silver_meter_values",
    "silver_payment_receipts",
    "silver_quarantine",
    "aggregates_cp_metrics_1m",
    "aggregates_charging_sessions",
    "gold_fact_charging_session",
    "gold_fact_meter_reading_1min",
}
ACCESS_KEY = "AKIA-test-access-key-1234"
SECRET_KEY = "test-secret-key-do-not-print-5678"


def _plain(text: str) -> str:
    """Typer forces colour on GitHub Actions; rich then splits option names with ANSI codes."""
    return _ANSI.sub("", text)


@pytest.fixture
def workdir(tmp_path: Path, gold: Gold, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A working directory with ``target/gold`` (copied) and no ``STREAMHOUSE_*`` variables."""
    assert gold.exit_code == 0, gold.output
    for name in [name for name in os.environ if name.startswith("STREAMHOUSE_")]:
        monkeypatch.delenv(name)
    work = tmp_path / "work"
    shutil.copytree(gold.root, work / "target" / "gold")
    monkeypatch.chdir(work)
    return work


def _quality(args: list[str]) -> Result:
    return CliRunner().invoke(app, ["quality", *args])


def _results(work: Path, day: str = DAY) -> dict[str, dict[str, Any]]:
    directory = work / "target" / "quality" / "gx" / "results" / f"date={day}"
    return {path.stem: json.loads(path.read_text()) for path in sorted(directory.glob("*.json"))}


# --- validate on the fixtures ---------------------------------------------------------------------


def test_validate_passes_on_the_fixtures_and_writes_one_json_per_logical_suite(
    workdir: Path,
) -> None:
    result = _quality(["validate", "--date", DAY, "--source", "ci"])

    assert result.exit_code == 0, result.output
    written = _results(workdir)
    assert set(written) == SUITE_NAMES
    for name, document in written.items():
        assert document["suite"] == name
        assert document["day"] == DAY
        assert document["ok"] is True
        assert [item["suite"] for item in document["results"]] == [name, f"{name}__profile"]
    assert written["bronze_events"]["layer"] == "bronze"
    assert written["gold_fact_charging_session"]["layer"] == "gold"
    assert (
        (workdir / "target" / "quality" / "gx" / "results" / f"date={DAY}" / "bronze_events.json")
        .read_text()
        .endswith("}\n")
    )


def test_validate_prints_a_line_per_suite_and_the_verdict(workdir: Path) -> None:
    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "silver"])

    lines = result.stdout.splitlines()
    assert any(line.startswith("OK") and "silver_meter_values" in line for line in lines)
    assert lines[-1] == f"quality validate ok: {DAY}, layers silver, 3 suites"


def test_validate_builds_the_data_docs_of_each_layer_and_an_index(workdir: Path) -> None:
    result = _quality(["validate", "--date", DAY, "--source", "ci"])

    assert result.exit_code == 0, result.output
    docs_dir = workdir / "target" / "quality" / "data_docs"
    for layer in ("bronze", "silver", "aggregates", "gold"):
        assert (docs_dir / layer / "index.html").is_file()
    index = (docs_dir / "index.html").read_text()
    for layer in ("bronze", "silver", "aggregates", "gold"):
        assert f'href="{layer}/index.html"' in index


def test_a_single_layer_validates_only_its_suites_and_leaves_no_top_index(
    workdir: Path,
) -> None:
    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "aggregates"])

    assert result.exit_code == 0, result.output
    assert set(_results(workdir)) == {"aggregates_cp_metrics_1m", "aggregates_charging_sessions"}
    docs_dir = workdir / "target" / "quality" / "data_docs"
    assert (docs_dir / "aggregates" / "index.html").is_file()
    assert not (docs_dir / "index.html").exists()


def test_no_docs_skips_the_data_docs(workdir: Path) -> None:
    result = _quality(
        ["validate", "--date", DAY, "--source", "ci", "--layer", "bronze", "--no-docs"]
    )

    assert result.exit_code == 0, result.output
    assert set(_results(workdir)) == {"bronze_events"}
    assert not (workdir / "target" / "quality" / "data_docs").exists()


def test_the_default_source_is_prod_and_the_default_layer_is_all(
    workdir: Path,
) -> None:
    result = _quality(["validate", "--help"])

    plain = _plain(result.output)
    assert "--layer" in plain
    assert "--docs" in plain
    assert "--no-docs" in plain
    assert "--source" in plain
    assert "[default: prod]" in plain
    assert "[default: all]" in plain


def test_the_date_must_be_a_calendar_day(workdir: Path) -> None:
    result = _quality(["validate", "--date", "yesterday", "--source", "ci"])

    assert result.exit_code == 2
    assert not (workdir / "target" / "quality").exists()


# --- validate: failures ---------------------------------------------------------------------------


def _duplicate_a_session(lakehouse: Path, day: date) -> None:
    """Commit one more row repeating the first session of ``day`` (no Spark needed)."""
    table = lakehouse / "aggregates" / "charging_sessions"
    partition = table / f"start_date={day.isoformat()}"
    part = partition / "part-copy.parquet"
    connection = duck.connect()
    try:
        # The partition column does not go in the file: Delta keeps it in the commit.
        connection.execute(
            f"COPY (SELECT * EXCLUDE (start_date) FROM delta_scan('{table}') "  # noqa: S608
            f"WHERE start_date = DATE '{day.isoformat()}' ORDER BY session_id LIMIT 1) "
            f"TO '{part}' (FORMAT PARQUET)"
        )
    finally:
        connection.close()
    commit = {
        "add": {
            "path": f"start_date={day.isoformat()}/{part.name}",
            "partitionValues": {"start_date": day.isoformat()},
            "size": part.stat().st_size,
            "modificationTime": 1794138539700,
            "dataChange": True,
        }
    }
    log = table / "_delta_log" / f"{3:020d}.json"
    log.write_text(json.dumps(commit) + "\n")


@pytest.fixture
def checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A fake repository checkout whose fixtures are a copy the test may spoil."""
    root = tmp_path / "checkout"
    shutil.copytree(FIXTURES, root / "tests" / "fixtures" / "lakehouse")
    monkeypatch.setattr(quality_cli, "SOURCE_CHECKOUT", root)
    return root / "tests" / "fixtures" / "lakehouse"


def test_a_duplicated_session_fails_the_run_with_exit_1_and_names_the_suite(
    workdir: Path, checkout: Path
) -> None:
    _duplicate_a_session(checkout, date(2026, 11, 2))

    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "aggregates"])

    assert result.exit_code == 1, result.output
    assert "FAIL" in result.output
    assert "aggregates_charging_sessions" in result.output
    written = _results(workdir)
    assert written["aggregates_charging_sessions"]["ok"] is False
    assert written["aggregates_cp_metrics_1m"]["ok"] is True
    failing = [
        item
        for item in written["aggregates_charging_sessions"]["results"]
        if item["critical_failures"]
    ]
    assert [item["suite"] for item in failing] == ["aggregates_charging_sessions__profile"]
    assert result.stderr.splitlines()[-1] == (
        "quality validate: critical expectations failed in aggregates_charging_sessions"
    )


def test_a_warning_alone_does_not_fail_the_run(
    workdir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 2026-11-03 holds the pending session whose row makes the started-share warning fire.
    result = _quality(
        ["validate", "--date", "2026-11-03", "--source", "ci", "--layer", "aggregates"]
    )

    assert result.exit_code == 0, result.output
    document = _results(workdir, "2026-11-03")["aggregates_charging_sessions"]
    assert document["ok"] is True
    assert sum(item["warning_failures"] for item in document["results"]) >= 1
    assert "WARN" in result.stdout


def test_a_table_that_is_missing_exits_2_and_names_it(workdir: Path, checkout: Path) -> None:
    shutil.rmtree(checkout / "silver" / "meter_values")

    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "silver"])

    assert result.exit_code == 2, result.output
    assert result.stderr.splitlines()[-1].startswith(
        "quality validate: silver_meter_values could not be read at "
    )
    assert "(IOException)" in result.stderr
    assert not (workdir / "target" / "quality" / "gx").exists()


def test_the_layers_before_the_unreadable_one_keep_their_results(
    workdir: Path, checkout: Path
) -> None:
    shutil.rmtree(checkout / "aggregates" / "cp_metrics_1m")

    result = _quality(["validate", "--date", DAY, "--source", "ci"])

    assert result.exit_code == 2, result.output
    assert {"bronze_events", "silver_meter_values"} <= set(_results(workdir))
    assert "aggregates_charging_sessions" not in _results(workdir)


def test_ci_without_the_marts_asks_for_make_dbt_test(workdir: Path) -> None:
    shutil.rmtree(workdir / "target" / "gold")

    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "gold"])

    assert result.exit_code == 2
    assert "make dbt-test" in result.stderr
    assert "target/gold" in result.stderr


def test_ci_layers_that_do_not_need_the_marts_run_without_them(workdir: Path) -> None:
    shutil.rmtree(workdir / "target" / "gold")

    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "bronze"])

    assert result.exit_code == 0, result.output


def test_ci_outside_a_checkout_has_no_fixtures(
    workdir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(quality_cli, "SOURCE_CHECKOUT", tmp_path / "no-checkout")

    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "bronze"])

    assert result.exit_code == 2
    assert "tests/fixtures/lakehouse" in result.stderr


def test_a_failure_to_set_up_duckdb_exits_2_without_a_traceback(
    workdir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(_s3: Any = None) -> None:
        raise RuntimeError("DuckDB could not be set up for local: IOException")

    monkeypatch.setattr(duck, "connect", refuse)

    result = _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "bronze"])

    assert result.exit_code == 2
    assert result.stderr.splitlines()[-1] == (
        "quality validate: DuckDB could not be set up for local: IOException"
    )


# --- prod: locations and uploads ------------------------------------------------------------------


@pytest.fixture
def prod(workdir: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """``--source prod`` with the object store replaced: what it asks for and what it uploads."""
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", ACCESS_KEY)
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", SECRET_KEY)
    monkeypatch.setenv("STREAMHOUSE_S3_LAKEHOUSE_BUCKET", "lake")
    monkeypatch.setenv("STREAMHOUSE_S3_QUALITY_BUCKET", "qa")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_BUCKET", "streaming")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_REFERENCE_PREFIX", "ref")
    seen: dict[str, Any] = {"loads": [], "uploads": [], "connections": []}
    real_connect = duck.connect
    real_load = frames.load_layer

    def connect(s3: Any = None) -> Any:
        seen["connections"].append(s3)
        return real_connect(None)

    def load(con: Any, layer: Any, *, lakehouse_uri: str, gold_root: str, day: date) -> Any:
        seen["loads"].append((layer, lakehouse_uri, gold_root, day))
        return real_load(
            con,
            layer,
            lakehouse_uri=str(FIXTURES),
            gold_root=str(workdir / "target" / "gold"),
            day=day,
        )

    def upload(local: Path, s3: Any, bucket: str, prefix: str) -> int:
        files = sorted(p.relative_to(local).as_posix() for p in local.rglob("*") if p.is_file())
        seen["uploads"].append((bucket, prefix, files))
        return len(files)

    monkeypatch.setattr(duck, "connect", connect)
    monkeypatch.setattr(frames, "load_layer", load)
    monkeypatch.setattr(docs, "upload_directory", upload)
    return seen


def test_prod_reads_each_layer_where_it_lives_and_uploads_to_the_quality_bucket(
    workdir: Path, prod: dict[str, Any]
) -> None:
    result = _quality(["validate", "--date", DAY])

    assert result.exit_code == 0, result.output
    assert prod["loads"] == [
        ("bronze", "s3://streaming", "s3://lake/gold", date(2026, 11, 2)),
        ("silver", "s3://streaming", "s3://lake/gold", date(2026, 11, 2)),
        ("aggregates", "s3://streaming", "s3://lake/gold", date(2026, 11, 2)),
        ("gold", "s3://streaming", "s3://lake/gold", date(2026, 11, 2)),
    ]
    assert [s3.lakehouse_bucket for s3 in prod["connections"]] == ["lake"]
    by_prefix = {prefix: (bucket, files) for bucket, prefix, files in prod["uploads"]}
    assert set(by_prefix) == {f"gx/results/date={DAY}", "data_docs"}
    results_bucket, result_files = by_prefix[f"gx/results/date={DAY}"]
    assert results_bucket == "qa"
    assert result_files == sorted(f"{name}.json" for name in SUITE_NAMES)
    docs_bucket, docs_files = by_prefix["data_docs"]
    assert docs_bucket == "qa"
    assert "index.html" in docs_files
    assert "gold/index.html" in docs_files
    assert not (workdir / "target" / "quality").exists()


def test_prod_uploads_the_results_even_when_a_critical_expectation_failed(
    workdir: Path, prod: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    inner = frames.load_layer

    def spoiled(con: Any, layer: Any, **options: Any) -> Any:
        loaded = inner(con, layer, **options)
        if layer == "bronze":
            loaded["bronze_events__profile"] = loaded["bronze_events__profile"].assign(rows=0)
        return loaded

    monkeypatch.setattr(frames, "load_layer", spoiled)

    result = _quality(["validate", "--date", DAY])

    assert result.exit_code == 1, result.output
    assert {prefix for _, prefix, _ in prod["uploads"]} == {f"gx/results/date={DAY}", "data_docs"}


def test_prod_without_docs_uploads_only_the_results(workdir: Path, prod: dict[str, Any]) -> None:
    result = _quality(["validate", "--date", DAY, "--no-docs", "--layer", "bronze"])

    assert result.exit_code == 0, result.output
    assert [(bucket, prefix) for bucket, prefix, _ in prod["uploads"]] == [
        ("qa", f"gx/results/date={DAY}")
    ]


def test_prod_needs_its_settings_and_says_which(
    workdir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = _quality(["validate", "--date", DAY])

    assert result.exit_code == 1
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.stderr


def test_an_upload_that_fails_exits_2_naming_the_destination_and_never_the_keys(
    workdir: Path, prod: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(_local: Path, _s3: Any, _bucket: str, _prefix: str) -> int:
        raise OSError(f"AWS Error ACCESS_DENIED for {ACCESS_KEY} {SECRET_KEY}")

    monkeypatch.setattr(docs, "upload_directory", refuse)

    result = _quality(["validate", "--date", DAY, "--layer", "bronze"])

    assert result.exit_code == 2
    assert result.stderr.splitlines()[-1] == (
        "quality validate: could not upload to s3://qa/gx/results/date=2026-11-02 (OSError)"
    )


@pytest.mark.parametrize("args", [["validate", "--layer", "bronze"], ["validate"]])
def test_no_command_prints_a_credential(
    workdir: Path, prod: dict[str, Any], args: list[str]
) -> None:
    result = _quality([*args, "--date", DAY])

    assert ACCESS_KEY not in result.output
    assert SECRET_KEY not in result.output


# --- art10-report ---------------------------------------------------------------------------------


def _breach_inputs(report_date: date, reference_days: int) -> Art10Inputs:
    """A day whose sessions all come from one region while the connectors split evenly."""
    shift = [float(i % 50) for i in range(100)]
    window = [float(i % 50) for i in range(500)]
    return Art10Inputs(
        report_date=report_date,
        reference_start=date(2026, 10, 27),
        reference_end=date(2026, 11, 2),
        current=dict.fromkeys(PSI_VARIABLES, shift),
        reference=dict.fromkeys(PSI_VARIABLES, window),
        sessions_by_region={"MAD": 100, "BCN": 0},
        connectors_by_region={"MAD": 10, "BCN": 10},
        null_rates={"energy_kwh": (0.0, 100), "price_total": (0.0, 100), "site_key": (0.0, 100)},
        malformed_current=(0, 1000),
        malformed_reference=(0, 7000),
        reference_days={
            "sessions": reference_days,
            "readings": reference_days,
            "bronze": reference_days,
        },
    )


@pytest.fixture
def breach(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def load(_con: Any, **options: Any) -> Art10Inputs:
        calls.append(options)
        return _breach_inputs(options["report_date"], options["reference_days"])

    monkeypatch.setattr(art10_inputs, "load_inputs", load)
    return calls


def test_the_report_on_the_fixtures_has_insufficient_data_and_exits_0_even_with_fail_on_breach(
    workdir: Path,
) -> None:
    result = _quality(
        ["art10-report", "--date", "2026-11-03", "--source", "ci", "--fail-on-breach"]
    )

    assert result.exit_code == 0, result.output
    directory = workdir / "target" / "quality" / "art10" / "date=2026-11-03"
    assert sorted(path.name for path in directory.iterdir()) == ["report.json", "report.md"]
    report = json.loads((directory / "report.json").read_text())
    assert report["status"] == "insufficient_data"
    assert report["report_date"] == "2026-11-03"
    assert (directory / "report.md").read_text().startswith("# Informe de representatividad")
    assert result.stdout.splitlines()[-1] == "art10-report insufficient_data: 2026-11-03"


def test_a_breach_exits_3_with_fail_on_breach_and_the_report_is_written_first(
    workdir: Path, breach: list[dict[str, Any]]
) -> None:
    result = _quality(
        ["art10-report", "--date", "2026-11-03", "--source", "ci", "--fail-on-breach"]
    )

    assert result.exit_code == 3, result.output
    directory = workdir / "target" / "quality" / "art10" / "date=2026-11-03"
    assert json.loads((directory / "report.json").read_text())["status"] == "breach"
    assert (directory / "report.md").is_file()
    assert result.stderr.splitlines()[-1] == "art10-report breach: 2026-11-03"


def test_a_breach_without_fail_on_breach_exits_0(
    workdir: Path, breach: list[dict[str, Any]]
) -> None:
    result = _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines()[-1] == "art10-report breach: 2026-11-03"


def test_reference_days_default_to_the_adr_value_and_can_be_changed(
    workdir: Path, breach: list[dict[str, Any]]
) -> None:
    _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])
    _quality(["art10-report", "--date", "2026-11-03", "--source", "ci", "--reference-days", "2"])

    assert [call["reference_days"] for call in breach] == [REFERENCE_DAYS, 2]
    assert all(call["report_date"] == date(2026, 11, 3) for call in breach)


def test_reference_days_must_be_at_least_one(workdir: Path, breach: list[dict[str, Any]]) -> None:
    result = _quality(
        ["art10-report", "--date", "2026-11-03", "--source", "ci", "--reference-days", "0"]
    )

    assert result.exit_code == 2
    assert breach == []


def test_ci_reads_the_fixtures_the_marts_of_the_checkout_and_the_fixture_reference(
    workdir: Path, breach: list[dict[str, Any]]
) -> None:
    _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert [
        {key: call[key] for key in ("gold_root", "lakehouse_uri", "reference_root")}
        for call in breach
    ] == [
        {
            "gold_root": str(workdir / "target" / "gold"),
            "lakehouse_uri": str(FIXTURES),
            "reference_root": str(FIXTURES / "reference"),
        }
    ]


def test_prod_reads_gold_and_the_reference_from_the_lakehouse_bucket_and_uploads_the_report(
    workdir: Path, prod: dict[str, Any], breach: list[dict[str, Any]]
) -> None:
    result = _quality(["art10-report", "--date", "2026-11-03", "--fail-on-breach"])

    assert result.exit_code == 3, result.output
    assert [
        {key: call[key] for key in ("gold_root", "lakehouse_uri", "reference_root")}
        for call in breach
    ] == [
        {
            "gold_root": "s3://lake/gold",
            "lakehouse_uri": "s3://streaming",
            "reference_root": "s3://lake/ref",
        }
    ]
    assert prod["uploads"] == [("qa", "art10/date=2026-11-03", ["report.json", "report.md"])]


def test_an_unreadable_source_exits_2_without_a_report(workdir: Path, checkout: Path) -> None:
    shutil.rmtree(checkout / "bronze" / "events")

    result = _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert result.exit_code == 2, result.output
    assert result.stderr.splitlines()[-1].startswith(
        "art10-report: the sources could not be read ("
    )
    assert not (workdir / "target" / "quality").exists()


def test_the_report_needs_the_marts(workdir: Path) -> None:
    shutil.rmtree(workdir / "target" / "gold")

    result = _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert result.exit_code == 2
    assert "make dbt-test" in result.stderr


def test_the_report_says_on_stderr_that_gold_was_not_found(
    workdir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def load(_con: Any, **options: Any) -> Art10Inputs:
        inputs = _breach_inputs(options["report_date"], options["reference_days"])
        return dataclasses.replace(inputs, marts_present=False)

    monkeypatch.setattr(art10_inputs, "load_inputs", load)

    result = _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert result.exit_code == 0, result.output
    assert "art10-report: Gold was not found" in result.stderr
    directory = workdir / "target" / "quality" / "art10" / "date=2026-11-03"
    report = json.loads((directory / "report.json").read_text())
    assert report["status"] == "insufficient_data"
    assert "Gold aún no existe" in (directory / "report.md").read_text()


def test_the_report_with_gold_does_not_complain_about_it(
    workdir: Path, breach: list[dict[str, Any]]
) -> None:
    result = _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert "Gold was not found" not in result.stderr


def test_a_mart_with_a_null_region_still_writes_the_report(workdir: Path) -> None:
    import duckdb

    mart = workdir / "target" / "gold" / "fact_charging_session.parquet"
    patched = mart.with_name("patched.parquet")
    connection = duckdb.connect()
    connection.execute(
        "COPY (SELECT * REPLACE (CASE WHEN row_number() OVER () % 2 = 0 THEN NULL ELSE region END "  # noqa: S608
        f"AS region) FROM read_parquet('{mart}')) TO '{patched}' (FORMAT parquet)"
    )
    connection.close()
    patched.replace(mart)

    result = _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert result.exit_code == 0, result.output
    directory = workdir / "target" / "quality" / "art10" / "date=2026-11-03"
    assert sorted(path.name for path in directory.iterdir()) == ["report.json", "report.md"]


def test_a_failure_to_set_up_duckdb_exits_2_for_the_report_too(
    workdir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(_s3: Any = None) -> None:
        raise RuntimeError("DuckDB could not be set up for local: IOException")

    monkeypatch.setattr(duck, "connect", refuse)

    result = _quality(["art10-report", "--date", "2026-11-03", "--source", "ci"])

    assert result.exit_code == 2
    assert result.stderr.splitlines()[-1] == (
        "art10-report: DuckDB could not be set up for local: IOException"
    )


def test_an_upload_of_the_report_that_fails_exits_2(
    workdir: Path,
    prod: dict[str, Any],
    breach: list[dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(_local: Path, _s3: Any, _bucket: str, _prefix: str) -> int:
        raise OSError(SECRET_KEY)

    monkeypatch.setattr(docs, "upload_directory", refuse)

    result = _quality(["art10-report", "--date", "2026-11-03"])

    assert result.exit_code == 2
    assert SECRET_KEY not in result.output
    assert result.stderr.splitlines()[-1] == (
        "art10-report: could not upload to s3://qa/art10/date=2026-11-03 (OSError)"
    )


def test_the_report_in_prod_needs_its_settings(workdir: Path) -> None:
    result = _quality(["art10-report", "--date", "2026-11-03"])

    assert result.exit_code == 1
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.stderr


# --- help -----------------------------------------------------------------------------------------


def test_quality_without_a_subcommand_lists_its_commands() -> None:
    result = CliRunner().invoke(app, ["quality"])

    plain = _plain(result.output)
    assert "validate" in plain
    assert "art10-report" in plain


def test_the_report_help_lists_its_options() -> None:
    result = _quality(["art10-report", "--help"])

    plain = _plain(result.output)
    for option in ("--date", "--reference-days", "--fail-on-breach", "--source"):
        assert option in plain


def test_every_suite_belongs_to_one_of_the_eight_logical_names() -> None:
    assert {spec.name.removesuffix(frames.PROFILE_SUFFIX) for spec in SUITES} == SUITE_NAMES


def test_the_sigterm_handler_of_the_process_is_untouched_after_a_run(workdir: Path) -> None:
    before = signal.getsignal(signal.SIGTERM)

    _quality(["validate", "--date", DAY, "--source", "ci", "--layer", "bronze", "--no-docs"])

    assert signal.getsignal(signal.SIGTERM) is before


def test_great_expectations_does_not_flood_the_log_of_the_task(workdir: Path) -> None:
    # Its import alone logs about 200 INFO lines through the root handler; a fresh process shows it.
    code = (
        "from streamhouse.cli import app\n"
        "app(['quality', 'validate', '--date', '2026-11-02', '--source', 'ci',"
        " '--layer', 'bronze', '--no-docs'], standalone_mode=False)\n"
    )
    environment = {name: value for name, value in os.environ.items() if "STREAMHOUSE_" not in name}

    run = subprocess.run(
        [sys.executable, "-c", code],
        check=True,
        capture_output=True,
        text=True,
        cwd=workdir,
        env=environment,
    )

    assert "great_expectations" not in run.stdout + run.stderr
    assert run.stdout.splitlines()[-1].startswith("quality validate ok: 2026-11-02")
