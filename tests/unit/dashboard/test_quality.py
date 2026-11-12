"""The day's quality as the dashboard reads it: the suites' results and the Art. 10 report.

The files are written by the code that writes them in ``quality validate`` and ``art10-report``
(the suite documents of :mod:`streamhouse.quality.cli`, :meth:`Art10Report.to_json`), and once by
the two commands themselves over the versioned fixtures, so a change to what they write shows here.
"""

from __future__ import annotations

import json
import os
import shutil
from contextlib import ExitStack
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import duckdb
import pytest
from structlog.testing import capture_logs
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.dashboard import quality
from streamhouse.dashboard.duck import Cursors, QueryGate
from streamhouse.dashboard.quality import (
    LAYER_ORDER,
    QualitySnapshot,
    QualityUnreadable,
    SuiteRow,
    latest_run,
)
from streamhouse.quality import cli as quality_cli
from streamhouse.quality.art10 import Art10Report, Metric
from streamhouse.quality.frames import PROFILE_SUFFIX
from streamhouse.quality.runner import SuiteResult
from tests.unit.conftest import Gold

TODAY = date(2026, 11, 12)
YESTERDAY = TODAY - timedelta(days=1)
METRICS = (
    Metric("region_share_max_gap_pp", 3.25, 10.0, "pass", {"sessions": 120}),
    Metric("malformed_rate", None, 0.01, "insufficient_data", {"reason": "no_reference"}),
)


def _result(suite: str, layer: str, critical: int, warnings: int) -> SuiteResult:
    return SuiteResult(
        suite=suite,
        layer=layer,
        success=critical == 0 and warnings == 0,
        evaluated=6,
        critical_failures=critical,
        warning_failures=warnings,
        failed=(),
    )


def write_suite(
    root: Path,
    day: date,
    name: str,
    layer: str,
    *,
    critical: int = 0,
    warnings: int = 0,
    profile_warnings: int = 0,
) -> Path:
    """The document ``quality validate`` writes for a suite: its rows and its profile."""
    results = [
        _result(name, layer, critical, warnings),
        _result(f"{name}{PROFILE_SUFFIX}", layer, 0, profile_warnings),
    ]
    path = root / "gx" / "results" / f"date={day.isoformat()}" / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(quality_cli._document(day, name, results), encoding="utf-8")
    return path


def write_report(root: Path, day: date) -> Art10Report:
    """The ``report.json`` ``art10-report`` writes for ``day``."""
    report = Art10Report(
        report_date=day,
        reference_start=day - timedelta(days=28),
        reference_end=day - timedelta(days=1),
        generated_at=datetime(2026, 11, 12, 5, 0, tzinfo=UTC),
        metrics=METRICS,
    )
    path = root / "art10" / f"date={day.isoformat()}" / "report.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(report.to_json() + "\n", encoding="utf-8")
    return report


def _results_dir(root: Path, day: date) -> Path:
    return root / "gx" / "results" / f"date={day.isoformat()}"


def test_the_latest_day_is_read_with_its_suites_in_order_and_a_broken_file_left_out(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    write_suite(tmp_path, YESTERDAY, "bronze_events", "bronze")
    write_suite(tmp_path, TODAY, "gold_fact_charging_session", "gold", warnings=2)
    write_suite(tmp_path, TODAY, "silver_meter_values", "silver")
    write_suite(tmp_path, TODAY, "bronze_events", "bronze", critical=1)
    write_suite(tmp_path, TODAY, "aggregates_cp_metrics_1m", "aggregates")
    (_results_dir(tmp_path, TODAY) / "silver_quarantine.json").write_text('{"suite": "silver_q')

    with capture_logs() as logs:
        snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert snapshot.day == TODAY
    assert snapshot.suites == (
        SuiteRow("bronze_events", "bronze", False, 1, 0),
        SuiteRow("silver_meter_values", "silver", True, 0, 0),
        SuiteRow("aggregates_cp_metrics_1m", "aggregates", True, 0, 0),
        SuiteRow("gold_fact_charging_session", "gold", False, 0, 2),
    )
    [warning] = logs
    assert warning["event"] == "dashboard_quality_file_skipped"
    assert warning["log_level"] == "warning"
    assert (warning["day"], warning["file"]) == ("2026-11-12", "silver_quarantine.json")
    assert str(tmp_path) not in repr(logs)


def test_the_order_of_the_layers_is_the_order_quality_validate_runs_them() -> None:
    assert LAYER_ORDER == quality_cli.LAYERS


def test_a_suite_adds_up_the_failures_of_its_rows_and_of_its_profile(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    write_suite(tmp_path, TODAY, "silver_meter_values", "silver", warnings=1, profile_warnings=2)

    snapshot = latest_run(con, str(tmp_path), TODAY)

    # A warning alone makes the suite unsuccessful, as in Great Expectations; none is critical.
    assert snapshot is not None
    assert snapshot.suites == (SuiteRow("silver_meter_values", "silver", False, 0, 3),)


def test_without_results_in_the_window_there_is_no_snapshot(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    assert latest_run(con, str(tmp_path), TODAY) is None
    assert latest_run(con, str(tmp_path / "nothing-here"), TODAY) is None


def test_the_window_is_today_and_the_days_before_it(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    seven_days_ago = TODAY - timedelta(days=7)
    write_suite(tmp_path, seven_days_ago, "bronze_events", "bronze")
    write_suite(tmp_path, TODAY + timedelta(days=1), "bronze_events", "bronze")  # not yet

    assert latest_run(con, str(tmp_path), TODAY) is None
    found = latest_run(con, str(tmp_path), TODAY, lookback_days=8)
    assert found is not None
    assert found.day == seven_days_ago


def test_the_window_has_at_least_one_day(tmp_path: Path, con: duckdb.DuckDBPyConnection) -> None:
    with pytest.raises(ValueError, match="lookback_days"):
        latest_run(con, str(tmp_path), TODAY, lookback_days=0)


def test_a_day_whose_files_are_all_broken_gives_way_to_the_day_before(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    write_suite(tmp_path, YESTERDAY, "bronze_events", "bronze")
    today = _results_dir(tmp_path, TODAY)
    today.mkdir(parents=True)
    (today / "bronze_events.json").write_text("")
    (today / "silver_meter_values.json").write_bytes(b'{"suite": "\xff"}')  # not UTF-8
    (today / "gold_fact_charging_session.json").write_text("[1, 2]")  # JSON, not a suite
    (today / "aggregates_cp_metrics_1m.json").write_text(
        json.dumps({"suite": "aggregates_cp_metrics_1m", "layer": "aggregates", "results": []})
    )

    with capture_logs() as logs:
        snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert snapshot.day == YESTERDAY
    assert sorted(entry["file"] for entry in logs) == [
        "aggregates_cp_metrics_1m.json",
        "bronze_events.json",
        "gold_fact_charging_session.json",
        "silver_meter_values.json",
    ]


@pytest.mark.parametrize(
    "result",
    [
        {"success": "yes", "critical_failures": 0, "warning_failures": 0},
        {"success": True, "critical_failures": True, "warning_failures": 0},
        {"success": True, "critical_failures": 0},
        "not an object",
    ],
    ids=["success-not-bool", "count-is-bool", "count-missing", "not-an-object"],
)
def test_a_result_of_an_unexpected_shape_leaves_its_suite_out(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, result: Any
) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    document = {"day": "2026-11-12", "suite": "silver_x", "layer": "silver", "results": [result]}
    (_results_dir(tmp_path, TODAY) / "silver_x.json").write_text(json.dumps(document))

    snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert [row.suite for row in snapshot.suites] == ["bronze_events"]


@pytest.mark.parametrize(
    "fields",
    [{"suite": 7}, {"layer": None}, {"results": {"rows": 1}}],
    ids=["suite-not-a-name", "layer-not-a-name", "results-not-a-list"],
)
def test_a_document_without_its_name_layer_or_results_leaves_its_suite_out(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, fields: dict[str, Any]
) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    path = write_suite(tmp_path, TODAY, "silver_meter_values", "silver")
    path.write_text(json.dumps({**json.loads(path.read_text()), **fields}))

    with capture_logs() as logs:
        snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert [row.suite for row in snapshot.suites] == ["bronze_events"]
    assert [entry["reason"] for entry in logs] == ["unexpected_shape"]


def test_a_suite_of_a_layer_it_does_not_know_goes_last(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    write_suite(tmp_path, TODAY, "gold_fact_charging_session", "gold")
    write_suite(tmp_path, TODAY, "platinum_x", "platinum")

    snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert [row.layer for row in snapshot.suites] == ["gold", "platinum"]


# --- the Art. 10 report ----------------------------------------------------------------------


def test_the_art10_report_of_the_same_day_gives_its_status_and_metrics(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    report = write_report(tmp_path, TODAY)

    snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert snapshot.art10_status == report.status == "insufficient_data"
    assert snapshot.art10_metrics == tuple(json.loads(report.to_json())["metrics"])
    assert snapshot.art10_metrics[0]["name"] == "region_share_max_gap_pp"


def test_without_a_report_of_that_day_there_is_no_art10(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    write_report(tmp_path, YESTERDAY)  # another day's

    snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot == QualitySnapshot(
        day=TODAY,
        suites=(SuiteRow("bronze_events", "bronze", True, 0, 0),),
        art10_status=None,
        art10_metrics=(),
    )


@pytest.mark.parametrize(
    "content",
    [
        b"{",
        b'{"status": "pass", "metrics": "none"}',
        b'{"status": "pass", "metrics": [{"name": "malformed_rate"}, 1]}',
        b'{"metrics": []}',
        b'"\xff"',
    ],
    ids=["truncated", "metrics-not-a-list", "a-metric-not-an-object", "no-status", "not-utf8"],
)
def test_a_broken_report_is_left_out_with_a_warning(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, content: bytes
) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    path = tmp_path / "art10" / "date=2026-11-12" / "report.json"
    path.parent.mkdir(parents=True)
    path.write_bytes(content)

    with capture_logs() as logs:
        snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert (snapshot.art10_status, snapshot.art10_metrics) == (None, ())
    assert [(entry["day"], entry["file"]) for entry in logs] == [("2026-11-12", "report.json")]


# --- where the artefacts are, and when they cannot be read -----------------------------------


def test_the_location_is_a_parameter_and_never_sql(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    root = tmp_path / "o'calidad"
    write_suite(root, TODAY, "bronze_events", "bronze")
    write_report(root, TODAY)

    snapshot = latest_run(con, f"{root}/", TODAY)  # and a trailing slash is dropped

    assert snapshot is not None
    assert [row.suite for row in snapshot.suites] == ["bronze_events"]
    assert snapshot.art10_status == "insufficient_data"


@pytest.mark.parametrize("quality_uri", ["", "   ", "/"])
def test_the_location_must_be_given(con: duckdb.DuckDBPyConnection, quality_uri: str) -> None:
    with pytest.raises(ValueError, match="quality_uri"):
        latest_run(con, quality_uri, TODAY)


@pytest.mark.parametrize("name", ["q[1]", "q*", "q?"])
def test_a_location_with_a_wildcard_is_refused_instead_of_read_as_a_pattern(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, name: str
) -> None:
    # Its results are there, but glob would take the root for a pattern and find nothing.
    root = tmp_path / name
    write_suite(root, TODAY, "bronze_events", "bronze")

    with pytest.raises(ValueError, match="quality_uri") as excinfo:
        latest_run(con, str(root), TODAY)

    assert str(tmp_path) not in str(excinfo.value)


def test_a_store_that_refuses_is_one_typed_error_with_a_fixed_text(tmp_path: Path) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    refusing = duckdb.connect(config={"enable_external_access": False})

    with capture_logs() as logs, pytest.raises(QualityUnreadable) as excinfo:
        latest_run(refusing, str(tmp_path), TODAY)

    error = excinfo.value
    assert str(error) == "No se han podido leer los resultados de calidad."
    assert str(tmp_path) not in f"{error}\n{error!r}\n{logs!r}"
    assert error.__cause__ is None
    assert error.__suppress_context__
    assert error.cause == "PermissionException"
    [warning] = logs
    assert (warning["event"], warning["error"]) == (
        "dashboard_quality_unreadable",
        "PermissionException",
    )
    # What failed, as Gold's warning says it: the first line of DuckDB's text, without where.
    assert warning["message"].startswith("Permission Error: ")


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file without permissions")
def test_the_warning_of_a_file_that_cannot_be_read_says_what_failed_and_not_where(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    # Only the root given to ``log_fields`` as a known place takes out the whole of it: the
    # cleaning alone would cut the quoted path at the first quote inside it.
    root = tmp_path / 'calidad del "doble"'
    locked = write_suite(root, TODAY, "bronze_events", "bronze")
    locked.chmod(0)
    try:
        with capture_logs() as logs, pytest.raises(QualityUnreadable):
            latest_run(con, str(root), TODAY)
    finally:
        locked.chmod(0o600)

    [warning] = logs
    assert (warning["event"], warning["error"]) == ("dashboard_quality_unreadable", "IOException")
    assert warning["message"].startswith("IO Error: ")
    assert "doble" not in repr(warning)
    assert str(tmp_path) not in repr(warning)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file without permissions")
def test_a_file_listed_but_not_let_be_read_is_the_same_error(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    # As an object store that lists a key and then refuses to hand it over.
    locked = write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    locked.chmod(0)
    try:
        with pytest.raises(QualityUnreadable) as excinfo:
            latest_run(con, str(tmp_path), TODAY)
    finally:
        locked.chmod(0o600)

    assert excinfo.value.cause == "IOException"
    assert str(tmp_path) not in repr(excinfo.value)


class _ObjectStoreConnection:
    """A connection that answers for the file ``absent`` as an object store does for a key that
    is not there: ``glob`` of the exact key finds it, and reading it gets ``error``, the store's
    answer. Everything else is read from the local file system."""

    def __init__(self, con: duckdb.DuckDBPyConnection, absent: str, error: duckdb.Error) -> None:
        self._con = con
        self._absent = absent
        self._error = error

    def cursor(self) -> _ObjectStoreCursor:
        return _ObjectStoreCursor(self._con.cursor(), self._absent, self._error)


class _ObjectStoreCursor:
    def __init__(self, cursor: duckdb.DuckDBPyConnection, absent: str, error: duckdb.Error) -> None:
        self._cursor = cursor
        self._absent = absent
        self._error = error
        self._rows: list[tuple[Any, ...]] | None = None

    def __enter__(self) -> _ObjectStoreCursor:
        return self

    def __exit__(self, *exc: object) -> None:
        self._cursor.close()

    def execute(self, sql: str, params: list[object]) -> _ObjectStoreCursor:
        self._rows = None
        if params == [self._absent]:
            if "glob" not in sql:
                raise self._error
            self._rows = [(self._absent,)]
        else:
            self._cursor.execute(sql, params)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows if self._rows is not None else self._cursor.fetchall()


def _store_error(status: str) -> duckdb.Error:
    """What ``read_text`` raises for a key of the store, as httpfs words it."""
    return duckdb.HTTPException(
        "HTTP GET error on 'http://127.0.0.1:8333/quality/art10/date=2026-11-12/report.json' "
        f"(HTTP {status})"
    )


def test_a_report_the_store_does_not_have_is_no_report(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    report = f"{tmp_path}/art10/date=2026-11-12/report.json"
    store = _ObjectStoreConnection(con, report, _store_error("404 Not Found"))

    with capture_logs() as logs:
        snapshot = latest_run(cast(duckdb.DuckDBPyConnection, store), str(tmp_path), TODAY)

    assert snapshot == QualitySnapshot(
        day=TODAY,
        suites=(SuiteRow("bronze_events", "bronze", True, 0, 0),),
        art10_status=None,
        art10_metrics=(),
    )
    assert logs == []  # a day without its report yet is not a fault


@pytest.mark.parametrize(
    "error",
    [_store_error("403 Forbidden"), duckdb.PermissionException("access to the file is disabled")],
    ids=["403", "not-an-io-error"],
)
def test_a_report_the_store_refuses_is_still_the_typed_error(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, error: duckdb.Error
) -> None:
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    report = f"{tmp_path}/art10/date=2026-11-12/report.json"
    store = _ObjectStoreConnection(con, report, error)

    with pytest.raises(QualityUnreadable) as excinfo:
        latest_run(cast(duckdb.DuckDBPyConnection, store), str(tmp_path), TODAY)

    assert excinfo.value.cause == type(error).__name__


def test_a_suite_gone_from_the_store_by_the_time_it_is_read_is_left_out_quietly(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    # Listed with the others, and the store's 404 when it is read.
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    gone = write_suite(tmp_path, TODAY, "silver_meter_values", "silver")
    store = _ObjectStoreConnection(con, str(gone), _store_error("404 Not Found"))

    with capture_logs() as logs:
        snapshot = latest_run(cast(duckdb.DuckDBPyConnection, store), str(tmp_path), TODAY)

    assert snapshot is not None
    assert [row.suite for row in snapshot.suites] == ["bronze_events"]
    assert logs == []


def test_a_file_gone_by_the_time_it_is_read_is_left_out_quietly(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Listed, then deleted before it is read: the listing names a file that is no longer there.
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    gone = str(_results_dir(tmp_path, TODAY) / "silver_meter_values.json")
    real_list = quality._list

    def listing(con: duckdb.DuckDBPyConnection, root: str, pattern: str) -> list[str]:
        files = real_list(con, root, pattern)
        return [*files, gone] if pattern.endswith("/*.json") else files

    monkeypatch.setattr(quality, "_list", listing)

    with capture_logs() as logs:
        snapshot = latest_run(con, str(tmp_path), TODAY)

    assert snapshot is not None
    assert [row.suite for row in snapshot.suites] == ["bronze_events"]
    assert logs == []


# --- a query that waits its turn for too long ---------------------------------------------------


@pytest.mark.parametrize("taken_before", ["the-listing", "the-read-of-a-file"])
def test_a_query_that_finds_no_slot_within_the_wait_is_the_typed_error_and_says_so_once(
    tmp_path: Path,
    con: duckdb.DuckDBPyConnection,
    monkeypatch: pytest.MonkeyPatch,
    taken_before: str,
) -> None:
    # Every slot of the gate taken for the whole wait, from the first query or once the day is
    # listed: never a day without results, nor a suite left out as if its file were gone.
    write_suite(tmp_path, TODAY, "bronze_events", "bronze")
    gate = QueryGate(con, 1, wait_s=0.01)
    held = ExitStack()
    if taken_before == "the-listing":
        held.enter_context(gate.cursor())
    else:
        real_list = quality._list

        def listing(con: Cursors, root: str, pattern: str) -> list[str]:
            files = real_list(con, root, pattern)
            held.enter_context(gate.cursor())
            return files

        monkeypatch.setattr(quality, "_list", listing)

    with held, capture_logs() as logs, pytest.raises(QualityUnreadable) as excinfo:
        latest_run(gate, str(tmp_path), TODAY)

    assert str(excinfo.value) == "No se han podido leer los resultados de calidad."
    assert excinfo.value.cause == "QueryWaitTimeout"
    assert excinfo.value.__suppress_context__
    assert logs == [
        {
            "event": "dashboard_query_wait_timeout",
            "log_level": "warning",
            "source": "quality",
            "waited_s": 0.01,
        }
    ]
    # Once the slot is free, the same day is read.
    monkeypatch.undo()
    snapshot = latest_run(gate, str(tmp_path), TODAY)
    assert snapshot is not None
    assert [row.suite for row in snapshot.suites] == ["bronze_events"]


# --- what the commands really write ----------------------------------------------------------

#: The last day of the versioned fixtures (``tests/fixtures/lakehouse/README.md``).
FIXTURES_DAY = date(2026, 11, 3)


def test_what_quality_validate_and_art10_report_write_is_what_is_read(
    built: Gold, tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    # The commands write to target/quality of the working directory (tmp_path), and the report
    # reads the marts of target/gold.
    shutil.copytree(built.root, tmp_path / "target" / "gold")
    runner = CliRunner()
    day = FIXTURES_DAY.isoformat()
    validate = ["quality", "validate", "--date", day, "--source", "ci", "--layer", "silver"]
    validated = runner.invoke(app, [*validate, "--no-docs"])
    reported = runner.invoke(app, ["quality", "art10-report", "--date", day, "--source", "ci"])
    assert validated.exit_code == 0, validated.output
    assert reported.exit_code == 0, reported.output
    written = tmp_path / "target" / "quality"
    report = json.loads((written / "art10" / f"date={day}" / "report.json").read_text())

    snapshot = latest_run(con, str(written), FIXTURES_DAY + timedelta(days=2))

    assert snapshot is not None
    assert snapshot.day == FIXTURES_DAY
    assert snapshot.suites == (
        SuiteRow("silver_meter_values", "silver", True, 0, 0),
        SuiteRow("silver_payment_receipts", "silver", True, 0, 0),
        SuiteRow("silver_quarantine", "silver", True, 0, 0),
    )
    assert snapshot.art10_status == report["status"]
    assert snapshot.art10_metrics == tuple(report["metrics"])
    assert snapshot.art10_metrics
