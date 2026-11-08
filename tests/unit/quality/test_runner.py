"""``run_suites`` with toy suites: severities, counts, the JSON report and the Data Docs."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import date
from pathlib import Path

import great_expectations.expectations as gxe
import pandas as pd
import pytest

from streamhouse.quality import runner
from streamhouse.quality.runner import QualityRun, SuiteResult, SuiteSpec, run_suites

DAY = date(2026, 11, 2)
FRAMES = {
    "bad": pd.DataFrame({"id": [1.0, 2.0, None], "v": [0, 5, 7]}),
    "good": pd.DataFrame({"id": [1.0, 2.0, 3.0], "v": [0, 1, 1]}),
    "empty": pd.DataFrame({"id": pd.Series([], dtype="float64")}),
}
CRITICAL_NOT_NULL = gxe.ExpectColumnValuesToNotBeNull(column="id", severity="critical")
WARNING_BETWEEN = gxe.ExpectColumnValuesToBeBetween(
    column="v", min_value=0, max_value=1, severity="warning"
)
CRITICAL_FAILS = SuiteSpec("bad", "silver", (CRITICAL_NOT_NULL,))
WARNING_FAILS = SuiteSpec(
    "good",
    "silver",
    (
        gxe.ExpectColumnValuesToBeBetween(column="v", min_value=0, max_value=0, severity="warning"),
        gxe.ExpectColumnValuesToNotBeNull(column="id", severity="critical"),
    ),
)


def _run(
    suites: Sequence[SuiteSpec], frames: dict[str, pd.DataFrame] = FRAMES, **options: object
) -> QualityRun:
    return run_suites(frames, suites, day=DAY, **options)  # type: ignore[arg-type]


def test_only_a_critical_failure_makes_the_run_not_ok() -> None:
    both = _run([CRITICAL_FAILS, WARNING_FAILS])
    assert both.ok is False
    assert both.results == (
        SuiteResult(
            suite="bad",
            layer="silver",
            success=False,
            evaluated=1,
            critical_failures=1,
            warning_failures=0,
            failed=("expect_column_values_to_not_be_null[id]",),
        ),
        SuiteResult(
            suite="good",
            layer="silver",
            success=False,
            evaluated=2,
            critical_failures=0,
            warning_failures=1,
            failed=("expect_column_values_to_be_between[v]",),
        ),
    )
    only_warning = _run([WARNING_FAILS])
    assert only_warning.ok is True
    assert only_warning.results[0].warning_failures == 1


def test_every_failure_is_counted_under_its_severity_and_info_is_not_critical() -> None:
    suite = SuiteSpec(
        "bad",
        "aggregates",
        (
            gxe.ExpectColumnValuesToNotBeNull(column="id", severity="critical"),
            gxe.ExpectColumnValuesToBeBetween(
                column="v", min_value=0, max_value=1, severity="warning"
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="v", min_value=0, max_value=2, severity="info"
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="v", min_value=0, max_value=100, severity="critical"
            ),
        ),
    )
    result = _run([suite]).results[0]
    assert (result.evaluated, result.critical_failures, result.warning_failures) == (4, 1, 2)
    assert result.success is False
    assert result.failed == (
        "expect_column_values_to_be_between[v]",
        "expect_column_values_to_be_between[v]",
        "expect_column_values_to_not_be_null[id]",
    )


def test_a_suite_without_its_frame_fails_critically_with_missing_frame() -> None:
    result = _run([SuiteSpec("absent", "gold", (CRITICAL_NOT_NULL,))]).results[0]
    assert result == SuiteResult(
        suite="absent",
        layer="gold",
        success=False,
        evaluated=0,
        critical_failures=1,
        warning_failures=0,
        failed=("missing_frame",),
    )


def test_an_expectation_on_an_unknown_column_fails_under_its_severity() -> None:
    suite = SuiteSpec(
        "good",
        "gold",
        (gxe.ExpectColumnValuesToNotBeNull(column="nope", severity="warning"),),
    )
    result = _run([suite]).results[0]
    assert (result.critical_failures, result.warning_failures) == (0, 1)
    assert result.failed == ("expect_column_values_to_not_be_null[nope]",)


def test_a_passing_suite_succeeds_with_the_counts_and_an_empty_frame_is_not_an_error() -> None:
    results = _run(
        [
            SuiteSpec(
                "good",
                "bronze",
                (gxe.ExpectColumnValuesToNotBeNull(column="id", severity="critical"),),
            ),
            SuiteSpec(
                "empty",
                "bronze",
                (gxe.ExpectColumnValuesToNotBeNull(column="id", severity="critical"),),
            ),
        ]
    ).results
    assert [(r.suite, r.success, r.evaluated, r.failed) for r in results] == [
        ("good", True, 1, ()),
        ("empty", True, 1, ()),
    ]


def test_the_same_spec_can_run_in_two_contexts() -> None:
    """The ephemeral context of a run must not leave anything on the shared expectation objects."""
    first = _run([CRITICAL_FAILS, WARNING_FAILS])
    second = _run([CRITICAL_FAILS, WARNING_FAILS])
    assert first.results == second.results


def test_to_json_is_stable_and_reports_the_day_the_verdict_and_every_suite() -> None:
    first = _run([WARNING_FAILS, CRITICAL_FAILS]).to_json()
    second = _run([WARNING_FAILS, CRITICAL_FAILS]).to_json()
    assert first == second
    document = json.loads(first)
    assert document["day"] == "2026-11-02"
    assert document["ok"] is False
    assert [r["suite"] for r in document["results"]] == ["good", "bad"]
    assert document["results"][1] == {
        "suite": "bad",
        "layer": "silver",
        "success": False,
        "evaluated": 1,
        "critical_failures": 1,
        "warning_failures": 0,
        "failed": ["expect_column_values_to_not_be_null[id]"],
    }


def test_data_docs_are_generated_when_a_directory_is_given(tmp_path: Path) -> None:
    docs = tmp_path / "docs" / "site"
    run = _run([CRITICAL_FAILS], docs_dir=docs)
    assert run.results[0].critical_failures == 1
    assert (docs / "index.html").is_file()
    assert (docs / "validations" / "bad").is_dir()


def test_no_files_are_written_without_a_docs_directory(tmp_path: Path) -> None:
    _run([WARNING_FAILS])
    assert list(tmp_path.iterdir()) == []


def test_gx_analytics_are_off_in_code_whatever_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The image sets ``GX_ANALYTICS_ENABLED=false``; the code must not depend on it."""
    monkeypatch.delenv("GX_ANALYTICS_ENABLED", raising=False)
    contexts: list[object] = []
    real = runner.gx.get_context

    def spy(**options: object) -> object:
        context = real(**options)
        contexts.append(context)
        return context

    monkeypatch.setattr(runner.gx, "get_context", spy)
    _run([WARNING_FAILS])
    assert [context.variables.analytics_enabled for context in contexts] == [False]  # type: ignore[attr-defined]
