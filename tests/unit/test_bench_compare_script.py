"""scripts/bench_compare.py: the regression gate of the micro-benchmarks, without Spark."""

from __future__ import annotations

import io
import json
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from tests.unit.script_modules import script

RUNNER = {
    "node": "fv-az123-456",
    "machine": "x86_64",
    "system": "Linux",
    "cpu": {"brand_raw": "AMD EPYC 7763 64-Core Processor"},
}


@pytest.fixture(scope="module")
def bench() -> Iterator[ModuleType]:
    with script("bench_compare") as module:
        yield module


def document(means: dict[str, float], info: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "machine_info": RUNNER if info is None else info,
        "benchmarks": [
            {"fullname": name, "name": name.split("::")[-1], "stats": {"mean": mean}}
            for name, mean in means.items()
        ],
    }


def write(path: Path, content: dict[str, Any]) -> Path:
    path.write_text(json.dumps(content), encoding="utf-8")
    return path


def gate(bench: ModuleType, tmp_path: Path, current: Any, baseline: Any, *args: str) -> Any:
    out = io.StringIO()
    paths = [str(write(tmp_path / "current.json", current))]
    if baseline is None:
        paths.append(str(tmp_path / "missing.json"))
    else:
        paths.append(str(write(tmp_path / "baseline.json", baseline)))
    code = bench.main([*paths, *args], out=out)
    return code, out.getvalue()


def test_within_the_ratio_passes_and_prints_the_table(bench: ModuleType, tmp_path: Path) -> None:
    code, out = gate(
        bench, tmp_path, document({"t::a": 0.5, "t::b": 2.9}), document({"t::a": 1.0, "t::b": 1.0})
    )

    assert code == 0
    assert "| t::a | 1000.0 ms | 500.0 ms | 0.50x | ok |" in out
    assert "| t::b | 1000.0 ms | 2900.0 ms | 2.90x | ok |" in out
    assert "ok: every benchmark within 3x the reference" in out


def test_a_mean_above_the_ratio_fails(bench: ModuleType, tmp_path: Path) -> None:
    code, out = gate(
        bench,
        tmp_path,
        document({"t::a": 3.5, "t::b": 1.0}),
        document({"t::a": 1.0, "t::b": 1.0}),
        "--max-ratio",
        "3.0",
    )

    assert code == 1
    assert "| t::a | 1000.0 ms | 3500.0 ms | 3.50x | REGRESSION |" in out
    assert "error: slower than 3x the reference: t::a" in out


def test_a_custom_ratio(bench: ModuleType, tmp_path: Path) -> None:
    current, baseline = document({"t::a": 1.6}), document({"t::a": 1.0})

    assert gate(bench, tmp_path, current, baseline, "--max-ratio", "1.5")[0] == 1
    assert gate(bench, tmp_path, current, baseline, "--max-ratio", "2")[0] == 0


def test_benchmarks_in_only_one_file_are_listed_not_failed(
    bench: ModuleType, tmp_path: Path
) -> None:
    code, out = gate(bench, tmp_path, document({"t::new": 9.0}), document({"t::gone": 1.0}))

    assert code == 0
    assert "| t::gone | 1000.0 ms | — | — | missing |" in out
    assert "| t::new | — | 9000.0 ms | — | new |" in out


def test_without_a_reference_it_only_notes_it(bench: ModuleType, tmp_path: Path) -> None:
    code, out = gate(bench, tmp_path, document({"t::a": 1.0}), None)

    assert code == 0
    assert out.startswith("notice: no reference at ")


@pytest.mark.parametrize(
    ("field", "value"), [("machine", "aarch64"), ("system", "Darwin")], ids=["arch", "os"]
)
def test_another_architecture_or_system_is_a_warning_with_both_not_a_comparison(
    bench: ModuleType, tmp_path: Path, field: str, value: str
) -> None:
    laptop = {**RUNNER, field: value, "cpu": {"brand_raw": "Apple M3"}}

    code, out = gate(bench, tmp_path, document({"t::a": 99.0}), document({"t::a": 1.0}, laptop))

    assert code == 0
    assert out.startswith("warning: the reference was measured on another machine")
    assert value in out
    assert "Apple M3" in out  # the CPU models of both, to tell the runs apart
    assert "EPYC 7763" in out
    assert "REGRESSION" not in out


def test_another_cpu_model_of_the_same_architecture_and_system_is_compared(
    bench: ModuleType, tmp_path: Path
) -> None:
    """GitHub's ubuntu-24.04 runners come with EPYC or Xeon CPUs: the 3x threshold absorbs it."""
    xeon = {**RUNNER, "cpu": {"brand_raw": "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz"}}

    code, out = gate(bench, tmp_path, document({"t::a": 5.0}), document({"t::a": 1.0}, xeon))

    assert code == 1
    assert out.startswith("notice: another CPU model")
    assert "Xeon(R) Platinum 8370C" in out
    assert "EPYC 7763" in out
    assert "| t::a | 1000.0 ms | 5000.0 ms | 5.00x | REGRESSION |" in out
    assert bench.machine(RUNNER) == bench.machine(xeon)


def test_the_same_cpu_model_prints_no_notice(bench: ModuleType, tmp_path: Path) -> None:
    code, out = gate(bench, tmp_path, document({"t::a": 1.0}), document({"t::a": 1.0}))

    assert code == 0
    assert out.startswith("| benchmark |")


def test_the_host_name_is_not_part_of_the_machine(bench: ModuleType, tmp_path: Path) -> None:
    # Every GitHub-hosted runner has another host name: comparing it would never compare.
    other_runner = {**RUNNER, "node": "fv-az999-001"}

    code, _ = gate(bench, tmp_path, document({"t::a": 5.0}), document({"t::a": 1.0}, other_runner))

    assert code == 1
    assert bench.machine(RUNNER) == bench.machine(other_runner)
    assert bench.machine(RUNNER) == {"machine": "x86_64", "system": "Linux"}
    assert bench.machine({}) == {"machine": "", "system": ""}
    assert bench.cpu_model(RUNNER) == "AMD EPYC 7763 64-Core Processor"
    assert bench.cpu_model({"cpu": "not a mapping"}) == "unknown CPU"
    assert bench.cpu_model({}) == "unknown CPU"


def test_malformed_entries_are_skipped_and_a_zero_mean_has_no_ratio(bench: ModuleType) -> None:
    found = bench.means(
        {"benchmarks": [{"fullname": "x"}, {"fullname": "y", "stats": {"mean": "1"}}]}
    )

    assert found == {"y": 1.0}
    assert bench.means({}) == {}
    (row,) = bench.compare({"z": 1.0}, {"z": 0.0}, 3.0)
    assert row.ratio is None
    assert row.status == "ok"


def test_usage_errors(bench: ModuleType, tmp_path: Path) -> None:
    current = write(tmp_path / "c.json", document({}))
    with pytest.raises(SystemExit) as exit_info:
        bench.main([str(current), str(current), "--max-ratio", "0"])
    assert exit_info.value.code == 2
    not_object = tmp_path / "list.json"
    not_object.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="not a pytest-benchmark JSON object"):
        bench.main([str(not_object), str(current)], out=io.StringIO())
