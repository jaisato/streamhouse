"""Compare a pytest-benchmark JSON with the committed reference and fail on a regression.

    uv run python scripts/bench_compare.py benchmark.json tests/perf/baseline.json --max-ratio 3.0

Exit code 1 when a benchmark's mean is more than ``--max-ratio`` times the reference's; 0
otherwise, also when there is nothing to compare against: no reference file (a notice), or a
reference measured on another kind of machine (a warning with both). A machine is its architecture
and operating system from ``machine_info``; not its host name, which changes with every
GitHub-hosted runner, nor its CPU model: GitHub's ``ubuntu-24.04`` runners come with AMD EPYC or
Intel Xeon CPUs from one run to the next, and the threshold (3x the mean by default) absorbs that
spread. Another CPU model is only a notice, with both models. Benchmarks only in one of the two
files are listed, never failed.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO

#: The ``machine_info`` fields that must match for the means to be comparable.
MACHINE_KEYS: tuple[str, ...] = ("machine", "system")


def machine(info: Mapping[str, Any]) -> dict[str, str]:
    """The comparable identity of a pytest-benchmark ``machine_info``: architecture and OS."""
    return {key: str(info.get(key) or "") for key in MACHINE_KEYS}


def cpu_model(info: Mapping[str, Any]) -> str:
    """The CPU model of a ``machine_info`` (``cpu.brand_raw``), for the messages only."""
    cpu = info.get("cpu")
    brand = cpu.get("brand_raw") if isinstance(cpu, dict) else None
    return str(brand or "unknown CPU")


def means(document: Mapping[str, Any]) -> dict[str, float]:
    """``fullname`` to mean seconds of every benchmark of a pytest-benchmark JSON."""
    found: dict[str, float] = {}
    for bench in document.get("benchmarks") or []:
        try:
            found[str(bench["fullname"])] = float(bench["stats"]["mean"])
        except (KeyError, TypeError, ValueError):
            continue
    return found


@dataclass(frozen=True)
class Row:
    """One benchmark of the comparison."""

    name: str
    baseline: float | None
    current: float | None
    max_ratio: float

    @property
    def ratio(self) -> float | None:
        if self.baseline is None or self.current is None or self.baseline <= 0:
            return None
        return self.current / self.baseline

    @property
    def status(self) -> str:
        if self.baseline is None:
            return "new"
        if self.current is None:
            return "missing"
        ratio = self.ratio
        return "REGRESSION" if ratio is not None and ratio > self.max_ratio else "ok"


def compare(
    current: Mapping[str, float], baseline: Mapping[str, float], max_ratio: float
) -> list[Row]:
    names = sorted({*current, *baseline})
    return [Row(name, baseline.get(name), current.get(name), max_ratio) for name in names]


def _ms(value: float | None) -> str:
    return "—" if value is None else f"{value * 1000:.1f} ms"


def table(rows: Sequence[Row]) -> str:
    lines = [
        "| benchmark | reference mean | this run's mean | ratio | status |",
        "|---|---:|---:|---:|---|",
    ]
    for row in rows:
        ratio = "—" if row.ratio is None else f"{row.ratio:.2f}x"
        lines.append(
            f"| {row.name} | {_ms(row.baseline)} | {_ms(row.current)} | {ratio} | {row.status} |"
        )
    return "\n".join(lines)


def _load(path: Path) -> dict[str, Any]:
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise ValueError(f"{path} is not a pytest-benchmark JSON object")
    return document


def run(current_path: Path, baseline_path: Path, max_ratio: float, out: TextIO) -> int:
    if not baseline_path.is_file():
        print(f"notice: no reference at {baseline_path}: nothing to compare against", file=out)
        return 0
    current, baseline = _load(current_path), _load(baseline_path)
    here_info = current.get("machine_info") or {}
    there_info = baseline.get("machine_info") or {}
    here, there = machine(here_info), machine(there_info)
    here_cpu, there_cpu = cpu_model(here_info), cpu_model(there_info)
    if here != there:
        print(
            f"warning: the reference was measured on another machine ({there}, {there_cpu}); "
            f"this run is on {here}, {here_cpu}: not compared",
            file=out,
        )
        return 0
    if here_cpu != there_cpu:
        print(
            f"notice: another CPU model (reference: {there_cpu}; this run: {here_cpu}), same "
            f"architecture and system: compared, the {max_ratio:g}x threshold absorbs the spread",
            file=out,
        )
    rows = compare(means(current), means(baseline), max_ratio)
    print(table(rows), file=out)
    regressions = [row for row in rows if row.status == "REGRESSION"]
    if regressions:
        names = ", ".join(row.name for row in regressions)
        print(f"error: slower than {max_ratio:g}x the reference: {names}", file=out)
        return 1
    print(f"ok: every benchmark within {max_ratio:g}x the reference", file=out)
    return 0


def main(argv: Sequence[str] | None = None, out: TextIO | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("current", type=Path, help="pytest-benchmark JSON of this run")
    parser.add_argument("baseline", type=Path, help="the committed reference JSON")
    parser.add_argument("--max-ratio", type=float, default=3.0, help="largest mean ratio allowed")
    args = parser.parse_args(argv)
    if args.max_ratio <= 0:
        parser.error("--max-ratio must be positive")
    return run(args.current, args.baseline, args.max_ratio, out or sys.stdout)


if __name__ == "__main__":
    sys.exit(main())
