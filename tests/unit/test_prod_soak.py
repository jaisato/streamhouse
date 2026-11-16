"""Unit tests for ``scripts/prod_soak.py`` (no real Docker daemon required)."""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from tests.unit.script_modules import FakeClock, script


@pytest.fixture(scope="module")
def soak() -> Iterator[ModuleType]:
    with script("prod_soak") as module:
        yield module


@pytest.fixture(scope="module")
def stack() -> Iterator[ModuleType]:
    with script("_stack") as module:
        yield module


def _cgroup_text(
    *,
    anon_mib: float = 100.0,
    file_mib: float = 20.0,
    peak_mib: float = 120.0,
    limit_mib: float = 512.0,
    max_events: int = 0,
    oom_kills: int = 0,
    swap_mib: float = 0.0,
) -> str:
    mib = 1024 * 1024
    return (
        "== memory.stat\n"
        f"anon {int(anon_mib * mib)}\n"
        f"file {int(file_mib * mib)}\n"
        "== memory.peak\n"
        f"{int(peak_mib * mib)}\n"
        "== memory.events\n"
        f"max {max_events}\n"
        f"oom_kill {oom_kills}\n"
        "== memory.swap.current\n"
        f"{int(swap_mib * mib)}\n"
        "== memory.max\n"
        f"{int(limit_mib * mib)}\n"
    )


def test_proposed_limit_rounds_1000_mib_peak_to_1280_mib(soak: ModuleType) -> None:
    series = [
        soak.ServicePoint(
            t_s=0.0,
            usage_mib=600.0,
            anon_mib=550.0,
            file_mib=50.0,
            cgroup_peak_mib=620.0,
            limit_mib=1536.0,
            max_events=0,
            oom_kills=0,
            swap_mib=0.0,
            cpu_percent=12.0,
        ),
        soak.ServicePoint(
            t_s=60.0,
            usage_mib=1000.0,
            anon_mib=920.0,
            file_mib=80.0,
            cgroup_peak_mib=1010.0,
            limit_mib=1536.0,
            max_events=0,
            oom_kills=0,
            swap_mib=0.0,
            cpu_percent=18.5,
        ),
    ]
    summary = soak.summarize_service(series)

    assert summary["peak_mib"] == 1000.0
    assert summary["cgroup_peak_mib"] == 1010.0
    assert summary["proposed_mib"] == 1280
    assert summary["max_events"] == 0
    assert summary["oom_kills"] == 0
    assert summary["swap_peak_mib"] == 0.0


def test_proposed_limit_enforces_128_mib_floor_for_90_mib_peak(soak: ModuleType) -> None:
    series = [
        soak.ServicePoint(
            t_s=0.0,
            usage_mib=90.0,
            anon_mib=70.0,
            file_mib=20.0,
            cgroup_peak_mib=92.0,
            limit_mib=128.0,
            max_events=0,
            oom_kills=0,
            swap_mib=0.0,
            cpu_percent=1.2,
        ),
    ]
    summary = soak.summarize_service(series)

    assert summary["peak_mib"] == 90.0
    assert summary["proposed_mib"] == 128
    assert soak.propose_limit_mib(40.0) == 128


def test_oom_kill_in_series_is_reported_and_fails_verdict(soak: ModuleType) -> None:
    series = [
        soak.ServicePoint(
            t_s=0.0,
            usage_mib=500.0,
            anon_mib=480.0,
            file_mib=20.0,
            cgroup_peak_mib=512.0,
            limit_mib=512.0,
            max_events=0,
            oom_kills=0,
            swap_mib=0.0,
            cpu_percent=25.0,
        ),
        soak.ServicePoint(
            t_s=60.0,
            usage_mib=490.0,
            anon_mib=470.0,
            file_mib=20.0,
            cgroup_peak_mib=512.0,
            limit_mib=512.0,
            max_events=4,
            oom_kills=1,
            swap_mib=0.0,
            cpu_percent=30.0,
        ),
    ]
    summary = soak.summarize_service(series)

    assert summary["oom_kills"] == 1
    assert summary["max_events"] == 4
    assert soak.verdict_ok({"api": summary}) is False


def test_run_soak_samples_with_monotonic_clock_and_writes_report(
    soak: ModuleType, stack: ModuleType, tmp_path: Path
) -> None:
    clock = FakeClock()
    calls: list[list[str]] = []
    step = {"stats": 0}

    def fake_runner(argv: Sequence[str], timeout_s: float) -> Any:
        calls.append(list(argv))
        if argv[:2] == ["docker", "ps"]:
            rows = [
                {
                    "ID": "cid-api",
                    "Names": "streamhouse-e2e-api-1",
                    "Labels": (
                        "com.docker.compose.project=streamhouse-e2e,com.docker.compose.service=api"
                    ),
                },
                {
                    "ID": "cid-caddy",
                    "Names": "streamhouse-e2e-caddy-1",
                    "Labels": (
                        "com.docker.compose.project=streamhouse-e2e,"
                        "com.docker.compose.service=caddy"
                    ),
                },
            ]
            return stack.Completed(0, "\n".join(json.dumps(r) for r in rows) + "\n", "")
        if argv[:2] == ["docker", "stats"]:
            idx = step["stats"]
            step["stats"] += 1
            api_mem = 800.0 if idx == 0 else 1000.0
            rows = [
                {
                    "Name": "streamhouse-e2e-api-1",
                    "MemUsage": f"{api_mem}MiB / 1536MiB",
                    "CPUPerc": "15.0%",
                },
                {
                    "Name": "streamhouse-e2e-caddy-1",
                    "MemUsage": "90MiB / 128MiB",
                    "CPUPerc": "2.0%",
                },
            ]
            return stack.Completed(0, "\n".join(json.dumps(r) for r in rows) + "\n", "")
        if argv[:3] == ["docker", "exec", "cid-api"]:
            return stack.Completed(
                0,
                _cgroup_text(anon_mib=900.0, file_mib=100.0, peak_mib=1020.0, limit_mib=1536.0),
                "",
            )
        if argv[:3] == ["docker", "exec", "cid-caddy"]:
            return stack.Completed(
                0,
                _cgroup_text(anon_mib=70.0, file_mib=20.0, peak_mib=94.0, limit_mib=128.0),
                "",
            )
        raise AssertionError(f"unexpected command: {argv}")

    out_path = tmp_path / "perf-prod-local.json"
    exit_code = soak.main(
        [
            "--project",
            "streamhouse-e2e",
            "--minutes",
            "2",
            "--sample-seconds",
            "60",
            "--out",
            str(out_path),
        ],
        runner=fake_runner,
        clock=clock,
    )

    assert exit_code == 0
    report = json.loads(out_path.read_text(encoding="utf-8"))
    assert report["ok"] is True
    assert report["project"] == "streamhouse-e2e"
    assert report["minutes"] == 2.0
    assert report["sample_count"] == 3  # t = 0, 60, 120
    assert report["services"]["api"]["peak_mib"] == 1000.0
    assert report["services"]["api"]["proposed_mib"] == 1280
    assert report["services"]["caddy"]["peak_mib"] == 90.0
    assert report["services"]["caddy"]["proposed_mib"] == 128


def test_run_soak_fails_when_a_sampled_service_disappears_mid_run(
    soak: ModuleType, stack: ModuleType, tmp_path: Path
) -> None:
    clock = FakeClock()
    ps_step = {"count": 0}

    def fake_runner(argv: Sequence[str], timeout_s: float) -> Any:
        if argv[:2] == ["docker", "ps"]:
            idx = ps_step["count"]
            ps_step["count"] += 1
            rows = [
                {
                    "ID": "cid-caddy",
                    "Names": "streamhouse-e2e-caddy-1",
                    "Labels": (
                        "com.docker.compose.project=streamhouse-e2e,"
                        "com.docker.compose.service=caddy"
                    ),
                }
            ]
            if idx == 0:
                rows.append(
                    {
                        "ID": "cid-api",
                        "Names": "streamhouse-e2e-api-1",
                        "Labels": (
                            "com.docker.compose.project=streamhouse-e2e,"
                            "com.docker.compose.service=api"
                        ),
                    }
                )
            return stack.Completed(0, "\n".join(json.dumps(r) for r in rows) + "\n", "")
        if argv[:2] == ["docker", "stats"]:
            rows = [
                {
                    "Name": "streamhouse-e2e-caddy-1",
                    "MemUsage": "90MiB / 128MiB",
                    "CPUPerc": "2.0%",
                }
            ]
            if "cid-api" in argv:
                rows.append(
                    {
                        "Name": "streamhouse-e2e-api-1",
                        "MemUsage": "200MiB / 1536MiB",
                        "CPUPerc": "5.0%",
                    }
                )
            return stack.Completed(0, "\n".join(json.dumps(r) for r in rows) + "\n", "")
        if argv[:3] == ["docker", "exec", "cid-api"]:
            return stack.Completed(
                0,
                _cgroup_text(anon_mib=180.0, file_mib=20.0, peak_mib=210.0, limit_mib=1536.0),
                "",
            )
        if argv[:3] == ["docker", "exec", "cid-caddy"]:
            return stack.Completed(
                0,
                _cgroup_text(anon_mib=70.0, file_mib=20.0, peak_mib=94.0, limit_mib=128.0),
                "",
            )
        raise AssertionError(f"unexpected command: {argv}")

    out_path = tmp_path / "disappear.json"
    exit_code = soak.main(
        [
            "--project",
            "streamhouse-e2e",
            "--minutes",
            "2",
            "--sample-seconds",
            "60",
            "--out",
            str(out_path),
        ],
        runner=fake_runner,
        clock=clock,
    )

    assert exit_code == 1
    report = json.loads(out_path.read_text(encoding="utf-8"))
    assert report["ok"] is False
    assert report["sample_count"] == 3
    assert report["services"]["api"]["samples"] == 1
    assert report["services"]["api"]["missing_samples"] == 2
    assert report["services"]["caddy"]["samples"] == 3
    assert report["services"]["caddy"]["missing_samples"] == 0


def test_unreadable_cgroup_or_stats_telemetry_fails_verdict_and_run(
    soak: ModuleType, stack: ModuleType, tmp_path: Path
) -> None:
    empty_point = soak.ServicePoint(
        t_s=0.0,
        usage_mib=None,
        anon_mib=None,
        file_mib=None,
        cgroup_peak_mib=None,
        limit_mib=None,
        max_events=None,
        oom_kills=None,
        swap_mib=None,
        cpu_percent=None,
    )
    summary = soak.summarize_service([empty_point])
    assert summary["unreadable_samples"] == 1
    assert summary["oom_kills"] is None
    assert summary["max_events"] is None
    assert summary["swap_peak_mib"] is None
    assert soak.verdict_ok({"api": summary}) is False
    assert soak.verdict_ok({"api": summary}, expected_samples=1) is False

    clock = FakeClock()

    def failing_cgroup_runner(argv: Sequence[str], timeout_s: float) -> Any:
        if argv[:2] == ["docker", "ps"]:
            row = {
                "ID": "cid-api",
                "Names": "streamhouse-e2e-api-1",
                "Labels": (
                    "com.docker.compose.project=streamhouse-e2e,com.docker.compose.service=api"
                ),
            }
            return stack.Completed(0, json.dumps(row) + "\n", "")
        if argv[:2] == ["docker", "stats"]:
            row = {
                "Name": "streamhouse-e2e-api-1",
                "MemUsage": "200MiB / 1536MiB",
                "CPUPerc": "5.0%",
            }
            return stack.Completed(0, json.dumps(row) + "\n", "")
        if argv[:3] == ["docker", "exec", "cid-api"]:
            return stack.Completed(1, "", "cgroup unavailable")
        raise AssertionError(f"unexpected command: {argv}")

    out_path = tmp_path / "unreadable.json"
    exit_code = soak.main(
        [
            "--project",
            "streamhouse-e2e",
            "--minutes",
            "1",
            "--sample-seconds",
            "60",
            "--out",
            str(out_path),
        ],
        runner=failing_cgroup_runner,
        clock=clock,
    )
    assert exit_code == 1
    report = json.loads(out_path.read_text(encoding="utf-8"))
    assert report["ok"] is False
    assert report["services"]["api"]["unreadable_samples"] == 2
