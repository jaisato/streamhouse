"""Sample memory, CPU and cgroup v2 counters of every container in a production-like stack.

``make prod-soak`` runs this script for 60 minutes against ``streamhouse-e2e`` while the stack
ingests at 50 events/s behind Caddy:

    uv run python scripts/prod_soak.py --project streamhouse-e2e --minutes 60 \\
        --out docs/perf/perf-prod-local.json

Every ``--sample-seconds`` (60 by default), scheduled with a monotonic clock, it lists the running
containers of ``--project``, reads ``docker stats`` (:func:`_stack.stats_command`) and each
container's own cgroup (:func:`_stack.cgroup_command`, :func:`_stack.parse_cgroup`), and writes a
JSON summary per service with ``peak_mib``, ``cgroup_peak_mib``, ``anon_peak_mib``, ``max_events``,
``oom_kills``, ``swap_peak_mib`` and ``proposed_mib = max(128, ceil64(1.25 * peak_mib))``.

Exit code 0 when at least one service was sampled and no container recorded ``max`` events,
``oom_kill``, swap usage or a cgroup peak drop (restart); 1 otherwise; 2 on invalid arguments.
"""

from __future__ import annotations

import argparse
import itertools
import json
import math
import sys
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from _stack import (
    Clock,
    Runner,
    SystemClock,
    cgroup_command,
    iso,
    json_lines,
    parse_cgroup,
    parse_stats,
    service_of,
    stats_command,
    subprocess_runner,
)

MEMORY_MARGIN = 1.25
ROUND_MIB = 64
FLOOR_MIB = 128
COMMAND_TIMEOUT_S = 60.0


@dataclass(frozen=True)
class ServicePoint:
    """One timestamped observation of a service container."""

    t_s: float
    usage_mib: float | None
    anon_mib: float | None
    file_mib: float | None
    cgroup_peak_mib: float | None
    limit_mib: float | None
    max_events: int | None
    oom_kills: int | None
    swap_mib: float | None
    cpu_percent: float | None


def ceil64(mib: float) -> int:
    """Round ``mib`` up to the next multiple of 64 MiB."""
    return ROUND_MIB * math.ceil(mib / ROUND_MIB)


def propose_limit_mib(peak_mib: float) -> int:
    """Return ``max(128, ceil64(1.25 * peak_mib))``."""
    return max(FLOOR_MIB, ceil64(MEMORY_MARGIN * peak_mib))


def _rounded(value: float | None, digits: int = 1) -> float | None:
    return None if value is None else round(value, digits)


def _peak_drops(points: Sequence[ServicePoint]) -> int:
    peaks = [p.cgroup_peak_mib for p in points if p.cgroup_peak_mib is not None]
    return sum(1 for before, after in itertools.pairwise(peaks) if after < before)


def summarize_service(
    points: Sequence[ServicePoint], *, expected_samples: int | None = None
) -> dict[str, Any]:
    """Summarize a service's time series into peaks, cgroup counters and ``proposed_mib``."""
    usages = [p.usage_mib for p in points if p.usage_mib is not None]
    cgroup_peaks = [p.cgroup_peak_mib for p in points if p.cgroup_peak_mib is not None]
    anons = [p.anon_mib for p in points if p.anon_mib is not None]
    swaps = [p.swap_mib for p in points if p.swap_mib is not None]
    limits = [p.limit_mib for p in points if p.limit_mib is not None]
    cpus = [p.cpu_percent for p in points if p.cpu_percent is not None]
    max_ev = [p.max_events for p in points if p.max_events is not None]
    oom_ev = [p.oom_kills for p in points if p.oom_kills is not None]

    peak = max(usages) if usages else (max(cgroup_peaks) if cgroup_peaks else None)
    cgroup_peak = max(cgroup_peaks) if cgroup_peaks else None
    anon_peak = max(anons) if anons else None
    swap_peak = max(swaps) if swaps else None
    max_events = max(max_ev) if max_ev else None
    new_max_events = (max(max_ev) - max_ev[0]) if len(max_ev) >= 2 else max_events
    oom_kills = max(oom_ev) if oom_ev else None
    new_oom_kills = (max(oom_ev) - oom_ev[0]) if len(oom_ev) >= 2 else oom_kills
    cpu_mean = sum(cpus) / len(cpus) if cpus else None
    missing_samples = max(0, expected_samples - len(points)) if expected_samples is not None else 0
    unreadable_samples = sum(
        1
        for p in points
        if None
        in (p.usage_mib, p.cgroup_peak_mib, p.limit_mib, p.max_events, p.oom_kills, p.swap_mib)
    )

    return {
        "samples": len(points),
        "missing_samples": missing_samples,
        "unreadable_samples": unreadable_samples,
        "limit_mib": _rounded(limits[-1], 1) if limits else None,
        "peak_mib": _rounded(peak, 1),
        "cgroup_peak_mib": _rounded(cgroup_peak, 1),
        "anon_peak_mib": _rounded(anon_peak, 1),
        "swap_peak_mib": _rounded(swap_peak, 1),
        "max_events": max_events,
        "new_max_events": max(0, new_max_events) if new_max_events is not None else None,
        "oom_kills": oom_kills,
        "new_oom_kills": max(0, new_oom_kills) if new_oom_kills is not None else None,
        "peak_drops": _peak_drops(points),
        "cpu_mean_percent": _rounded(cpu_mean, 1),
        "proposed_mib": propose_limit_mib(peak) if peak is not None else None,
        "cgroup_proposed_mib": propose_limit_mib(cgroup_peak) if cgroup_peak is not None else None,
    }


def verdict_ok(
    services: Mapping[str, Mapping[str, Any]], *, expected_samples: int | None = None
) -> bool:
    """True when at least one service was measured and every sample read clean cgroup/stats."""
    if not services:
        return False
    required_keys = (
        "peak_mib",
        "cgroup_peak_mib",
        "limit_mib",
        "oom_kills",
        "max_events",
        "swap_peak_mib",
    )
    for summary in services.values():
        if (summary.get("samples") or 0) <= 0:
            return False
        if (summary.get("missing_samples") or 0) > 0:
            return False
        if (summary.get("unreadable_samples") or 0) > 0:
            return False
        if expected_samples is not None and (summary.get("samples") or 0) < expected_samples:
            return False
        if any(summary.get(key) is None for key in required_keys):
            return False
        if int(summary["oom_kills"]) > 0:
            return False
        if int(summary["max_events"]) > 0:
            return False
        if float(summary["swap_peak_mib"]) > 0.0:
            return False
        if (summary.get("peak_drops") or 0) > 0:
            return False
    return True


def _labels_map(raw: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in raw.split(","):
        key, sep, val = item.partition("=")
        if sep:
            out[key.strip()] = val.strip()
    return out


def _running_containers(runner: Runner, project: str) -> dict[str, str]:
    """Return ``{service: container_id}`` for running Compose service containers of ``project``."""
    done = runner(
        [
            "docker",
            "ps",
            "--filter",
            f"label=com.docker.compose.project={project}",
            "--format",
            "{{json .}}",
        ],
        COMMAND_TIMEOUT_S,
    )
    if done.code != 0:
        return {}
    found: dict[str, str] = {}
    for row in json_lines(done.stdout):
        cid = str(row.get("ID", "")).strip()
        if not cid:
            continue
        labels = _labels_map(str(row.get("Labels", "")))
        if labels.get("com.docker.compose.oneoff") == "True":
            continue
        service = labels.get("com.docker.compose.service") or service_of(
            str(row.get("Names", "")), project
        )
        if service:
            found[service] = cid
    return found


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sample memory and cgroup metrics of a stack.")
    parser.add_argument("--project", default="streamhouse-e2e", help="Compose project name.")
    parser.add_argument(
        "--minutes", type=float, default=60.0, help="Duration in monotonic minutes."
    )
    parser.add_argument(
        "--sample-seconds", type=float, default=60.0, help="Seconds between samples."
    )
    parser.add_argument("--out", type=Path, required=True, help="Output JSON report path.")
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.minutes <= 0 or args.sample_seconds <= 0:
        parser.error("--minutes and --sample-seconds must be positive")
    return args


def main(
    argv: Sequence[str] | None = None,
    *,
    runner: Runner = subprocess_runner,
    clock: Clock | None = None,
) -> int:
    args = parse_args(argv)
    clk: Clock = clock or SystemClock()

    t0 = clk.monotonic()
    started_at = iso(clk.now())
    duration_s = args.minutes * 60.0
    series: dict[str, list[ServicePoint]] = {}
    sample_count = 0

    step = 0
    while True:
        elapsed = clk.monotonic() - t0
        containers = _running_containers(runner, args.project)
        if containers:
            stats_done = runner(stats_command(*containers.values()), COMMAND_TIMEOUT_S)
            usage_by_service = (
                parse_stats(stats_done.stdout, args.project) if stats_done.code == 0 else {}
            )
            for service, cid in sorted(containers.items()):
                usage = usage_by_service.get(service)
                cg_done = runner(cgroup_command(cid), COMMAND_TIMEOUT_S)
                cg = None
                if cg_done.code == 0:
                    try:
                        cg = parse_cgroup(cg_done.stdout)
                    except ValueError:
                        cg = None
                point = ServicePoint(
                    t_s=round(elapsed, 1),
                    usage_mib=usage.memory_mib if usage is not None else None,
                    anon_mib=cg.anon_mib if cg is not None else None,
                    file_mib=cg.file_mib if cg is not None else None,
                    cgroup_peak_mib=cg.peak_mib if cg is not None else None,
                    limit_mib=cg.limit_mib if cg is not None else None,
                    max_events=cg.max_events if cg is not None else None,
                    oom_kills=cg.oom_kills if cg is not None else None,
                    swap_mib=cg.swap_mib if cg is not None else None,
                    cpu_percent=usage.cpu_percent if usage is not None else None,
                )
                series.setdefault(service, []).append(point)
        sample_count += 1
        step += 1
        next_at = t0 + step * args.sample_seconds
        if next_at - t0 > duration_s + 1e-6:
            break
        wait_s = max(0.0, next_at - clk.monotonic())
        if wait_s > 0:
            clk.sleep(wait_s)

    finished_at = iso(clk.now())
    duration_measured_s = round(clk.monotonic() - t0, 2)
    summaries = {
        svc: summarize_service(pts, expected_samples=sample_count)
        for svc, pts in sorted(series.items())
    }
    ok = verdict_ok(summaries, expected_samples=sample_count)

    report = {
        "project": args.project,
        "minutes": args.minutes,
        "sample_seconds": args.sample_seconds,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_monotonic_s": duration_measured_s,
        "sample_count": sample_count,
        "ok": ok,
        "services": summaries,
        "series": {svc: [asdict(pt) for pt in pts] for svc, pts in sorted(series.items())},
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
