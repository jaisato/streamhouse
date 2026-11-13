"""scripts/perf.py (and the parts of scripts/_stack.py it adds) without Docker.

The SQL over Silver runs here on DuckDB against an in-memory table shaped like the union of the
typed tables; the run itself goes through fakes: a runner that answers each command, a producer
that ends when the fake clock passes its duration, and a clock that only moves on sleep. The
simulated day (``--day``) runs the same way, with a fake clock sampler that hands back fixed
samples: no test reads the wall clock.
"""

from __future__ import annotations

import itertools
import json
import os
import secrets
import signal
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from typing import Any

import duckdb
import pytest
import yaml

from tests.unit.script_modules import FakeClock, script

T0 = datetime(2026, 11, 8, 10, 0, tzinfo=UTC)
PROJECT = "streamhouse-perf"
BASE = [
    "docker", "compose", "-p", PROJECT, "-f", "compose.yaml", "-f", "net.yaml",
    "--env-file", ".env", "--profile", "core", "--profile", "streaming",
]  # fmt: skip


@pytest.fixture(scope="module")
def perf() -> Iterator[ModuleType]:
    with script("perf") as module:
        yield module


@pytest.fixture(scope="module")
def stack() -> Iterator[ModuleType]:
    with script("_stack") as module:
        yield module


def plan_of(perf: ModuleType, **overrides: Any) -> Any:
    options: dict[str, Any] = {
        "kind": "rate",
        "run_id": "perf-1000-20261108T100000Z",
        "rate": 1000,
        "minutes": 6,
        "discard": 2,
        "project": PROJECT,
        "env_file": ".env",
        "network_file": "net.yaml",
    }
    options.update(overrides)
    return perf.PerfPlan(**options)


# -- the commands ----------------------------------------------------------------------------


def test_the_measured_and_warm_up_producer_runs(perf: ModuleType) -> None:
    plan = plan_of(perf)

    assert perf.run_producer_command(plan) == [
        *BASE, "run", "--rm", "-T", "--no-deps", "producer", "produce",
        "--rate", "1000", "--duration", "360", "--seed", "42",
        "--run-id", "perf-1000-20261108T100000Z", "--faults", "/app/config/faults-steady.yaml",
        "--manifest", "s3://lakehouse/manifests", "--reference", "s3://lakehouse/reference",
    ]  # fmt: skip
    warmup = perf.warmup_command(plan)
    assert warmup[warmup.index("--rate") + 1] == "5"
    assert warmup[warmup.index("--duration") + 1] == "10"
    assert warmup[warmup.index("--run-id") + 1] == "perf-1000-20261108T100000Z-warmup"
    assert warmup[warmup.index("--seed") + 1] == "42"  # the same network, so the same reference


def test_the_analysis_runs_python_in_a_one_off_spark_container(perf: ModuleType) -> None:
    queries = {"summary": "SELECT 1"}

    argv = perf.analysis_command(plan_of(perf), queries)

    assert argv[: len(BASE)] == BASE
    assert argv[len(BASE) :] == [
        "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp",
        "--entrypoint", "/app/.venv/bin/python", "streaming",
        "-c", perf.ANALYSIS_CODE, json.dumps(queries),
    ]  # fmt: skip
    compile(perf.ANALYSIS_CODE, "<analysis>", "exec")  # valid Python
    assert "{silver}" in perf.ANALYSIS_CODE  # replaced by the union of the typed tables


def test_the_report_names(perf: ModuleType) -> None:
    assert plan_of(perf).name == "perf-1000"
    assert plan_of(perf, rate=2500.0).name == "perf-2500"
    assert plan_of(perf, kind="soak", rate=500).name == "perf-soak"
    assert plan_of(perf, kind="day", rate=500).name == "perf-day"
    assert plan_of(perf, minutes=0.5).duration_s == 30


def test_logs_command_and_the_new_parsers(stack: ModuleType) -> None:
    plan = type("P", (), {"project": PROJECT, "env_file": ".env", "network_file": "net.yaml"})()

    assert stack.logs_command(plan, "streaming") == [
        *BASE, "logs", "--no-color", "--no-log-prefix", "streaming",
    ]  # fmt: skip
    assert stack.parse_cpu_percent("153.27%") == pytest.approx(153.27)
    assert stack.parse_cpu_percent("--") is None
    rows = "\n".join(
        [
            json.dumps(
                {"Name": f"{PROJECT}-streaming-1", "MemUsage": "1GiB / 3GiB", "CPUPerc": "50%"}
            ),
            json.dumps({"Name": "other-kafka-1", "MemUsage": "1GiB / 3GiB", "CPUPerc": "5%"}),
            json.dumps({"Name": f"{PROJECT}-kafka-1", "MemUsage": "--", "CPUPerc": "x"}),
            "not json",
        ]
    )
    assert stack.parse_stats(rows, PROJECT) == {
        "streaming": stack.Usage(1024.0, 50.0),
        "kafka": stack.Usage(None, None),
    }
    ok = stack.Completed
    assert stack.parse_queries(ok(0, '{"queries": {"bronze": {}}}', "")) == {"bronze": {}}
    assert stack.parse_queries(ok(1, '{"queries": {}}', "")) is None
    assert stack.parse_queries(ok(0, "nope", "")) is None
    assert stack.parse_queries(ok(0, '{"queries": []}', "")) is None


def test_the_base_run_logs_failures_and_samples_nothing(stack: ModuleType) -> None:
    messages: list[str] = []
    plan = type("P", (), {"project": PROJECT, "env_file": ".env", "network_file": "net.yaml"})()

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        return stack.Completed(1, "", "boom")

    run = stack.StackRun(plan, runner, FakeClock(), log=messages.append)
    run.sample()
    run.fail("it broke")

    assert messages == ["failure: it broke"]
    assert run.stats() is None
    assert run.queries() is None
    assert not run.start_streaming()


# -- the SQL over Silver ---------------------------------------------------------------------


def silver_rows(
    count: int, *, every_ms: int = 1000, total_ms: int = 3000, bronze_ms: int = 1000
) -> list[tuple[str, datetime, datetime, datetime]]:
    rows = []
    for i in range(count):
        emitted = T0 + timedelta(milliseconds=i * every_ms)
        rows.append(
            (
                "MeterValues" if i % 2 == 0 else "Heartbeat",
                emitted,
                emitted + timedelta(milliseconds=bronze_ms),
                emitted + timedelta(milliseconds=total_ms),
            )
        )
    return rows


def run_analysis(perf: ModuleType, rows: list[Any], start_min: float, end_min: float) -> Any:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(
        "CREATE TABLE s (event_type VARCHAR, kafka_timestamp TIMESTAMPTZ, "
        "ingested_at TIMESTAMPTZ, processed_at TIMESTAMPTZ)"
    )
    con.executemany("INSERT INTO s VALUES (?, ?, ?, ?)", rows)
    queries = perf.analysis_queries(
        T0, T0 + timedelta(minutes=start_min), T0 + timedelta(minutes=end_min)
    )
    out: dict[str, Any] = {}
    for name, sql in queries.items():
        cursor = con.execute(sql.replace("{silver}", "SELECT * FROM s"))
        columns = [d[0] for d in cursor.description]
        out[name] = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    # The container prints JSON: what the run reads back went through it.
    return json.loads(json.dumps(out, default=str))


def test_the_summary_counts_the_window_and_measures_each_latency(perf: ModuleType) -> None:
    # One row a second for 6 minutes: 3 s end to end, 1 s from Kafka to Bronze.
    answer = run_analysis(perf, silver_rows(360), 2, 6)

    (summary,) = answer["summary"]
    assert summary["silver_rows"] == 360
    assert summary["window_rows"] == 240  # emitted in [2, 6) min
    assert summary["written_rows"] == 240  # written in [2, 6) min: rows 117..356
    assert summary["meter_values_rows"] == 120
    assert summary["total_ms"] == [3000.0, 3000.0, 3000.0]
    assert summary["kafka_bronze_ms"] == [1000.0, 1000.0, 1000.0]
    assert summary["bronze_silver_ms"] == [2000.0, 2000.0, 2000.0]
    assert summary["total_max_ms"] == 3000
    per_minute = answer["per_minute"]
    assert [row["minute"] for row in per_minute] == [0, 1, 2, 3, 4, 5]
    assert all(row["rows"] == 60 for row in per_minute)
    assert [row["rows"] for row in answer["written_per_minute"]] == [57, 60, 60, 60, 60, 60, 3]


def test_the_percentiles_follow_the_rows_of_the_window(perf: ModuleType) -> None:
    rows = [*silver_rows(120, every_ms=1000, total_ms=1000)]  # minutes 0-1, left out
    late = silver_rows(240, every_ms=1000, total_ms=5000)
    rows += [(t, k + timedelta(minutes=2), i + timedelta(minutes=2), p + timedelta(minutes=2))
             for t, k, i, p in late]  # fmt: skip

    (summary,) = run_analysis(perf, rows, 2, 6)["summary"]

    assert summary["total_ms"] == [5000.0, 5000.0, 5000.0]
    assert summary["window_rows"] == 240


# -- pure computations -----------------------------------------------------------------------


def test_percentile_and_slope(perf: ModuleType) -> None:
    assert perf.percentile([], 0.5) is None
    assert perf.percentile([4.0], 0.95) == 4.0
    assert perf.percentile([1.0, 2.0, 3.0, 4.0], 0.5) == 2.5
    assert perf.percentile([1.0, 2.0, 3.0, 4.0, 5.0], 0.95) == pytest.approx(4.8)
    assert perf.slope([(0, 1), (1, 3), (2, 5)]) == pytest.approx(2.0)
    assert perf.slope([(0, 1)]) is None
    assert perf.slope([(1, 1), (1, 2)]) is None


def progress_line(
    query: str,
    batch: int,
    rows: int,
    ms: int,
    at: datetime,
    behind: Any = "absent",
    *,
    state: tuple[Any, Any] | None = None,
) -> str:
    line: dict[str, Any] = {
        "event": "query_progress",
        "query": query,
        "batch_id": batch,
        "num_input_rows": rows,
        "batch_duration_ms": ms,
        "timestamp": at.isoformat().replace("+00:00", "Z"),
    }
    if behind != "absent":
        line["max_offsets_behind_latest"] = behind
    if state is not None:
        line["state_memory_bytes"], line["state_rows"] = state
    return json.dumps(line)


def test_the_kafka_lag_in_offsets_comes_from_bronze_s_log_lines(perf: ModuleType) -> None:
    log = "\n".join(
        [
            progress_line("bronze", 1, 9, 900, T0 + timedelta(minutes=1), 99_999),  # before
            progress_line("bronze", 2, 9, 900, T0 + timedelta(minutes=3), 1000),
            progress_line("bronze", 3, 9, 900, T0 + timedelta(minutes=4), "3000"),
            progress_line("bronze", 4, 9, 900, T0 + timedelta(minutes=5), None),
            progress_line("bronze", 5, 9, 900, T0 + timedelta(minutes=5), "x"),
            progress_line("silver", 6, 9, 900, T0 + timedelta(minutes=5), 50_000),
        ]
    )
    found = perf.parse_progress(log)
    start, end = T0 + timedelta(minutes=2), T0 + timedelta(minutes=6)

    assert perf.offsets_lag(found, start, end) == {
        "batches": 2, "median": 2000, "p95": 2900, "max": 3000,
    }  # fmt: skip
    assert (
        perf.offsets_lag(perf.parse_progress(progress_line("bronze", 1, 9, 9, T0)), start, end)
        is None
    )


def test_the_batches_of_the_window_from_the_driver_log(perf: ModuleType) -> None:
    log = "\n".join(
        [
            "plain text line",
            '{"event": "startup", "timestamp": "2026-11-08T10:00:00Z"}',
            progress_line("silver", 1, 900, 9000, T0 + timedelta(minutes=1)),  # before the window
            progress_line("silver", 2, 1000, 10_000, T0 + timedelta(minutes=3)),
            progress_line("silver", 3, 1200, 20_000, T0 + timedelta(minutes=4)),
            progress_line("silver", 4, 0, 50, T0 + timedelta(minutes=4)),  # no input: left out
            progress_line("bronze", 9, 5000, 2000, T0 + timedelta(minutes=5)),
            progress_line("custom", 1, 3, 400, T0 + timedelta(minutes=5)),
            '{"event": "query_progress", "query": "silver"}',  # incomplete
        ]
    )

    found = perf.parse_progress(log)
    stats = perf.batch_stats(found, T0 + timedelta(minutes=2), T0 + timedelta(minutes=6))

    assert len(found) == 6
    assert list(stats)[: len(perf.QUERIES)] == list(perf.QUERIES)
    assert stats["silver"] == {
        "count": 2, "median_ms": 15000, "p95_ms": 19500, "max_ms": 20000, "median_rows": 1100,
    }  # fmt: skip
    assert stats["bronze"]["count"] == 1
    assert stats["custom"]["count"] == 1
    assert stats["charging_sessions"] == {
        "count": 0, "median_ms": None, "p95_ms": None, "max_ms": None, "median_rows": None,
    }  # fmt: skip


def sample(perf: ModuleType, t_s: float, mem: float, cpu: float) -> Any:
    services = {"streaming": mem, "spark-worker": mem * 2, "kafka": mem / 2}
    return perf.Sample(t_s, services, {k: cpu for k in services})


def test_resources_keep_the_memory_peak_and_the_cpu_of_the_window(perf: ModuleType) -> None:
    samples = [sample(perf, 0, 100, 900), sample(perf, 150, 300, 100), sample(perf, 300, 200, 50)]

    summary = perf.resources(samples, 120, 360)

    assert summary["streaming"] == {
        "memory_peak_mib": 300.0, "memory_last_mib": 200.0,
        "cpu_mean_percent": 75.0, "cpu_peak_percent": 100.0,
    }  # fmt: skip
    assert summary["spark-worker"]["memory_peak_mib"] == 600.0
    assert perf.resources([], 0, 1)["kafka"] == {
        "memory_peak_mib": None, "memory_last_mib": None,
        "cpu_mean_percent": None, "cpu_peak_percent": None,
    }  # fmt: skip


def test_the_soak_summary_finds_a_plateau_or_a_rise(perf: ModuleType) -> None:
    flat = [sample(perf, m * 60, 1000 + (m if m < 10 else 10), 50) for m in range(46)]
    rising = [sample(perf, m * 60, 1000 + 5 * m, 50) for m in range(46)]

    plateau = perf.soak_summary(flat, 45)["streaming"]
    rise = perf.soak_summary(rising, 45)["streaming"]

    assert plateau["at_minutes_mib"] == {"0": 1000.0, "15": 1010.0, "30": 1010.0, "45": 1010.0}
    assert plateau["peak_mib"] == 1010.0
    assert plateau["plateau"] is True
    assert plateau["slope_second_half_mib_per_min"] == 0.0
    assert len(plateau["per_minute_mib"]) == 46
    assert rise["plateau"] is False
    assert rise["slope_mib_per_min"] == pytest.approx(5.0)
    assert perf.soak_summary([], 45) == {"streaming": None, "spark-worker": None}


def test_samples_before_the_producer_are_left_out_of_the_peaks_and_the_soak(
    perf: ModuleType,
) -> None:
    before = [sample(perf, -90, 9000, 400), sample(perf, -15, 265, 400)]
    after = [sample(perf, m * 60, 1600 + m, 50) for m in range(42)]  # ends at minute 41

    soak = perf.soak_summary([*before, *after], 45)["streaming"]
    used = perf.resources([*before, *after], -100, 3000)["streaming"]

    assert soak["at_minutes_mib"] == {"0": 1600.0, "15": 1615.0, "30": 1630.0, "45": None}
    assert soak["per_minute_mib"][0] == [0.0, 1600.0]
    assert soak["peak_mib"] == 1641.0
    assert soak["slope_mib_per_min"] == pytest.approx(1.0)
    assert used["memory_peak_mib"] == 1641.0  # not the 9000 of the start-up
    assert perf.NEAREST_MINUTES == 2.0


def test_sustained_means_the_latency_did_not_grow_across_the_window(perf: ModuleType) -> None:
    def minutes(*p95: float) -> list[dict[str, Any]]:
        return [{"minute": i, "total_p95_ms": v} for i, v in enumerate(p95)]

    assert perf.sustained(minutes(99e3, 99e3, 10e3, 12e3, 11e3, 15e3), 2, 6)  # +1.4 s/min
    assert perf.sustained(minutes(0, 0, 24.1e3, 25.2e3, 21.0e3, 25.7e3), 2, 6)  # perf-1000
    assert not perf.sustained(minutes(5e3, 5e3, 10e3, 30e3, 60e3, 90e3), 2, 6)
    # The old rule (last <= 2 x first + 10 s) let this one through: +10 s a minute.
    assert not perf.sustained(minutes(0, 0, 24e3, 34e3, 44e3, 55e3), 2, 6)
    # The baseline of the optimisations: +2.8 s a minute, a backlog that grows.
    assert not perf.sustained(minutes(0, 0, 78.0e3, 85.6e3, 90.3e3, 85.9e3), 2, 6)
    assert perf.MAX_P95_SLOPE_MS_PER_MIN == 2_000
    assert not perf.sustained(minutes(0, 0, 10e3, 9e3, 8e3, 21e3), 2, 6)  # flat trend, last > 2x
    assert not perf.sustained(minutes(5e3, 5e3, 10e3), 2, 6)  # one minute is no trend
    assert not perf.sustained([], 2, 6)


def test_the_report_has_fixed_keys_and_a_markdown_row(perf: ModuleType) -> None:
    report = perf.Report("rate", "r", 1000, 6, 2, PROJECT)

    assert list(report.to_dict()) == list(perf.REPORT_KEYS)
    assert not report.ok  # not drained
    empty = perf.markdown_row(report)
    assert empty.startswith("| 1000 | — | — |")
    assert empty.count("|") == perf.MARKDOWN_HEADER.splitlines()[0].count("|")
    report.drained = True
    report.producer = {"rate_delivered": 998.4}
    report.silver = {"written_rows_per_min": 59_000, "sustained": True}
    report.latency_ms = {"p50": 9_100, "p95": 21_000, "p99": 30_400}
    report.kafka_lag = {"p95": 4_000}
    report.batches = {"bronze": {"median_ms": 2000, "p95_ms": 3000}, "silver": "x"}
    report.resources = {
        "streaming": {"memory_peak_mib": 1843.2, "cpu_mean_percent": 80.4},
        "spark-worker": {"memory_peak_mib": 2560, "cpu_mean_percent": 150},
        "kafka": {"memory_peak_mib": 512},
    }

    assert report.ok
    assert perf.markdown_row(report) == (
        "| 1000 | 998 | 59 000 | 9.1 s | 21.0 s | 30.4 s | 4.0 s | 2.0 s / 3.0 s | — "
        "| 1.80 / 2.50 / 0.50 GiB | 80 % / 150 % | sí |"
    )


# -- the run, with fakes ---------------------------------------------------------------------


class TimedProducer:
    """Ends with ``code`` once the fake clock passes ``end_s``."""

    def __init__(self, clock: FakeClock, end_s: float, code: int = 0, failed: int = 0) -> None:
        self.clock, self.end_s, self.code, self.failed = clock, end_s, code, failed

    def poll(self) -> int | None:
        return self.code if self.clock.t >= self.end_s else None

    def wait(self, timeout_s: float) -> int | None:
        return self.code

    def output(self) -> str:
        totals = {"produced": 360_000, "delivered": 360_000 - self.failed, "failed": self.failed}
        return '{"event": "producer_progress", "produced": 1}\n' + json.dumps(totals) + "\n"


def ps_answer(healthy: bool) -> str:
    """Every service healthy; the driver only when ``healthy``."""
    services = ["kafka", "objectstore", "postgres", "spark-master", "spark-worker", "streaming"]
    rows = [
        {
            "Service": s,
            "State": "running",
            "Health": "healthy" if healthy or s != "streaming" else "starting",
        }
        for s in services
    ]
    jobs = ("topics-init", "objectstore-init")
    rows += [{"Service": job, "State": "exited", "ExitCode": 0} for job in jobs]
    return "\n".join(json.dumps(row) for row in rows)


ANALYSIS = {
    "summary": [
        {
            "silver_rows": 360_500, "window_rows": 240_000, "written_rows": 239_000,
            "meter_values_rows": 180_000, "total_ms": [9000.0, 20000.0, 30000.0],
            "total_max_ms": 41000, "kafka_bronze_ms": [1500.0, 4000.0, 6000.0],
            "kafka_bronze_max_ms": 9000, "bronze_silver_ms": [7000.0, 16000.0, 25000.0],
            "bronze_silver_max_ms": 35000, "first_kafka_timestamp": "2026-11-08 10:00:01+00:00",
            "last_processed_at": "2026-11-08 10:06:40+00:00",
        }
    ],
    "per_minute": [{"minute": m, "rows": 60_000, "total_p95_ms": 20000.0} for m in range(6)],
    "written_per_minute": [{"minute": m, "rows": 59_000} for m in range(1, 7)],
}  # fmt: skip


class FakePerfDocker:
    """Answers the commands of a perf run; ``healthy_after_s`` delays the driver's health."""

    def __init__(self, perf: ModuleType, clock: FakeClock) -> None:
        self.perf, self.clock = perf, clock
        self.calls: list[list[str]] = []
        self.healthy_after_s = 0.0
        self.analysis: Any = ANALYSIS
        self.fail: set[str] = set()
        self.batch = 5

    def __call__(self, argv: Sequence[str], timeout_s: float) -> Any:
        argv = list(argv)
        self.calls.append(argv)
        ok = sys.modules["_stack"].Completed
        if argv[:2] == ["docker", "stats"]:
            rows = [
                {"Name": f"{PROJECT}-{s}-1", "MemUsage": f"{m}MiB / 3GiB", "CPUPerc": "120.5%"}
                for s, m in (("streaming", 1500), ("spark-worker", 2400), ("kafka", 500))
            ]
            return ok(0, "\n".join(json.dumps(r) for r in rows), "")
        tail = argv[len(BASE) :]
        kind = self.kind(tail)
        if kind in self.fail:
            return ok(1, "", f"{kind} broke")
        if kind == "ps":
            return ok(0, ps_answer(self.clock.t >= self.healthy_after_s), "")
        if kind == "containers":
            return ok(0, "\n".join(f"id-{s}" for s in ("streaming", "spark-worker", "kafka")), "")
        if kind == "queries":
            progress = {"batch_id": self.batch, "input_rows": 10, "batch_duration_ms": 900}
            body = {"queries": {"bronze": progress, "silver": progress, "other": "x"}}
            return ok(0, json.dumps(body), "")
        if kind == "logs":
            at = self.perf_t0 + timedelta(minutes=3)
            return ok(0, progress_line("silver", 7, 1000, 12_000, at) + "\n", "")
        if kind == "analysis":
            return ok(0, "duckdb noise\n" + json.dumps(self.analysis) + "\n", "")
        return ok(0, "", "")

    perf_t0 = FakeClock().start

    @staticmethod
    def kind(tail: list[str]) -> str:
        if tail[:2] == ["ps", "--all"]:
            return "ps"
        if tail == ["ps", "-q"]:
            return "containers"
        if tail[:1] == ["exec"] and tail[-1] == "queries":
            return "queries"
        if tail[:1] == ["logs"]:
            return "logs"
        if "--entrypoint" in tail:
            return "analysis"
        if "producer" in tail:
            return "warmup"
        if tail[:1] == ["down"]:
            return "down"
        return " ".join(tail[:2])


@pytest.fixture
def world(perf: ModuleType, tmp_path: Path) -> dict[str, Any]:
    clock = FakeClock()
    docker = FakePerfDocker(perf, clock)
    spawned: list[list[str]] = []
    producers: list[TimedProducer] = []

    def spawn(argv: Sequence[str], log: Path) -> Any:
        spawned.append(list(argv))
        duration = int(argv[argv.index("--duration") + 1])
        producers.append(TimedProducer(clock, clock.t + duration))
        return producers[-1]

    return {"clock": clock, "docker": docker, "spawn": spawn, "spawned": spawned,
            "producers": producers, "messages": [], "out": tmp_path}  # fmt: skip


def make_run(perf: ModuleType, world: dict[str, Any], **overrides: Any) -> Any:
    return perf.PerfRun(
        plan_of(perf, **overrides),
        world["docker"],
        world["spawn"],
        world["clock"],
        out_dir=world["out"],
        log=world["messages"].append,
    )


def test_a_full_run_measures_the_window_and_writes_its_files(
    perf: ModuleType, world: dict[str, Any]
) -> None:
    run = make_run(perf, world)

    report = run.execute()

    assert report.ok, report.failures
    calls = world["docker"].calls
    kinds = [FakePerfDocker.kind(c[len(BASE) :]) for c in calls if c[:2] == ["docker", "compose"]]
    steps = [k for k in kinds if k in ("down", "up -d", "warmup")]
    # A clean project, the infrastructure, the driver, the warm-up; the teardown is main's.
    assert steps == ["down", "up -d", "up -d", "warmup"]
    assert kinds.index("warmup") < kinds.index("queries")
    assert world["spawned"] == [perf.run_producer_command(run.plan)]
    assert report.started_at == "2026-11-08T10:00:00Z"  # the driver was healthy at once
    assert report.window == {"start": "2026-11-08T10:02:00Z", "end": "2026-11-08T10:06:00Z"}
    assert report.producer == {
        "exit_code": 0,
        "stats": {"produced": 360_000, "delivered": 360_000, "failed": 0},
        "rate_delivered": 1000.0,
    }
    assert report.silver["written_rows_per_min"] == round(239_000 / 4)
    assert report.silver["input_rows_per_min"] == 60_000
    assert report.silver["sustained"] is True
    assert report.latency_ms == {
        "p50": 9000, "p95": 20000, "p99": 30000, "max": 41000,
        "bronze_to_silver": {"p50": 7000, "p95": 16000, "p99": 25000, "max": 35000},
    }  # fmt: skip
    assert report.kafka_lag["p95"] == 4000
    assert report.kafka_lag["records_behind_p95_estimate"] == 4000
    assert report.per_minute[0]["written_rows"] is None  # nothing written in minute 0
    assert report.per_minute[1]["written_rows"] == 59_000
    assert report.batches["silver"]["count"] == 1
    assert report.resources["streaming"]["memory_peak_mib"] == 1500.0
    assert report.resources["spark-worker"]["cpu_mean_percent"] == 120.5
    # docker stats and /queries every 15 s while the producer runs (360 s).
    assert 20 <= len(report.queries_samples) <= 27
    assert set(report.queries_samples[0]) == {"t_s", "bronze", "silver"}
    assert report.soak is None
    assert report.kafka_lag_offsets is None  # the fake driver log has no offsets
    assert (world["out"] / "perf-1000.driver.log").read_text().count("query_progress") == 1


def test_the_measured_run_waits_for_the_driver_to_be_healthy(
    perf: ModuleType, world: dict[str, Any]
) -> None:
    world["docker"].healthy_after_s = 120
    run = make_run(perf, world)

    report = run.execute()

    assert report.ok
    assert report.started_at >= "2026-11-08T10:02:00Z"
    # The samples of the wait come before the producer: negative times, out of the peaks.
    before = [s.t_s for s in run.samples if s.t_s < 0]
    assert before
    assert min(before) >= -200
    assert [s.t_s for s in run.samples] == sorted(s.t_s for s in run.samples)
    # docker stats names the project's containers, and every sample command is bounded.
    stats = [c for c in world["docker"].calls if c[:2] == ["docker", "stats"]]
    assert stats[0][-3:] == ["id-streaming", "id-spark-worker", "id-kafka"]
    assert run.timeouts.sample == 30


@pytest.mark.parametrize(
    ("broken", "failure"),
    [
        ("warmup", "the warm-up producer failed: warmup broke"),
        ("up -d", "compose up failed: up -d broke"),
    ],
)
def test_a_failed_start_stops_the_run(
    perf: ModuleType, world: dict[str, Any], broken: str, failure: str
) -> None:
    world["docker"].fail.add(broken)

    report = make_run(perf, world).execute()

    assert report.failures == [failure]
    assert world["spawned"] == []
    assert not report.ok


def test_a_driver_that_never_gets_healthy_fails_the_run(
    perf: ModuleType, world: dict[str, Any]
) -> None:
    world["docker"].healthy_after_s = 10**9
    run = make_run(perf, world)
    run.timeouts.startup = 60

    report = run.execute()

    assert "the streaming driver did not become healthy" in report.failures
    assert world["spawned"] == []


def test_a_producer_that_failed_or_a_pipeline_that_did_not_drain_fails_the_run(
    perf: ModuleType, world: dict[str, Any]
) -> None:
    def spawn(argv: Sequence[str], log: Path) -> Any:
        return TimedProducer(world["clock"], 360, code=1, failed=3)

    world["spawn"] = spawn
    world["docker"].fail.add("queries")
    run = make_run(perf, world)
    run.timeouts.drain = 60

    report = run.execute()

    assert "the producer exited with code 1" in report.failures
    assert "the producer failed to deliver 3" in report.failures
    assert "the pipeline did not drain in 60 s" in report.failures
    assert not report.drained
    assert report.latency_ms["p95"] == 20000  # measured anyway: the numbers say how far behind


def test_a_producer_without_totals_and_failed_logs_and_analysis(
    perf: ModuleType, world: dict[str, Any]
) -> None:
    class Silent(TimedProducer):
        def output(self) -> str:
            return "nothing\n"

    world["spawn"] = lambda argv, log: Silent(world["clock"], 360)
    world["docker"].fail.update({"logs", "analysis"})

    report = make_run(perf, world).execute()

    assert report.failures == [
        "the producer printed no totals",
        "compose logs failed: logs broke",
        "the Silver analysis failed: analysis broke",
    ]
    assert report.producer["rate_delivered"] is None


def test_an_analysis_without_a_summary_is_a_failure(
    perf: ModuleType, world: dict[str, Any]
) -> None:
    world["docker"].analysis = {"summary": []}

    report = make_run(perf, world).execute()

    assert report.failures == ["the Silver analysis failed: "]


def test_the_soak_samples_every_minute_and_summarises_the_memory(
    perf: ModuleType, world: dict[str, Any]
) -> None:
    run = make_run(perf, world, kind="soak", rate=500, minutes=45, discard=2, sample_s=60)

    report = run.execute()

    assert report.ok
    series = report.soak["streaming"]["per_minute_mib"]
    assert 44 <= len(series) <= 48
    assert report.soak["streaming"]["at_minutes_mib"] == {
        "0": 1500.0, "15": 1500.0, "30": 1500.0, "45": 1500.0,
    }  # fmt: skip
    assert report.soak["spark-worker"]["plateau"] is True


# -- the command line ------------------------------------------------------------------------


def test_the_rates_and_the_usage_errors(perf: ModuleType) -> None:
    assert perf.parse_rates("500, 1000,2000") == [500, 1000, 2000]
    assert perf.parse_rates("") == []
    with pytest.raises(ValueError, match="positive"):
        perf.parse_rates("500,-1")
    args = perf.parse_args([])
    assert (args.rate_list, args.minutes, args.discard, args.soak) == ([500, 1000, 2000], 6, 2, 0)
    assert args.project == "streamhouse-perf"
    assert args.out == "perf"
    only_soak = perf.parse_args(["--rates=", "--soak", "45"])  # make perf PERF_RATES= SOAK=45
    assert (only_soak.rate_list, only_soak.soak) == ([], 45)
    for bad in (
        ["--rates", "0"],
        ["--rates", "x"],
        ["--minutes", "2", "--discard", "2"],
        ["--soak", "-1"],
        ["--rates", "", "--soak", "0"],
        ["--project", "streamhouse"],
    ):
        with pytest.raises(SystemExit) as exit_info:
            perf.parse_args(bad)
        assert exit_info.value.code == 2


def test_the_plans_are_the_rates_then_the_soak(perf: ModuleType) -> None:
    args = perf.parse_args(["--rates", "500,2000", "--soak", "45"])

    found = perf.plans(args, FakeClock(), "net.yaml")

    assert [(p.kind, p.rate, p.minutes, p.sample_s) for p in found] == [
        ("rate", 500, 6, 15), ("rate", 2000, 6, 15), ("soak", 500, 45, 60),
    ]  # fmt: skip
    assert [p.run_id for p in found] == [
        "perf-500-20261108T100000Z", "perf-2000-20261108T100000Z", "perf-soak-20261108T100000Z",
    ]  # fmt: skip


def test_main_runs_each_rate_on_a_fresh_stack_and_prints_the_table(
    perf: ModuleType, world: dict[str, Any], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    env = tmp_path / "env"
    env.write_text("X=1\n")
    out = tmp_path / "reports"
    argv = ["--rates", "500,1000", "--env-file", str(env), "--out", str(out), "--keep"]

    code = perf.main(
        argv, runner=world["docker"], spawn=world["spawn"], clock=world["clock"], log=print
    )

    assert code == 0
    assert sorted(p.name for p in out.glob("*.json")) == ["perf-1000.json", "perf-500.json"]
    saved = json.loads((out / "perf-500.json").read_text())
    assert list(saved) == list(perf.REPORT_KEYS)
    assert saved["ok"] is True
    assert saved["finished_at"] is not None
    downs = [c for c in world["docker"].calls if c[len(BASE) :][:1] == ["down"]]
    assert len(downs) == 3  # before each run, and after the first: --keep keeps the last
    printed = capsys.readouterr().out
    assert perf.MARKDOWN_HEADER in printed
    assert "| 500 | 1000 |" in printed
    assert "| 1000 | 1000 |" in printed


def test_main_returns_1_when_a_run_fails_and_2_without_an_env_file(
    perf: ModuleType, world: dict[str, Any], tmp_path: Path
) -> None:
    env = tmp_path / "env"
    env.write_text("X=1\n")
    world["docker"].fail.add("analysis")
    argv = ["--rates", "", "--soak", "3", "--env-file", str(env), "--out", str(tmp_path / "o")]

    code = perf.main(argv, runner=world["docker"], spawn=world["spawn"], clock=world["clock"])

    assert code == 1
    assert json.loads((tmp_path / "o" / "perf-soak.json").read_text())["ok"] is False
    assert perf.main(["--env-file", str(tmp_path / "missing")]) == 2


def test_a_failed_sample_is_logged_and_skipped(perf: ModuleType, world: dict[str, Any]) -> None:
    docker = world["docker"]
    original = docker.__call__

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        if list(argv)[:2] == ["docker", "stats"]:
            return sys.modules["_stack"].Completed(124, "", "timed out")
        return original(argv, timeout_s)

    run = perf.PerfRun(
        plan_of(perf), runner, world["spawn"], world["clock"],
        out_dir=world["out"], log=world["messages"].append,
    )  # fmt: skip
    docker.fail.add("queries")
    run.timeouts.drain = 30

    run.execute()

    assert run.samples == []
    assert any(m.startswith("docker stats failed at ") for m in world["messages"])
    assert any(m.startswith("/queries failed at ") for m in world["messages"])
    assert run.report.queries_samples == []


def test_stats_reads_only_the_project_s_containers_with_the_sample_timeout(
    stack: ModuleType,
) -> None:
    plan = type("P", (), {"project": PROJECT, "env_file": ".env", "network_file": "net.yaml"})()
    calls: list[tuple[list[str], float]] = []
    answers = {
        "ps": stack.Completed(0, "abc\ndef\n", ""),
        "stats": stack.Completed(
            0, json.dumps({"Name": f"{PROJECT}-kafka-1", "MemUsage": "1GiB / 2GiB"}), ""
        ),
    }

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        calls.append((list(argv), timeout_s))
        return answers["stats" if argv[1] == "stats" else "ps"]

    run = stack.StackRun(plan, runner, FakeClock(), log=lambda _m: None)

    assert run.stats() == {"kafka": stack.Usage(1024.0, None)}
    assert calls == [
        ([*BASE, "ps", "-q"], 30),
        (["docker", "stats", "--no-stream", "--format", "{{json .}}", "abc", "def"], 30),
    ]
    answers["ps"] = stack.Completed(0, "", "")
    assert run.stats() == {}  # nothing running: no docker stats at all
    answers["ps"] = stack.Completed(1, "", "boom")
    assert run.stats() is None
    answers["ps"] = stack.Completed(0, "abc\n", "")
    answers["stats"] = stack.Completed(124, "", "timed out")
    assert run.stats() is None


# -- the simulated day: the plan, the commands and the override ------------------------------

DAY = "streamhouse-perf-day"
DAY_BASE = [
    "docker", "compose", "-p", DAY, "-f", "compose.yaml", "-f", "net.yaml",
    "--env-file", ".env", "--profile", "core", "--profile", "streaming",
]  # fmt: skip
SERVING = [*DAY_BASE, "--profile", "serving"]
#: The limits of the four services the override touches, as compose.yaml writes them.
LIMITS = {"spark-master": "768M", "spark-worker": "3.5G", "streaming": "3G", "api": "1536M"}
STATEFUL = ("silver", "cp_metrics_1m", "site_power_15m")
MIB = 1024**2


def day_plan_of(perf: ModuleType, **overrides: Any) -> Any:
    options: dict[str, Any] = {
        "run_id": "perf-day-20261108T100000Z",
        "env_file": ".env",
        "network_file": "net.yaml",
    }
    options.update(overrides)
    return perf.DayPlan(**options)


def test_the_day_plan_and_its_defaults(perf: ModuleType) -> None:
    plan = day_plan_of(perf)

    assert (plan.project, plan.rate, plan.minutes, plan.compact_every) == (DAY, 500, 190, 60)
    assert (plan.load_every, plan.load_requests, plan.load_rate, plan.seed) == (5, 100, 10, 42)
    assert (plan.bucket, plan.sample_s, plan.worker_memory) == ("lakehouse", 60, "4.5G")
    assert plan.faults == "/app/config/faults-steady.yaml"
    measured = plan.perf_plan()
    assert (measured.kind, measured.name, measured.duration_s, measured.discard) == (
        "day", "perf-day", 11_400, 0,
    )  # fmt: skip
    assert perf.compose(measured) == DAY_BASE


def test_compose_adds_the_serving_profile_and_starts_the_api(
    stack: ModuleType, perf: ModuleType
) -> None:
    plan = day_plan_of(perf)

    assert stack.compose(plan, "serving")[-2:] == ["--profile", "serving"]
    assert stack.compose(plan, "serving") == SERVING
    assert stack.compose(plan) == DAY_BASE
    assert stack.up_api_command(plan) == [*SERVING, "up", "-d", "api"]
    assert stack.down_command(plan, "serving") == [*SERVING, "down", "-v", "--remove-orphans"]
    assert stack.ps_command(plan, "serving") == [*SERVING, "ps", "--all", "--format", "json"]


def test_the_reconciler_moved_to_the_shared_module_with_the_same_argv(
    stack: ModuleType, perf: ModuleType
) -> None:
    assert stack.reconcile_command(day_plan_of(perf)) == [
        *DAY_BASE, "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp", "streaming",
        "driver", "lakehouse", "reconcile", "--run-id", "perf-day-20261108T100000Z",
        "--manifest", "s3://lakehouse/manifests", "--producer-id", "streamhouse-simulator",
        "--json",
    ]  # fmt: skip


def test_the_commands_of_the_day(perf: ModuleType, tmp_path: Path) -> None:
    plan = day_plan_of(perf)
    key_file = tmp_path / "holder.key"

    assert perf.config_command(plan) == [*SERVING, "config", "--format", "json"]
    assert perf.keys_command(plan) == [
        *SERVING, "run", "--rm", "-T", "--no-deps", "api", "api", "keys", "demo",
    ]  # fmt: skip
    assert perf.sockets_command(plan) == [
        *SERVING, "exec", "-T", "api", "cat", "/proc/net/tcp", "/proc/net/tcp6",
    ]  # fmt: skip
    assert perf.files_command(plan, "2026-11-08") == [
        *DAY_BASE, "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp",
        "--entrypoint", "/app/.venv/bin/python", "streaming", "-c", perf.FILES_CODE, "2026-11-08",
    ]  # fmt: skip
    assert perf.running_containers_command(plan) == [
        "docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={DAY}",
    ]  # fmt: skip
    image = "streamhouse-app:hourly-compaction"
    assert perf.load_command(plan, image, key_file, "/me/sessions", "1000:1000") == [
        "docker", "run", "--rm", "--network", DAY, "--user", "1000:1000",
        "-v", f"{key_file}:{perf.KEY_MOUNT}:ro", "--entrypoint", "python", image,
        "-c", perf.LOAD_CODE, perf.KEY_MOUNT, "http://api:8000", "/me/sessions", "100", "10",
    ]  # fmt: skip
    assert perf.LOAD_PATHS == ("/me/data?type=meter_values", "/me/sessions")
    compile(perf.FILES_CODE, "<files>", "exec")
    compile(perf.LOAD_CODE, "<load>", "exec")
    for piece in (
        "KNOWN_TABLES",
        "recent_partitions",
        "filename = true",
        "count(DISTINCT filename)",
    ):
        assert piece in perf.FILES_CODE


def test_the_day_schedule(perf: ModuleType) -> None:
    steps = perf.day_schedule(day_plan_of(perf))

    assert steps[0] == (5, "keys")
    assert [minute for minute, step in steps if step == "compact"] == [60, 120, 180]
    samples = [minute for minute, step in steps if step == "sample"]
    assert (samples[0], samples[-1], len(samples)) == (5, 190, 38)
    # At a pass's minute the sample comes first: the last one before it, on the most files.
    assert steps.index((60, "sample")) + 1 == steps.index((60, "compact"))
    # The samples start once the keys exist.
    assert perf.day_schedule(day_plan_of(perf, minutes=8, compact_every=3, load_every=2)) == [
        (3, "compact"), (5, "keys"), (6, "sample"), (6, "compact"), (8, "sample"),
    ]  # fmt: skip


def test_the_day_override_renames_the_network_and_lifts_the_api_rate_limit(
    perf: ModuleType,
) -> None:
    override = yaml.safe_load(perf.day_override("p", LIMITS))

    assert override["networks"]["default"]["name"] == "p"
    assert override["services"]["api"]["environment"] == {
        "STREAMHOUSE_API_RATE_LIMIT_PER_MINUTE": "60000",
        "STREAMHOUSE_API_RATE_LIMIT_BURST": "1000",
    }


def test_day_override_raises_only_the_worker_and_forbids_swap(perf: ModuleType) -> None:
    limits = {**LIMITS, "api-migrate": "268435456", "dashboard": "805306368"}

    services = yaml.safe_load(perf.day_override("p", limits))["services"]

    assert set(services) == {"spark-master", "spark-worker", "streaming", "api"}
    assert services["spark-worker"]["deploy"] == {"resources": {"limits": {"memory": "4.5G"}}}
    assert [name for name, service in services.items() if "deploy" in service] == ["spark-worker"]
    assert {name: service["memswap_limit"] for name, service in services.items()} == {
        "spark-master": "768M", "spark-worker": "4.5G", "streaming": "3G", "api": "1536M",
    }  # fmt: skip
    wider = yaml.safe_load(perf.day_override("p", limits, worker_memory="5G"))["services"]
    assert wider["spark-worker"]["memswap_limit"] == "5G"
    with pytest.raises(ValueError, match="streaming"):
        perf.day_override("p", {k: v for k, v in LIMITS.items() if k != "streaming"})


#: What ``docker compose config --format json`` answers for the project: compose 5 writes each
#: memory limit in bytes.
COMPOSE_CONFIG: dict[str, Any] = {
    "name": DAY,
    "services": {
        "api": {
            "image": "streamhouse-app:hourly-compaction",
            "deploy": {"resources": {"limits": {"memory": "1610612736"}}},
        },
        "api-migrate": {
            "image": "streamhouse-app:hourly-compaction",
            "deploy": {"resources": {"limits": {"memory": "268435456"}}},
        },
        "kafka": {"image": "apache/kafka:4.4.0"},
        "objectstore": {"image": "chrislusf/seaweedfs:4.51", "deploy": {"resources": {}}},
        "postgres": {"image": "postgres:17-alpine", "deploy": None},
        "spark-master": {"deploy": {"resources": {"limits": {"memory": "805306368"}}}},
        "spark-worker": {"deploy": {"resources": {"limits": {"memory": "3758096384"}}}},
        "streaming": {"deploy": {"resources": {"limits": {"memory": "3221225472"}}}},
    },
    "networks": {"default": {"name": DAY}},
}


def test_compose_limits_reads_every_limit(perf: ModuleType) -> None:
    assert perf.compose_limits(COMPOSE_CONFIG) == {
        "api": "1610612736",
        "api-migrate": "268435456",
        "spark-master": "805306368",
        "spark-worker": "3758096384",
        "streaming": "3221225472",
    }
    assert perf.compose_limits({}) == {}


def test_a_limit_in_mib_from_compose_bytes_or_units(perf: ModuleType) -> None:
    assert perf.limit_mib("3758096384") == 3584.0
    assert perf.limit_mib("3.5G") == 3584.0
    assert perf.limit_mib("768M") == 768.0
    assert perf.limit_mib("1536m") == 1536.0
    assert perf.limit_mib("4.5g") == 4608.0
    for bad in ("", "lots", "3X"):
        with pytest.raises(ValueError, match="memory size"):
            perf.limit_mib(bad)


# -- the simulated day: the parsers ----------------------------------------------------------

CGROUP: dict[str, str] = {
    "memory.stat": "anon 1073741824\nfile 524288000\nkernel 8192\n",
    "memory.peak": "2147483648\n",
    "memory.events": "low 0\nhigh 0\nmax 3\noom 0\noom_kill 0\noom_group_kill 0\n",
    "memory.swap.current": "0\n",
    "memory.max": "4831838208\n",
}


def cgroup_text(files: Mapping[str, str]) -> str:
    """What the cgroup script prints: ``== <file>`` and its content, file after file."""
    return "".join(f"== {name}\n{content}" for name, content in files.items())


def test_parse_cgroup(stack: ModuleType) -> None:
    assert stack.parse_cgroup(cgroup_text(CGROUP)) == stack.CgroupSample(
        anon_mib=1024.0,
        file_mib=500.0,
        peak_mib=2048.0,
        limit_mib=4608.0,
        max_events=3,
        oom_kills=0,
        swap_mib=0.0,
    )
    without_swap = {name: text for name, text in CGROUP.items() if name != "memory.swap.current"}
    assert stack.parse_cgroup(cgroup_text(without_swap)).swap_mib is None
    assert stack.parse_cgroup(cgroup_text({**CGROUP, "memory.swap.current": ""})).swap_mib is None
    assert stack.parse_cgroup(cgroup_text({**CGROUP, "memory.max": "max\n"})).limit_mib is None
    for needed in ("memory.stat", "memory.peak", "memory.events"):
        with pytest.raises(ValueError, match=needed):
            stack.parse_cgroup(cgroup_text({k: v for k, v in CGROUP.items() if k != needed}))


def test_the_cgroup_script_reads_what_exists_and_skips_what_does_not(
    stack: ModuleType, tmp_path: Path
) -> None:
    for name, content in CGROUP.items():
        if name != "memory.swap.current":
            (tmp_path / name).write_text(content)
    script = stack.CGROUP_SCRIPT.replace(stack.CGROUP_DIR, str(tmp_path))
    assert script != stack.CGROUP_SCRIPT

    done = subprocess.run(["sh", "-c", script], capture_output=True, text=True, timeout=30)

    assert done.returncode == 0
    sample = stack.parse_cgroup(done.stdout)
    assert (sample.peak_mib, sample.swap_mib, sample.limit_mib) == (2048.0, None, 4608.0)
    assert stack.cgroup_command(f"{DAY}-kafka-1") == [
        "docker", "exec", f"{DAY}-kafka-1", "sh", "-c", stack.CGROUP_SCRIPT,
    ]  # fmt: skip


def test_parse_progress_reads_the_state(perf: ModuleType) -> None:
    (new,) = perf.parse_progress(progress_line("silver", 1, 9, 900, T0, state=(157286400, 1500)))
    (old,) = perf.parse_progress(progress_line("silver", 1, 9, 900, T0))

    assert new.state_mib == 150.0
    assert new.state_rows == 1500
    assert (old.state_memory_bytes, old.state_mib, old.state_rows) == (None, None, None)


def test_crosses_midnight(perf: ModuleType) -> None:
    def at(hour: int, minute: int) -> datetime:
        return datetime(2026, 11, 8, hour, minute, tzinfo=UTC)

    assert perf.crosses_midnight(at(23, 0), 190)
    assert not perf.crosses_midnight(at(8, 0), 190)
    assert perf.MIDNIGHT_MARGIN_MIN == 60
    assert perf.crosses_midnight(at(20, 30), 190 + perf.MIDNIGHT_MARGIN_MIN)
    assert not perf.crosses_midnight(at(19, 30), 190 + perf.MIDNIGHT_MARGIN_MIN)
    # It is the date in UTC that counts: 20:30 at UTC+2 is 18:30 UTC.
    plus_two = datetime(2026, 11, 8, 20, 30, tzinfo=timezone(timedelta(hours=2)))
    assert not perf.crosses_midnight(plus_two, 250)


def test_holder_key(perf: ModuleType) -> None:
    assert perf.holder_key("operator k1\nholder k2\nthird_party k3\n") == "k2"
    with pytest.raises(ValueError, match="holder"):
        perf.holder_key("")
    with pytest.raises(ValueError, match="holder") as error:
        perf.holder_key("operator k1\nthird_party k3\n")
    assert "k1" not in str(error.value)
    assert "k3" not in str(error.value)


def test_load_summary(perf: ModuleType) -> None:
    raw = {
        "path": "/me/sessions",
        "latencies_ms": [100, 200, 300, 400, 2000, 2100],
        "statuses": {"200": 4, "503:busy": 2},
    }
    mixed = {
        "latencies_ms": [10.0],
        "statuses": {"503:lakehouse_unavailable": 3, "429": 1, "error:URLError": 2, "503": 1},
    }

    assert perf.load_summary(raw) == {
        "p50_ms": 350.0, "p95_ms": 2075.0, "max_ms": 2100.0,
        "ok": 4, "busy": 2, "unavailable": 0, "other": 0,
    }  # fmt: skip
    assert perf.load_summary(mixed) == {
        "p50_ms": 10.0, "p95_ms": 10.0, "max_ms": 10.0,
        "ok": 0, "busy": 0, "unavailable": 3, "other": 4,
    }  # fmt: skip
    assert perf.load_summary({}) == {
        "p50_ms": None, "p95_ms": None, "max_ms": None,
        "ok": 0, "busy": 0, "unavailable": 0, "other": 0,
    }  # fmt: skip


#: ``/proc/net/tcp`` then ``/proc/net/tcp6`` of ``api``: two sockets established with the store
#: (port 8333 = 208D) and three in TIME_WAIT; a listener and one socket to Postgres (1538).
PROC_NET_TCP = """\
  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1F40 00000000:0000 0A 00000000:00000000 00:00000000 00000000 10001 0 1001 1 0
   1: 0500120A:9C40 0300120A:208D 01 00000000:00000000 00:00000000 00000000 10001 0 1002 1 0
   2: 0500120A:9C41 0300120A:208D 06 00000000:00000000 03:00000F5C 00000000     0 0 0 3 0
   3: 0500120A:9C42 0300120A:208D 06 00000000:00000000 03:00000F5C 00000000     0 0 0 3 0
   4: 0500120A:9C43 0300120A:1538 01 00000000:00000000 00:00000000 00000000 10001 0 1003 1 0
  sl  local_address                         remote_address                        st tx_queue
   0: 0000000000000000FFFF00000500120A:9C44 0000000000000000FFFF00000300120A:208D 01 00000000
   1: 0000000000000000FFFF00000500120A:9C45 0000000000000000FFFF00000300120A:208D 06 00000000
"""


def test_store_sockets(perf: ModuleType) -> None:
    assert perf.store_sockets(PROC_NET_TCP) == {"established": 2, "time_wait": 3}
    assert perf.store_sockets(PROC_NET_TCP, port=5432) == {"established": 1, "time_wait": 0}
    assert perf.store_sockets("") == {"established": 0, "time_wait": 0}


def test_clock_steps_and_their_summary(perf: ModuleType) -> None:
    samples = [(100.0, 0.0), (101.0, 1.0), (95.0, 2.0), (103.0, 3.0)]

    steps = perf.clock_steps(samples)

    assert steps == [{"at_s": 2.0, "step_s": -7.0}, {"at_s": 3.0, "step_s": 7.0}]
    assert perf.clock_steps([*samples, (104.5, 4.0)]) == steps  # a drift of 0.5 s is no step
    assert perf.clock_steps([*samples, (104.5, 4.0)], threshold_s=0.4)[-1] == {
        "at_s": 4.0, "step_s": 0.5,
    }  # fmt: skip
    assert perf.clock_steps([]) == []
    later = [*steps, {"at_s": 125.0, "step_s": -6.5}, {"at_s": 900.0, "step_s": -9.0}]
    # Every step counts; only those within the producer's minutes are listed by minute.
    assert perf.clock_summary(later, 10) == {
        "steps_back": 3, "steps_forward": 1, "max_back_s": 9.0, "max_forward_s": 7.0,
        "minutes_with_step": [0, 2],
    }  # fmt: skip
    assert perf.clock_summary([], 190) == {
        "steps_back": 0, "steps_forward": 0, "max_back_s": None, "max_forward_s": None,
        "minutes_with_step": [],
    }  # fmt: skip


def test_the_clock_sampler_pairs_both_clocks_from_start_to_stop(stack: ModuleType) -> None:
    walls = itertools.count(1000.0)
    monotonic = itertools.count(0.0)
    sampler = stack.ClockSampler(
        every_s=3600, wall=lambda: next(walls), monotonic=lambda: next(monotonic)
    )

    sampler.start()
    samples = sampler.stop()

    assert samples == [(1000.0, 0.0), (1001.0, 1.0)]  # one as it starts, one as it stops
    assert "clock-sampler" not in {thread.name for thread in threading.enumerate()}


def test_the_load_code_counts_each_answer_and_sends_the_key_from_its_file(
    perf: ModuleType, tmp_path: Path
) -> None:
    key = f"shk_{secrets.token_hex(8)}_{secrets.token_urlsafe(32)}"
    key_file = tmp_path / "holder.key"
    key_file.write_text(key + "\n")
    key_file.chmod(0o600)
    answers = itertools.cycle(
        [
            (200, {"data": []}),
            (503, {"error": "busy", "detail": "every slot is taken"}),
            (503, {"error": "lakehouse_unavailable", "detail": "no store"}),
        ]
    )
    seen: list[tuple[str, str | None]] = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            with lock:
                status, body = next(answers)
                seen.append((self.path, self.headers.get("Authorization")))
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: Any) -> None:
            """Quiet."""

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        done = subprocess.run(
            [
                sys.executable, "-c", perf.LOAD_CODE, str(key_file),
                f"http://127.0.0.1:{server.server_port}", "/me/data?type=meter_values", "6", "200",
            ],
            capture_output=True, text=True, timeout=60,
        )  # fmt: skip
    finally:
        server.shutdown()
        server.server_close()

    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout)
    assert result["path"] == "/me/data?type=meter_values"
    assert result["statuses"] == {"200": 2, "503:busy": 2, "503:lakehouse_unavailable": 2}
    assert len(result["latencies_ms"]) == 6
    assert seen == [("/me/data?type=meter_values", f"Bearer {key}")] * 6
    assert key not in done.stdout + done.stderr


def test_a_503_whose_body_is_cut_still_counts_and_the_burst_ends(
    perf: ModuleType, tmp_path: Path
) -> None:
    key_file = tmp_path / "holder.key"
    key_file.write_text(f"shk_{secrets.token_hex(8)}_{secrets.token_urlsafe(32)}")

    class Cut(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            # Promises 1 000 bytes, sends a few and closes: reading the body fails.
            self.send_response(503)
            self.send_header("Content-Length", "1000")
            self.end_headers()
            self.wfile.write(b'{"error": "bu')
            self.wfile.flush()
            self.close_connection = True

        def log_message(self, format: str, *args: Any) -> None:
            """Quiet."""

    server = ThreadingHTTPServer(("127.0.0.1", 0), Cut)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        done = subprocess.run(
            [
                sys.executable, "-c", perf.LOAD_CODE, str(key_file),
                f"http://127.0.0.1:{server.server_port}", "/me/sessions", "3", "100",
            ],
            capture_output=True, text=True, timeout=60,
        )  # fmt: skip
    finally:
        server.shutdown()
        server.server_close()

    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout)
    assert result["statuses"] == {"503": 3}
    assert len(result["latencies_ms"]) == 3


# -- the simulated day: the memory rule ------------------------------------------------------


def memory_rows(
    usage: Callable[[int], float],
    minutes: int = 190,
    *,
    peak: float | None = None,
    oom_at: int | None = None,
) -> list[list[float | None]]:
    """One sample a minute: ``[t_s, usage, anon, peak, swap, max events, oom kills]``."""
    rows: list[list[float | None]] = []
    top = 0.0
    for minute in range(minutes + 1):
        used = usage(minute)
        top = max(top, used + 100)
        kills = 1 if oom_at is not None and minute >= oom_at else 0
        rows.append([minute * 60.0, used, used * 0.9, top if peak is None else peak, 0.0, 0, kills])
    return rows


def state_batches(perf: ModuleType, rates: Mapping[str, float], minutes: int = 190) -> list[Any]:
    """Two progress lines a minute per query: the last of each minute holds ``100 + rate x
    minute`` MiB of state and the first half of it. Bronze and the sessions have none."""
    found = []
    for minute in range(minutes + 1):
        for query in perf.QUERIES:
            for second, share in ((10, 0.5), (50, 1.0)):
                mib = 100 + rates[query] * minute if query in rates else None
                state = None if mib is None else round(mib * share * MIB)
                at = T0 + timedelta(minutes=minute, seconds=second)
                found.append(perf.Batch(query, minute, 500, 900, at, None, state, None))
    return found


def flat(value: float) -> Callable[[float], float]:
    return lambda _minute: value


def day_series(worker: Callable[[int], float], **others: Any) -> dict[str, Any]:
    series = {
        "spark-worker": memory_rows(worker),
        "streaming": memory_rows(flat(1500.0)),
        "kafka": memory_rows(flat(500.0)),
        "api": memory_rows(flat(700.0)),
    }
    series.update(others)
    return series


def plateau_worker(minute: int) -> float:
    return 1600 + 10 * minute if minute <= 60 else 2200 + 0.5 * (minute - 60)


FLAT_STATE = {"silver": 0.1, "cp_metrics_1m": 0.05, "site_power_15m": 0.05}


def test_memory_summary_and_verdict(perf: ModuleType) -> None:
    summary = perf.memory_summary(
        day_series(plateau_worker), state_batches(perf, FLAT_STATE), 190, T0
    )
    verdict = perf.memory_verdict(summary, LIMITS)

    worker = summary["services"]["spark-worker"]
    assert worker["peak_after_60_mib"] == 2265.0
    assert worker["slope_90_mib_per_min"] == 0.5
    assert worker["peak_mib"] == 2265.0
    assert worker["cgroup_peak_mib"] == 2365.0
    assert worker["anon_peak_mib"] == 2038.5
    assert (worker["max_events"], worker["oom_kills"], worker["swap_peak_mib"]) == (0, 0, 0.0)
    assert worker["at_minutes_mib"] == {
        "0": 1600.0, "15": 1750.0, "30": 1900.0, "60": 2200.0,
        "90": 2215.0, "120": 2230.0, "150": 2245.0, "190": 2265.0,
    }  # fmt: skip
    assert verdict["plateau"] is True
    assert verdict["stop"] is None
    # ceil64(1.25 x 2265 = 2831.25) = 2880, under today's 3 584: the worker keeps its limit.
    assert verdict["proposed_limits_mib"] == {
        "spark-worker": 3584, "streaming": 3072, "kafka": 640, "api": 1536,
    }  # fmt: skip
    assert verdict["worker_over_production_limit"] is False
    assert verdict["rule"] == {
        "stateful_queries": ["silver", "cp_metrics_1m", "site_power_15m"],
        "peak_from_min": 60, "slope_from_min": 90, "plateau_mib_per_min": 1.0,
        "memory_margin": 1.25, "round_mib": 64,
    }  # fmt: skip

    # A peak of 3 300 with a slope of 0.4: a plateau whose margin passes today's limit, and a
    # cgroup that went past 3 584 MiB between two samples.
    def high(minute: int) -> float:
        return 1600 + 10 * minute if minute < 60 else 3300 - 0.4 * (190 - minute)

    series = day_series(high, **{"spark-worker": memory_rows(high, peak=3650.0)})
    tall = perf.memory_summary(series, state_batches(perf, FLAT_STATE), 190, T0)
    tall_verdict = perf.memory_verdict(tall, LIMITS)
    assert tall["services"]["spark-worker"]["slope_90_mib_per_min"] == 0.4
    assert tall_verdict["plateau"] is True
    assert tall_verdict["proposed_limits_mib"]["spark-worker"] == 4160  # ceil64(4 125)
    assert tall_verdict["worker_over_production_limit"] is True

    # No plateau: the worker grows 3 MiB a minute; how much of it is state decides the stop.
    def rising(minute: int) -> float:
        return 1600 + 3.0 * minute

    two = {"silver": 1.0, "cp_metrics_1m": 0.5, "site_power_15m": 0.5}
    half = {"silver": 0.25, "cp_metrics_1m": 0.125, "site_power_15m": 0.125}
    growing = perf.memory_summary(day_series(rising), state_batches(perf, two), 190, T0)
    slower = perf.memory_summary(day_series(rising), state_batches(perf, half), 190, T0)
    assert perf.memory_verdict(growing, LIMITS)["stop"] == "state"  # 2.0 >= 3.0 / 2
    assert perf.memory_verdict(slower, LIMITS)["stop"] == "not_state"  # 0.5 < 1.5
    assert perf.memory_verdict(slower, LIMITS)["plateau"] is False

    # R sums the last value of each minute of the three stateful queries, and nothing else.
    state = growing["state_mib"]
    assert set(state) == {"silver", "cp_metrics_1m", "site_power_15m", "total"}
    assert state["silver"]["per_minute_mib"][100] == [100, 200.0]
    assert state["total"]["per_minute_mib"][100] == [100, 500.0]
    assert state["total"]["slope_90_mib_per_min"] == 2.0
    assert state["total"]["peak_mib"] == 680.0
    noisy = [
        *state_batches(perf, two),
        perf.Batch("bronze", 1, 9, 9, T0 + timedelta(minutes=100, seconds=55), None, 999 * MIB, 1),
    ]
    noisy_state = perf.memory_summary(day_series(rising), noisy, 190, T0)["state_mib"]
    assert noisy_state["total"]["per_minute_mib"][100] == [100, 500.0]


def test_an_oom_makes_the_memory_verdict_invalid(perf: ModuleType) -> None:
    batches = state_batches(perf, FLAT_STATE)
    killed = day_series(plateau_worker, kafka=memory_rows(flat(500.0), oom_at=120))

    summary = perf.memory_summary(killed, batches, 190, T0)
    verdict = perf.memory_verdict(summary, LIMITS)

    assert summary["services"]["kafka"]["oom_kills"] == 1
    assert verdict["plateau"] is True  # the slopes alone would call it a plateau
    assert verdict["stop"] == "invalid"
    calm = perf.memory_summary(day_series(plateau_worker), batches, 190, T0)
    restarted = perf.memory_verdict(calm, LIMITS, restarts={"streaming": 0, "spark-worker": 1})
    assert restarted["stop"] == "invalid"
    assert perf.memory_verdict(calm, LIMITS, restarts={"streaming": 0})["stop"] is None
    # A run shorter than the window from minute 90 has no slope, so no verdict either.
    short = perf.memory_summary(
        {"spark-worker": memory_rows(plateau_worker, 8), "streaming": memory_rows(flat(1.0), 8)},
        [],
        8,
        T0,
    )
    assert short["services"]["spark-worker"]["slope_90_mib_per_min"] is None
    assert short["state_mib"]["total"] == {
        "per_minute_mib": [], "peak_mib": None, "slope_90_mib_per_min": None,
    }  # fmt: skip
    short_verdict = perf.memory_verdict(short, LIMITS)
    assert (short_verdict["plateau"], short_verdict["stop"]) == (False, "invalid")


def test_a_driver_that_grows_while_the_worker_holds_is_not_state(perf: ModuleType) -> None:
    """The state lives in the executors (the worker): R is only weighed against W."""

    def holding(minute: int) -> float:
        return 2000 + 0.2 * minute

    def growing(minute: int) -> float:
        return 1500 + 2.5 * minute

    series = day_series(holding, streaming=memory_rows(growing))
    rising_state = {"silver": 0.1, "cp_metrics_1m": 0.1, "site_power_15m": 0.1}  # R: 0.3

    summary = perf.memory_summary(series, state_batches(perf, rising_state), 190, T0)
    verdict = perf.memory_verdict(summary, LIMITS)

    assert summary["services"]["spark-worker"]["slope_90_mib_per_min"] == 0.2
    assert summary["services"]["streaming"]["slope_90_mib_per_min"] == 2.5
    assert summary["state_mib"]["total"]["slope_90_mib_per_min"] == 0.3
    assert verdict["plateau"] is False
    assert verdict["stop"] == "not_state"


def test_a_restart_of_any_service_or_a_new_cgroup_invalidates_the_memory_verdict(
    perf: ModuleType,
) -> None:
    batches = state_batches(perf, FLAT_STATE)
    calm = perf.memory_summary(day_series(plateau_worker), batches, 190, T0)
    # A container restarted with a new cgroup: its peak starts again between two samples.
    reset = memory_rows(flat(700.0))
    for row in reset[100:]:
        row[3] = 50.0
    restarted = perf.memory_summary(day_series(plateau_worker, api=reset), batches, 190, T0)

    assert calm["services"]["api"]["peak_drops"] == 0
    assert restarted["services"]["api"]["peak_drops"] == 1
    assert perf.memory_verdict(restarted, LIMITS)["stop"] == "invalid"
    assert perf.memory_verdict(calm, LIMITS, restarts={"api": 1})["stop"] == "invalid"
    assert perf.memory_verdict(calm, LIMITS, restarts={"api": 0, "kafka": None})["stop"] is None


def test_a_batch_is_in_a_pass_when_it_overlaps_it(perf: ModuleType) -> None:
    window = perf.PassWindow(60, T0 + timedelta(minutes=60), T0 + timedelta(minutes=61))

    def batch(end: timedelta, ms: int) -> Any:
        return perf.Batch("silver", 1, 9, ms, T0 + end, None, None, None)

    # Ended after the pass, began during it.
    assert perf.batch_in_pass(batch(timedelta(minutes=61, seconds=5), 10_000), [window])
    # Ended during it.
    assert perf.batch_in_pass(batch(timedelta(minutes=60, seconds=30), 1_000), [window])
    # Ended before it began, and began after it ended.
    assert not perf.batch_in_pass(batch(timedelta(minutes=59, seconds=55), 1_000), [window])
    assert not perf.batch_in_pass(batch(timedelta(minutes=61, seconds=20), 10_000), [window])
    assert not perf.batch_in_pass(batch(timedelta(minutes=60, seconds=30), 1_000), [])


def test_a_minute_is_with_a_pass_when_its_events_were_in_flight_during_one(
    perf: ModuleType,
) -> None:
    def minute(m: int, p95_ms: float | None) -> dict[str, Any]:
        return {"minute": m, "total_p95_ms": p95_ms}

    rows = [minute(1, 20_000), minute(2, 20_000), minute(3, None), minute(4, 20_000)]

    # A pass from 180 s to 225 s: minute 2 runs from 120 s to 180 s plus its 20 s of p95.
    assert perf.minutes_with_pass(rows, [(180.0, 225.0)]) == {2, 3}
    assert perf.minutes_with_pass(rows, [(181.0, 181.0)]) == {2, 3}  # a pass without duration
    assert perf.minutes_with_pass(rows, []) == set()


def test_two_nightly_optimizes_are_reported(perf: ModuleType, stack: ModuleType) -> None:
    first = {
        "silver_meter_values": {"files_added": 2, "files_removed": 90},
        "charging_sessions": {"files_added": 0, "files_removed": 0},
    }
    second = {"silver_meter_values": {"files_added": 2, "files_removed": 2}}
    answers = iter(
        [
            stack.Completed(
                0, json.dumps({"op": "optimize", "result": first, "duration_ms": 61_000}), ""
            ),
            stack.Completed(
                0, json.dumps({"op": "optimize", "result": second, "duration_ms": 48_000}), ""
            ),
            stack.Completed(
                0, json.dumps({"op": "optimize", "result": first, "duration_ms": 9}), ""
            ),
            stack.Completed(1, "", '409 busy {"running": "backfill"}'),
        ]
    )
    calls: list[tuple[list[str], float]] = []
    messages: list[str] = []

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        calls.append((list(argv), timeout_s))
        return next(answers)

    run = stack.StackRun(day_plan_of(perf), runner, FakeClock(), log=messages.append)

    assert perf.nightly_optimize(run) == [
        {"duration_ms": 61_000, "tables": first},
        {"duration_ms": 48_000, "tables": second},
    ]
    assert [argv for argv, _ in calls] == [stack.control_command(run.target, "optimize")] * 2
    assert {timeout for _, timeout in calls} == {run.timeouts.operation}
    busy = perf.nightly_optimize(run)
    assert busy[1] == {
        "duration_ms": None,
        "tables": {},
        "error": '409 busy {"running": "backfill"}',
    }
    assert 'failure: nightly optimize 2 of 2 failed: 409 busy {"running": "backfill"}' in messages


def test_the_driver_events_name_the_longest_wait_and_its_pass(perf: ModuleType) -> None:
    passes = [
        perf.PassWindow(60, T0 + timedelta(minutes=60), T0 + timedelta(minutes=61)),
        perf.PassWindow(120, T0 + timedelta(minutes=120), T0 + timedelta(minutes=122)),
    ]

    def event(name: str, at: datetime, **fields: Any) -> dict[str, Any]:
        return {"event": name, "timestamp": at.isoformat().replace("+00:00", "Z"), **fields}

    sessions = {"query": "charging_sessions"}
    lines = [
        event("merge_waited_for_compaction", T0 + timedelta(minutes=60, seconds=58),
              batch_id=7, waited_ms=1400, **sessions),
        # It began waiting during the pass and logged once the pass let go: it is that pass's.
        event("merge_waited_for_compaction", T0 + timedelta(minutes=122, seconds=3),
              batch_id=40, waited_ms=4200, **sessions),
        event("merge_waited_for_compaction", T0 + timedelta(minutes=30),
              batch_id=3, waited_ms=1100, **sessions),
        event("merge_conflict_retry", T0 + timedelta(minutes=61),
              batch_id=8, attempt=1, error="ConcurrentAppendException", **sessions),
        event("query_failed", T0 + timedelta(minutes=99), query="silver", error="boom"),
        {"event": "query_progress", "query": "silver"},
    ]  # fmt: skip

    events = perf.driver_events(lines, passes)

    waits = events["merge_waited_for_compaction"]
    assert (waits["count"], waits["max_waited_ms"], waits["max_pass_minute"]) == (3, 4200, 120)
    assert [line["pass_minute"] for line in waits["lines"]] == [60, 120, None]
    assert waits["lines"][0] == {
        "timestamp": "2026-11-08T11:00:58Z", "batch_id": 7, "waited_ms": 1400, "pass_minute": 60,
    }  # fmt: skip
    assert events["merge_conflict_retry"]["count"] == 1
    assert events["merge_conflict_retry"]["lines"][0]["error"] == "ConcurrentAppendException"
    assert events["query_failed"] == {
        "count": 1,
        "lines": [{"timestamp": "2026-11-08T11:39:00Z", "query": "silver", "error": "boom"}],
    }
    assert perf.driver_events([], passes)["merge_waited_for_compaction"] == {
        "count": 0, "max_waited_ms": None, "max_pass_minute": None, "lines": [],
    }  # fmt: skip


# -- the simulated day, run with fakes -------------------------------------------------------


class FixedClockSampler:
    """Hands back fixed (wall, monotonic) pairs: a step back of 7 s and one forward, both in
    minute 2 of the producer (which starts at monotonic 0 on the fake clock)."""

    SAMPLES = ((5000.0, -30.0), (5150.0, 120.0), (5148.0, 125.0), (5160.0, 130.0), (5590.0, 560.0))

    def __init__(self) -> None:
        self.started = self.stopped = False

    def start(self) -> None:
        self.started = True

    def stop(self) -> list[tuple[float, float]]:
        self.stopped = True
        return list(self.SAMPLES)


#: ``docker stats`` of the long-running services but the worker, in MiB.
DAY_MEMORY = {"kafka": 500.0, "objectstore": 300.0, "postgres": 120.0, "spark-master": 400.0,
              "streaming": 1500.0, "api": 700.0}  # fmt: skip
#: The project's running one-off containers: the producer and one of the Spark image, which must
#: never stand for the driver.
ONE_OFFS = {f"{DAY}-producer-run-0123456789ab": 200.0, f"{DAY}-streaming-run-abcdef012345": 9999.0}


def event_line(name: str, at: datetime, **fields: Any) -> str:
    return json.dumps({"event": name, "timestamp": at.isoformat().replace("+00:00", "Z"), **fields})


class FakeDayDocker:
    """Answers every command of a simulated day: compose, docker and the driver's control plane.

    ``worker(minute)`` is the worker's ``docker stats``; ``state_rate`` the MiB a minute that the
    state of each stateful query grows in the driver's log. Every key it prints is made here.
    """

    LONG_RUNNING = (
        "kafka", "objectstore", "postgres", "spark-master", "spark-worker", "streaming", "api",
    )  # fmt: skip

    def __init__(self, perf: ModuleType, clock: FakeClock, minutes: int) -> None:
        self.perf, self.clock, self.minutes = perf, clock, minutes
        self.calls: list[list[str]] = []
        self.lock = threading.Lock()
        self.keys = {
            role: f"shk_{secrets.token_hex(8)}_{secrets.token_urlsafe(32)}"
            for role in ("holder", "third_party", "operator")
        }
        self.key_roles = ("holder", "third_party", "operator")
        self.key_code = 0
        self.fail: set[str] = set()
        #: Exceptions raised by the command of each kind, as a runner that breaks would.
        self.raise_on: dict[str, BaseException] = {}
        #: The ``down`` (counted from 1) during which a second Ctrl-C arrives.
        self.interrupt_at_down: int | None = None
        self.downs = 0
        #: A signal sent to this process on the command of a kind, once.
        self.signal_at: tuple[str, int] | None = None
        self.worker: Callable[[float], float] = flat(2000.0)
        self.state_rate = 0.1
        #: ``RestartCount`` by service; "0" for any other.
        self.restarts: dict[str, str] = {}
        self.query_failed = False
        self.files_errors: dict[str, str] = {}
        self.reconciliation: dict[str, Any] = {
            "ok": True, "missing": [], "duplicated": [], "pending_late": 0,
        }  # fmt: skip
        self.loads: list[tuple[str, int, str]] = []
        self.optimized = 0

    def __call__(self, argv: Sequence[str], timeout_s: float) -> Any:
        argv = list(argv)
        with self.lock:
            self.calls.append(argv)
        kind = self.kind(self.perf, argv)
        done = sys.modules["_stack"].Completed
        if kind == "down":
            self.downs += 1
            if self.downs == self.interrupt_at_down:
                raise KeyboardInterrupt
        if self.signal_at is not None and self.signal_at[0] == kind:
            signum, self.signal_at = self.signal_at[1], None
            os.kill(os.getpid(), signum)
        if kind in self.raise_on:
            raise self.raise_on[kind]
        if kind in self.fail:
            return done(1, "", f"{kind} broke")
        if kind == "keys":
            stdout = "".join(f"{role} {self.keys[role]}\n" for role in self.key_roles)
            return done(self.key_code, stdout, "keys broke" if self.key_code else "")
        return done(0, self.answer(kind, argv), "")

    @staticmethod
    def kind(perf: ModuleType, argv: list[str]) -> str:
        if argv[:2] != ["docker", "compose"]:
            return {"ps": "listing", "stats": "stats", "exec": "cgroup", "inspect": "inspect",
                    "run": "load"}[argv[1]]  # fmt: skip
        last = len(argv) - 1 - argv[::-1].index("--profile")
        tail = argv[last + 2 :]
        if tail[:1] in (["config"], ["down"], ["logs"]):
            return tail[0]
        if tail[:2] == ["up", "-d"]:
            return "up api" if tail[2:] == ["api"] else "up"
        if tail[:3] == ["ps", "--all", "--format"]:
            return "compose ps"
        if tail[:3] == ["ps", "--all", "-q"]:
            return "container id"
        if tail[:3] == ["exec", "-T", "api"]:
            return "sockets"
        if tail[:3] == ["exec", "-T", "streaming"]:
            return f"control {tail[6]}"
        if "keys" in tail:
            return "keys"
        if "reconcile" in tail:
            return "reconcile"
        if "producer" in tail:
            return "warmup"
        if "-c" in tail:
            return "analysis" if tail[tail.index("-c") + 1] == perf.ANALYSIS_CODE else "files"
        return " ".join(tail[:2])

    def answer(self, kind: str, argv: list[str]) -> str:
        minute = self.clock.t / 60
        if kind == "config":
            return json.dumps(COMPOSE_CONFIG)
        if kind == "compose ps":
            rows: list[dict[str, Any]] = [
                {"Service": s, "State": "running", "Health": "healthy"} for s in self.LONG_RUNNING
            ]
            jobs = ("topics-init", "objectstore-init", "api-migrate")
            rows += [{"Service": job, "State": "exited", "ExitCode": 0} for job in jobs]
            return "\n".join(json.dumps(row) for row in rows)
        if kind == "container id":
            return f"id-{argv[-1]}\n"
        if kind == "inspect":
            return f"{self.restarts.get(argv[-1].removeprefix('id-'), '0')}\n"
        if kind == "listing":
            return "\n".join(self.memory(minute)) + "\n"
        if kind == "stats":
            memory = self.memory(minute)
            return "\n".join(
                json.dumps(
                    {"Name": name, "MemUsage": f"{memory[name]}MiB / 4GiB", "CPUPerc": "50%"}
                )
                for name in argv[5:]
            )
        if kind == "cgroup":
            used = self.memory(minute)[argv[2]]
            files = {
                **CGROUP,
                "memory.stat": f"anon {round(used * 0.9 * MIB)}\nfile {100 * MIB}\n",
                "memory.peak": f"{round((used + 100) * MIB)}\n",
                "memory.events": "max 0\noom 0\noom_kill 0\n",
            }
            return cgroup_text(files)
        if kind == "control queries":
            progress = {"batch_id": 9, "input_rows": 10, "batch_duration_ms": 900}
            return json.dumps({"queries": {"bronze": progress, "silver": progress}})
        if kind == "control compact":
            result = {
                "silver_meter_values": {
                    "files_added": 1,
                    "files_removed": 40,
                    "files_considered": 45,
                },
                "charging_sessions": {
                    "files_added": 1,
                    "files_removed": 12,
                    "files_considered": 12,
                },
                "silver_quarantine": {"skipped": "missing"},
            }
            return json.dumps({"op": "compact", "result": result, "duration_ms": 45_000})
        if kind == "control optimize":
            self.optimized += 1
            result = {"silver_meter_values": {"files_added": 2, "files_removed": 9}}
            duration = 61_000 if self.optimized == 1 else 48_000
            return json.dumps({"op": "optimize", "result": result, "duration_ms": duration})
        if kind == "control backfill":
            return json.dumps(
                {"op": "backfill", "result": {"silver_watermark_ms": 1}, "duration_ms": 9}
            )
        if kind == "load":
            return self.load(argv)
        if kind == "sockets":
            return PROC_NET_TCP
        if kind == "files":
            files = {"silver_meter_values": 120, "charging_sessions": 30, "bronze_events": 60}
            files.update(dict.fromkeys(self.files_errors))
            return json.dumps({"files": files, "errors": self.files_errors})
        if kind == "analysis":
            per_minute = [
                {"minute": m, "rows": 30_000, "total_p50_ms": 15_000.0, "total_p95_ms": 20_000.0}
                for m in range(self.minutes)
            ]
            written = [{"minute": m, "rows": 30_000} for m in range(1, self.minutes + 1)]
            answer = {"summary": ANALYSIS["summary"], "per_minute": per_minute,
                      "written_per_minute": written}  # fmt: skip
            return "duckdb noise\n" + json.dumps(answer) + "\n"
        if kind == "reconcile":
            return json.dumps(self.reconciliation)
        if kind == "logs":
            return self.driver_log()
        return ""

    def memory(self, minute: float) -> dict[str, float]:
        """``docker stats`` by container name at ``minute``."""
        named = {f"{DAY}-{s}-1": used for s, used in DAY_MEMORY.items()}
        named[f"{DAY}-spark-worker-1"] = self.worker(minute)
        return {**named, **ONE_OFFS}

    def load(self, argv: list[str]) -> str:
        host = argv[argv.index("-v") + 1].rsplit(":", 2)[0]
        self.loads.append((host, Path(host).stat().st_mode & 0o777, Path(host).read_text()))
        path, requests = argv[-3], int(argv[-2])
        statuses = {"200": requests - 1, "503:busy": 1}
        latencies = [120.0] * (requests - 1) + [2100.0]
        return json.dumps({"path": path, "latencies_ms": latencies, "statuses": statuses}) + "\n"

    def driver_log(self) -> str:
        lines = []
        for minute in range(self.minutes + 1):
            at = T0 + timedelta(minutes=minute, seconds=30)
            for query in self.perf.QUERIES:
                state = None
                if query in STATEFUL:
                    state = (round((100 + self.state_rate * minute) * MIB), 1000)
                ms = 2000 + 100 * minute if query == "charging_sessions" else 3000
                lines.append(progress_line(query, minute, 500, ms, at, state=state))
        # A Silver batch from 3:40 to 3:50: it began during the pass of minute 3 (3:00-3:45).
        lines.append(
            progress_line("silver", 99, 500, 10_000, T0 + timedelta(minutes=3, seconds=50))
        )
        waits = (
            (timedelta(minutes=3, seconds=20), 36, 2500),
            (timedelta(minutes=6, seconds=40), 72, 1200),
        )
        for offset, batch, waited in waits:
            fields = {"query": "charging_sessions", "batch_id": batch, "waited_ms": waited}
            lines.append(event_line("merge_waited_for_compaction", T0 + offset, **fields))
        if self.query_failed:
            lines.append(
                event_line("query_failed", T0 + timedelta(minutes=4), query="silver", error="boom")
            )
        return "\n".join(lines) + "\n"


SHORT_DAY = ["--day", "--day-minutes", "8", "--compact-every", "3", "--load-every", "2",
             "--load-requests", "20"]  # fmt: skip


@pytest.fixture
def day_world(perf: ModuleType, tmp_path: Path) -> dict[str, Any]:
    clock = FakeClock()
    spawned: list[list[str]] = []

    def spawn(argv: Sequence[str], log: Path) -> Any:
        spawned.append(list(argv))
        duration = int(argv[argv.index("--duration") + 1])
        return TimedProducer(clock, clock.t + duration)

    env = tmp_path / "env"
    env.write_text("X=1\n")
    return {"clock": clock, "docker": FakeDayDocker(perf, clock, 8), "spawn": spawn,
            "spawned": spawned, "messages": [], "env": env, "out": tmp_path / "reports",
            "sampler": FixedClockSampler()}  # fmt: skip


def run_day(perf: ModuleType, world: dict[str, Any], options: Sequence[str] = SHORT_DAY) -> int:
    argv = [*options, "--env-file", str(world["env"]), "--out", str(world["out"])]
    return int(
        perf.main(
            argv,
            runner=world["docker"],
            spawn=world["spawn"],
            clock=world["clock"],
            log=world["messages"].append,
            clock_sampler=world["sampler"],
        )
    )


def day_report(world: dict[str, Any]) -> dict[str, Any]:
    report: dict[str, Any] = json.loads((world["out"] / "perf-day.json").read_text())
    return report


def test_a_short_day_runs_every_step_and_writes_its_report(
    perf: ModuleType, day_world: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    code = run_day(perf, day_world)

    report = day_report(day_world)
    assert code == 0, report["failures"]
    assert list(report) == list(perf.DAY_REPORT_KEYS)
    assert {"clock", "memory", "nightly_optimize"} <= set(report)
    assert report["ok"] is True
    assert (report["kind"], report["rate"], report["minutes"]) == ("day", 500, 8)
    assert report["started_at"] == "2026-11-08T10:00:00Z"
    docker = day_world["docker"]
    kinds = [FakeDayDocker.kind(perf, c) for c in docker.calls if c[:2] == ["docker", "compose"]]
    start = [
        k
        for k in kinds[: kinds.index("warmup") + 1]
        if k in ("config", "down", "up", "up api", "warmup")
    ]
    # The limits, a clean project, the infrastructure, the API, the driver and its warm-up.
    assert start == ["config", "down", "up", "up api", "up", "warmup"]
    backfill = next(c for c in docker.calls if FakeDayDocker.kind(perf, c) == "control backfill")
    assert backfill[-2:] == ["--hours", "4"]
    # The passes at minutes 3 and 6, with the driver's duration and every table's answer.
    passes = report["compactions"]
    assert [(p["minute"], p["exit_code"], p["duration_ms"]) for p in passes] == [
        (3, 0, 45_000),
        (6, 0, 45_000),
    ]
    assert passes[0]["started_s"] == 180.0
    assert passes[0]["tables"]["silver_quarantine"] == {"skipped": "missing"}
    # The samples, once the keys exist: minutes 6 and 8.
    samples = report["samples"]
    assert [s["minute"] for s in samples] == [6, 8]
    assert samples[0]["files"] == {
        "silver_meter_values": 120,
        "charging_sessions": 30,
        "bronze_events": 60,
    }
    assert samples[0]["files_errors"] == {}
    assert samples[0]["load"]["/me/sessions"] == {
        "p50_ms": 120.0, "p95_ms": 219.0, "max_ms": 2100.0,
        "ok": 19, "busy": 1, "unavailable": 0, "other": 0,
    }  # fmt: skip
    assert samples[0]["sockets"] == {
        "/me/data?type=meter_values": {"established": 2, "time_wait": 3},
        "/me/sessions": {"established": 2, "time_wait": 3},
    }
    # The night, the restarts and the reconciliation.
    assert report["nightly_optimize"] == [
        {
            "duration_ms": 61_000,
            "tables": {"silver_meter_values": {"files_added": 2, "files_removed": 9}},
        },
        {
            "duration_ms": 48_000,
            "tables": {"silver_meter_values": {"files_added": 2, "files_removed": 9}},
        },
    ]
    assert report["restarts"] == dict.fromkeys(FakeDayDocker.LONG_RUNNING, 0)
    assert report["reconciliation"]["ok"] is True
    assert report["backfill"]["op"] == "backfill"
    # The driver's log: batches in and out of the passes (by overlap: the one that began during
    # the pass at minute 3 and ended after it counts too), sessions by hour, the merges' waits.
    assert report["batches"]["in_pass"]["silver"]["count"] == 3
    assert report["batches"]["outside_pass"]["silver"]["count"] == 6
    # Minutes 0-7: 2 000 to 2 700 ms; the p95 interpolates 2 600 + 0.65 x 100.
    assert report["sessions_hourly"] == [
        {"hour": 0, "count": 8, "median_ms": 2350.0, "p95_ms": 2665.0}
    ]
    waits = report["driver_events"]["merge_waited_for_compaction"]
    assert (waits["count"], waits["max_waited_ms"], waits["max_pass_minute"]) == (2, 2500, 3)
    assert report["driver_events"]["query_failed"]["count"] == 0
    # The memory of every long-running service and of the producer; a one-off of the Spark image
    # never stands for the driver. Eight minutes leave no window from minute 90: no verdict.
    memory = report["memory"]
    assert set(memory) == {"series", "summary", "verdict"}
    assert {"spark-worker", "streaming", "kafka", "api", "producer"} <= set(memory["series"])
    assert {row[1] for row in memory["series"]["streaming"]} == {1500.0}
    # [t_s, usage, anon, peak, swap, max events, oom kills] and then the page cache and the CPU.
    assert all(len(row) == 9 for rows in memory["series"].values() for row in rows)
    assert memory["series"]["spark-worker"][0] == [
        0.0,
        2000.0,
        1800.0,
        2100.0,
        0.0,
        0,
        0,
        100.0,
        50.0,
    ]
    assert memory["series"]["spark-worker"][-1][0] > 8 * 60  # read once more after the night
    assert memory["verdict"]["stop"] == "invalid"
    # The clock, from the start to the end of the run, and the minutes it marks.
    assert day_world["sampler"].started
    assert day_world["sampler"].stopped
    assert report["clock"] == {
        "steps_back": 1, "steps_forward": 1, "max_back_s": 7.0, "max_forward_s": 7.0,
        "minutes_with_step": [2],
    }  # fmt: skip
    # A minute is "with a pass" when its events were in flight during one: from its start to its
    # end plus its p95 (20 s here). Minute 2 reaches the pass at 180 s, minute 5 the one at 360 s.
    marks = {row["minute"]: (row["in_pass"], row["clock_step"]) for row in report["per_minute"]}
    assert [marks[m] for m in range(1, 8)] == [
        (False, False), (True, True), (True, False), (False, False),
        (True, False), (True, False), (False, False),
    ]  # fmt: skip
    # The producer at 500 ev/s for 8 minutes, and a teardown of the project with the API's
    # profile.
    (produced,) = day_world["spawned"]
    assert produced[produced.index("--rate") + 1 :][:3] == ["500", "--duration", "480"]
    down = docker.calls[-1]
    assert down[-3:] == ["down", "-v", "--remove-orphans"]
    assert down[-5:-3] == ["--profile", "serving"]
    printed = capsys.readouterr().out
    for header in (perf.DAY_SAMPLES_HEADER, perf.DAY_PASSES_HEADER, perf.DAY_MEMORY_HEADER):
        assert header in printed
    assert "| 6 | 120 | 30 |" in printed
    assert "silver_meter_values 40 → 1" in printed


def test_the_minutes_with_a_pass_follow_the_wall_clock_of_each_pass(
    perf: ModuleType, day_world: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    # The wall clock jumps a minute ahead of the monotonic one at 100 s, before the first pass.
    clock = day_world["clock"]
    wall = clock.now
    monkeypatch.setattr(
        clock, "now", lambda: wall() + timedelta(seconds=60 if clock.t >= 100 else 0)
    )

    assert run_day(perf, day_world) == 0

    report = day_report(day_world)
    passes = [(p["started_s"], p["started_at"]) for p in report["compactions"]]
    assert passes == [(180.0, "2026-11-08T10:04:00Z"), (360.0, "2026-11-08T10:07:00Z")]
    # The series counts wall minutes (its events' kafka_timestamp), so the passes, of 45 s, go in
    # at 240 s and 420 s of wall time: minutes 3-4 and 6-7 (each with its 20 s of p95), and not
    # 2-3 and 5-6, where their monotonic start would put them.
    marked = [row["minute"] for row in report["per_minute"] if row["in_pass"]]
    assert marked == [3, 4, 6, 7]


def test_the_holder_key_never_leaves_its_file(perf: ModuleType, day_world: dict[str, Any]) -> None:
    code = run_day(perf, day_world)

    docker = day_world["docker"]
    assert code == 0
    commands = [*docker.calls, *day_world["spawned"]]
    written = "".join(path.read_text() for path in day_world["out"].iterdir())
    for key in docker.keys.values():
        assert not any(key in arg for argv in commands for arg in argv)
        assert not any(key in message for message in day_world["messages"])
        assert key not in written
    # The load read it from a file of mode 0600, mounted read-only, gone once the run ended.
    assert len(docker.loads) == 4
    assert {(mode, content) for _, mode, content in docker.loads} == {
        (0o600, docker.keys["holder"])
    }
    loads = [argv for argv in docker.calls if argv[:2] == ["docker", "run"]]
    assert all(argv[argv.index("-v") + 1].endswith(f":{perf.KEY_MOUNT}:ro") for argv in loads)
    assert not any(Path(host).exists() for host, _, _ in docker.loads)


@pytest.mark.parametrize(
    ("code", "roles", "failure"),
    [
        (1, ("holder", "third_party", "operator"), "api keys demo failed: keys broke"),
        (0, ("third_party", "operator"), "api keys demo: api keys demo printed no holder key"),
    ],
)
def test_a_key_command_that_fails_fails_the_day_without_showing_its_output(
    perf: ModuleType,
    day_world: dict[str, Any],
    code: int,
    roles: tuple[str, ...],
    failure: str,
) -> None:
    docker = day_world["docker"]
    docker.key_code, docker.key_roles = code, roles

    assert run_day(perf, day_world) == 1

    report = day_report(day_world)
    assert failure in report["failures"]
    assert all(sample["load"] is None for sample in report["samples"])
    written = json.dumps(report) + "".join(day_world["messages"])
    assert not any(key in written for key in docker.keys.values())


def test_a_day_that_would_cross_midnight_exits_2_before_starting(
    perf: ModuleType, day_world: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    day_world["clock"].start = datetime(2026, 11, 8, 20, 30, tzinfo=UTC)  # 190 + 60 min: 00:40

    assert run_day(perf, day_world, ["--day"]) == 2

    assert day_world["docker"].calls == []
    assert "00:00 UTC" in capsys.readouterr().err
    assert not (day_world["out"] / "perf-day.json").exists()


@pytest.mark.parametrize(
    ("breakage", "failure"),
    [
        ("compact", "the compaction at minute 3 failed: control compact broke"),
        ("optimize", "nightly optimize 1 of 2 failed: control optimize broke"),
        ("restart", "streaming restarted 2 times"),
        ("query_failed", "the driver logged query_failed 1 times"),
        (
            "reconcile",
            "the strict reconciliation is not ok: 1 missing, 0 duplicated, 0 pending late",
        ),
        ("inspect", "cannot read the restart count of spark-worker"),
    ],
)
def test_each_criterion_of_the_day_fails_it(
    perf: ModuleType, day_world: dict[str, Any], breakage: str, failure: str
) -> None:
    docker = day_world["docker"]
    if breakage in ("compact", "optimize"):
        docker.fail.add(f"control {breakage}")
    elif breakage == "restart":
        docker.restarts["streaming"] = "2"
    elif breakage == "query_failed":
        docker.query_failed = True
    elif breakage == "inspect":
        docker.fail.add("inspect")
    else:
        docker.reconciliation = {
            "ok": False,
            "missing": ["e1"],
            "duplicated": [],
            "pending_late": 0,
        }

    assert run_day(perf, day_world) == 1

    report = day_report(day_world)
    assert failure in report["failures"]
    assert report["ok"] is False


def test_failed_samples_are_kept_as_gaps_without_failing_the_day(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    day_world["docker"].fail.update({"load", "files", "sockets", "cgroup"})

    assert run_day(perf, day_world) == 0

    report = day_report(day_world)
    sample = report["samples"][0]
    assert sample["files"] is None
    assert sample["files_errors"] == {"all": "files broke"}
    assert sample["load"]["/me/sessions"] == {"error": "load broke"}
    assert sample["sockets"]["/me/sessions"] is None
    rows = report["memory"]["series"]["spark-worker"]
    assert rows
    # Without the cgroup, docker stats still gives the memory and the CPU.
    assert all(row[1] == 2000.0 and row[2:8] == [None] * 6 and row[8] == 50.0 for row in rows)
    messages = day_world["messages"]
    assert any(m.startswith(f"cgroup of {DAY}-spark-worker-1 failed at ") for m in messages)
    assert any(m.startswith("load of /me/sessions failed at minute 6: ") for m in messages)


def test_a_failed_docker_stats_skips_the_memory_sample(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    day_world["docker"].fail.add("stats")

    assert run_day(perf, day_world) == 0

    assert day_report(day_world)["memory"]["series"] == {}
    assert any(m.startswith("docker stats failed at ") for m in day_world["messages"])


def test_the_memory_verdict_never_changes_the_exit_code(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    docker = FakeDayDocker(perf, day_world["clock"], 190)
    docker.worker = lambda minute: 1600 + 3.0 * minute
    docker.state_rate = 2.0 / 3  # three stateful queries: R grows 2 MiB a minute
    day_world["docker"] = docker

    code = run_day(perf, day_world, ["--day"])

    report = day_report(day_world)
    assert report["memory"]["verdict"]["stop"] == "state"
    assert report["memory"]["verdict"]["plateau"] is False
    assert code == 0
    assert report["ok"] is True
    assert [p["minute"] for p in report["compactions"]] == [60, 120, 180]
    assert len(report["samples"]) == 38
    assert report["memory"]["summary"]["services"]["spark-worker"]["slope_90_mib_per_min"] == 3.0


def test_a_restarted_api_invalidates_the_memory_verdict_but_not_the_day(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    """An OOM of a PID 1 restarts the container with a new cgroup: its counters start again."""
    docker = FakeDayDocker(perf, day_world["clock"], 190)
    docker.worker = lambda minute: 1600 + 3.0 * minute
    docker.state_rate = 2.0 / 3  # without the restart, the verdict would be "state"
    docker.restarts["api"] = "1"
    day_world["docker"] = docker

    code = run_day(perf, day_world, ["--day"])

    report = day_report(day_world)
    assert report["restarts"]["api"] == 1
    assert report["memory"]["verdict"]["stop"] == "invalid"
    assert code == 0  # the day fails on a restart of the driver or the worker only
    assert report["failures"] == []
    assert any(m.startswith("api restarted 1 times") for m in day_world["messages"])


def test_the_raw_measures_go_to_files_next_to_the_report(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    day_world["docker"].files_errors = {"silver_quarantine": "IOException: no table"}

    assert run_day(perf, day_world) == 0

    out = day_world["out"]
    report = day_report(day_world)
    assert report["raw_files"] == {
        "load": "perf-day.load.jsonl",
        "clock": "perf-day.clock.json",
        "driver_log": "perf-day.driver.log",
        "producer_log": "perf-day.producer.log",
    }
    # Every burst, with every status and every latency.
    bursts = [json.loads(line) for line in (out / "perf-day.load.jsonl").read_text().splitlines()]
    assert [(b["minute"], b["path"]) for b in bursts] == [
        (6, "/me/data?type=meter_values"), (6, "/me/sessions"),
        (8, "/me/data?type=meter_values"), (8, "/me/sessions"),
    ]  # fmt: skip
    assert bursts[0]["statuses"] == {"200": 19, "503:busy": 1}
    assert bursts[0]["latencies_ms"] == [120.0] * 19 + [2100.0]
    # The clock's pairs and its steps, from the producer's start.
    clock = json.loads((out / "perf-day.clock.json").read_text())
    assert clock["threshold_s"] == 1.0
    assert clock["samples"] == [list(pair) for pair in FixedClockSampler.SAMPLES]
    assert clock["steps"] == [{"at_s": 125.0, "step_s": -7.0}, {"at_s": 130.0, "step_s": 7.0}]
    # The reason of a table that could not be counted reaches the report.
    assert report["samples"][0]["files"]["silver_quarantine"] is None
    assert report["samples"][0]["files_errors"] == {"silver_quarantine": "IOException: no table"}


def test_a_pass_that_raises_keeps_its_error_in_the_report(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    day_world["docker"].raise_on["control compact"] = RuntimeError("boom")

    assert run_day(perf, day_world) == 1

    report = day_report(day_world)
    assert [p["error"] for p in report["compactions"]] == ["RuntimeError('boom')"] * 2
    assert "the compaction at minute 3 raised: RuntimeError('boom')" in report["failures"]


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGHUP])
def test_sigterm_and_sighup_tear_the_day_down_and_write_its_report(
    perf: ModuleType, day_world: dict[str, Any], signum: int
) -> None:
    def unhandled(_signum: int, _frame: Any) -> None:
        raise RuntimeError("the script did not handle the signal")

    previous = signal.signal(signum, unhandled)  # so a red run fails instead of killing pytest
    try:
        day_world["docker"].signal_at = ("keys", signum)
        with pytest.raises(KeyboardInterrupt):
            run_day(perf, day_world)
        assert signal.getsignal(signum) is unhandled  # the script puts the handler back
    finally:
        signal.signal(signum, previous)

    calls = day_world["docker"].calls
    assert calls[-1][-3:] == ["down", "-v", "--remove-orphans"]
    report = day_report(day_world)
    assert list(report) == list(perf.DAY_REPORT_KEYS)
    assert report["ok"] is False
    assert set(report["memory"]) == {"series", "summary", "verdict"}
    assert report["clock"]["minutes_with_step"] == [2]


def test_a_signal_ignored_before_the_day_stays_ignored(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    # As under nohup, which ignores SIGHUP: closing the terminal must not stop the day.
    previous = signal.signal(signal.SIGHUP, signal.SIG_IGN)
    try:
        day_world["docker"].signal_at = ("keys", signal.SIGHUP)
        try:
            code = run_day(perf, day_world)
        except KeyboardInterrupt:
            pytest.fail("the ignored SIGHUP stopped the day")
        assert signal.getsignal(signal.SIGHUP) is signal.SIG_IGN
    finally:
        signal.signal(signal.SIGHUP, previous)

    assert code == 0
    assert day_report(day_world)["ok"] is True


def test_the_report_is_written_before_the_teardown(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    day_world["docker"].interrupt_at_down = 2  # a second Ctrl-C during the final down

    with pytest.raises(KeyboardInterrupt):
        run_day(perf, day_world)

    report = day_report(day_world)
    assert report["ok"] is True
    assert report["finished_at"] is not None


def test_an_exception_still_leaves_the_memory_and_the_clock_in_the_report(
    perf: ModuleType, day_world: dict[str, Any]
) -> None:
    day_world["docker"].raise_on["files"] = RuntimeError("files exploded")

    with pytest.raises(RuntimeError, match="files exploded"):
        run_day(perf, day_world)

    report = day_report(day_world)
    assert set(report["memory"]) == {"series", "summary", "verdict"}
    assert report["memory"]["series"]["spark-worker"]
    assert report["clock"]["steps_back"] == 1
    assert [p["minute"] for p in report["compactions"]] == [3]
    assert day_world["docker"].calls[-1][-3:] == ["down", "-v", "--remove-orphans"]


def test_the_day_options_and_their_usage_errors(perf: ModuleType) -> None:
    args = perf.parse_args(["--day"])

    assert args.day is True
    assert (args.day_minutes, args.compact_every, args.load_every) == (190, 60, 5)
    assert (args.load_requests, args.load_rate, args.day_rate) == (100, 10, 500)
    assert args.worker_memory == "4.5G"
    assert args.project == DAY
    assert perf.parse_args([]).project == "streamhouse-perf"
    assert perf.parse_args(["--day", "--project", "other"]).project == "other"
    plan = perf.day_plan(perf.parse_args([*SHORT_DAY, "--worker-memory", "5G"]), FakeClock(), "n")
    assert plan == perf.DayPlan(
        run_id="perf-day-20261108T100000Z", env_file=".env", network_file="n", minutes=8,
        compact_every=3, load_every=2, load_requests=20, worker_memory="5G",
    )  # fmt: skip
    for bad in (
        ["--day", "--day-minutes", "0"],
        ["--day", "--compact-every", "-1"],
        ["--day", "--load-every", "0"],
        ["--day", "--load-requests", "0"],
        ["--day", "--load-rate", "0"],
        ["--day", "--day-rate", "0"],
        ["--day", "--worker-memory", "lots"],
        ["--day", "--project", "streamhouse"],
    ):
        with pytest.raises(SystemExit) as exit_info:
            perf.parse_args(bad)
        assert exit_info.value.code == 2
