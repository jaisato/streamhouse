"""scripts/perf.py (and the parts of scripts/_stack.py it adds) without Docker.

The SQL over Silver runs here on DuckDB against an in-memory table shaped like the union of the
typed tables; the run itself goes through fakes: a runner that answers each command, a producer
that ends when the fake clock passes its duration, and a clock that only moves on sleep. The
simulated day (``--day``) runs the same way, with a fake clock sampler that hands back fixed
samples: no test reads the wall clock.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import duckdb
import pytest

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


def test_the_samples_keep_the_new_keys(perf: ModuleType, world: dict[str, Any]) -> None:
    rich_progress = {
        "batch_id": 11,
        "input_rows": 25,
        "batch_duration_ms": 840,
        "max_offsets_behind_latest": 40,
        "age_s": 1.4,
        "last_input_age_s": 2.8,
        "state_memory_bytes": 4_194_304,
        "state_rows": 120,
        "offsets_behind_by_topic": {"raw.meter_values.v1": 30, "raw.status_notifications.v1": 10},
        "ignored_extra": "dropped",
    }
    original = world["docker"].__call__

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        tail = list(argv)[len(BASE) :]
        if FakePerfDocker.kind(tail) == "queries":
            return sys.modules["_stack"].Completed(
                0, json.dumps({"queries": {"silver": rich_progress}}), ""
            )
        return original(argv, timeout_s)

    run = perf.PerfRun(
        plan_of(perf),
        runner,
        world["spawn"],
        world["clock"],
        out_dir=world["out"],
        log=world["messages"].append,
    )
    report = run.execute()

    sample = report.queries_samples[0]["silver"]
    assert sample == {k: rich_progress[k] for k in perf.QUERY_SAMPLE_KEYS}
    assert {
        "age_s",
        "last_input_age_s",
        "state_memory_bytes",
        "state_rows",
        "offsets_behind_by_topic",
    } <= set(sample)
    assert "ignored_extra" not in sample


def _series_row(
    minute: float,
    usage_mib: float,
    *,
    anon_mib: float | None = None,
    max_events: int = 0,
    oom_kills: int = 0,
) -> list[float | None]:
    anon = round(usage_mib * 0.9, 1) if anon_mib is None else anon_mib
    return [minute * 60.0, usage_mib, anon, usage_mib + 50.0, 0.0, max_events, oom_kills, 20.0, 5.0]


def _drift_report(services: Mapping[str, Sequence[Sequence[float | None]]]) -> dict[str, Any]:
    return {
        "memory": {"series": {name: [list(r) for r in rows] for name, rows in services.items()}}
    }


def test_memory_drift_flags_a_container_above_its_margin(perf: ModuleType) -> None:
    assert (perf.DRIFT_RATIO, perf.DRIFT_FLOOR_MIB, perf.DRIFT_WINDOW_MIN) == (0.10, 64, (10, 39))
    minutes = (10, 20, 30, 39)
    base = _drift_report(
        {
            "spark-worker": [_series_row(m, 2000.0) for m in minutes],
            "spark-master": [_series_row(m, 100.0) for m in minutes],
            "kafka": [_series_row(m, 700.0, anon_mib=500.0) for m in minutes],
            "objectstore": [_series_row(m, 1500.0, anon_mib=400.0) for m in minutes],
        }
    )

    within = _drift_report(
        {
            "spark-worker": [_series_row(m, 2150.0) for m in minutes],
            "spark-master": [_series_row(m, 150.0) for m in minutes],
            # Informational services compare anon_mib (col 2), never page-cache usage, and never
            # fail top-level ok even when anon_mib grows beyond the margin.
            "kafka": [_series_row(m, 1900.0, anon_mib=520.0) for m in minutes],
            "objectstore": [_series_row(m, 4800.0, anon_mib=700.0) for m in minutes],
        }
    )
    res_ok = perf.memory_drift(base, within)
    assert res_ok["ok"] is True
    assert res_ok["services"]["spark-worker"]["drifted"] is False
    assert res_ok["services"]["spark-worker"]["delta_mib"] == 150.0
    assert res_ok["services"]["spark-worker"]["allowed_mib"] == 200.0
    assert res_ok["services"]["spark-master"]["drifted"] is False
    assert res_ok["services"]["spark-master"]["delta_mib"] == 50.0
    assert res_ok["services"]["spark-master"]["allowed_mib"] == 64.0
    assert res_ok["services"]["kafka"]["metric"] == "anon_mib"
    assert res_ok["services"]["kafka"]["judged"] is False
    assert res_ok["services"]["kafka"]["delta_mib"] == 20.0
    assert res_ok["services"]["objectstore"]["metric"] == "anon_mib"
    assert res_ok["services"]["objectstore"]["drifted"] is True
    assert res_ok["services"]["objectstore"]["judged"] is False

    over_worker = _drift_report(
        {
            "spark-worker": [_series_row(m, 2250.0) for m in minutes],
            "spark-master": [_series_row(m, 150.0) for m in minutes],
        }
    )
    res_worker = perf.memory_drift(base, over_worker)
    assert res_worker["ok"] is False
    assert res_worker["services"]["spark-worker"]["drifted"] is True
    assert res_worker["services"]["spark-worker"]["delta_mib"] == 250.0

    over_floor = _drift_report(
        {
            "spark-worker": [_series_row(m, 2000.0) for m in minutes],
            "spark-master": [_series_row(m, 170.0) for m in minutes],
        }
    )
    res_floor = perf.memory_drift(base, over_floor)
    assert res_floor["ok"] is False
    assert res_floor["services"]["spark-master"]["drifted"] is True
    assert res_floor["services"]["spark-master"]["delta_mib"] == 70.0


def test_memory_drift_flags_new_max_events_and_ooms(perf: ModuleType) -> None:
    base = _drift_report(
        {
            "streaming": [
                _series_row(5, 1500.0, max_events=3),
                _series_row(15, 1500.0, max_events=3),
                _series_row(30, 1500.0, max_events=3),
            ],
            "api": [_series_row(15, 300.0), _series_row(30, 300.0)],
        }
    )
    curr = _drift_report(
        {
            "streaming": [
                _series_row(5, 1500.0, max_events=0),
                _series_row(15, 1500.0, max_events=0),
                _series_row(30, 1500.0, max_events=2),
            ],
            "api": [_series_row(15, 300.0, oom_kills=0), _series_row(30, 300.0, oom_kills=1)],
        }
    )

    drift = perf.memory_drift(base, curr)

    assert drift["ok"] is False
    assert drift["services"]["streaming"]["new_max_events"] == 2
    assert drift["services"]["streaming"]["drifted"] is True
    assert drift["services"]["api"]["new_oom_kills"] == 1
    assert drift["services"]["api"]["drifted"] is True


def test_memory_drift_ignores_a_service_missing_in_one_report(perf: ModuleType) -> None:
    base = _drift_report(
        {
            "streaming": [_series_row(15, 1500.0), _series_row(30, 1500.0)],
            "api": [_series_row(15, 300.0)],
            "topics-init": [_series_row(0, 80.0)],
        }
    )
    curr = _drift_report(
        {
            "streaming": [_series_row(15, 1520.0), _series_row(30, 1520.0)],
            "spark-worker": [_series_row(15, 4500.0)],
            "topics-init": [_series_row(0, 90.0)],
        }
    )

    drift = perf.memory_drift(base, curr)

    assert drift["ok"] is True
    assert "api" not in drift["services"]
    assert "spark-worker" not in drift["services"]
    assert drift["services"]["topics-init"]["ok"] is None
    assert drift["services"]["topics-init"]["drifted"] is None


def test_the_window_is_taken_by_minutes_not_by_index(perf: ModuleType) -> None:
    # Dense early samples (indices 0..14 before minute 10), a gap in the middle, and a minute-40
    # compaction spike right after minute 39: selecting by list index 10..39 would grab early or
    # minute-40 samples and give the wrong median.
    base = _drift_report(
        {
            "spark-worker": [
                *(_series_row(m * 0.5, 900.0) for m in range(18)),
                _series_row(12, 2000.0),
                _series_row(25, 2000.0),
                _series_row(39, 2000.0),
                _series_row(40, 4400.0),
            ]
        }
    )
    curr = _drift_report(
        {
            "spark-worker": [
                _series_row(1, 900.0),
                _series_row(15, 2100.0),
                _series_row(35, 2100.0),
                _series_row(40, 4500.0),
            ]
        }
    )

    drift = perf.memory_drift(base, curr)

    assert drift["ok"] is True
    assert drift["services"]["spark-worker"]["baseline_median_mib"] == 2000.0
    assert drift["services"]["spark-worker"]["current_median_mib"] == 2100.0


def test_baseline_never_changes_the_exit_code(
    perf: ModuleType, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from tests.unit.test_perf_day_script import FakeDayDocker, FixedClockSampler, TimedProducer

    clock = FakeClock()
    docker = FakeDayDocker(perf, clock, 40)
    docker.worker = lambda _minute: 3800.0  # well above the 2 000 MiB baseline -> drifts
    producers: list[TimedProducer] = []

    def spawn(_argv: Sequence[str], _log: Path) -> Any:
        prod = TimedProducer(clock)
        producers.append(prod)
        docker.on_stop_producer = prod.stop
        return prod

    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(
        json.dumps(
            _drift_report(
                {
                    "spark-worker": [_series_row(m, 2000.0) for m in range(10, 40)],
                    "streaming": [_series_row(m, 1500.0) for m in range(10, 40)],
                }
            )
        ),
        encoding="utf-8",
    )
    env = tmp_path / "env"
    env.write_text("X=1\n", encoding="utf-8")
    out = tmp_path / "out"

    with pytest.raises(SystemExit) as bad_exit:
        perf.parse_args(["--day", "--baseline", str(tmp_path / "missing.json")])
    assert bad_exit.value.code == 2

    code = perf.main(
        [
            "--day",
            "--day-minutes",
            "40",
            "--compact-every",
            "40",
            "--load-every",
            "20",
            "--load-requests",
            "10",
            "--baseline",
            str(baseline_path),
            "--env-file",
            str(env),
            "--out",
            str(out),
        ],
        runner=docker,
        spawn=spawn,
        clock=clock,
        log=lambda _m: None,
        clock_sampler=FixedClockSampler(),
    )

    assert code == 0
    saved = json.loads((out / "perf-day.json").read_text(encoding="utf-8"))
    assert saved["ok"] is True
    assert saved["memory_drift"]["ok"] is False
    assert saved["memory_drift"]["services"]["spark-worker"]["drifted"] is True
    printed = capsys.readouterr().out
    assert "spark-worker" in printed
    assert "deriva" in printed.lower()
