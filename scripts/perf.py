"""Throughput, latency and resources of the streaming pipeline at fixed rates, on an isolated stack.

``make perf`` runs it. For each rate of ``--rates`` (one fresh run each, so the rates compare):

1. Starts an isolated compose project (``-p streamhouse-perf`` by default, fresh volumes, no host
   ports; the network renamed by a small compose file in a temporary directory) with the
   infrastructure and the streaming driver (its five queries), and waits until all are healthy.
2. Runs the producer as a one-off container (``--run-id perf-<rate>-<ts>``, ``--rate``,
   ``--duration`` = ``--minutes``, the steady faults without bursts). While it runs, every
   ``--sample-seconds`` (15) it samples ``docker stats`` (memory and CPU of every service; the
   report keeps ``streaming``, ``spark-worker`` and ``kafka``) and the driver's ``/queries``.
3. Waits for the producer, then for Bronze and Silver to drain (the drain of ``chaos.py``).
4. Reads the driver's log: one ``query_progress`` line per micro-batch, so the batch durations of
   every query are complete (``/queries`` only shows the last batch of each poll).
5. Runs DuckDB over Silver in a one-off container of the Spark image (the store has no host port):
   the rows of every typed table, with ``kafka_timestamp`` (the producer's emit time),
   ``ingested_at`` (Bronze) and ``processed_at`` (Silver). Over the window from minute
   ``--discard`` to minute ``--minutes`` after the producer started it computes the Silver rows
   per minute, the percentiles of ``processed_at - kafka_timestamp`` (end to end),
   ``ingested_at - kafka_timestamp`` (Kafka to Bronze: the time form of the Kafka lag) and
   ``processed_at - ingested_at`` (Bronze to Silver), and a per-minute series to see a lag that
   grows. The lag in offsets (``kafka_lag_offsets``) comes from the ``max_offsets_behind_latest``
   of Bronze's log lines, when the driver logs it.
6. Writes ``<out>/perf-<rate>.json`` (fixed keys, :data:`REPORT_KEYS`), prints a Markdown row for
   ``docs/performance.md`` and removes the project and its volumes (``--keep`` keeps the last).

``--soak MINUTES`` adds one longer run at ``--soak-rate`` after the rates, sampling every minute,
and writes ``<out>/perf-soak.json`` with the memory of ``streaming`` and ``spark-worker`` per
minute and its trend.

``--day`` (``make perf-day``) runs one simulated day instead (:class:`DayRun`), on its own
project (``streamhouse-perf-day``) with the API (``serving`` profile) and the images already
built (``IMAGE_TAG`` from the environment):

- the producer at ``--day-rate`` (500) ev/s for ``--day-minutes`` (190), after the warm-up;
- every minute, ``docker stats`` and the cgroup of every running container of the project;
- at minute 5, ``api keys demo``; the holder's key goes to a 0600 file of the script's temporary
  directory, mounted read-only in the load's containers, never to an argv, a log or the report;
- from then on, every ``--load-every`` (5) minutes, the live files of the recent partitions of
  every table and ``--load-requests`` (100) GETs of ``/me/data`` and then of ``/me/sessions`` at
  ``--load-rate`` (10) a second, with the API's sockets to the store after each burst;
- a ``compact`` every ``--compact-every`` (60) minutes, in a thread, so the sampling goes on;
- after the producer: the drain, the analysis of Silver, a 4-hour backfill, the strict
  reconciliation, two nightly ``optimize`` and what the driver's log says (batches inside and
  outside the passes, the sessions' batches by hour, the merges that waited for a pass);
- the memory under a measuring override (the worker at ``--worker-memory``, 4.5G, and no swap
  for the services with a limit), judged by the rule of :func:`memory_verdict`, which never
  changes the exit code; and the steps of the wall clock against the monotonic one.

It writes ``<out>/perf-day.json`` (:data:`DAY_REPORT_KEYS`) and prints its tables in Markdown.
Next to the report go what it only summarises (its ``raw_files``): ``perf-day.load.jsonl`` (every
burst, with every status and every latency), ``perf-day.clock.json`` (every pair of the clock
sampler and every step) and the logs of the driver and of the producer. SIGTERM and SIGHUP stop
it as Ctrl-C does: the report is written and the project removed. It exits with 2 before
starting if it would cross 00:00 UTC (the producer's minutes plus 60 for what comes after it:
"today" would change in the middle).

Exit code 0 when every run's producer delivered everything and its pipeline drained (for the day,
see :class:`DayReport`); 1 otherwise; 2 on a usage error. Nothing reads or prints the values of
the env file, which only compose reads (``--env-file``).
"""

from __future__ import annotations

import argparse
import itertools
import json
import math
import os
import re
import signal
import sys
import tempfile
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import FrameType
from typing import Any, NamedTuple, Protocol

from _stack import (
    DEFAULT_FAULTS,
    DEFAULT_PRODUCER_ID,
    NETWORK_FILE,
    SERVICES,
    Background,
    CgroupSample,
    Clock,
    ClockSampler,
    Completed,
    Runner,
    Spawner,
    StackRun,
    StackTarget,
    SystemClock,
    Timeouts,
    Usage,
    cgroup_command,
    compose,
    container_id_command,
    control_command,
    down_command,
    iso,
    json_lines,
    logs_command,
    network_override,
    parse_cgroup,
    parse_cpu_percent,
    parse_memory_mib,
    parse_ps,
    popen_spawner,
    producer_command,
    producer_summary,
    ps_command,
    reconcile_command,
    service_of,
    stack_ready,
    stats_command,
    subprocess_runner,
    tail,
    up_api_command,
)

#: Services whose memory and CPU the report keeps.
WATCHED: tuple[str, ...] = ("streaming", "spark-worker", "kafka")
#: Services whose memory the soak follows minute by minute.
SOAK_WATCHED: tuple[str, ...] = ("streaming", "spark-worker")
#: Queries of the driver, in the order the report lists them.
QUERIES: tuple[str, ...] = (
    "bronze",
    "silver",
    "cp_metrics_1m",
    "site_power_15m",
    "charging_sessions",
)
#: Rate and seconds of the warm-up producer run (:func:`warmup_command`).
WARMUP_RATE = 5
WARMUP_S = 10
#: What each ``/queries`` sample keeps of a query's last progress.
QUERY_SAMPLE_KEYS: tuple[str, ...] = (
    "batch_id",
    "input_rows",
    "batch_duration_ms",
    "max_offsets_behind_latest",
)
#: Percentiles of every latency.
PERCENTILES: tuple[float, ...] = (0.5, 0.95, 0.99)
#: Keys of a report, always all of them.
REPORT_KEYS: tuple[str, ...] = (
    "kind",
    "run_id",
    "rate",
    "minutes",
    "discard",
    "project",
    "started_at",
    "window",
    "producer",
    "drained",
    "silver",
    "latency_ms",
    "kafka_lag",
    "kafka_lag_offsets",
    "per_minute",
    "batches",
    "resources",
    "soak",
    "queries_samples",
    "failures",
    "finished_at",
    "ok",
)
#: The Python that runs inside a one-off container of the Spark image: DuckDB over the typed Silver
#: tables of the run's object store, credentials from the container's environment. ``argv[1]`` is a
#: JSON map of named SQL queries with ``{silver}`` where the union of the tables goes; it prints
#: one JSON object with the rows of each.
ANALYSIS_CODE = """\
import json, sys
from streamhouse.config import S3Settings, StreamingSettings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import SILVER_BY_TYPE, table_uri
streaming, s3 = StreamingSettings(), S3Settings()
silver = " UNION ALL ".join(
    f"SELECT '{t.value}' AS event_type, kafka_timestamp, ingested_at, processed_at "
    f"FROM delta_scan('{duck.delta_uri(table_uri(streaming, spec))}')"
    for t, spec in SILVER_BY_TYPE.items()
)
con = duck.connect(s3)
con.execute("SET TimeZone = 'UTC'")
out = {}
for name, sql in json.loads(sys.argv[1]).items():
    cursor = con.execute(sql.replace("{silver}", silver))
    columns = [d[0] for d in cursor.description]
    out[name] = [dict(zip(columns, row)) for row in cursor.fetchall()]
print(json.dumps(out, default=str))
"""

# --------------------------------------------------------------------------------------------
# The plan.


@dataclass(frozen=True)
class PerfPlan:
    """One run: a rate for some minutes, the soak, or the day (:meth:`DayPlan.perf_plan`)."""

    kind: str  # "rate", "soak" or "day"
    run_id: str
    rate: float
    minutes: float
    discard: float
    project: str
    env_file: str
    network_file: str
    bucket: str = "lakehouse"
    faults: str = DEFAULT_FAULTS
    seed: int = 42
    sample_s: float = 15

    @property
    def duration_s(self) -> int:
        """Seconds the producer runs."""
        return round(self.minutes * 60)

    @property
    def name(self) -> str:
        """``perf-<rate>``, ``perf-soak`` or ``perf-day``: the report's file name without the
        extension."""
        if self.kind in ("soak", "day"):
            return f"perf-{self.kind}"
        return f"perf-{self.rate:g}"


def spark_python_command(target: StackTarget, code: str, *args: str) -> list[str]:
    """``code`` in a one-off container of the Spark image (it has DuckDB), with ``args``.

    ``HOME=/tmp``: DuckDB keeps its extensions under the home directory, and the image's root
    file system is read-only. The entrypoint is the virtual environment's Python, not the CLI.
    """
    return [
        *compose(target), "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp",
        "--entrypoint", "/app/.venv/bin/python", "streaming", "-c", code, *args,
    ]  # fmt: skip


def analysis_command(plan: PerfPlan, queries: Mapping[str, str]) -> list[str]:
    """DuckDB over Silver (:data:`ANALYSIS_CODE`) in a one-off container of the Spark image."""
    return spark_python_command(plan, ANALYSIS_CODE, json.dumps(queries))


def run_producer_command(plan: PerfPlan) -> list[str]:
    """The measured producer run."""
    return producer_command(
        plan,
        rate=plan.rate,
        duration_s=plan.duration_s,
        seed=plan.seed,
        run_id=plan.run_id,
        faults=plan.faults,
        bucket=plan.bucket,
    )


def warmup_command(plan: PerfPlan) -> list[str]:
    """A short producer run before the measured one: :data:`WARMUP_RATE` ev/s for
    :data:`WARMUP_S` s, with the same seed.

    The driver only becomes healthy once the producer has written the reference tables (it does
    when it starts); with this run first, the driver is up before the measured run starts, and
    its start-up never falls into the measured minutes. Its events are older than the window.
    """
    return producer_command(
        plan,
        rate=WARMUP_RATE,
        duration_s=WARMUP_S,
        seed=plan.seed,
        run_id=f"{plan.run_id}-warmup",
        faults=plan.faults,
        bucket=plan.bucket,
    )


# --------------------------------------------------------------------------------------------
# The SQL over Silver.


def _literal(moment: datetime) -> str:
    return f"TIMESTAMPTZ '{moment.strftime('%Y-%m-%d %H:%M:%S.%f')}+00'"


def analysis_queries(t0: datetime, start: datetime, end: datetime) -> dict[str, str]:
    """The named queries of :data:`ANALYSIS_CODE` for the window ``[start, end)``.

    ``{silver}`` is the union of the typed tables (``event_type``, ``kafka_timestamp``,
    ``ingested_at``, ``processed_at``). A row belongs to the window by its ``kafka_timestamp``
    for the latencies, and by its ``processed_at`` for the throughput (what Silver wrote in the
    window). The minutes of ``per_minute`` count from ``t0`` (the producer's start).
    """
    window = f"kafka_timestamp >= {_literal(start)} AND kafka_timestamp < {_literal(end)}"
    written = f"processed_at >= {_literal(start)} AND processed_at < {_literal(end)}"
    quantiles = "[" + ", ".join(f"{q:g}" for q in PERCENTILES) + "]"
    rows = (
        "WITH d AS (SELECT event_type, kafka_timestamp, processed_at, "
        "epoch_ms(processed_at) - epoch_ms(kafka_timestamp) AS total_ms, "
        "epoch_ms(ingested_at) - epoch_ms(kafka_timestamp) AS kafka_bronze_ms, "
        "epoch_ms(processed_at) - epoch_ms(ingested_at) AS bronze_silver_ms "
        "FROM ({silver}))"
    )
    t0_ms = round(t0.timestamp() * 1000)
    # The literals are timestamps this script formats, never outside input.
    summary = (
        f"{rows} SELECT count(*) AS silver_rows, "  # noqa: S608
        f"count(*) FILTER (WHERE {window}) AS window_rows, "
        f"count(*) FILTER (WHERE {written}) AS written_rows, "
        f"count(*) FILTER (WHERE {window} AND event_type = 'MeterValues') AS meter_values_rows, "
        f"quantile_cont(total_ms, {quantiles}) FILTER (WHERE {window}) AS total_ms, "
        f"max(total_ms) FILTER (WHERE {window}) AS total_max_ms, "
        f"quantile_cont(kafka_bronze_ms, {quantiles}) FILTER (WHERE {window}) AS kafka_bronze_ms, "
        f"max(kafka_bronze_ms) FILTER (WHERE {window}) AS kafka_bronze_max_ms, "
        f"quantile_cont(bronze_silver_ms, {quantiles}) FILTER (WHERE {window}) "
        "AS bronze_silver_ms, "
        f"max(bronze_silver_ms) FILTER (WHERE {window}) AS bronze_silver_max_ms, "
        "min(kafka_timestamp) AS first_kafka_timestamp, max(processed_at) AS last_processed_at "
        "FROM d"
    )
    per_minute = (
        f"{rows}, m AS (SELECT CAST(floor((epoch_ms(kafka_timestamp) - {t0_ms}) / 60000) AS "  # noqa: S608
        "INTEGER) AS minute, total_ms, kafka_bronze_ms FROM d "
        f"WHERE kafka_timestamp >= {_literal(t0)}) "
        "SELECT minute, count(*) AS rows, quantile_cont(total_ms, 0.5) AS total_p50_ms, "
        "quantile_cont(total_ms, 0.95) AS total_p95_ms, "
        "quantile_cont(kafka_bronze_ms, 0.95) AS kafka_bronze_p95_ms, "
        "max(kafka_bronze_ms) AS kafka_bronze_max_ms FROM m GROUP BY minute ORDER BY minute"
    )
    written_per_minute = (
        f"{rows} SELECT CAST(floor((epoch_ms(processed_at) - {t0_ms}) / 60000) AS INTEGER) "  # noqa: S608
        f"AS minute, count(*) AS rows FROM d WHERE processed_at >= {_literal(t0)} "
        "GROUP BY minute ORDER BY minute"
    )
    return {"summary": summary, "per_minute": per_minute, "written_per_minute": written_per_minute}


# --------------------------------------------------------------------------------------------
# Pure computations over what the run collected.


def percentile(values: Sequence[float], q: float) -> float | None:
    """The ``q`` quantile (0..1) with linear interpolation, like ``quantile_cont``."""
    if not values:
        return None
    ordered = sorted(values)
    position = q * (len(ordered) - 1)
    low = math.floor(position)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


def slope(points: Sequence[tuple[float, float]]) -> float | None:
    """Least-squares slope of ``(x, y)`` points; ``None`` with fewer than two distinct ``x``."""
    if len(points) < 2:
        return None
    n = len(points)
    mean_x = sum(x for x, _ in points) / n
    mean_y = sum(y for _, y in points) / n
    spread = sum((x - mean_x) ** 2 for x, _ in points)
    if spread == 0:
        return None
    return sum((x - mean_x) * (y - mean_y) for x, y in points) / spread


@dataclass(frozen=True)
class Batch:
    """One ``query_progress`` line of the driver's log."""

    query: str
    batch_id: int
    input_rows: int
    duration_ms: int
    at: datetime
    #: ``max_offsets_behind_latest`` of the line: Kafka offsets behind the end of the topics (only
    #: Bronze's Kafka source reports it; ``None`` before the driver logged it).
    offsets_behind: int | None = None
    #: The state of the query's stateful operators, summed (``None`` for a query without them, and
    #: in the lines of a driver older than the fields).
    state_memory_bytes: int | None = None
    state_rows: int | None = None

    @property
    def state_mib(self) -> float | None:
        """:attr:`state_memory_bytes` in MiB."""
        return None if self.state_memory_bytes is None else self.state_memory_bytes / 1024**2


def parse_progress(log: str) -> list[Batch]:
    """The ``query_progress`` lines of the driver's log (structlog JSON, one per micro-batch)."""
    found: list[Batch] = []
    for line in json_lines(log):
        if line.get("event") != "query_progress":
            continue
        try:
            found.append(
                Batch(
                    str(line["query"]),
                    int(line["batch_id"]),
                    int(line["num_input_rows"]),
                    int(line["batch_duration_ms"]),
                    datetime.fromisoformat(str(line["timestamp"]).replace("Z", "+00:00")),
                    _integer(line.get("max_offsets_behind_latest")),
                    _integer(line.get("state_memory_bytes")),
                    _integer(line.get("state_rows")),
                )
            )
        except (KeyError, TypeError, ValueError):
            continue
    return found


def _integer(value: Any) -> int | None:
    try:
        return None if value is None else int(value)
    except (TypeError, ValueError):
        return None


def offsets_lag(found: Sequence[Batch], start: datetime, end: datetime) -> dict[str, Any] | None:
    """The Kafka lag in offsets over the Bronze batches that ended in ``[start, end)``.

    Median, p95 and maximum of their ``max_offsets_behind_latest``; ``None`` when no batch of the
    window has it (a driver older than the field, or no Kafka source).
    """
    behind = [
        float(b.offsets_behind)
        for b in found
        if b.query == "bronze" and b.offsets_behind is not None and start <= b.at < end
    ]
    if not behind:
        return None
    return {
        "batches": len(behind),
        "median": _rounded(percentile(behind, 0.5)),
        "p95": _rounded(percentile(behind, 0.95)),
        "max": _rounded(max(behind)),
    }


def _rounded(value: float | None, digits: int = 0) -> float | None:
    return None if value is None else round(value, digits)


def batch_stats(found: Sequence[Batch], start: datetime, end: datetime) -> dict[str, Any]:
    """Per query, the batches with input rows that ended in ``[start, end)``.

    ``count``, the median, p95 and maximum duration in ms, and the median rows per batch.
    """
    stats: dict[str, Any] = {}
    names = [*QUERIES, *sorted({b.query for b in found} - set(QUERIES))]
    for name in names:
        chosen = [b for b in found if b.query == name and b.input_rows > 0 and start <= b.at < end]
        durations = [float(b.duration_ms) for b in chosen]
        stats[name] = {
            "count": len(chosen),
            "median_ms": _rounded(percentile(durations, 0.5)),
            "p95_ms": _rounded(percentile(durations, 0.95)),
            "max_ms": _rounded(max(durations)) if durations else None,
            "median_rows": _rounded(percentile([float(b.input_rows) for b in chosen], 0.5)),
        }
    return stats


@dataclass(frozen=True)
class Sample:
    """One ``docker stats`` sample of every service, ``t_s`` seconds after the producer started.

    A sample taken before the producer started has a negative ``t_s``: it is kept in the series
    but left out of the peaks, the CPU means and the soak's trend.
    """

    t_s: float
    memory_mib: dict[str, float]
    cpu_percent: dict[str, float]


def resources(samples: Sequence[Sample], start_s: float, end_s: float) -> dict[str, Any]:
    """Per watched service: peak memory since the producer started; CPU in the window."""
    summary: dict[str, Any] = {}
    for service in WATCHED:
        memory = [s.memory_mib[service] for s in samples if service in s.memory_mib and s.t_s >= 0]
        cpu = [
            s.cpu_percent[service]
            for s in samples
            if service in s.cpu_percent and start_s <= s.t_s < end_s
        ]
        summary[service] = {
            "memory_peak_mib": _rounded(max(memory), 1) if memory else None,
            "memory_last_mib": _rounded(memory[-1], 1) if memory else None,
            "cpu_mean_percent": _rounded(sum(cpu) / len(cpu), 1) if cpu else None,
            "cpu_peak_percent": _rounded(max(cpu), 1) if cpu else None,
        }
    return summary


def soak_summary(samples: Sequence[Sample], minutes: float) -> dict[str, Any]:
    """Memory of :data:`SOAK_WATCHED` per minute, at 0/15/30/45 min, its peak and its trend.

    Only samples from the producer's start on count (minute 0 is its start). The value at a mark
    is that of the nearest sample within :data:`NEAREST_MINUTES`, else ``None``. The trend is the
    least-squares slope (MiB per minute) over the whole run and over its second half (after the
    warm-up); ``plateau`` holds when the second half's slope is below 1 MiB/min.
    """
    summary: dict[str, Any] = {}
    marks = [m for m in (0, 15, 30, 45, 60, 90, 120) if m <= minutes]
    for service in SOAK_WATCHED:
        series = [
            (s.t_s / 60, s.memory_mib[service])
            for s in samples
            if service in s.memory_mib and s.t_s >= 0
        ]
        if not series:
            summary[service] = None
            continue

        second_half = [point for point in series if point[0] >= minutes / 2]
        late = slope(second_half)
        summary[service] = {
            "per_minute_mib": [[round(t, 1), round(m, 1)] for t, m in series],
            "at_minutes_mib": {str(m): _rounded(_nearest(series, m), 1) for m in marks},
            "peak_mib": round(max(m for _, m in series), 1),
            "slope_mib_per_min": _rounded(slope(series), 2),
            "slope_second_half_mib_per_min": _rounded(late, 2),
            "plateau": late is not None and late < 1.0,
        }
    return summary


#: How far (minutes) a sample may be from a mark of the soak summary to stand for it.
NEAREST_MINUTES = 2.0


def _nearest(series: Sequence[tuple[float, float]], minute: float) -> float | None:
    """The value of the point of ``series`` nearest to ``minute``; ``None`` if none is within
    :data:`NEAREST_MINUTES` (a gap in the samples must not borrow another minute's value)."""
    point = min(series, key=lambda point: abs(point[0] - minute))
    return point[1] if abs(point[0] - minute) <= NEAREST_MINUTES else None


def _quantiles(values: Any) -> dict[str, float | None]:
    listed = values if isinstance(values, list) else [None] * len(PERCENTILES)
    return {
        f"p{round(q * 100)}": _rounded(float(v)) if v is not None else None
        for q, v in zip(PERCENTILES, listed, strict=False)
    }


def _number(value: Any) -> float | None:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


#: Largest growth of the per-minute p95 (ms per minute) a sustained run may show.
MAX_P95_SLOPE_MS_PER_MIN = 2_000


def sustained(per_minute: Sequence[Mapping[str, Any]], discard: float, minutes: float) -> bool:
    """Whether the pipeline kept up: end-to-end p95 did not grow across the window.

    A pipeline that falls behind accumulates a backlog, and its latency grows minute by minute.
    The least-squares slope of the per-minute p95 over the window's minutes must be at most
    :data:`MAX_P95_SLOPE_MS_PER_MIN` (2 s per minute: a backlog growing by 2 s every minute is a
    deficit of about 3 % of the rate), and the last minute's p95 at most twice the first's.
    """
    inside = [
        row
        for row in per_minute
        if discard <= int(row.get("minute", -1)) < minutes
        and _number(row.get("total_p95_ms")) is not None
    ]
    if len(inside) < 2:
        return False
    points = [(float(row["minute"]), _number(row["total_p95_ms"]) or 0.0) for row in inside]
    trend = slope(points)
    first, last = points[0][1], points[-1][1]
    return trend is not None and trend <= MAX_P95_SLOPE_MS_PER_MIN and last <= 2 * first


# --------------------------------------------------------------------------------------------
# The report.


@dataclass
class Report:
    """The report of one run; :meth:`to_dict` has exactly :data:`REPORT_KEYS`."""

    kind: str
    run_id: str
    rate: float
    minutes: float
    discard: float
    project: str
    started_at: str | None = None
    window: dict[str, Any] = field(default_factory=dict)
    producer: dict[str, Any] = field(default_factory=dict)
    drained: bool = False
    silver: dict[str, Any] = field(default_factory=dict)
    latency_ms: dict[str, Any] = field(default_factory=dict)
    kafka_lag: dict[str, Any] = field(default_factory=dict)
    kafka_lag_offsets: dict[str, Any] | None = None
    per_minute: list[dict[str, Any]] = field(default_factory=list)
    batches: dict[str, Any] = field(default_factory=dict)
    resources: dict[str, Any] = field(default_factory=dict)
    soak: dict[str, Any] | None = None
    queries_samples: list[dict[str, Any]] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)
    finished_at: str | None = None

    @property
    def ok(self) -> bool:
        """The producer delivered everything, the pipeline drained and nothing else failed."""
        return self.drained and not self.failures

    def to_dict(self) -> dict[str, Any]:
        values = {key: getattr(self, key) for key in REPORT_KEYS if key != "ok"}
        values["ok"] = self.ok
        return {key: values[key] for key in REPORT_KEYS}


def write_report(report: Report, path: Path) -> None:
    path.write_text(json.dumps(report.to_dict(), indent=2) + "\n", encoding="utf-8")


#: Header of the Markdown table :func:`markdown_row` fills.
MARKDOWN_HEADER = (
    "| ev/s pedidos | ev/s entregados | filas Silver/min | p50 | p95 | p99 | Kafka→Bronze p95 "
    "| lote Bronze mediana/p95 | lote Silver mediana/p95 | memoria pico driver/worker/kafka "
    "| CPU media driver/worker | ¿sostenido? |\n"
    "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|"
)


def _seconds(ms: Any) -> str:
    value = _number(ms)
    return "—" if value is None else f"{value / 1000:.1f} s"


def _pair(stats: Any, unit: Callable[[Any], str] = _seconds) -> str:
    if not isinstance(stats, dict):
        return "—"
    return f"{unit(stats.get('median_ms'))} / {unit(stats.get('p95_ms'))}"


def markdown_row(report: Report) -> str:
    """One row of :data:`MARKDOWN_HEADER` for ``docs/performance.md``."""
    res = report.resources

    def memory(service: str) -> str:
        value = (res.get(service) or {}).get("memory_peak_mib")
        return "—" if value is None else f"{value / 1024:.2f}"

    def cpu(service: str) -> str:
        value = (res.get(service) or {}).get("cpu_mean_percent")
        return "—" if value is None else f"{value:.0f} %"

    delivered = report.producer.get("rate_delivered")
    per_min = report.silver.get("written_rows_per_min")
    latency = report.latency_ms
    cells = [
        f"{report.rate:g}",
        "—" if delivered is None else f"{delivered:.0f}",
        "—" if per_min is None else f"{per_min:,.0f}".replace(",", " "),
        _seconds(latency.get("p50")),
        _seconds(latency.get("p95")),
        _seconds(latency.get("p99")),
        _seconds(report.kafka_lag.get("p95")),
        _pair(report.batches.get("bronze")),
        _pair(report.batches.get("silver")),
        f"{memory('streaming')} / {memory('spark-worker')} / {memory('kafka')} GiB",
        f"{cpu('streaming')} / {cpu('spark-worker')}",
        "sí" if report.silver.get("sustained") else "no",
    ]
    return "| " + " | ".join(cells) + " |"


# --------------------------------------------------------------------------------------------
# The run.


@dataclass
class PerfTimeouts(Timeouts):
    """:class:`Timeouts` plus the analysis; ``memory_every`` is the plan's ``sample_s``."""

    analysis: float = 900
    drain: float = 900


class PerfRun(StackRun):
    """One measured run of ``plan`` on its isolated project."""

    name = "perf"

    def __init__(
        self,
        plan: PerfPlan,
        runner: Runner,
        spawn: Spawner,
        clock: Clock,
        *,
        out_dir: Path,
        timeouts: PerfTimeouts | None = None,
        log: Callable[[str], None] | None = None,
    ) -> None:
        timeouts = timeouts or PerfTimeouts()
        timeouts.memory_every = plan.sample_s
        super().__init__(plan, runner, clock, timeouts=timeouts, log=log)
        self.plan = plan
        self.perf_timeouts = timeouts
        self.spawn = spawn
        self.out_dir = out_dir
        self.report = Report(
            plan.kind, plan.run_id, plan.rate, plan.minutes, plan.discard, plan.project
        )
        self.samples: list[Sample] = []
        # Samples taken before the producer started, stamped with the raw monotonic time until
        # :meth:`produce` knows ``t0`` and makes their ``t_s`` negative.
        self._before_producer: list[int] = []
        self._t0: float | None = None
        self._t0_wall: datetime | None = None

    def fail(self, message: str) -> None:
        self.report.failures.append(message)
        self.log(f"failure: {message}")

    @property
    def path(self) -> Path:
        return self.out_dir / f"{self.plan.name}.json"

    def _elapsed(self) -> float:
        return 0.0 if self._t0 is None else self.clock.monotonic() - self._t0

    def record_usage(self, usage: Mapping[str, Usage]) -> None:
        """One ``docker stats`` sample into :attr:`samples`.

        Before the producer starts it is stamped with the raw monotonic time, which
        :meth:`produce` makes relative to the producer's start.
        """
        if self._t0 is None:
            self._before_producer.append(len(self.samples))
        self.samples.append(
            Sample(
                self.clock.monotonic() if self._t0 is None else round(self._elapsed(), 1),
                {k: v.memory_mib for k, v in usage.items() if v.memory_mib is not None},
                {k: v.cpu_percent for k, v in usage.items() if v.cpu_percent is not None},
            )
        )

    def sample(self) -> None:
        """``docker stats`` of every service and, once the producer runs, ``/queries``.

        A failed sample is logged (with its time) and skipped, so a gap in the series shows.
        """
        usage = self.stats()
        if usage is None:
            self.log(f"docker stats failed at {self._elapsed():.0f} s: sample skipped")
        else:
            self.record_usage(usage)
        if self._t0 is None:
            return
        queries = self.queries(self.timeouts.sample)
        if queries is None:
            self.log(f"/queries failed at {self._elapsed():.0f} s: sample skipped")
        else:
            compact = {
                name: {k: q.get(k) for k in QUERY_SAMPLE_KEYS}
                for name, q in queries.items()
                if isinstance(q, dict)
            }
            self.report.queries_samples.append({"t_s": round(self._elapsed(), 1), **compact})

    # -- steps -----------------------------------------------------------------------------

    def start(self) -> bool:
        """A clean project (``down -v`` of any leftover), the infrastructure, the driver."""
        self.run(down_command(self.plan, *self.profiles), self.timeouts.startup)
        if not self.start_infra() or not self.start_streaming():
            return False
        return self.warm_up()

    def warm_up(self) -> bool:
        """The warm-up producer run, which writes the reference tables the driver waits for, and
        then the driver healthy."""
        self.log(f"warm-up producer run: {WARMUP_RATE} ev/s for {WARMUP_S} s")
        done = self.run(warmup_command(self.plan), self.timeouts.startup)
        if done.code != 0:
            self.fail(f"the warm-up producer failed: {tail(done.stderr or done.stdout)}")
            return False
        if not self.wait_until(self.stack_ready, self.timeouts.startup, self.timeouts.poll):
            self.fail("the streaming driver did not become healthy")
            return False
        self.log("driver healthy: its five queries run")
        return True

    def produce(self) -> Background:
        self.log(f"starting producer run {self.plan.run_id}: {self.plan.rate:g} ev/s for "
                 f"{self.plan.duration_s} s")  # fmt: skip
        t0 = self._t0 = self.clock.monotonic()
        self._t0_wall = self.clock.now()
        for index in self._before_producer:
            self.samples[index] = replace(
                self.samples[index], t_s=round(self.samples[index].t_s - t0, 1)
            )
        self.report.started_at = iso(self._t0_wall)
        self._last_sample = None  # sample right away, with the producer's clock
        log = self.out_dir / f"{self.plan.name}.producer.log"
        return self.spawn(run_producer_command(self.plan), log)

    def finish_producer(self, producer: Background) -> None:
        """Samples until the producer exits; the run fails unless it delivered everything.

        It waits for what is left of the producer's planned run, plus its grace.
        """
        remaining = max(self.plan.duration_s - self._elapsed(), 0)
        limit = remaining + self.timeouts.producer_grace
        self.wait_until(lambda: producer.poll() is not None, limit, self.timeouts.poll)
        code = producer.wait(self.timeouts.producer_grace)
        stats = producer_summary(producer.output())
        delivered = stats.get("delivered") if stats else None
        self.report.producer = {
            "exit_code": code,
            "stats": stats,
            "rate_delivered": (
                round(delivered / self.plan.duration_s, 1) if isinstance(delivered, int) else None
            ),
        }
        self.log(f"producer ended with exit code {code}: {stats}")
        if code != 0:
            self.fail(f"the producer exited with code {code}")
        if stats is None:
            self.fail("the producer printed no totals")
        elif stats.get("failed") != 0:
            self.fail(f"the producer failed to deliver {stats.get('failed')}")

    def collect_batches(self, start: datetime, end: datetime) -> None:
        done = self.run(logs_command(self.plan, "streaming"), self.timeouts.operation)
        if done.code != 0:
            self.fail(f"compose logs failed: {tail(done.stderr)}")
            return
        (self.out_dir / f"{self.plan.name}.driver.log").write_text(done.stdout, encoding="utf-8")
        found = parse_progress(done.stdout)
        self.report.batches = batch_stats(found, start, end)
        self.report.kafka_lag_offsets = offsets_lag(found, start, end)

    def analyse(self, t0: datetime, start: datetime, end: datetime) -> None:
        queries = analysis_queries(t0, start, end)
        self.log("analysing Silver with DuckDB")
        done = self.run(analysis_command(self.plan, queries), self.perf_timeouts.analysis)
        try:
            answer = json.loads(done.stdout.strip().splitlines()[-1]) if done.code == 0 else None
        except (ValueError, IndexError):
            answer = None
        if not isinstance(answer, dict) or not answer.get("summary"):
            self.fail(f"the Silver analysis failed: {tail(done.stderr)}")
            return
        self.fill(answer)

    def fill(self, answer: Mapping[str, Any]) -> None:
        """The report's Silver, latency, lag and per-minute fields from the analysis."""
        summary = answer["summary"][0]
        window_min = self.plan.minutes - self.plan.discard
        written = _number(summary.get("written_rows")) or 0.0
        window_rows = _number(summary.get("window_rows")) or 0.0
        per_minute = list(answer.get("per_minute") or [])
        written_per_minute = {
            int(row["minute"]): int(row["rows"]) for row in answer.get("written_per_minute") or []
        }
        for row in per_minute:
            row["written_rows"] = written_per_minute.get(int(row["minute"]))
        self.report.per_minute = per_minute
        self.report.silver = {
            "rows": summary.get("silver_rows"),
            "window_rows": summary.get("window_rows"),
            "written_rows": summary.get("written_rows"),
            "meter_values_rows": summary.get("meter_values_rows"),
            "input_rows_per_min": round(window_rows / window_min) if window_min > 0 else None,
            "written_rows_per_min": round(written / window_min) if window_min > 0 else None,
            "sustained": sustained(per_minute, self.plan.discard, self.plan.minutes),
            "first_kafka_timestamp": summary.get("first_kafka_timestamp"),
            "last_processed_at": summary.get("last_processed_at"),
        }
        self.report.latency_ms = {
            **_quantiles(summary.get("total_ms")),
            "max": _rounded(_number(summary.get("total_max_ms"))),
            "bronze_to_silver": {
                **_quantiles(summary.get("bronze_silver_ms")),
                "max": _rounded(_number(summary.get("bronze_silver_max_ms"))),
            },
        }
        lag = _quantiles(summary.get("kafka_bronze_ms"))
        p95 = lag.get("p95")
        self.report.kafka_lag = {
            "source": "Bronze ingested_at - kafka_timestamp (time behind the producer)",
            **lag,
            "max": _rounded(_number(summary.get("kafka_bronze_max_ms"))),
            "records_behind_p95_estimate": (
                None if p95 is None else round(p95 / 1000 * self.plan.rate)
            ),
        }

    def execute(self) -> Report:
        """The whole run but the teardown."""
        if not self.start():
            return self.report
        producer = self.produce()
        self.finish_producer(producer)
        self.report.drained = self.drain()
        t0 = self._t0_wall or self.clock.now()
        start = t0 + timedelta(minutes=self.plan.discard)
        end = t0 + timedelta(minutes=self.plan.minutes)
        self.report.window = {"start": iso(start), "end": iso(end)}
        self.collect_batches(start, end)
        self.analyse(t0, start, end)
        start_s, end_s = self.plan.discard * 60, self.plan.minutes * 60
        self.report.resources = resources(self.samples, start_s, end_s)
        if self.plan.kind == "soak":
            self.report.soak = soak_summary(self.samples, self.plan.minutes)
        return self.report


# --------------------------------------------------------------------------------------------
# The simulated day (--day): the plan and its schedule.

#: The day's compose project.
DAY_PROJECT = "streamhouse-perf-day"
#: Minute (from the producer's start) at which the demo keys are made: by then there are sessions
#: for ``api keys demo`` to pick the holder with most of them. The API's samples start there.
KEYS_AT_MIN = 5.0
#: Minutes the day still needs "today" after the producer's: the drain, the backfill, the
#: reconciliation and the two nightly passes, which read today from the driver's clock.
MIDNIGHT_MARGIN_MIN = 60
#: Hours of Bronze the backfill after the day looks back on: the whole day.
DAY_BACKFILL_HOURS = 4
#: The API inside the project's network, and the paths a sample loads: the records of the biggest
#: Silver table and the sessions (first page, no ``since``, the default size).
API_URL = "http://api:8000"
LOAD_PATHS: tuple[str, ...] = ("/me/data?type=meter_values", "/me/sessions")
#: The holder's key: its file in the script's temporary directory, and where the load's container
#: sees it, read-only.
KEY_FILE = "holder.key"
KEY_MOUNT = "/run/secrets/holder_key"
#: The API's limit per key (120 a minute, bursts of 30) would answer the load with 429s.
API_RATE_LIMITS: tuple[tuple[str, str], ...] = (
    ("STREAMHOUSE_API_RATE_LIMIT_PER_MINUTE", "60000"),
    ("STREAMHOUSE_API_RATE_LIMIT_BURST", "1000"),
)
#: The worker and the driver: the two the memory rule judges.
WORKER = "spark-worker"
DRIVER = "streaming"
#: The day's long-running services: a restart of any of them leaves the memory verdict invalid.
DAY_SERVICES: tuple[str, ...] = (*SERVICES, "api")
#: Services whose limit the measuring override copies into ``memswap_limit``: none of them can
#: use swap. The worker's is its measuring limit.
NO_SWAP: tuple[str, ...] = ("spark-master", WORKER, DRIVER, "api")
#: Bounds of the commands of a sample: the files of every table, and a burst beyond its
#: ``requests / rate`` seconds (its requests give up after 60 s).
FILES_TIMEOUT_S = 300
BURST_SLACK_S = 120
#: A pair of wall and monotonic times whose differences part by more than this is a clock step.
CLOCK_STEP_S = 1.0
#: How far (seconds) a merge's wait may begin from a pass and still be that pass's: more than a
#: few steps of the wall clock (about 7 s each here) and the time the call takes to reach the
#: driver.
PASS_TOLERANCE_S = 60


@dataclass(frozen=True, kw_only=True)
class DayPlan:
    """Everything a simulated day does, decided before it starts (minutes from the producer's)."""

    run_id: str
    project: str = DAY_PROJECT
    env_file: str
    network_file: str
    rate: float = 500
    minutes: float = 190
    compact_every: float = 60
    load_every: float = 5
    load_requests: int = 100
    load_rate: float = 10
    seed: int = 42
    bucket: str = "lakehouse"
    faults: str = DEFAULT_FAULTS
    sample_s: float = 60
    worker_memory: str = "4.5G"
    #: The ``producer_id`` header the reconciliation looks for: compose's producer sets no other.
    producer_id: str = DEFAULT_PRODUCER_ID

    def perf_plan(self) -> PerfPlan:
        """The day as the measured run of :class:`PerfRun`: the whole run is the window."""
        return PerfPlan(
            kind="day",
            run_id=self.run_id,
            rate=self.rate,
            minutes=self.minutes,
            discard=0,
            project=self.project,
            env_file=self.env_file,
            network_file=self.network_file,
            bucket=self.bucket,
            faults=self.faults,
            seed=self.seed,
            sample_s=self.sample_s,
        )


#: Order of the steps that fall on the same minute.
_STEP_ORDER = {"keys": 0, "sample": 1, "compact": 2}


def day_schedule(plan: DayPlan) -> list[tuple[float, str]]:
    """The timed steps of the day, ``(minute, step)``, in the order they run.

    ``keys`` at :data:`KEYS_AT_MIN`; a ``sample`` every ``load_every`` minutes from the first
    multiple at which the key exists; a ``compact`` every ``compact_every`` minutes. On the same
    minute the sample goes first: the last one before the pass, on the most files.
    """
    steps: list[tuple[float, str]] = []
    if plan.minutes >= KEYS_AT_MIN:
        steps.append((KEYS_AT_MIN, "keys"))
    first = math.ceil(KEYS_AT_MIN / plan.load_every)
    last = math.floor(plan.minutes / plan.load_every)
    steps += [(k * plan.load_every, "sample") for k in range(first, last + 1)]
    passes = math.floor(plan.minutes / plan.compact_every)
    steps += [(k * plan.compact_every, "compact") for k in range(1, passes + 1)]
    return sorted(steps, key=lambda step: (step[0], _STEP_ORDER[step[1]]))


def crosses_midnight(start: datetime, minutes: float) -> bool:
    """Whether ``minutes`` from ``start`` end on another UTC date: "today" would change."""
    begin = start.astimezone(UTC)
    return (begin + timedelta(minutes=minutes)).date() != begin.date()


# --------------------------------------------------------------------------------------------
# The simulated day: the compose override and the limits.


def compose_limits(config: Mapping[str, Any]) -> dict[str, str]:
    """The memory limit (``deploy.resources.limits.memory``) of each service that has one.

    ``config`` is what ``docker compose config --format json`` prints; the limits stay as compose
    writes them (in bytes).
    """
    limits: dict[str, str] = {}
    for name, service in (config.get("services") or {}).items():
        deploy = (service or {}).get("deploy") or {}
        memory = ((deploy.get("resources") or {}).get("limits") or {}).get("memory")
        if memory is not None:
            limits[str(name)] = str(memory)
    return limits


_MEMORY_SIZE = re.compile(r"\s*(\d+(?:\.\d+)?)\s*([kmgt]?)(?:i?b)?\s*", re.IGNORECASE)
_MULTIPLIERS = {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3, "t": 1024**4}


def limit_mib(text: str) -> float:
    """A memory size as compose takes it (``"3.5G"``, ``"768M"``, or bytes alone, as ``docker
    compose config`` writes it) in MiB; binary multiples, as compose reads them."""
    match = _MEMORY_SIZE.fullmatch(text)
    if match is None:
        raise ValueError(f"not a memory size: {text!r}")
    return float(match.group(1)) * _MULTIPLIERS[match.group(2).lower()] / 1024**2


def day_override(project: str, limits: Mapping[str, str], *, worker_memory: str = "4.5G") -> str:
    """The day's extra compose file (in place of :func:`network_override`).

    - The default network named after the project, as :func:`network_override` names it.
    - The API's limit per key lifted (:data:`API_RATE_LIMITS`): 120 a minute with bursts of 30
      would answer the load with 429s.
    - The measuring override of the memory: ``spark-worker`` limited to ``worker_memory`` instead
      of its own limit, and ``memswap_limit`` equal to the limit in each of :data:`NO_SWAP`, read
      from ``limits`` (what ``docker compose config`` says, never copied by hand): no container
      with a limit can use swap, so one that would lean on it shows an OOM instead of a slower
      day. The JVM heaps and DuckDB's memory are set by their own settings, not by the
      container's limit.

    No other service changes. ``ValueError`` if ``limits`` lacks one of :data:`NO_SWAP` but the
    worker.
    """
    missing = [service for service in NO_SWAP if service != WORKER and service not in limits]
    if missing:
        raise ValueError(f"the compose configuration has no memory limit for {', '.join(missing)}")
    lines = [network_override(project).rstrip("\n"), "services:"]
    for service in NO_SWAP:
        swap = worker_memory if service == WORKER else limits[service]
        lines.append(f"  {service}:")
        if service == WORKER:
            lines += ["    deploy:", "      resources:", "        limits:"]
            lines.append(f"          memory: {json.dumps(worker_memory)}")
        lines.append(f"    memswap_limit: {json.dumps(swap)}")
        if service == "api":
            lines.append("    environment:")
            lines += [f"      {name}: {json.dumps(value)}" for name, value in API_RATE_LIMITS]
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------------------------
# The simulated day: the commands and the code of its one-off containers.

#: The load, in a one-off container of the application image on the project's network, with the
#: standard library alone. ``argv`` is ``key_file base_url path requests rate``: it starts
#: ``requests`` GETs at a fixed ``rate`` a second, each in its own thread (none waits for the one
#: before), with the key of ``key_file`` as a bearer token, times each with the monotonic clock
#: and prints one JSON object: the path, every latency in ms and the count of each answer (``200``,
#: ``503:<error>`` for a 503 with the API's error body, the status otherwise, ``error:<class>``
#: without an answer). Every request leaves its answer, also when reading a 503's body fails.
#: The key is never printed.
LOAD_CODE = """\
import json, sys, threading, time, urllib.error, urllib.request
key_file, base_url, path, requests, rate = sys.argv[1:6]
with open(key_file, encoding="utf-8") as handle:
    key = handle.read().strip()
requests, rate = int(requests), float(rate)
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
results = [("error:no_answer", None)] * requests


def get(index):
    request = urllib.request.Request(base_url + path, headers={"Authorization": "Bearer " + key})
    start = time.perf_counter()
    status = "error:no_answer"
    try:
        with opener.open(request, timeout=60) as response:
            response.read()
            status = str(response.status)
    except urllib.error.HTTPError as error:
        status = str(error.code)
        if error.code == 503:
            try:
                status += ":" + json.loads(error.read())["error"]
            except Exception:
                pass
    except Exception as error:
        status = "error:" + type(error).__name__
    finally:
        results[index] = (status, (time.perf_counter() - start) * 1000)


threads = []
begin = time.perf_counter()
for index in range(requests):
    delay = begin + index / rate - time.perf_counter()
    if delay > 0:
        time.sleep(delay)
    thread = threading.Thread(target=get, args=(index,))
    thread.start()
    threads.append(thread)
for thread in threads:
    thread.join()
statuses = {}
for status, _ in results:
    statuses[status] = statuses.get(status, 0) + 1
latencies = [round(ms, 1) for _, ms in results if ms is not None]
print(json.dumps({"path": path, "latencies_ms": latencies, "statuses": statuses}))
"""

#: In a one-off container of the Spark image, like :data:`ANALYSIS_CODE`: ``argv[1]`` is today
#: (ISO, UTC). For each table it prints the live files (``count(DISTINCT filename)`` of
#: ``delta_scan(…, filename = true)``) of the partitions ``compact`` works on
#: (``recent_partitions``): the files a read of today pays for, not the ones a ``MERGE`` or a
#: pass leave behind until the ``VACUUM``. ``recent_partitions`` lives with the maintenance
#: operations, which import PySpark: it comes from Spark's own distribution, as the image's
#: entrypoint puts it on the path. It prints ``{"files": {table: live files}, "errors": {table:
#: why}}``: a table that cannot be read is ``null`` in ``files`` and says why in ``errors``.
FILES_CODE = """\
import glob, json, sys
sys.path[:0] = [
    "/opt/spark/python/lib/pyspark.zip", *glob.glob("/opt/spark/python/lib/py4j-*-src.zip")
]
from datetime import date
from streamhouse.config import S3Settings, StreamingSettings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import KNOWN_TABLES, table_uri
from streamhouse.streaming.maintenance import recent_partitions
streaming, s3 = StreamingSettings(), S3Settings()
today = date.fromisoformat(sys.argv[1])
con = duck.connect(s3)
files, errors = {}, {}
for spec in KNOWN_TABLES:
    uri = duck.delta_uri(table_uri(streaming, spec))
    sql = (
        f"SELECT count(DISTINCT filename) FROM delta_scan('{uri}', filename = true) "
        f"WHERE {recent_partitions(spec, today)}"
    )
    try:
        files[spec.name] = con.execute(sql).fetchone()[0]
    except Exception as error:
        first = (str(error).splitlines() or [""])[0][:300]
        files[spec.name] = None
        errors[spec.name] = f"{type(error).__name__}: {first}"
print(json.dumps({"files": files, "errors": errors}))
"""


def config_command(target: StackTarget) -> list[str]:
    """The project's configuration as compose resolves it, the API's profile included."""
    return [*compose(target, "serving"), "config", "--format", "json"]


def keys_command(target: StackTarget) -> list[str]:
    """``api keys demo`` in a one-off container of the API's service, with its settings.

    It prints a holder's, a third party's and an operator's key on stdout and nowhere else; its
    stderr is a note without keys.
    """
    return [*compose(target, "serving"), "run", "--rm", "-T", "--no-deps", "api", "api", "keys",
            "demo"]  # fmt: skip


def sockets_command(target: StackTarget) -> list[str]:
    """The sockets of the API's container (:func:`store_sockets` reads them)."""
    return [*compose(target, "serving"), "exec", "-T", "api", "cat", "/proc/net/tcp",
            "/proc/net/tcp6"]  # fmt: skip


def files_command(target: StackTarget, today: str) -> list[str]:
    """:data:`FILES_CODE` for ``today`` (ISO) in a one-off container of the Spark image."""
    return spark_python_command(target, FILES_CODE, today)


def running_containers_command(target: StackTarget) -> list[str]:
    """Every running container of the project, its one-off ones (the producer) included.

    ``docker compose ps`` lists the containers of ``run`` only with ``--all``, which lists the
    stopped ones too.
    """
    return ["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={target.project}"]


def load_command(plan: DayPlan, image: str, key_file: Path, path: str, user: str) -> list[str]:
    """One burst of :data:`LOAD_CODE` in a one-off container of ``image`` on the project's network.

    The key's 0600 file is mounted read-only and read as ``user`` (the script's ``uid:gid``): the
    key itself is in no argv.
    """
    return [
        "docker", "run", "--rm", "--network", plan.project, "--user", user,
        "-v", f"{key_file}:{KEY_MOUNT}:ro", "--entrypoint", "python", image,
        "-c", LOAD_CODE, KEY_MOUNT, API_URL, path, str(plan.load_requests), f"{plan.load_rate:g}",
    ]  # fmt: skip


def restart_count_command(container_id: str) -> list[str]:
    """How many times docker restarted a container (its restart policy)."""
    return ["docker", "inspect", "--format", "{{.RestartCount}}", container_id]


# --------------------------------------------------------------------------------------------
# The simulated day: parsing what its commands answer.


def holder_key(stdout: str) -> str:
    """The key of the ``holder <key>`` line of ``api keys demo``.

    ``ValueError`` without one, and the message never repeats the output: it holds other keys.
    """
    for line in stdout.splitlines():
        role, _, key = line.strip().partition(" ")
        if role == "holder" and key.strip():
            return key.strip()
    raise ValueError("api keys demo printed no holder key")


def load_summary(raw: Mapping[str, Any]) -> dict[str, Any]:
    """A burst of :data:`LOAD_CODE`: the percentiles of every request's latency and the answers.

    ``ok`` are the 200s, ``busy`` and ``unavailable`` the 503s of the API's two errors, ``other``
    the rest (another status, or no answer).
    """
    latencies = [float(value) for value in raw.get("latencies_ms") or []]
    statuses = {str(status): int(count) for status, count in (raw.get("statuses") or {}).items()}
    ok = statuses.pop("200", 0)
    busy = statuses.pop("503:busy", 0)
    unavailable = statuses.pop("503:lakehouse_unavailable", 0)
    return {
        "p50_ms": _rounded(percentile(latencies, 0.5), 1),
        "p95_ms": _rounded(percentile(latencies, 0.95), 1),
        "max_ms": _rounded(max(latencies), 1) if latencies else None,
        "ok": ok,
        "busy": busy,
        "unavailable": unavailable,
        "other": sum(statuses.values()),
    }


#: The TCP states of ``/proc/net/tcp`` that :func:`store_sockets` counts.
_TCP_STATES = {"01": "established", "06": "time_wait"}


def store_sockets(proc_net_tcp: str, port: int = 8333) -> dict[str, int]:
    """The sockets to remote ``port`` (the object store's) in ``/proc/net/tcp`` and ``tcp6``, by
    state: the API's connections to the store when the sample was taken."""
    counts = dict.fromkeys(_TCP_STATES.values(), 0)
    for line in proc_net_tcp.splitlines():
        fields = line.split()
        if len(fields) < 4 or ":" not in fields[2]:
            continue
        try:
            remote = int(fields[2].rpartition(":")[2], 16)
        except ValueError:
            continue
        state = _TCP_STATES.get(fields[3])
        if remote == port and state is not None:
            counts[state] += 1
    return counts


def clock_steps(
    samples: Sequence[tuple[float, float]], threshold_s: float = CLOCK_STEP_S
) -> list[dict[str, float]]:
    """The steps of the wall clock in ``(wall, monotonic)`` pairs of :class:`ClockSampler`.

    Each pair after another whose wall time moved more than ``threshold_s`` apart from the
    monotonic one: ``at_s`` (monotonic seconds from the first pair) and ``step_s`` (signed:
    negative when the wall clock went back).
    """
    if not samples:
        return []
    origin = samples[0][1]
    steps: list[dict[str, float]] = []
    for (wall_0, mono_0), (wall_1, mono_1) in itertools.pairwise(samples):
        step = (wall_1 - wall_0) - (mono_1 - mono_0)
        if abs(step) > threshold_s:
            steps.append({"at_s": round(mono_1 - origin, 3), "step_s": round(step, 3)})
    return steps


def clock_summary(steps: Sequence[Mapping[str, float]], minutes: float) -> dict[str, Any]:
    """How the wall clock stepped while the day ran (``at_s`` from the producer's start).

    Every step counts in ``steps_back`` and ``steps_forward``; ``max_back_s`` and
    ``max_forward_s`` are the largest of each, in seconds (positive). ``minutes_with_step`` lists
    the producer's minutes, from 0 to ``minutes``, with a step: those whose end-to-end latency
    (a difference of wall times) may be off by it.
    """
    back = [-step["step_s"] for step in steps if step["step_s"] < 0]
    forward = [step["step_s"] for step in steps if step["step_s"] > 0]
    return {
        "steps_back": len(back),
        "steps_forward": len(forward),
        "max_back_s": round(max(back), 3) if back else None,
        "max_forward_s": round(max(forward), 3) if forward else None,
        "minutes_with_step": sorted(
            {int(step["at_s"] // 60) for step in steps if 0 <= step["at_s"] < minutes * 60}
        ),
    }


def _one_off(container: str) -> bool:
    """A container of ``compose run``: ``<project>-<service>-run-<hex>``."""
    return re.search(r"-run-[0-9a-f]+$", container) is not None


def day_containers(output: str, project: str) -> dict[str, tuple[str, Usage]]:
    """``docker stats`` by service: each one's container name and its usage.

    A one-off container stands for its service only when no long-running one of it runs: the
    producer does; a one-off of the Spark image never stands for the driver.
    """
    chosen: dict[str, tuple[str, Usage]] = {}
    for row in json_lines(output):
        name = str(row.get("Name", ""))
        service = service_of(name, project)
        if service is None or (service in chosen and _one_off(name)):
            continue
        chosen[service] = (
            name,
            Usage(
                parse_memory_mib(str(row.get("MemUsage", ""))),
                parse_cpu_percent(str(row.get("CPUPerc", ""))),
            ),
        )
    return chosen


class PassWindow(NamedTuple):
    """When a pass ran, in wall time: from its request to the driver's ``duration_ms`` later."""

    minute: float
    start: datetime
    end: datetime


def _timestamp(value: Any) -> datetime | None:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def batch_in_pass(batch: Batch, windows: Sequence[PassWindow]) -> bool:
    """Whether ``batch`` ran while a pass ran: its interval (from its end less its duration to its
    end, in wall time) overlaps one of ``windows``."""
    began = batch.at - timedelta(milliseconds=batch.duration_ms)
    return any(began <= window.end and batch.at >= window.start for window in windows)


def minutes_with_pass(
    per_minute: Sequence[Mapping[str, Any]], passes: Sequence[tuple[float, float]]
) -> set[int]:
    """The minutes of the end-to-end series whose events were in flight while a pass ran.

    A minute's events go from its start to its end plus its p95 end to end (``total_p95_ms``;
    nothing when it has none); ``passes`` are ``(start, end)`` in seconds from the producer's
    start. A minute counts when that interval overlaps one of them.
    """
    found: set[int] = set()
    for row in per_minute:
        minute = int(row.get("minute", -1))
        lo = minute * 60.0
        hi = lo + 60 + (_number(row.get("total_p95_ms")) or 0.0) / 1000
        if any(lo <= end and hi >= start for start, end in passes):
            found.add(minute)
    return found


def _pass_of(moment: datetime, windows: Sequence[PassWindow]) -> float | None:
    """The minute of the pass ``moment`` falls in, or the nearest within
    :data:`PASS_TOLERANCE_S`; ``None`` if none is that near."""
    best: tuple[float, float] | None = None
    for window in windows:
        if window.start <= moment <= window.end:
            distance = 0.0
        else:
            distance = min(
                abs((moment - window.start).total_seconds()),
                abs((moment - window.end).total_seconds()),
            )
        if best is None or distance < best[0]:
            best = (distance, window.minute)
    return best[1] if best is not None and best[0] <= PASS_TOLERANCE_S else None


def driver_events(
    lines: Sequence[Mapping[str, Any]], passes: Sequence[PassWindow]
) -> dict[str, Any]:
    """The driver's ``merge_waited_for_compaction``, ``merge_conflict_retry`` and ``query_failed``.

    Each wait goes with the pass it began in (its time less its ``waited_ms``: it is logged when
    the pass lets the lock go); the summary names the longest wait and its pass, to compare with
    the health window of 15 s.
    """
    waits: list[dict[str, Any]] = []
    retries: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    for line in lines:
        event = line.get("event")
        if event == "merge_waited_for_compaction":
            waited = _integer(line.get("waited_ms"))
            at = _timestamp(line.get("timestamp"))
            began = None if at is None else at - timedelta(milliseconds=waited or 0)
            waits.append(
                {
                    "timestamp": line.get("timestamp"),
                    "batch_id": line.get("batch_id"),
                    "waited_ms": waited,
                    "pass_minute": None if began is None else _pass_of(began, passes),
                }
            )
        elif event == "merge_conflict_retry":
            retries.append(
                {key: line.get(key) for key in ("timestamp", "batch_id", "attempt", "error")}
            )
        elif event == "query_failed":
            failed.append({key: line.get(key) for key in ("timestamp", "query", "error")})
    longest = max(
        waits, key=lambda wait: -1 if wait["waited_ms"] is None else wait["waited_ms"], default=None
    )
    return {
        "merge_waited_for_compaction": {
            "count": len(waits),
            "max_waited_ms": None if longest is None else longest["waited_ms"],
            "max_pass_minute": None if longest is None else longest["pass_minute"],
            "lines": waits,
        },
        "merge_conflict_retry": {"count": len(retries), "lines": retries},
        "query_failed": {"count": len(failed), "lines": failed},
    }


def hourly_batches(
    found: Sequence[Batch], query: str, t0: datetime, minutes: float
) -> list[dict[str, Any]]:
    """The batches with input rows of ``query`` that ended in each hour of the producer's run:
    their count and their median and p95 durations in ms."""
    end = t0 + timedelta(minutes=minutes)
    hours: list[dict[str, Any]] = []
    for hour in range(math.ceil(minutes / 60)):
        start = t0 + timedelta(hours=hour)
        stop = min(start + timedelta(hours=1), end)
        durations = [
            float(b.duration_ms)
            for b in found
            if b.query == query and b.input_rows > 0 and start <= b.at < stop
        ]
        hours.append(
            {
                "hour": hour,
                "count": len(durations),
                "median_ms": _rounded(percentile(durations, 0.5)),
                "p95_ms": _rounded(percentile(durations, 0.95)),
            }
        )
    return hours


# --------------------------------------------------------------------------------------------
# The simulated day: the memory and its rule, written before measuring.

#: The queries with stateful operators: their state is R.
STATEFUL_QUERIES: tuple[str, ...] = ("silver", "cp_metrics_1m", "site_power_15m")
#: The peak that sizes a limit is the one from this minute on (the watermark of 1 h has filled the
#: state by then); the slope that tells a plateau, the one from this minute on.
PEAK_FROM_MIN = 60
SLOPE_FROM_MIN = 90
#: A plateau: a slope of at most this, in MiB a minute.
PLATEAU_MIB_PER_MIN = 1.0
#: The proposed limit: this margin over the peak, rounded up to a multiple of :data:`ROUND_MIB`.
MEMORY_MARGIN = 1.25
ROUND_MIB = 64
#: Minutes of the memory of each service in the summary and its table.
MEMORY_MARKS: tuple[int, ...] = (0, 15, 30, 60, 90, 120, 150, 190)


def ceil64(mib: float) -> int:
    """``mib`` rounded up to a multiple of :data:`ROUND_MIB`."""
    return ROUND_MIB * math.ceil(mib / ROUND_MIB)


def _column(rows: Sequence[Sequence[float | None]], index: int) -> list[float]:
    values: list[float] = []
    for row in rows:
        value = row[index] if len(row) > index else None
        if value is not None:
            values.append(value)
    return values


def _whole(value: float | None) -> int | None:
    return None if value is None else int(value)


def _peak_drops(rows: Sequence[Sequence[float | None]]) -> int:
    """How many times the cgroup's peak fell from one sample to the next.

    ``memory.peak`` never falls within one cgroup: a fall is a new one, the container restarted
    (an OOM of its main process, say) with its counters back at zero.
    """
    peaks = _column(rows, 3)
    return sum(1 for before, after in itertools.pairwise(peaks) if after < before)


def _service_memory(rows: Sequence[Sequence[float | None]], minutes: float) -> dict[str, Any]:
    kept = [row for row in rows if row and row[0] is not None and row[0] >= 0]
    usage: list[tuple[float, float]] = []
    for row in kept:
        moment, used = row[0], row[1] if len(row) > 1 else None
        if moment is not None and used is not None:
            usage.append((moment / 60, used))
    after = [used for minute, used in usage if PEAK_FROM_MIN <= minute <= minutes]
    late = [(minute, used) for minute, used in usage if SLOPE_FROM_MIN <= minute <= minutes]
    return {
        "peak_mib": _rounded(max((used for _, used in usage), default=None), 1),
        "peak_after_60_mib": _rounded(max(after, default=None), 1),
        "cgroup_peak_mib": _rounded(max(_column(kept, 3), default=None), 1),
        "anon_peak_mib": _rounded(max(_column(kept, 2), default=None), 1),
        "slope_90_mib_per_min": _rounded(slope(late), 2),
        "max_events": _whole(max(_column(kept, 5), default=None)),
        "oom_kills": _whole(max(_column(kept, 6), default=None)),
        "peak_drops": _peak_drops(rows),
        "swap_peak_mib": _rounded(max(_column(kept, 4), default=None), 1),
        "at_minutes_mib": {
            str(mark): _rounded(_nearest(usage, mark), 1) if usage else None
            for mark in MEMORY_MARKS
            if mark <= minutes
        },
    }


def _state_entry(points: Sequence[tuple[int, float]], minutes: float) -> dict[str, Any]:
    late = [(float(minute), mib) for minute, mib in points if SLOPE_FROM_MIN <= minute <= minutes]
    return {
        "per_minute_mib": [[minute, round(mib, 1)] for minute, mib in points],
        "peak_mib": _rounded(max((mib for _, mib in points), default=None), 1),
        "slope_90_mib_per_min": _rounded(slope(late), 2),
    }


def _state_memory(batches: Sequence[Batch], minutes: float, t0: datetime) -> dict[str, Any]:
    last: dict[str, dict[int, float]] = {query: {} for query in STATEFUL_QUERIES}
    for batch in batches:
        mib = batch.state_mib
        if batch.query not in last or mib is None:
            continue
        minute = math.floor((batch.at - t0).total_seconds() / 60)
        if 0 <= minute <= minutes:
            last[batch.query][minute] = mib
    state = {query: _state_entry(sorted(points.items()), minutes) for query, points in last.items()}
    seen: set[int] = set()
    for points in last.values():
        seen.update(points)
    known: dict[str, float] = {}
    total: list[tuple[int, float]] = []
    for minute in sorted(seen):
        for query, points in last.items():
            if minute in points:
                known[query] = points[minute]
        total.append((minute, sum(known.values())))
    state["total"] = _state_entry(total, minutes)
    return state


def memory_summary(
    series: Mapping[str, Sequence[Sequence[float | None]]],
    batches: Sequence[Batch],
    minutes: float,
    t0: datetime,
) -> dict[str, Any]:
    """The memory of the day by service and by stateful query; minute 0 is the producer's start.

    ``services``: from each service's rows (``[t_s, usage, anon, peak, swap, max events, oom
    kills, file, cpu]``, the samples before the producer left out), ``peak_mib`` of ``docker
    stats`` and ``peak_after_60_mib`` (over minutes [60, ``minutes``]), the cgroup's own peak and
    the anonymous memory's, ``slope_90_mib_per_min`` (least squares of ``docker stats`` over
    minutes [90, ``minutes``]), the ``max`` events, the OOM kills (counters since the container
    started), ``peak_drops`` (falls of the cgroup's peak over every sample: restarts), the
    swap's peak, and the memory at each of :data:`MEMORY_MARKS` (the nearest sample within
    :data:`NEAREST_MINUTES`).

    ``state_mib``: for each of :data:`STATEFUL_QUERIES` and their ``total`` (R), the last
    ``state_memory_bytes`` of each minute in the driver's progress lines (``t0``: the producer's
    start in wall time), its peak and its slope over minutes [90, ``minutes``]. The total carries
    each query's last value into the minutes where it logged none.
    """
    return {
        "services": {
            service: _service_memory(rows, minutes) for service, rows in sorted(series.items())
        },
        "state_mib": _state_memory(batches, minutes, t0),
    }


#: The rule, as it goes to the report next to its verdict.
def _memory_rule() -> dict[str, Any]:
    return {
        "stateful_queries": list(STATEFUL_QUERIES),
        "peak_from_min": PEAK_FROM_MIN,
        "slope_from_min": SLOPE_FROM_MIN,
        "plateau_mib_per_min": PLATEAU_MIB_PER_MIN,
        "memory_margin": MEMORY_MARGIN,
        "round_mib": ROUND_MIB,
    }


def memory_verdict(
    summary: Mapping[str, Any],
    limits: Mapping[str, str],
    *,
    restarts: Mapping[str, int | None] | None = None,
) -> dict[str, Any]:
    """The memory rule, written before measuring, over :func:`memory_summary`.

    - Plateau: the slope of ``docker stats`` over minutes [90, 190] is at most
      :data:`PLATEAU_MIB_PER_MIN` for the worker (W) and for the driver (D).
    - Proposed limit of each service: ``ceil64(MEMORY_MARGIN x peak over [60, 190])``, and never
      under today's limit when it has one (``limits``: what ``docker compose config`` gives). It
      is the rule for the worker and the driver, information for the rest.
    - Without a plateau, ``stop`` says where the growth is. The state lives in the executors, in
      the worker, so it is weighed against W alone: ``state`` when the slope of R (the state of
      the stateful queries) is at least half the worker's, ``not_state`` otherwise, and
      ``not_state`` too when W holds and only D grows.
    - ``invalid`` instead, when a container was OOM-killed or restarted (any service of
      ``restarts``, or a cgroup whose peak fell: ``peak_drops``), or a slope could not be
      measured (a run shorter than the window).
    - ``worker_over_production_limit``: the worker's cgroup went past today's limit at some
      point (its ``memory.peak``, page cache included): the measuring override acted, and the
      day's streaming had more memory than production has.

    The verdict goes to the report; it never changes the exit code.
    """
    services: Mapping[str, Any] = summary.get("services") or {}
    worker = services.get(WORKER) or {}
    driver = services.get(DRIVER) or {}
    total = (summary.get("state_mib") or {}).get("total") or {}
    w_slope, d_slope = worker.get("slope_90_mib_per_min"), driver.get("slope_90_mib_per_min")
    r_slope = total.get("slope_90_mib_per_min")
    plateau = (
        w_slope is not None
        and d_slope is not None
        and w_slope <= PLATEAU_MIB_PER_MIN
        and d_slope <= PLATEAU_MIB_PER_MIN
    )
    proposed: dict[str, int] = {}
    for name, stats in services.items():
        peak = stats.get("peak_after_60_mib")
        if peak is None:
            continue
        wanted = ceil64(MEMORY_MARGIN * peak)
        current = limits.get(name)
        proposed[name] = wanted if current is None else max(wanted, math.ceil(limit_mib(current)))
    production = limit_mib(limits[WORKER]) if WORKER in limits else None
    peaks = [p for p in (worker.get("cgroup_peak_mib"), worker.get("peak_mib")) if p is not None]
    over = production is not None and bool(peaks) and max(peaks) > production
    broken = (
        any((stats.get("oom_kills") or 0) > 0 for stats in services.values())
        or any((stats.get("peak_drops") or 0) > 0 for stats in services.values())
        or any((count or 0) > 0 for count in (restarts or {}).values())
    )
    stop: str | None
    if broken or w_slope is None or d_slope is None:
        stop = "invalid"
    elif plateau:
        stop = None
    elif w_slope <= PLATEAU_MIB_PER_MIN:
        stop = "not_state"  # only the driver grows, and the state is not there
    elif r_slope is None:
        stop = "invalid"
    else:
        stop = "state" if r_slope >= w_slope / 2 else "not_state"
    return {
        "plateau": plateau,
        "proposed_limits_mib": proposed,
        "worker_over_production_limit": over,
        "stop": stop,
        "rule": _memory_rule(),
    }


# --------------------------------------------------------------------------------------------
# The simulated day: the night, the report and the run.


def _json_object(text: str) -> dict[str, Any] | None:
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _last_json_object(text: str) -> dict[str, Any] | None:
    """The last line of ``text`` that is a JSON object: ``compose run`` may print before it."""
    documents = json_lines(text)
    return documents[-1] if documents else None


def nightly_optimize(run: StackRun) -> list[dict[str, Any]]:
    """The night's baseline: two ``optimize`` in a row, as the 02:30 run does (Z-order of every
    partition).

    Each: the driver's ``duration_ms`` (monotonic) and the files added and removed per table. One
    that does not answer 200 is a failure of the run.
    """
    passes: list[dict[str, Any]] = []
    for index in (1, 2):
        run.log(f"nightly optimize {index} of 2")
        done = run.run(control_command(run.target, "optimize"), run.timeouts.operation)
        answer = _json_object(done.stdout) if done.code == 0 else None
        if answer is None:
            run.fail(f"nightly optimize {index} of 2 failed: {tail(done.stderr)}")
            passes.append({"duration_ms": None, "tables": {}, "error": tail(done.stderr)})
            continue
        passes.append(
            {"duration_ms": answer.get("duration_ms"), "tables": answer.get("result") or {}}
        )
    return passes


#: Keys of the day's report, always all of them.
DAY_REPORT_KEYS: tuple[str, ...] = (
    "kind",
    "run_id",
    "rate",
    "minutes",
    "project",
    "started_at",
    "window",
    "producer",
    "drained",
    "compactions",
    "samples",
    "silver",
    "latency_ms",
    "kafka_lag",
    "per_minute",
    "batches",
    "sessions_hourly",
    "driver_events",
    "backfill",
    "reconciliation",
    "nightly_optimize",
    "memory",
    "resources",
    "restarts",
    "clock",
    "raw_files",
    "failures",
    "finished_at",
    "ok",
)


@dataclass
class DayReport(Report):
    """The report of a simulated day; :meth:`to_dict` has exactly :data:`DAY_REPORT_KEYS`."""

    compactions: list[dict[str, Any]] = field(default_factory=list)
    samples: list[dict[str, Any]] = field(default_factory=list)
    sessions_hourly: list[dict[str, Any]] = field(default_factory=list)
    driver_events: dict[str, Any] = field(default_factory=dict)
    backfill: dict[str, Any] = field(default_factory=dict)
    reconciliation: dict[str, Any] = field(default_factory=dict)
    nightly_optimize: list[dict[str, Any]] = field(default_factory=list)
    memory: dict[str, Any] = field(default_factory=dict)
    restarts: dict[str, int | None] = field(default_factory=dict)
    clock: dict[str, Any] = field(default_factory=dict)
    #: The files next to the report with what it only summarises, by what they hold.
    raw_files: dict[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        """The day passed: the producer delivered everything, the pipeline drained, the strict
        reconciliation found nothing missing or duplicated, the driver and the worker never
        restarted, no query failed, and every pass and both nightly passes answered 200. Each of
        those records a failure when it does not hold. The memory verdict is information only."""
        reconciled = (
            self.reconciliation.get("ok") is True and self.reconciliation.get("pending_late") == 0
        )
        return self.drained and not self.failures and reconciled

    def to_dict(self) -> dict[str, Any]:
        values = {key: getattr(self, key) for key in DAY_REPORT_KEYS if key != "ok"}
        values["ok"] = self.ok
        return {key: values[key] for key in DAY_REPORT_KEYS}


class ClockSampling(Protocol):
    """What the day needs of :class:`ClockSampler`."""

    def start(self) -> None: ...

    def stop(self) -> list[tuple[float, float]]: ...


class _Pass:
    """A ``compact`` running in a thread of its own, so the day keeps sampling meanwhile."""

    def __init__(self, record: dict[str, Any], work: Callable[[], Completed]) -> None:
        self.record = record
        self.done: Completed | None = None
        #: What the call raised instead of answering, as ``repr``.
        self.error: str | None = None
        self._work = work
        self._thread = threading.Thread(
            target=self._run, name=f"compact-{record['minute']:g}", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        try:
            self.done = self._work()
        except Exception as error:
            self.error = repr(error)

    @property
    def running(self) -> bool:
        return self._thread.is_alive()

    def join(self) -> None:
        self._thread.join()


class DayRun(PerfRun):
    """One simulated day of ``plan`` on its isolated project, the API included.

    ``key_dir`` is the script's temporary directory: the holder's key lives there, in a 0600
    file, until the run ends. ``clock_sampler`` pairs the wall clock with the monotonic one from
    the start to the end of the run.
    """

    name = "perf-day"
    profiles = ("serving",)

    def __init__(
        self,
        plan: DayPlan,
        runner: Runner,
        spawn: Spawner,
        clock: Clock,
        *,
        out_dir: Path,
        key_dir: Path,
        timeouts: PerfTimeouts | None = None,
        log: Callable[[str], None] | None = None,
        clock_sampler: ClockSampling | None = None,
    ) -> None:
        super().__init__(
            plan.perf_plan(), runner, spawn, clock, out_dir=out_dir, timeouts=timeouts, log=log
        )
        self.day = plan
        self.key_dir = key_dir
        self.clock_sampler = clock_sampler or ClockSampler()
        self.day_report = DayReport("day", plan.run_id, plan.rate, plan.minutes, 0, plan.project)
        self.report = self.day_report
        #: The project's memory limits (compose's own, before the override) and its app image.
        self.limits: dict[str, str] = {}
        self.app_image: str | None = None
        self.key_file: Path | None = None
        #: ``[monotonic, usage, anon, peak, swap, max events, oom kills, file, cpu]`` by service.
        self.memory_rows: dict[str, list[list[float | None]]] = {}
        #: The driver's progress lines, once its log is read.
        self.batches_found: list[Batch] = []
        self._pass: _Pass | None = None
        #: Next to the report: every burst of the load and every pair of the clock sampler.
        self.load_path = out_dir / f"{self.plan.name}.load.jsonl"
        self.clock_path = out_dir / f"{self.plan.name}.clock.json"
        self.day_report.raw_files = {
            "load": self.load_path.name,
            "clock": self.clock_path.name,
            "driver_log": f"{self.plan.name}.driver.log",
            "producer_log": f"{self.plan.name}.producer.log",
        }

    # -- the whole day ---------------------------------------------------------------------

    def execute_day(self) -> dict[str, Any]:
        """The whole day but the teardown; returns the report as it stands.

        The clock, the memory and the marks of the minutes are summed up in the ``finally``, so
        they reach the report also when the day stops with an exception (Ctrl-C, SIGTERM).
        """
        self.clock_sampler.start()
        self.load_path.write_text("", encoding="utf-8")
        try:
            if self.start():
                producer = self.produce()
                self.run_schedule(producer)
                self.finish_pass()
                self.finish_producer(producer)
                self.finish_day()
        finally:
            samples = self.clock_sampler.stop()
            self.forget_key()
            self.guarded("the clock", lambda: self.summarise_clock(samples))
            self.guarded("the memory", self.summarise_memory)
            self.guarded("the minutes with a pass", self.mark_minutes)
        return self.day_report.to_dict()

    def guarded(self, what: str, step: Callable[[], None]) -> None:
        """A step of the ``finally`` of the day: an error in it is a failure of the run, never a
        reason to lose the rest of the report or the exception already on its way out."""
        try:
            step()
        except Exception as error:
            self.fail(f"summing up {what} failed: {error!r}")

    def start(self) -> bool:
        """The limits and the override, a clean project, the infrastructure, the API, the driver
        and its warm-up."""
        if not self.write_override():
            return False
        self.run(down_command(self.plan, *self.profiles), self.timeouts.startup)
        if not self.start_infra() or not self.start_api() or not self.start_streaming():
            return False
        return self.warm_up()

    def write_override(self) -> bool:
        """Reads the limits of the project (the network file renamed only) and writes the day's
        override in its place."""
        network = Path(self.day.network_file)
        network.write_text(network_override(self.day.project), encoding="utf-8")
        done = self.run(config_command(self.plan))
        config = _json_object(done.stdout) if done.code == 0 else None
        if config is None:
            self.fail(f"compose config failed: {tail(done.stderr)}")
            return False
        image = ((config.get("services") or {}).get("api") or {}).get("image")
        if not isinstance(image, str) or not image:
            self.fail("the compose configuration names no image for api")
            return False
        self.limits = compose_limits(config)
        self.app_image = image
        try:
            override = day_override(
                self.day.project, self.limits, worker_memory=self.day.worker_memory
            )
        except ValueError as error:
            self.fail(str(error))
            return False
        network.write_text(override, encoding="utf-8")
        self.log(
            f"memory limits: {self.limits}; measuring with the worker at "
            f"{self.day.worker_memory} and no swap for {', '.join(NO_SWAP)}"
        )
        return True

    def start_api(self) -> bool:
        self.log("starting the API (serving profile) and its migration")
        done = self.run(up_api_command(self.plan), self.timeouts.startup)
        if done.code != 0:
            self.fail(f"starting the API failed: {tail(done.stderr)}")
            return False
        if not self.wait_until(self.api_ready, self.timeouts.startup, self.timeouts.poll):
            self.fail("the API did not become healthy")
            return False
        self.log("API healthy")
        return True

    def api_ready(self) -> bool:
        done = self.run(ps_command(self.plan, *self.profiles))
        if done.code != 0:
            return False
        try:
            states = parse_ps(done.stdout)
        except ValueError:
            return False
        return stack_ready(states, ("api",), ("api-migrate",))

    def run_schedule(self, producer: Background) -> None:
        """The timed steps of :func:`day_schedule` while the producer runs."""
        for minute, step in day_schedule(self.day):
            if not self.wait_for_minute(minute, producer):
                self.log(
                    f"the producer ended early: the steps from minute {minute:g} on are skipped"
                )
                return
            if step == "keys":
                self.make_keys()
            elif step == "sample":
                self.load_sample(minute)
            else:
                self.start_pass(minute)

    def wait_for_minute(self, minute: float, producer: Background) -> bool:
        """Until ``minute`` of the producer's run, sampling; ``False`` if the producer failed."""
        while (remaining := minute * 60 - self._elapsed()) > 0:
            self.collect_pass()
            if producer.poll() not in (None, 0):
                return False
            self.pause(min(self.timeouts.poll, remaining))
        return True

    # -- every minute ----------------------------------------------------------------------

    def sample(self) -> None:
        """``docker stats`` and the cgroup of every running container of the project, the
        producer included; a reading that fails is logged and left out."""
        listed = self.run(running_containers_command(self.plan), self.timeouts.sample)
        if listed.code != 0:
            self.log(f"docker ps failed at {self._elapsed():.0f} s: sample skipped")
            return
        containers = listed.stdout.split()
        if not containers:
            return
        done = self.run(stats_command(*containers), self.timeouts.sample)
        if done.code != 0:
            self.log(f"docker stats failed at {self._elapsed():.0f} s: sample skipped")
            return
        chosen = day_containers(done.stdout, self.plan.project)
        self.record_usage({service: usage for service, (_, usage) in chosen.items()})
        now = self.clock.monotonic()
        for service, (name, usage) in chosen.items():
            cgroup = self.read_cgroup(name)
            row: list[float | None] = [now, usage.memory_mib]
            if cgroup is None:
                row += [None] * 6
            else:
                row += [
                    cgroup.anon_mib,
                    cgroup.peak_mib,
                    cgroup.swap_mib,
                    cgroup.max_events,
                    cgroup.oom_kills,
                    cgroup.file_mib,
                ]
            row.append(usage.cpu_percent)
            self.memory_rows.setdefault(service, []).append(row)

    def read_cgroup(self, container: str) -> CgroupSample | None:
        done = self.run(cgroup_command(container), self.timeouts.sample)
        try:
            if done.code != 0:
                raise ValueError(tail(done.stderr))
            return parse_cgroup(done.stdout)
        except ValueError as error:
            self.log(f"cgroup of {container} failed at {self._elapsed():.0f} s: {error}")
            return None

    # -- the key and the API's samples -----------------------------------------------------

    def make_keys(self) -> None:
        """``api keys demo``, and the holder's key into a 0600 file of ``key_dir``.

        Nothing of the command's output reaches the log or the report: on a failure, its stderr,
        which carries no key.
        """
        self.log("making the demo keys")
        done = self.run(keys_command(self.plan), self.timeouts.startup)
        if done.code != 0:
            self.fail(f"api keys demo failed: {tail(done.stderr)}")
            return
        try:
            key = holder_key(done.stdout)
        except ValueError as error:
            self.fail(f"api keys demo: {error}")
            return
        path = self.key_dir / KEY_FILE
        path.unlink(missing_ok=True)
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(key)
        self.key_file = path
        self.log("the holder's key is in a 0600 file of the run's temporary directory")

    def forget_key(self) -> None:
        if self.key_file is not None:
            self.key_file.unlink(missing_ok=True)
            self.key_file = None

    def load_sample(self, minute: float) -> None:
        """The files of the recent partitions, then each path's burst, each followed by the API's
        sockets to the store; a part that fails is logged and left ``null``, and why a table
        could not be counted goes to ``files_errors``."""
        files, files_errors = self.count_files(minute)
        sample: dict[str, Any] = {
            "minute": minute,
            "at_s": round(self._elapsed(), 1),
            "files": files,
            "files_errors": files_errors,
            "load": None,
            "sockets": {},
        }
        key_file, image = self.key_file, self.app_image
        loads: dict[str, Any] = {}
        for path in LOAD_PATHS:
            if key_file is not None and image is not None:
                loads[path] = self.burst(minute, path, key_file, image)
            sample["sockets"][path] = self.sockets(minute)
        if loads:
            sample["load"] = loads
        self.day_report.samples.append(sample)

    def count_files(self, minute: float) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        """The live files of each table and why each ``null`` one could not be counted (all of
        them, under ``all``, when the command itself failed)."""
        today = self.clock.now().astimezone(UTC).date().isoformat()
        done = self.run(files_command(self.plan, today), FILES_TIMEOUT_S)
        answer = _last_json_object(done.stdout) if done.code == 0 else None
        files = None if answer is None else answer.get("files")
        if not isinstance(files, dict):
            failure = tail(done.stderr)
            self.log(f"files of the recent partitions failed at minute {minute:g}: {failure}")
            return None, {"all": failure}
        errors = (answer or {}).get("errors") or {}
        for table, why in errors.items():
            self.log(f"the files of {table} could not be counted at minute {minute:g}: {why}")
        return files, dict(errors)

    def burst(self, minute: float, path: str, key_file: Path, image: str) -> dict[str, Any]:
        """One path's burst: its summary for the report, and every status and every latency, as
        the load printed them, to :attr:`load_path`."""
        user = f"{os.getuid()}:{os.getgid()}"
        timeout = self.day.load_requests / self.day.load_rate + BURST_SLACK_S
        done = self.run(load_command(self.day, image, key_file, path, user), timeout)
        raw = _last_json_object(done.stdout) if done.code == 0 else None
        line: dict[str, Any] = {"minute": minute, "at_s": round(self._elapsed(), 1), "path": path}
        if raw is None:
            self.log(f"load of {path} failed at minute {minute:g}: {tail(done.stderr)}")
            line["error"] = tail(done.stderr)
            self.keep_burst(line)
            return {"error": tail(done.stderr)}
        line |= {"statuses": raw.get("statuses"), "latencies_ms": raw.get("latencies_ms")}
        self.keep_burst(line)
        return load_summary(raw)

    def keep_burst(self, line: Mapping[str, Any]) -> None:
        with self.load_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(line) + "\n")

    def sockets(self, minute: float) -> dict[str, int] | None:
        done = self.run(sockets_command(self.plan), self.timeouts.sample)
        if not done.stdout.strip():
            self.log(
                f"the API's sockets could not be read at minute {minute:g}: {tail(done.stderr)}"
            )
            return None
        return store_sockets(done.stdout)

    # -- the passes ------------------------------------------------------------------------

    def start_pass(self, minute: float) -> None:
        """A ``compact`` in its own thread; the one before it is waited for first."""
        if self._pass is not None and self._pass.running:
            previous = self._pass.record["minute"]
            self.log(f"the pass of minute {previous:g} still runs: the next waits for it")
        self.finish_pass()
        record: dict[str, Any] = {
            "minute": minute,
            "started_at": iso(self.clock.now()),
            "started_s": round(self._elapsed(), 1),
            "exit_code": None,
            "duration_ms": None,
            "tables": {},
            "error": None,
        }
        self.day_report.compactions.append(record)
        self.log(f"compaction at minute {minute:g}")
        argv = control_command(self.plan, "compact")
        self._pass = _Pass(record, lambda: self.run(argv, self.timeouts.operation))

    def collect_pass(self) -> None:
        if self._pass is not None and not self._pass.running:
            self.finish_pass()

    def finish_pass(self) -> None:
        """Waits for the pass in flight, if any, and records its answer."""
        current, self._pass = self._pass, None
        if current is None:
            return
        current.join()
        record, done = current.record, current.done
        minute = record["minute"]
        if done is None:
            record["error"] = current.error or "no answer"
            self.fail(f"the compaction at minute {minute:g} raised: {record['error']}")
            return
        record["exit_code"] = done.code
        answer = _json_object(done.stdout) if done.code == 0 else None
        if answer is None:
            record["error"] = tail(done.stderr)
            self.fail(f"the compaction at minute {minute:g} failed: {tail(done.stderr)}")
            return
        record["duration_ms"] = answer.get("duration_ms")
        record["tables"] = answer.get("result") or {}
        self.log(f"compaction at minute {minute:g} done in {record['duration_ms']} ms")

    def pass_windows(self) -> list[PassWindow]:
        windows: list[PassWindow] = []
        for record in self.day_report.compactions:
            start = _timestamp(record.get("started_at"))
            duration = record.get("duration_ms")
            if start is None or not isinstance(duration, int | float):
                continue
            windows.append(
                PassWindow(record["minute"], start, start + timedelta(milliseconds=duration))
            )
        return windows

    # -- after the producer ----------------------------------------------------------------

    def finish_day(self) -> None:
        """The drain, the analysis of Silver, the backfill and the strict reconciliation, the
        night, the driver's log and the restarts (the memory is summed up by
        :meth:`execute_day`)."""
        self.report.drained = self.drain()
        t0 = self._t0_wall or self.clock.now()
        end = t0 + timedelta(minutes=self.day.minutes)
        self.report.window = {"start": iso(t0), "end": iso(end)}
        # Before the backfill: the rows it inserts would count as minutes of latency.
        self.analyse(t0, t0, end)
        self.backfill()
        self.reconcile()
        self.log("the night: two optimize in a row")
        self.day_report.nightly_optimize = nightly_optimize(self)
        self.sample()  # once more: the cgroups' peaks then include the night's
        self.read_driver_log(t0, end)
        self.read_restarts()

    def backfill(self) -> None:
        self.log(f"backfill of the last {DAY_BACKFILL_HOURS} h")
        argv = control_command(self.plan, "backfill", "--hours", str(DAY_BACKFILL_HOURS))
        done = self.run(argv, self.timeouts.operation)
        answer = _json_object(done.stdout) if done.code == 0 else None
        if answer is None:
            self.fail(f"backfill failed: {tail(done.stderr)}")
            return
        self.day_report.backfill = answer

    def reconcile(self) -> None:
        self.log("reconciling the manifest with Silver, strictly (no late cutoff)")
        done = self.run(reconcile_command(self.day), self.timeouts.operation)
        answer = _json_object(done.stdout)
        if answer is None:
            self.day_report.reconciliation = {"ok": False, "error": tail(done.stderr)}
            self.fail(f"the reconciler did not answer JSON: {tail(done.stderr)}")
            return
        self.day_report.reconciliation = answer
        missing = len(answer.get("missing") or [])
        duplicated = len(answer.get("duplicated") or [])
        pending = answer.get("pending_late")
        self.log(f"reconciliation ok={answer.get('ok')} missing={missing} duplicated={duplicated}")
        if answer.get("ok") is not True or pending != 0:
            self.fail(
                f"the strict reconciliation is not ok: {missing} missing, {duplicated} duplicated,"
                f" {pending} pending late"
            )

    def read_driver_log(self, t0: datetime, end: datetime) -> None:
        """The batches inside and outside the passes (by overlap), the sessions' batches by hour
        and the driver's events; a ``query_failed`` is a failure of the day."""
        done = self.run(logs_command(self.plan, "streaming"), self.timeouts.operation)
        if done.code != 0:
            self.fail(f"compose logs failed: {tail(done.stderr)}")
            return
        (self.out_dir / f"{self.plan.name}.driver.log").write_text(done.stdout, encoding="utf-8")
        found = self.batches_found = parse_progress(done.stdout)
        windows = self.pass_windows()
        inside = [batch for batch in found if batch_in_pass(batch, windows)]
        outside = [batch for batch in found if not batch_in_pass(batch, windows)]
        self.report.batches = {
            "in_pass": batch_stats(inside, t0, end),
            "outside_pass": batch_stats(outside, t0, end),
        }
        self.day_report.sessions_hourly = hourly_batches(
            found, "charging_sessions", t0, self.day.minutes
        )
        events = driver_events(json_lines(done.stdout), windows)
        self.day_report.driver_events = events
        failed = events["query_failed"]["count"]
        if failed:
            self.fail(f"the driver logged query_failed {failed} times")

    def read_restarts(self) -> None:
        """The ``RestartCount`` of every long-running service, for the memory verdict: an OOM of a
        container's main process restarts it with a new cgroup and its counters at zero. Only a
        restart of the driver or the worker fails the day."""
        for service in DAY_SERVICES:
            count = self.restart_count(service)
            self.day_report.restarts[service] = count
            judged = service in (DRIVER, WORKER)
            if count is None and judged:
                self.fail(f"cannot read the restart count of {service}")
            elif count is None:
                self.log(f"cannot read the restart count of {service}")
            elif count > 0 and judged:
                self.fail(f"{service} restarted {count} times")
            elif count > 0:
                self.log(f"{service} restarted {count} times: the memory verdict is invalid")

    def restart_count(self, service: str) -> int | None:
        found = self.run(container_id_command(self.plan, service))
        containers = found.stdout.split()
        if found.code != 0 or len(containers) != 1:
            return None
        done = self.run(restart_count_command(containers[0]))
        try:
            return int(done.stdout.strip()) if done.code == 0 else None
        except ValueError:
            return None

    def summarise_memory(self) -> None:
        """The series, the summary and the verdict of the memory, and ``docker stats``' summary;
        with what the run got to read when it stopped early."""
        t0 = self._t0_wall or self.clock.now()
        found = self.batches_found
        self.report.resources = resources(self.samples, 0, self.day.minutes * 60)
        origin = self._t0 if self._t0 is not None else 0.0
        series = {
            service: [
                [
                    None if value is None else round(value - origin if index == 0 else value, 1)
                    for index, value in enumerate(row)
                ]
                for row in rows
            ]
            for service, rows in self.memory_rows.items()
        }
        summary = memory_summary(series, found, self.day.minutes, t0)
        verdict = memory_verdict(summary, self.limits, restarts=self.day_report.restarts)
        self.day_report.memory = {"series": series, "summary": summary, "verdict": verdict}
        self.log(
            f"memory: plateau={verdict['plateau']} stop={verdict['stop']} worker over its "
            f"production limit={verdict['worker_over_production_limit']}"
        )

    def summarise_clock(self, samples: Sequence[tuple[float, float]]) -> None:
        """The steps of the wall clock, from the producer's start (the run's, without one): their
        summary to the report, and every step and every pair to :attr:`clock_path`."""
        steps = clock_steps(samples)
        origin = None
        if samples:
            origin = self._t0 if self._t0 is not None else samples[0][1]
            lead = samples[0][1] - origin
            steps = [{"at_s": round(s["at_s"] + lead, 3), "step_s": s["step_s"]} for s in steps]
        self.day_report.clock = clock_summary(steps, self.day.minutes)
        raw = {
            "threshold_s": CLOCK_STEP_S,
            "origin_monotonic": origin,
            "steps": steps,
            "samples": [list(pair) for pair in samples],
        }
        self.clock_path.write_text(json.dumps(raw) + "\n", encoding="utf-8")

    def mark_minutes(self) -> None:
        """Marks the minutes of the end-to-end series with a pass (:func:`minutes_with_pass`) and
        with a clock step.

        The series counts wall minutes from the producer's start (its events'
        ``kafka_timestamp``), so each pass goes in by its wall ``started_at``, as in
        :meth:`pass_windows`, and never by its monotonic ``started_s``: the two drift apart
        whenever the wall clock steps. A pass without a duration counts as an instant.
        """
        t0 = self._t0_wall
        windows: list[tuple[float, float]] = []
        for record in self.day_report.compactions:
            started = _timestamp(record.get("started_at"))
            if t0 is None or started is None:
                continue
            start = (started - t0).total_seconds()
            windows.append((start, start + (_number(record.get("duration_ms")) or 0) / 1000))
        passes = minutes_with_pass(self.report.per_minute, windows)
        steps = set(self.day_report.clock.get("minutes_with_step") or [])
        for row in self.report.per_minute:
            minute = int(row.get("minute", -1))
            row["in_pass"] = minute in passes
            row["clock_step"] = minute in steps


# --------------------------------------------------------------------------------------------
# The simulated day: its tables.

#: Header of the table of the API's samples.
DAY_SAMPLES_HEADER = (
    "| minuto | ficheros meter_values | ficheros charging_sessions "
    "| /me/data p50 / p95 / busy | /me/sessions p50 / p95 / busy "
    "| sockets tras /me/data | sockets tras /me/sessions |\n"
    "|---:|---:|---:|---:|---:|---:|---:|"
)
#: Header of the table of the passes.
DAY_PASSES_HEADER = (
    "| minuto | duración | ficheros quitados → añadidos por tabla |\n|---:|---:|:---|"
)
#: Header of the table of the memory of each service (MiB).
DAY_MEMORY_HEADER = (
    "| servicio (MiB) | min 0 | 15 | 30 | 60 | 90 | 120 | 150 | 190 | pico | pico cgroup "
    "| pico anónima | pendiente 90-190 (MiB/min) | eventos max | límite actual "
    "| límite propuesto |\n"
    "|:---|" + "---:|" * 15
)


def _cell(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.0f}" if value.is_integer() or abs(value) >= 10 else f"{value:.2f}"
    return str(value)


def _load_cell(summary: Any) -> str:
    if not isinstance(summary, dict) or "p50_ms" not in summary:
        return "—"
    p50, p95, busy = summary.get("p50_ms"), summary.get("p95_ms"), summary.get("busy")
    return f"{_cell(p50)} / {_cell(p95)} ms / {_cell(busy)}"


def _sockets_cell(sockets: Any) -> str:
    if not isinstance(sockets, dict):
        return "—"
    return f"{sockets.get('established')} / {sockets.get('time_wait')}"


def day_tables(report: DayReport, limits: Mapping[str, str]) -> list[str]:
    """The day's tables in Markdown: the API's samples, the passes and the memory."""
    lines = [DAY_SAMPLES_HEADER]
    for sample in report.samples:
        files = sample.get("files") or {}
        loads = sample.get("load") or {}
        sockets = sample.get("sockets") or {}
        cells = [
            f"{sample['minute']:g}",
            _cell(files.get("silver_meter_values")),
            _cell(files.get("charging_sessions")),
            *(_load_cell(loads.get(path)) for path in LOAD_PATHS),
            *(_sockets_cell(sockets.get(path)) for path in LOAD_PATHS),
        ]
        lines.append("| " + " | ".join(cells) + " |")
    lines += ["", DAY_PASSES_HEADER]
    for record in report.compactions:
        duration = record.get("duration_ms")
        changes = []
        for table, result in (record.get("tables") or {}).items():
            if "skipped" in result:
                changes.append(f"{table} ({result['skipped']})")
            elif result.get("files_removed") or result.get("files_added"):
                changes.append(
                    f"{table} {result.get('files_removed')} → {result.get('files_added')}"
                )
        seconds = "—" if duration is None else f"{duration / 1000:.1f} s"
        detail = "; ".join(changes) or (record.get("error") or "—")
        lines.append(f"| {record['minute']:g} | {seconds} | {detail} |")
    lines += ["", DAY_MEMORY_HEADER]
    summary = report.memory.get("summary") or {}
    proposed = (report.memory.get("verdict") or {}).get("proposed_limits_mib") or {}
    for service, stats in (summary.get("services") or {}).items():
        marks = stats.get("at_minutes_mib") or {}
        current = limits.get(service)
        trend = stats.get("slope_90_mib_per_min")
        cells = [
            service,
            *(_cell(marks.get(str(mark))) for mark in MEMORY_MARKS),
            _cell(stats.get("peak_mib")),
            _cell(stats.get("cgroup_peak_mib")),
            _cell(stats.get("anon_peak_mib")),
            "—" if trend is None else f"{trend:.2f}",
            _cell(stats.get("max_events")),
            "—" if current is None else _cell(limit_mib(current)),
            _cell(proposed.get(service)),
        ]
        lines.append("| " + " | ".join(cells) + " |")
    return lines


# --------------------------------------------------------------------------------------------
# Command line.


def parse_rates(text: str) -> list[float]:
    """``"500,1000,2000"`` to rates; an empty text is no rate (only the soak)."""
    rates = [float(part) for part in text.split(",") if part.strip()]
    if any(rate <= 0 for rate in rates):
        raise ValueError("rates must be positive")
    return rates


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--rates", default="500,1000,2000", help="comma-separated ev/s")
    parser.add_argument("--minutes", type=float, default=6, help="minutes the producer runs")
    parser.add_argument("--discard", type=float, default=2, help="first minutes left out")
    parser.add_argument("--soak", type=float, default=0, help="minutes of the soak run (0: none)")
    parser.add_argument("--soak-rate", type=float, default=500, help="ev/s of the soak run")
    parser.add_argument("--sample-seconds", type=float, default=15, help="sampling period")
    parser.add_argument(
        "--project",
        default=None,
        help=f"compose project name (default: streamhouse-perf; with --day, {DAY_PROJECT})",
    )
    parser.add_argument(
        "--env-file", default=".env", help="env file compose reads (never read here)"
    )
    parser.add_argument("--bucket", default="lakehouse", help="STREAMHOUSE_S3_LAKEHOUSE_BUCKET")
    parser.add_argument(
        "--faults", default=DEFAULT_FAULTS, help="producer faults file inside the app image"
    )
    parser.add_argument("--seed", type=int, default=42, help="seed of the producer")
    parser.add_argument("--out", default="perf", help="directory of the reports")
    parser.add_argument("--keep", action="store_true", help="leave the last stack up")
    day = parser.add_argument_group("the simulated day (make perf-day)")
    day.add_argument("--day", action="store_true", help="run one simulated day, not the rates")
    day.add_argument("--day-minutes", type=float, default=190, help="minutes the producer runs")
    day.add_argument("--day-rate", type=float, default=500, help="ev/s of the producer")
    day.add_argument("--compact-every", type=float, default=60, help="minutes between passes")
    day.add_argument("--load-every", type=float, default=5, help="minutes between API samples")
    day.add_argument("--load-requests", type=int, default=100, help="GETs of each path a sample")
    day.add_argument("--load-rate", type=float, default=10, help="GETs a second")
    day.add_argument(
        "--worker-memory", default="4.5G", help="the worker's memory limit while measuring"
    )
    args = parser.parse_args(argv)
    if args.project is None:
        args.project = DAY_PROJECT if args.day else "streamhouse-perf"
    try:
        args.rate_list = parse_rates(args.rates)
    except ValueError as error:
        parser.error(f"--rates: {error}")
    if args.day:
        _check_day(parser, args)
    else:
        if args.minutes <= 0 or not 0 <= args.discard < args.minutes:
            parser.error("--minutes must be positive and --discard in [0, minutes)")
        if args.soak < 0 or args.soak_rate <= 0 or args.sample_seconds <= 0:
            parser.error("--soak, --soak-rate and --sample-seconds must be positive")
        if not args.rate_list and not args.soak:
            parser.error("nothing to run: no --rates and no --soak")
    if args.project == "streamhouse":
        parser.error("--project streamhouse is the local stack: pick another name")
    return args


def _check_day(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    positive = (
        args.day_minutes,
        args.day_rate,
        args.compact_every,
        args.load_every,
        args.load_requests,
        args.load_rate,
    )
    if min(positive) <= 0:
        parser.error(
            "--day-minutes, --day-rate, --compact-every, --load-every, --load-requests and "
            "--load-rate must be positive"
        )
    try:
        limit_mib(args.worker_memory)
    except ValueError as error:
        parser.error(f"--worker-memory: {error}")


def plans(args: argparse.Namespace, clock: Clock, network_file: str) -> list[PerfPlan]:
    """The runs, in order: each rate, then the soak."""
    stamp = f"{clock.now():%Y%m%dT%H%M%SZ}"
    common = {
        "project": args.project,
        "env_file": args.env_file,
        "network_file": network_file,
        "bucket": args.bucket,
        "faults": args.faults,
        "seed": args.seed,
    }
    found = [
        PerfPlan(
            kind="rate",
            run_id=f"perf-{rate:g}-{stamp}",
            rate=rate,
            minutes=args.minutes,
            discard=args.discard,
            sample_s=args.sample_seconds,
            **common,
        )
        for rate in args.rate_list
    ]
    if args.soak:
        found.append(
            PerfPlan(
                kind="soak",
                run_id=f"perf-soak-{stamp}",
                rate=args.soak_rate,
                minutes=args.soak,
                discard=min(args.discard, args.soak / 2),
                sample_s=60,
                **common,
            )
        )
    return found


def day_plan(args: argparse.Namespace, clock: Clock, network_file: str) -> DayPlan:
    """The simulated day of ``--day``."""
    return DayPlan(
        run_id=f"perf-day-{clock.now():%Y%m%dT%H%M%SZ}",
        project=args.project,
        env_file=args.env_file,
        network_file=network_file,
        rate=args.day_rate,
        minutes=args.day_minutes,
        compact_every=args.compact_every,
        load_every=args.load_every,
        load_requests=args.load_requests,
        load_rate=args.load_rate,
        seed=args.seed,
        bucket=args.bucket,
        faults=args.faults,
        worker_memory=args.worker_memory,
    )


@contextmanager
def interrupted_by(*signums: int) -> Iterator[None]:
    """While the block runs, each signal of ``signums`` raises ``KeyboardInterrupt``, as Ctrl-C
    does: the ``finally`` clauses then write the report and remove the project. In the
    background, SIGTERM (``kill``) and SIGHUP (the terminal closing) are the usual ends. A signal
    ignored before the block stays ignored (``nohup`` ignores SIGHUP), and the handlers before
    the block are put back after it."""

    def interrupt(signum: int, _frame: FrameType | None) -> None:
        raise KeyboardInterrupt(f"stopped by {signal.Signals(signum).name}")

    previous = {
        signum: signal.signal(signum, interrupt)
        for signum in signums
        if signal.getsignal(signum) is not signal.SIG_IGN
    }
    try:
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, signal.SIG_DFL if handler is None else handler)


def run_day(
    args: argparse.Namespace,
    clock: Clock,
    runner: Runner,
    spawn: Spawner,
    log: Callable[[str], None] | None,
    clock_sampler: ClockSampling | None,
) -> int:
    """The simulated day: 2 before starting if it would cross 00:00 UTC, else 0 or 1."""
    needed = args.day_minutes + MIDNIGHT_MARGIN_MIN
    now = clock.now().astimezone(UTC)
    if crosses_midnight(now, needed):
        midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        latest = midnight - timedelta(minutes=needed)
        print(
            f"perf: the day needs {needed:g} min and would cross 00:00 UTC: start it before "
            f"{latest:%H:%M} UTC",
            file=sys.stderr,
        )
        return 2
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    with (
        interrupted_by(signal.SIGTERM, signal.SIGHUP),
        tempfile.TemporaryDirectory(prefix="streamhouse-perf-day-") as scratch,
    ):
        plan = day_plan(args, clock, str(Path(scratch) / NETWORK_FILE))
        run = DayRun(
            plan,
            runner,
            spawn,
            clock,
            out_dir=out_dir,
            key_dir=Path(scratch),
            log=log,
            clock_sampler=clock_sampler,
        )
        try:
            run.execute_day()
        finally:
            # The report first: a second Ctrl-C during the teardown does not lose it.
            try:
                run.report.finished_at = iso(clock.now())
                write_report(run.day_report, run.path)
            finally:
                run.teardown(args.keep)
    for failure in run.report.failures:
        run.log(f"FAILED: {failure}")
    run.log(f"report in {run.path}: ok={run.day_report.ok}")
    print("\n".join(day_tables(run.day_report, run.limits)))
    return 0 if run.day_report.ok else 1


def main(
    argv: Sequence[str] | None = None,
    *,
    runner: Runner = subprocess_runner,
    spawn: Spawner = popen_spawner,
    clock: Clock | None = None,
    log: Callable[[str], None] | None = None,
    clock_sampler: ClockSampling | None = None,
) -> int:
    args = parse_args(argv)
    clock = clock or SystemClock()
    if not Path(args.env_file).is_file():
        print(f"perf: no env file at {args.env_file} (make env, or --env-file)", file=sys.stderr)
        return 2
    if args.day:
        return run_day(args, clock, runner, spawn, log, clock_sampler)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="streamhouse-perf-") as scratch:
        network_file = Path(scratch) / NETWORK_FILE
        network_file.write_text(network_override(args.project), encoding="utf-8")
        runs = plans(args, clock, str(network_file))
        rows: list[str] = []
        ok = True
        for index, plan in enumerate(runs):
            run = PerfRun(plan, runner, spawn, clock, out_dir=out_dir, log=log)
            try:
                run.execute()
            finally:
                run.teardown(args.keep and index == len(runs) - 1)
                run.report.finished_at = iso(clock.now())
                write_report(run.report, run.path)
            for failure in run.report.failures:
                run.log(f"FAILED: {failure}")
            run.log(f"report in {run.path}: ok={run.report.ok}")
            ok = ok and run.report.ok
            if plan.kind == "rate":
                rows.append(markdown_row(run.report))
    if rows:
        print(MARKDOWN_HEADER)
        print("\n".join(rows))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
