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
import json
import math
import re
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from _stack import (
    DEFAULT_FAULTS,
    NETWORK_FILE,
    Background,
    Clock,
    ClockSampling,
    Runner,
    Spawner,
    StackRun,
    StackTarget,
    SystemClock,
    Timeouts,
    Usage,
    compose,
    down_command,
    iso,
    json_lines,
    logs_command,
    network_override,
    popen_spawner,
    producer_command,
    producer_summary,
    subprocess_runner,
    tail,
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
    "age_s",
    "last_input_age_s",
    "state_memory_bytes",
    "state_rows",
    "offsets_behind_by_topic",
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


#: Relative tolerance and MiB floor when comparing a short run's memory to a baseline day report.
DRIFT_RATIO = 0.10
DRIFT_FLOOR_MIB = 64
DRIFT_WINDOW_MIN: tuple[float, float] = (10, 39)
#: Services whose usage median and cgroup events decide ``memory_drift["ok"]``.
HARD_DRIFT_SERVICES: tuple[str, ...] = ("streaming", "spark-worker", "spark-master", "api")
#: Services with unbounded page cache: compare ``anon_mib`` and report without failing ``ok``.
INFO_DRIFT_SERVICES: tuple[str, ...] = ("kafka", "objectstore", "postgres")


def _series_of(report: Mapping[str, Any]) -> Mapping[str, Sequence[Sequence[float | None]]]:
    memory = report.get("memory")
    if not isinstance(memory, Mapping):
        return {}
    series = memory.get("series")
    return series if isinstance(series, Mapping) else {}


def _window_counter(
    rows: Sequence[Sequence[float | None]], column: int, lo_min: float, hi_min: float
) -> int:
    """Increase of cumulative cgroup counter ``column`` inside ``[lo_min, hi_min]``."""
    before = 0
    in_window: list[int] = []
    for row in rows:
        t_s = _number(row[0]) if row else None
        raw = _number(row[column]) if len(row) > column else None
        if t_s is None or raw is None:
            continue
        minute = t_s / 60
        if minute < lo_min:
            before = int(raw)
        elif minute <= hi_min:
            in_window.append(int(raw))
    return max(0, max(in_window) - before) if in_window else 0


def memory_drift(
    baseline: Mapping[str, Any],
    current: Mapping[str, Any],
    *,
    window: tuple[float, float] = DRIFT_WINDOW_MIN,
) -> dict[str, Any]:
    """Compares ``current`` against ``baseline`` over ``window`` (minutes from producer start).

    Services in :data:`HARD_DRIFT_SERVICES` are judged on ``docker stats`` usage (column 1) and
    govern ``ok``; :data:`INFO_DRIFT_SERVICES` compare ``anon_mib`` (column 2) and inform without
    failing ``ok``. A service with no samples in ``window`` in either report gets ``ok: None``.
    """
    lo_min, hi_min = window
    base_series = _series_of(baseline)
    curr_series = _series_of(current)
    services: dict[str, dict[str, Any]] = {}
    for service in sorted(set(base_series) & set(curr_series)):
        informational = service in INFO_DRIFT_SERVICES
        judged = service in HARD_DRIFT_SERVICES
        col = 2 if informational else 1
        metric = "anon_mib" if informational else "usage_mib"
        base_rows = base_series[service]
        curr_rows = curr_series[service]
        base_vals = [
            float(val)
            for row in base_rows
            if row
            and (t_s := _number(row[0])) is not None
            and lo_min <= t_s / 60 <= hi_min
            and len(row) > col
            and (val := _number(row[col])) is not None
        ]
        curr_vals = [
            float(val)
            for row in curr_rows
            if row
            and (t_s := _number(row[0])) is not None
            and lo_min <= t_s / 60 <= hi_min
            and len(row) > col
            and (val := _number(row[col])) is not None
        ]
        if not base_vals or not curr_vals:
            base_med_opt = _rounded(percentile(base_vals, 0.5), 1) if base_vals else None
            curr_med_opt = _rounded(percentile(curr_vals, 0.5), 1) if curr_vals else None
            services[service] = {
                "metric": metric,
                "judged": judged,
                "baseline_median_mib": base_med_opt,
                "current_median_mib": curr_med_opt,
                "delta_mib": None,
                "allowed_mib": None,
                "new_max_events": None,
                "new_oom_kills": None,
                "drifted": None,
                "ok": None,
            }
            continue
        base_med = round(percentile(base_vals, 0.5) or 0.0, 1)
        curr_med = round(percentile(curr_vals, 0.5) or 0.0, 1)
        delta = round(curr_med - base_med, 1)
        allowed = round(max(DRIFT_RATIO * base_med, float(DRIFT_FLOOR_MIB)), 1)
        new_max = max(
            0,
            _window_counter(curr_rows, 5, lo_min, hi_min)
            - _window_counter(base_rows, 5, lo_min, hi_min),
        )
        new_oom = max(
            0,
            _window_counter(curr_rows, 6, lo_min, hi_min)
            - _window_counter(base_rows, 6, lo_min, hi_min),
        )
        drifted = delta > allowed or new_max > 0 or new_oom > 0
        services[service] = {
            "metric": metric,
            "judged": judged,
            "baseline_median_mib": base_med,
            "current_median_mib": curr_med,
            "delta_mib": delta,
            "allowed_mib": allowed,
            "new_max_events": new_max,
            "new_oom_kills": new_oom,
            "drifted": drifted,
            "ok": (not drifted) if judged else None,
        }
    overall_ok = all(
        entry["ok"] is True
        for entry in services.values()
        if entry["judged"] and entry["ok"] is not None
    )
    return {
        "window_minutes": [lo_min, hi_min],
        "ratio": DRIFT_RATIO,
        "floor_mib": DRIFT_FLOOR_MIB,
        "services": services,
        "ok": overall_ok,
    }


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


#: The day's compose project (the implementation of ``--day`` lives in ``scripts/_perf_day.py``).
DAY_PROJECT = "streamhouse-perf-day"

_MEMORY_SIZE = re.compile(r"\s*(\d+(?:\.\d+)?)\s*([kmgt]?)(?:i?b)?\s*", re.IGNORECASE)
_MULTIPLIERS = {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3, "t": 1024**4}


def limit_mib(text: str) -> float:
    """A memory size as compose takes it (``"3.5G"``, ``"768M"``, or bytes alone, as ``docker
    compose config`` writes it) in MiB; binary multiples, as compose reads them."""
    match = _MEMORY_SIZE.fullmatch(text)
    if match is None:
        raise ValueError(f"not a memory size: {text!r}")
    return float(match.group(1)) * _MULTIPLIERS[match.group(2).lower()] / 1024**2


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
    day.add_argument(
        "--baseline",
        default=None,
        help="reference --day JSON report against which memory_drift is computed",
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
    if args.baseline is not None:
        baseline_path = Path(args.baseline)
        if not baseline_path.is_file():
            parser.error(f"--baseline: no file at {args.baseline}")
        try:
            loaded = json.loads(baseline_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            parser.error(f"--baseline: invalid JSON: {error}")
        if not isinstance(loaded, dict):
            parser.error("--baseline: expected a JSON object")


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
        sys.modules.setdefault("perf", sys.modules[__name__])
        from _perf_day import run_day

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
