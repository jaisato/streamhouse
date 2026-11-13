"""The single Spark driver: one session, the requested streaming queries, a heartbeat and a stop.

:func:`run_streaming` is the whole life of the ``streaming`` container. It validates the query
names, creates the session and checks the Delta tables the queries write (both retried a bounded
number of times, because Spark, the object store and Kafka come up at their own pace), starts each
query from its own thread, and then supervises them from the calling thread until ``stop`` is set
or one of them fails.

Health. Every ``heartbeat_every_s`` the heartbeat file is written with the current ISO time, but
only if every active query reported a progress event within the last ``3 x trigger_seconds``, or
within three times the duration of its last batch with input rows if that is longer (a Silver
batch of up to seven Delta commits outlasts three triggers while the query is healthy). A
micro-batch with no rows still reports progress, and Spark is told to report an idle query every
``trigger_seconds`` (see :func:`streamhouse.streaming.session.spark_conf`), so an idle query is
healthy; a query stuck inside a batch stops reporting and the file goes stale, which the container
healthcheck turns into "unhealthy". Nothing here logs a payload, a key or a credential: counters
and query names only.

Control plane. Once the queries are starting, and if ``control_port`` is not 0, the driver also
serves :mod:`streamhouse.streaming.control` from a daemon thread: health and last progress of
each query (read from the listener, with the heartbeat's window) and the maintenance operations,
which run in the request's own thread. It is stopped before the queries are.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Any, NamedTuple, Protocol

from pyspark.sql import SparkSession
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    StreamingQueryListener,
)
from pyspark.sql.streaming.query import StreamingQuery

from streamhouse.clock import Clock, SystemClock
from streamhouse.error_text import MAX_OPERATOR_ERROR_TEXT, describe
from streamhouse.lakehouse.specs import (
    CHARGING_SESSIONS,
    CP_METRICS_1M,
    SILVER_METER_VALUES,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_QUARANTINE,
    SILVER_SESSION_ENDED,
    SILVER_SESSION_STARTED,
    SILVER_TABLES,
    SITE_POWER_15M,
)
from streamhouse.lakehouse.tables import (
    BRONZE_EVENTS,
    ProtocolError,
    TableSpec,
    assert_compatible,
    ensure_table,
)
from streamhouse.logging import get_logger
from streamhouse.streaming.aggregations.cp_metrics_1m import start_cp_metrics
from streamhouse.streaming.aggregations.sessions import start_sessions
from streamhouse.streaming.aggregations.site_power_15m import check_reference, start_site_power
from streamhouse.streaming.bronze import start_bronze
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.control import control_plane
from streamhouse.streaming.session import build_spark_session
from streamhouse.streaming.silver.query import start_silver
from streamhouse.streaming.versions import SPARK_PACKAGES

QueryStarter = Callable[[SparkSession, StreamingContext], StreamingQuery]
SessionFactory = Callable[..., SparkSession]
#: A precondition of a query that is not a Delta table: raises while it does not hold.
StartupCheck = Callable[[SparkSession, StreamingContext], None]


class ControlPlane(Protocol):
    """What the driver does with its control plane: start it once, stop it at the end."""

    def start(self) -> None:
        """Start serving, in the background."""

    def stop(self) -> None:
        """Stop serving; safe if it never started."""


#: Builds the control plane from the context, the session, the listener, the live map of the
#: started queries (filled by their threads), the health window and the requested query names.
ControlFactory = Callable[
    [
        StreamingContext,
        SparkSession,
        "ProgressListener",
        Mapping[str, StreamingQuery],
        timedelta,
        Sequence[str],
    ],
    ControlPlane,
]

#: The queries the driver can run, by the name given to ``--queries``.
QUERIES: Mapping[str, QueryStarter] = MappingProxyType(
    {
        "bronze": start_bronze,
        "silver": start_silver,
        "cp_metrics_1m": start_cp_metrics,
        "site_power_15m": start_site_power,
        "charging_sessions": start_sessions,
    }
)
#: The Delta tables each query reads or writes: created (if absent) and checked before any query
#: starts. Each query reads the table of the one before it, so it can start before that one has
#: written anything.
TABLES_BY_QUERY: Mapping[str, tuple[TableSpec, ...]] = MappingProxyType(
    {
        "bronze": (BRONZE_EVENTS,),
        "silver": (BRONZE_EVENTS, *SILVER_TABLES, SILVER_QUARANTINE),
        "cp_metrics_1m": (SILVER_METER_VALUES, CP_METRICS_1M),
        "site_power_15m": (CP_METRICS_1M, SITE_POWER_15M),
        "charging_sessions": (
            SILVER_SESSION_STARTED,
            SILVER_SESSION_ENDED,
            SILVER_PAYMENT_RECEIPTS,
            CHARGING_SESSIONS,
        ),
    }
)
#: What else must exist before a query starts, checked after the tables with the same retries: the
#: site and sessions queries join the ``charge_points`` reference (Parquet) the producer exports
#: when it starts, and the driver may come up first.
STARTUP_CHECKS: Mapping[str, tuple[StartupCheck, ...]] = MappingProxyType(
    {"site_power_15m": (check_reference,), "charging_sessions": (check_reference,)}
)

APP_NAME = "streamhouse-streaming"
#: Seconds to wait between the start-up attempts: six attempts, five waits (about 2 minutes).
STARTUP_WAITS_S: tuple[float, ...] = (5, 10, 20, 40, 60)
STARTUP_ATTEMPTS = len(STARTUP_WAITS_S) + 1
#: A query is stuck when it has not reported progress for this many trigger intervals, or for this
#: many times its last batch duration if that is longer.
_STALE_TRIGGERS = 3
#: The window of :meth:`ProgressListener.last_progress` when none is given: three default triggers.
_DEFAULT_WITHIN = timedelta(seconds=_STALE_TRIGGERS * 5)
#: Upper bound of the window a slow batch earns: after one long catch-up batch (10 minutes, say), a
#: query that then gets stuck is still flagged within 10 minutes, not 3 x its duration.
_HEALTH_WINDOW_CAP = timedelta(minutes=10)
#: Pause of the supervision loop and slice of the start-up waits: how long a ``stop`` or a failure
#: can go unnoticed.
_TICK_S = 1.0

_log = get_logger(__name__)


class UnknownQueryError(ValueError):
    """A requested query is not registered, or none was requested."""


class StartupError(RuntimeError):
    """The driver gave up starting: the message names the dependency that never answered."""


def offsets_behind_latest(progress: Any) -> int | None:
    """``maxOffsetsBehindLatest`` of the first source of ``progress`` that reports it, or ``None``.

    The Kafka source reports it in its ``metrics`` (as a string) over all its partitions; a Delta
    source does not, so Silver and the aggregates have none.
    """
    for source in getattr(progress, "sources", None) or ():
        metrics = getattr(source, "metrics", None) or {}
        value = metrics.get("maxOffsetsBehindLatest")
        if value is None:
            continue
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return None
    return None


class StateTotals(NamedTuple):
    """The state a query keeps, summed over its stateful operators."""

    memory_bytes: int
    rows: int


def state_totals(progress: Any) -> StateTotals | None:
    """``memoryUsedBytes`` and ``numRowsTotal`` summed over the ``stateOperators`` of ``progress``.

    ``None`` for a query without stateful operators: Bronze, and the sessions, whose ``MERGE``
    runs in ``foreachBatch``. Read by attribute, as :func:`offsets_behind_latest` reads the
    sources.
    """
    operators = getattr(progress, "stateOperators", None) or ()
    if not operators:
        return None
    return StateTotals(
        memory_bytes=sum(int(operator.memoryUsedBytes) for operator in operators),
        rows=sum(int(operator.numRowsTotal) for operator in operators),
    )


class ProgressListener(StreamingQueryListener):
    """Logs one INFO line per progress event and remembers when each query last made progress.

    It also remembers how long each query's last batch with input rows took: the next one may take
    as long, so a slow query gets a wider health window than the trigger alone gives. Spark calls
    the listener from its own threads, so the maps are guarded by a lock. An idle event (the query
    is waiting for data) counts as progress, without a batch: waiting is healthy. ``within`` is the
    health window :meth:`last_progress` uses when it is given none (the driver passes the
    heartbeat's).
    """

    def __init__(self, clock: Clock, *, within: timedelta = _DEFAULT_WITHIN) -> None:
        super().__init__()
        self._clock = clock
        self.within = within
        self._lock = threading.Lock()
        self._last: dict[str, datetime] = {}
        self._batch: dict[str, timedelta] = {}
        # Of the last progress event: batch id, input rows, duration (ms) and the Kafka offsets
        # behind the latest (None for a source that does not report it), for the control plane.
        self._report: dict[str, tuple[int, int, int, int | None]] = {}
        self._names: dict[str, str] = {}
        self._warned: set[str] = set()

    def register(self, name: str, query_id: str) -> None:
        """Track the query ``name``; its start counts as its first progress."""
        with self._lock:
            self._names[query_id] = name
            self._last[name] = self._clock.now()
            self._batch.pop(name, None)
            self._report.pop(name, None)

    def forget(self, name: str) -> None:
        """Stop tracking ``name`` (the query ended)."""
        with self._lock:
            self._last.pop(name, None)
            self._batch.pop(name, None)
            self._report.pop(name, None)

    def last_progress(self, name: str, within: timedelta | None = None) -> dict[str, Any] | None:
        """What the control plane shows of ``name``, as JSON-ready values; ``None`` if untracked.

        ``at`` is the ISO time of its last progress (its start, an idle event or a batch);
        ``batch_id``, ``input_rows``, ``batch_duration_ms`` and ``max_offsets_behind_latest``
        (:func:`offsets_behind_latest`: only a Kafka source has it) are those of its last progress
        event (``None`` before the first); ``healthy`` is :meth:`healthy` for this query alone,
        within ``within`` or, without one, the listener's own window.
        """
        now = self._clock.now()
        window = self.within if within is None else within
        with self._lock:
            if name not in self._last:
                return None
            last = self._last[name]
            batch_id, input_rows, duration_ms, behind = self._report.get(
                name, (None, None, None, None)
            )
            healthy = now - last <= self._window(name, window)
        return {
            "at": last.isoformat(),
            "batch_id": batch_id,
            "input_rows": input_rows,
            "batch_duration_ms": duration_ms,
            "max_offsets_behind_latest": behind,
            "healthy": healthy,
        }

    def healthy(self, names: Sequence[str], within: timedelta) -> bool:
        """Whether every query of ``names`` is registered and progressed recently.

        Recently is within ``within`` or, for a query whose last batch with input rows took longer
        than a third of it, within :data:`_STALE_TRIGGERS` times that batch's duration, capped at
        :data:`_HEALTH_WINDOW_CAP`.
        """
        now = self._clock.now()
        with self._lock:
            return all(
                name in self._last and now - self._last[name] <= self._window(name, within)
                for name in names
            )

    def _window(self, name: str, within: timedelta) -> timedelta:
        learned = _STALE_TRIGGERS * self._batch.get(name, timedelta(0))
        return max(within, min(learned, _HEALTH_WINDOW_CAP))

    def _touch(
        self,
        query_id: str,
        name: str | None = None,
        batch_ms: int | None = None,
        report: tuple[int, int, int, int | None] | None = None,
    ) -> None:
        """Record progress of the query with id ``query_id``.

        The id, filled from ``query.id`` when the driver starts each query, is what links an event
        to the registry key: Spark's ``queryName`` is free text and may differ from it. ``name`` is
        only the fallback for an event that beats the registration. ``batch_ms`` is the duration
        of the batch the event reports; an idle event or a batch without input has none and keeps
        the last one. ``report`` (batch id, input rows, duration) is that of a progress event; an
        idle event has none and keeps the last one.
        """
        with self._lock:
            resolved = self._names.get(query_id)
            unknown = resolved is None and query_id not in self._warned
            if unknown:
                self._warned.add(query_id)
            resolved = resolved or name
            if resolved is not None and resolved in self._last:
                self._last[resolved] = self._clock.now()
                if batch_ms is not None:
                    self._batch[resolved] = timedelta(milliseconds=batch_ms)
                if report is not None:
                    self._report[resolved] = report
        if unknown:
            _log.warning("progress_for_unknown_query", query_id=query_id, query=name)

    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        """Nothing to do: the driver registers the query itself, right after ``start``."""

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        """Log the batch and record the progress."""
        progress = event.progress
        output_rows = progress.sink.numOutputRows
        # A batch without input (Spark runs one to move the watermark) is quick and says nothing of
        # how long the next batch with data takes.
        batch_ms = progress.batchDuration if progress.numInputRows > 0 else None
        behind = offsets_behind_latest(progress)
        state = state_totals(progress)
        report = (progress.batchId, progress.numInputRows, progress.batchDuration, behind)
        self._touch(str(progress.id), progress.name, batch_ms, report)
        _log.info(
            "query_progress",
            query=progress.name,
            batch_id=progress.batchId,
            num_input_rows=progress.numInputRows,
            input_rows_per_second=progress.inputRowsPerSecond,
            batch_duration_ms=progress.batchDuration,
            sink_rows=output_rows if output_rows >= 0 else None,
            max_offsets_behind_latest=behind,
            state_memory_bytes=None if state is None else state.memory_bytes,
            state_rows=None if state is None else state.rows,
        )

    def onQueryIdle(self, event: QueryIdleEvent) -> None:
        """An idle query is alive: record it."""
        self._touch(str(event.id))

    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        """Log an ERROR when the query ended with an exception."""
        if event.exception:
            with self._lock:
                name = self._names.get(str(event.id))
            text = describe(event.exception, limit=MAX_OPERATOR_ERROR_TEXT)
            _log.error("query_terminated", query=name, error=text)


@dataclass
class _Running:
    """The queries of a run: handles, outcomes and the threads that wait for them."""

    halt: threading.Event
    lock: threading.Lock
    handles: dict[str, StreamingQuery]
    failures: dict[str, str]
    finished: set[str]
    threads: list[threading.Thread]


def run_streaming(
    ctx: StreamingContext,
    names: Sequence[str],
    stop: threading.Event,
    *,
    session_factory: SessionFactory = build_spark_session,
    clock: Clock = SystemClock(),  # noqa: B008 - stateless
    queries: Mapping[str, QueryStarter] = QUERIES,
    heartbeat_every_s: float = 10,
    after_session: Callable[[SparkSession], None] | None = None,
    control_factory: ControlFactory = control_plane,
) -> int:
    """Run the queries ``names`` until ``stop`` is set; return 0 if they ended cleanly, 1 if not.

    Unknown names raise :class:`UnknownQueryError` (a ``ValueError``) before any Spark work. A
    Spark or object-store outage that outlasts :data:`STARTUP_WAITS_S` raises
    :class:`StartupError`, and so does, at once, a table that cannot be used (a ``ValueError`` such
    as :class:`ProtocolError`: retrying would not change it). A ``stop`` during the start-up waits
    ends the run with 0. A query that fails ends the run with 1 after the others are stopped, even
    if a ``stop`` arrived at the same time; one that finishes on its own (a bounded trigger) just
    leaves the supervision, and the run ends with 0 when none is left.

    ``after_session`` is called once with the session, right after it is created and before the
    tables are checked: PySpark installs its own SIGINT handler while the context starts, and the
    caller uses this hook to put its own signal handlers back.

    ``control_factory`` builds the control plane, started once the query threads are and stopped
    before the queries; with ``control_port`` 0 none is built. One that cannot start (the port is
    taken) stops the queries and raises.
    """
    if not names:
        raise UnknownQueryError(f"no query requested; known queries: {', '.join(sorted(queries))}")
    unknown = [name for name in names if name not in queries]
    if unknown:
        raise UnknownQueryError(
            f"unknown query {', '.join(unknown)}; known queries: {', '.join(sorted(queries))}"
        )
    by_name = {spec.name: spec for name in names for spec in TABLES_BY_QUERY.get(name, ())}
    specs = tuple(by_name.values())
    checks = tuple(dict.fromkeys(c for name in names for c in STARTUP_CHECKS.get(name, ())))
    # A heartbeat left by the previous run (the container's /tmp outlives restarts) would pass the
    # healthcheck while this one is still starting: only this run's first beat may write it again.
    if ctx.settings.heartbeat_path is not None:
        ctx.settings.heartbeat_path.unlink(missing_ok=True)
    spark = _start_up(ctx, specs, session_factory, clock, stop, after_session, checks)
    if spark is None:
        _log.info("stop_requested_during_startup")
        return 0
    within = timedelta(seconds=_STALE_TRIGGERS * ctx.settings.trigger_seconds)
    listener = ProgressListener(clock, within=within)
    spark.streams.addListener(listener)
    try:
        return _supervise(
            ctx, spark, names, queries, listener, stop, clock, heartbeat_every_s, control_factory
        )
    finally:
        spark.streams.removeListener(listener)


def _start_up(
    ctx: StreamingContext,
    specs: Sequence[TableSpec],
    session_factory: SessionFactory,
    clock: Clock,
    stop: threading.Event,
    after_session: Callable[[SparkSession], None] | None = None,
    checks: Sequence[StartupCheck] = (),
) -> SparkSession | None:
    """Create the session and check the tables, retrying; raise :class:`StartupError` at the end.

    The session is created once; only the table checks and then ``checks`` are repeated once it
    exists. The dependency in the message is ``Spark`` for the session, ``S3`` for the tables (Delta
    over the object store) and ``Reference data`` for ``checks`` (a missing reference table is an
    outage that ends when the producer starts). The traceback is logged at DEBUG only. A
    ``ValueError`` (a :class:`ProtocolError` from :func:`assert_compatible`, a bad setting) is not
    an outage: it raises at once, naming the table. The waits are slept in slices of
    :data:`_TICK_S`; a ``stop`` seen between two slices returns ``None``.
    """
    spark: SparkSession | None = None
    for attempt in range(1, STARTUP_ATTEMPTS + 1):
        dependency = "Spark" if spark is None else "S3"
        what = "Spark cannot start"
        try:
            if spark is None:
                packages = () if ctx.settings.jars_baked else SPARK_PACKAGES
                spark = session_factory(
                    ctx.settings, ctx.s3, APP_NAME, packages=packages, ui=ctx.settings.ui
                )
                if after_session is not None:
                    after_session(spark)
            dependency = "S3"
            for spec in specs:
                what = f"table {spec.name} cannot be used"
                uri = ctx.uri(spec)
                ensure_table(spark, uri, spec)
                assert_compatible(spark, uri)
            dependency = "Reference data"
            for check in checks:
                what = "reference data cannot be used"
                check(spark, ctx)
            return spark
        except (ProtocolError, ValueError) as error:
            _log.debug("startup_failure_detail", dependency=dependency, exc_info=True)
            text = describe(error, limit=MAX_OPERATOR_ERROR_TEXT)
            raise StartupError(f"{what}: {text}") from None
        except Exception as error:
            _log.debug("startup_failure_detail", dependency=dependency, exc_info=True)
            text = describe(error, limit=MAX_OPERATOR_ERROR_TEXT)
            if attempt == STARTUP_ATTEMPTS:
                raise StartupError(
                    f"{dependency} is not available after {attempt} attempts: {text}"
                ) from None
            wait = STARTUP_WAITS_S[attempt - 1]
            _log.warning(
                "startup_retry", dependency=dependency, attempt=attempt, wait_s=wait, error=text
            )
            if _wait(clock, wait, stop):
                return None
    raise AssertionError("unreachable")  # pragma: no cover - the loop returns or raises


def _wait(clock: Clock, seconds: float, stop: threading.Event) -> bool:
    """Sleep ``seconds`` in slices of :data:`_TICK_S`; return whether ``stop`` was set meanwhile."""
    remaining = seconds
    while remaining > 0 and not stop.is_set():
        step = min(_TICK_S, remaining)
        clock.sleep(step)
        remaining -= step
    return stop.is_set()


def _supervise(
    ctx: StreamingContext,
    spark: SparkSession,
    names: Sequence[str],
    queries: Mapping[str, QueryStarter],
    listener: ProgressListener,
    stop: threading.Event,
    clock: Clock,
    heartbeat_every_s: float,
    control_factory: ControlFactory,
) -> int:
    running = _Running(threading.Event(), threading.Lock(), {}, {}, set(), [])
    for name in names:
        thread = threading.Thread(
            target=_run_query,
            args=(spark, ctx, name, queries[name], listener, running),
            name=f"query-{name}",
        )
        running.threads.append(thread)
        thread.start()
    within = listener.within
    every = timedelta(seconds=heartbeat_every_s)
    next_beat = clock.now()
    control: ControlPlane | None = None
    try:
        # Inside the try: whatever fails here, the query threads are still stopped and joined.
        if ctx.settings.control_port > 0:
            control = control_factory(ctx, spark, listener, running.handles, within, names)
            control.start()
        while not stop.is_set():
            with running.lock:
                failed = bool(running.failures)
                active = [name for name in names if name not in running.finished]
            if failed or not active:
                break
            now = clock.now()
            if now >= next_beat:
                _beat(ctx, listener, active, within, now)
                while next_beat <= now:  # after a stall, the next beat is the next one ahead
                    next_beat += every
            clock.sleep(_TICK_S)
        else:
            _log.info("stop_requested")
    finally:
        try:
            if control is not None:
                control.stop()
        finally:
            _shutdown(running, listener)
    # After the shutdown every thread has ended: a failure recorded in the tick of a stop counts.
    with running.lock:
        failures = dict(running.failures)
    for name, error in failures.items():
        _log.error("query_failed", query=name, error=error)
    return 1 if failures else 0


def _beat(
    ctx: StreamingContext,
    listener: ProgressListener,
    active: Sequence[str],
    within: timedelta,
    now: datetime,
) -> None:
    """Touch the heartbeat file if every active query has made progress recently."""
    path = ctx.settings.heartbeat_path
    if path is None:
        return
    if listener.healthy(active, within):
        path.write_text(now.isoformat(), encoding="utf-8")
    else:
        _log.warning("heartbeat_withheld", queries=list(active))


def _shutdown(running: _Running, listener: ProgressListener) -> None:
    """Stop every query, wait for their threads and forget them."""
    running.halt.set()
    with running.lock:
        handles = dict(running.handles)
    for name, query in handles.items():
        try:
            query.stop()
        except Exception as error:
            text = describe(error, limit=MAX_OPERATOR_ERROR_TEXT)
            _log.warning("query_stop_failed", query=name, error=text)
    for thread in running.threads:
        thread.join()
    for name in handles:
        listener.forget(name)


def _run_query(
    spark: SparkSession,
    ctx: StreamingContext,
    name: str,
    starter: QueryStarter,
    listener: ProgressListener,
    running: _Running,
) -> None:
    """Thread body: start the query in its own scheduler pool and wait for it to end.

    ``spark.scheduler.pool`` is a thread-local property that Spark reads when a job is submitted,
    and the query's micro-batches are submitted by threads that inherit the properties of the one
    that called ``start()``. Setting it here, in the query's own thread, is therefore expected to
    give every query its own pool under ``spark.scheduler.mode=FAIR`` (an inference from the Spark
    code: check in the driver UI that each query appears in a pool of its name).
    """
    try:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", name)
        query = starter(spark, ctx)
        listener.register(name, str(query.id))
        with running.lock:
            running.handles[name] = query
        if running.halt.is_set():  # a stop arrived while the query was starting
            query.stop()
        query.awaitTermination()
    except Exception as error:
        with running.lock:
            running.failures[name] = describe(error, limit=MAX_OPERATOR_ERROR_TEXT)
    finally:
        with running.lock:
            running.finished.add(name)
