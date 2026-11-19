"""The driver: start-up retries, one thread per query, progress logging, heartbeat and stop.

Most tests use a fake session and fake queries, so they need no JVM and run on a fake clock. Two
use the shared ``spark`` fixture with a real ``rate`` stream, because only Spark can prove the
listener receives real events and that a failing batch ends the run; those wait on wall time.
"""

from __future__ import annotations

import json
import secrets
import threading
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from pyspark.sql import DataFrame, SparkSession
from structlog.testing import capture_logs

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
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
from streamhouse.lakehouse.tables import BRONZE_EVENTS, ProtocolError
from streamhouse.orchestration.alerts import AlertThresholds, Observation, evaluate
from streamhouse.streaming import driver
from streamhouse.streaming.aggregations.cp_metrics_1m import start_cp_metrics
from streamhouse.streaming.aggregations.sessions import start_sessions
from streamhouse.streaming.aggregations.site_power_15m import (
    MissingReferenceError,
    check_reference,
    start_site_power,
)
from streamhouse.streaming.bronze import start_bronze
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.control import ControlServer
from streamhouse.streaming.driver import ProgressListener, QueryStarter, StartupError, run_streaming
from streamhouse.streaming.silver.query import start_silver
from streamhouse.streaming.versions import SPARK_PACKAGES

T0 = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)


class FakeClock:
    """Virtual time: ``sleep`` advances it (and calls ``on_sleep``) after a real pause of 5 ms."""

    def __init__(self, on_sleep: Callable[[FakeClock], None] | None = None) -> None:
        self.current = T0
        self.slept: list[float] = []
        self._on_sleep = on_sleep

    def now(self) -> datetime:
        return self.current

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.current += timedelta(seconds=seconds)
        time.sleep(0.005)  # lets the query threads run
        if self._on_sleep is not None:
            self._on_sleep(self)

    @property
    def elapsed(self) -> float:
        return (self.current - T0).total_seconds()

    def monotonic(self) -> float:
        return self.elapsed


class FakeQuery:
    """A streaming query that runs until ``stop`` (or ``finish``), like a Spark one."""

    def __init__(self, name: str, *, stop_error: Exception | None = None) -> None:
        self.id = uuid.uuid4()
        self.name = name
        self.stopped = False
        self._ended = threading.Event()
        self._stop_error = stop_error

    def stop(self) -> None:
        self.stopped = True
        self._ended.set()
        if self._stop_error is not None:
            raise self._stop_error

    def awaitTermination(self) -> None:
        self._ended.wait(30)


def fake_starter(query: FakeQuery) -> QueryStarter:
    return lambda _spark, _ctx: cast(Any, query)


def progress_event(
    query: FakeQuery,
    *,
    sink_rows: int = 7,
    batch_ms: int = 120,
    rows: int = 7,
    sources: list[Any] | None = None,
    state_operators: list[Any] | None = None,
) -> Any:
    return SimpleNamespace(
        progress=SimpleNamespace(
            id=query.id,
            name=query.name,
            batchId=3,
            numInputRows=rows,
            inputRowsPerSecond=1.5,
            batchDuration=batch_ms,
            sink=SimpleNamespace(numOutputRows=sink_rows),
            sources=[] if sources is None else sources,
            stateOperators=[] if state_operators is None else state_operators,
        )
    )


def state_operator(memory_bytes: int, rows: int, dropped: int = 0) -> Any:
    """A ``StateOperatorProgress``: what the listener reads of it."""
    return SimpleNamespace(
        memoryUsedBytes=memory_bytes, numRowsTotal=rows, numRowsDroppedByWatermark=dropped
    )


def kafka_source(behind: Any, *, end_offset: Any = None, latest_offset: Any = None) -> Any:
    """A Kafka ``SourceProgress``: its metrics are strings, as Spark reports them."""
    return SimpleNamespace(
        metrics={"maxOffsetsBehindLatest": behind, "minOffsetsBehindLatest": "0"},
        endOffset=end_offset,
        latestOffset=latest_offset,
    )


@pytest.fixture
def ctx(
    streaming_settings: StreamingSettings, s3_settings: S3Settings, tmp_path: Path
) -> StreamingContext:
    return StreamingContext(
        # No control plane unless a test asks for one: it would bind the port.
        settings=streaming_settings.model_copy(
            update={"heartbeat_path": tmp_path / "heartbeat", "control_port": 0}
        ),
        kafka=KafkaSettings(bootstrap_servers="broker:9092", _env_file=None),
        s3=s3_settings,
    )


def fake_session() -> MagicMock:
    return MagicMock(name="spark")


def listener_of(spark: MagicMock) -> ProgressListener:
    listener = spark.streams.addListener.call_args.args[0]
    assert isinstance(listener, ProgressListener)
    return listener


def run_with(
    ctx: StreamingContext,
    names: list[str],
    queries: dict[str, QueryStarter],
    clock: FakeClock,
    stop: threading.Event,
    spark: Any = None,
    **kwargs: Any,
) -> int:
    session = spark if spark is not None else fake_session()
    monotonic = kwargs.pop("monotonic", clock.monotonic)
    return run_streaming(
        ctx,
        names,
        stop,
        session_factory=lambda *_args, **_kwargs: session,
        clock=clock,
        monotonic=monotonic,
        queries=queries,
        **kwargs,
    )


def test_the_known_queries_and_their_tables() -> None:
    assert dict(driver.QUERIES) == {
        "bronze": start_bronze,
        "silver": start_silver,
        "cp_metrics_1m": start_cp_metrics,
        "site_power_15m": start_site_power,
        "charging_sessions": start_sessions,
    }
    assert dict(driver.TABLES_BY_QUERY) == {
        "bronze": (BRONZE_EVENTS,),
        "silver": (BRONZE_EVENTS, *SILVER_TABLES, SILVER_QUARANTINE),
        # the reference the site query joins is plain Parquet, not a Delta table
        "cp_metrics_1m": (SILVER_METER_VALUES, CP_METRICS_1M),
        "site_power_15m": (CP_METRICS_1M, SITE_POWER_15M),
        "charging_sessions": (
            SILVER_SESSION_STARTED,
            SILVER_SESSION_ENDED,
            SILVER_PAYMENT_RECEIPTS,
            CHARGING_SESSIONS,
        ),
    }
    assert dict(driver.STARTUP_CHECKS) == {
        "site_power_15m": (check_reference,),
        "charging_sessions": (check_reference,),
    }
    with pytest.raises(TypeError):
        cast(Any, driver.QUERIES)["gold"] = start_bronze
    with pytest.raises(TypeError):
        cast(Any, driver.STARTUP_CHECKS)["gold"] = ()


def test_an_unknown_query_name_fails_before_any_spark_work(ctx: StreamingContext) -> None:
    factory = MagicMock()

    with pytest.raises(
        ValueError,
        match=(
            r"unknown query nope.*known queries: "
            r"bronze, charging_sessions, cp_metrics_1m, silver, site_power_15m"
        ),
    ):
        run_streaming(ctx, ["bronze", "nope"], threading.Event(), session_factory=factory)

    factory.assert_not_called()


def test_no_query_at_all_is_refused_before_any_spark_work(ctx: StreamingContext) -> None:
    factory = MagicMock()

    with pytest.raises(ValueError, match="no query requested"):
        run_streaming(ctx, [], threading.Event(), session_factory=factory)

    factory.assert_not_called()


# --- start-up ------------------------------------------------------------------------------------


def test_the_session_factory_receives_the_ui_flag_of_the_settings(ctx: StreamingContext) -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    query = FakeQuery("q")
    query.stop()

    def factory(*args: Any, **kwargs: Any) -> Any:
        calls.append((args, kwargs))
        return fake_session()

    for ui in (False, True):
        with_ui = StreamingContext(ctx.settings.model_copy(update={"ui": ui}), ctx.kafka, ctx.s3)
        run_streaming(
            with_ui,
            ["q"],
            threading.Event(),
            session_factory=factory,
            clock=FakeClock(),
            queries={"q": fake_starter(query)},
        )

    assert [kwargs["ui"] for _args, kwargs in calls] == [False, True]
    assert calls[0][0][2] == "streamhouse-streaming"


@pytest.mark.parametrize(("baked", "expected"), [(False, SPARK_PACKAGES), (True, ())])
def test_the_packages_are_resolved_unless_the_image_bakes_the_jars(
    ctx: StreamingContext, baked: bool, expected: tuple[str, ...]
) -> None:
    packages: list[Any] = []
    query = FakeQuery("q")
    query.stop()

    def factory(*_args: Any, **kwargs: Any) -> Any:
        packages.append(kwargs["packages"])
        return fake_session()

    settings = ctx.settings.model_copy(update={"jars_baked": baked})
    run_streaming(
        StreamingContext(settings, ctx.kafka, ctx.s3),
        ["q"],
        threading.Event(),
        session_factory=factory,
        clock=FakeClock(),
        queries={"q": fake_starter(query)},
    )

    assert packages == [tuple(expected)]


def test_after_session_runs_once_with_the_session_before_the_tables_are_checked(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    session = fake_session()
    query = FakeQuery("q")
    query.stop()

    def ensure(_spark: Any, _uri: str, _spec: Any) -> bool:
        events.append("ensure")
        return False

    monkeypatch.setattr(driver, "ensure_table", ensure)
    monkeypatch.setattr(driver, "assert_compatible", lambda *_args: None)

    run_streaming(
        ctx,
        ["q"],
        threading.Event(),
        session_factory=lambda *_a, **_k: session,
        clock=FakeClock(),
        queries={"q": fake_starter(query)},
        after_session=lambda spark: events.append("after" if spark is session else "other"),
    )

    assert events[0] == "after"
    assert events.count("after") == 1


def test_a_session_that_never_starts_is_tried_six_times_and_the_error_names_spark(
    ctx: StreamingContext,
) -> None:
    clock = FakeClock()
    attempts_at: list[float] = []

    def factory(*_args: Any, **_kwargs: Any) -> SparkSession:
        attempts_at.append(clock.elapsed)
        raise RuntimeError("JVM did not start\n\tat org.apache.spark.Something(Foo.java:1)")

    with capture_logs() as logs, pytest.raises(StartupError) as raised:
        run_streaming(ctx, ["bronze"], threading.Event(), session_factory=factory, clock=clock)

    # Waits of 5, 10, 20, 40 and 60 s between the six attempts, slept in slices of one second.
    assert attempts_at == [0, 5, 15, 35, 75, 135]
    assert set(clock.slept) == {1}
    message = str(raised.value)
    assert message.startswith("Spark is not available after 6 attempts")
    assert "JVM did not start" in message
    assert "org.apache" not in message  # first line only: no stack trace
    retries = [log for log in logs if log["event"] == "startup_retry"]
    assert [log["attempt"] for log in retries] == [1, 2, 3, 4, 5]
    assert all(log["dependency"] == "Spark" for log in retries)
    assert all(log["log_level"] == "warning" for log in retries)
    details = [log for log in logs if log["event"] == "startup_failure_detail"]
    assert len(details) == 6
    assert all(log["log_level"] == "debug" and log["exc_info"] is True for log in details)


def test_a_table_check_that_keeps_failing_names_s3_and_reuses_the_session(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = MagicMock(return_value=fake_session())
    monkeypatch.setattr(driver, "ensure_table", MagicMock(side_effect=OSError("bucket gone")))
    clock = FakeClock()

    with (
        capture_logs(),  # also keeps structlog from rendering six rich tracebacks
        pytest.raises(
            StartupError, match=r"^S3 is not available after 6 attempts: OSError: bucket gone$"
        ),
    ):
        run_streaming(ctx, ["bronze"], threading.Event(), session_factory=sessions, clock=clock)

    sessions.assert_called_once()
    assert clock.elapsed == 135
    assert set(clock.slept) == {1}


@pytest.mark.parametrize(
    "error",
    [
        ProtocolError("s3a://lakehouse/bronze/events is not readable by DuckDB: deletionVectors"),
        ValueError("s3a://lakehouse/bronze/events: unexpected schema"),
    ],
    ids=["protocol", "value"],
)
def test_a_table_that_cannot_be_used_ends_the_start_up_at_once_and_names_the_table(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch, error: ValueError
) -> None:
    # Deterministic: retrying would only report a drifted table as an S3 outage two minutes later.
    sessions = MagicMock(return_value=fake_session())
    monkeypatch.setattr(driver, "ensure_table", MagicMock(return_value=False))
    check = MagicMock(side_effect=error)
    monkeypatch.setattr(driver, "assert_compatible", check)
    clock = FakeClock()

    with capture_logs() as logs, pytest.raises(StartupError) as raised:
        run_streaming(ctx, ["bronze"], threading.Event(), session_factory=sessions, clock=clock)

    check.assert_called_once()
    assert clock.slept == []
    message = str(raised.value)
    assert message.startswith("table bronze_events cannot be used: ")
    assert str(error) in message
    assert "not available" not in message
    assert [log["event"] for log in logs if log["event"] == "startup_retry"] == []


def test_a_session_factory_value_error_is_not_retried(ctx: StreamingContext) -> None:
    factory = MagicMock(side_effect=ValueError("master URL must start with spark:// or local"))
    clock = FakeClock()

    with (
        capture_logs(),
        pytest.raises(StartupError, match=r"^Spark cannot start: ValueError: master URL"),
    ):
        run_streaming(ctx, ["bronze"], threading.Event(), session_factory=factory, clock=clock)

    factory.assert_called_once()
    assert clock.slept == []


def test_a_stop_during_the_start_up_waits_ends_the_run_with_zero_before_the_next_attempt(
    ctx: StreamingContext,
) -> None:
    # SIGTERM while S3 or Spark is still coming up: compose would SIGKILL a driver deaf to it.
    stop = threading.Event()
    clock = FakeClock(lambda c: stop.set() if c.elapsed >= 8 else None)  # 3 s into the 2nd wait
    attempts_at: list[float] = []

    def factory(*_args: Any, **_kwargs: Any) -> SparkSession:
        attempts_at.append(clock.elapsed)
        raise RuntimeError("JVM did not start")

    with capture_logs() as logs:
        code = run_streaming(ctx, ["bronze"], stop, session_factory=factory, clock=clock)

    assert code == 0
    assert attempts_at == [0, 5]  # the third attempt (at 15 s) never happens
    assert clock.elapsed == 8  # noticed within the one-second slice
    assert "stop_requested_during_startup" in [log["event"] for log in logs]


def test_tables_are_ensured_and_checked_before_any_query_starts(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    attempts: list[str] = []
    clock = FakeClock()
    attempts_at: list[float] = []

    def ensure(_spark: Any, uri: str, spec: Any) -> bool:
        attempts.append(spec.name)
        attempts_at.append(clock.elapsed)
        if len(attempts) == 1:
            raise OSError("S3 is warming up")  # the first attempt fails, the second succeeds
        events.append(f"ensure {spec.name} {uri}")
        return True

    def assert_ok(_spark: Any, uri: str) -> None:
        events.append(f"assert {uri}")

    query = FakeQuery("fake")

    def starter(_spark: Any, _ctx: Any) -> Any:
        events.append("start")
        query.stop()  # ends by itself
        return query

    monkeypatch.setattr(driver, "ensure_table", ensure)
    monkeypatch.setattr(driver, "assert_compatible", assert_ok)
    monkeypatch.setattr(driver, "TABLES_BY_QUERY", {"fake": (BRONZE_EVENTS, BRONZE_EVENTS)})

    code = run_with(ctx, ["fake"], {"fake": starter}, clock, threading.Event())

    uri = ctx.uri(BRONZE_EVENTS)
    assert code == 0
    assert attempts_at == [0, 5]  # the second attempt after the 5 s wait
    assert events == [f"ensure bronze_events {uri}", f"assert {uri}", "start"]  # one table, once


def test_a_missing_reference_is_retried_like_an_outage_and_the_query_starts_once_it_appears(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The producer exports the reference when it starts: the driver may come up first.
    clock = FakeClock()
    checked_at: list[float] = []
    uri = ctx.reference_uri("charge_points")

    def check(_spark: Any, _ctx: Any) -> None:
        checked_at.append(clock.elapsed)
        if len(checked_at) < 3:
            raise MissingReferenceError(f"the reference table {uri} does not exist")

    query = FakeQuery("fake")
    started: list[float] = []

    def starter(_spark: Any, _ctx: Any) -> Any:
        started.append(clock.elapsed)
        query.stop()
        return query

    monkeypatch.setattr(driver, "ensure_table", MagicMock(return_value=False))
    monkeypatch.setattr(driver, "assert_compatible", MagicMock())
    monkeypatch.setattr(driver, "TABLES_BY_QUERY", {"fake": (BRONZE_EVENTS,)})
    monkeypatch.setattr(driver, "STARTUP_CHECKS", {"fake": (check, check)})

    with capture_logs() as logs:
        code = run_with(ctx, ["fake"], {"fake": starter}, clock, threading.Event())

    assert code == 0
    assert checked_at == [0, 5, 15]  # once per attempt: the same check twice runs once
    assert started == [15]
    retries = [log for log in logs if log["event"] == "startup_retry"]
    assert [(log["dependency"], log["attempt"]) for log in retries] == [
        ("Reference data", 1),
        ("Reference data", 2),
    ]
    assert all(uri in log["error"] for log in retries)


def test_a_reference_that_never_appears_ends_the_start_up_naming_it(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = FakeClock()
    uri = ctx.reference_uri("charge_points")
    check = MagicMock(side_effect=MissingReferenceError(f"the reference table {uri} is missing"))
    monkeypatch.setattr(driver, "ensure_table", MagicMock(return_value=False))
    monkeypatch.setattr(driver, "assert_compatible", MagicMock())
    monkeypatch.setattr(driver, "STARTUP_CHECKS", {"site_power_15m": (check,)})

    with capture_logs(), pytest.raises(StartupError) as raised:
        run_with(ctx, ["site_power_15m"], dict(driver.QUERIES), clock, threading.Event())

    assert check.call_count == 6
    assert clock.elapsed == 135
    assert str(raised.value).startswith("Reference data is not available after 6 attempts: ")
    assert uri in str(raised.value)


# --- supervision ---------------------------------------------------------------------------------


def test_each_query_starts_in_its_own_thread_and_scheduler_pool(ctx: StreamingContext) -> None:
    spark = fake_session()
    seen: list[tuple[str, str]] = []
    queries: dict[str, QueryStarter] = {}
    fakes = {name: FakeQuery(name) for name in ("a", "b")}

    def starter_for(name: str) -> QueryStarter:
        def start(_spark: Any, _ctx: Any) -> Any:
            seen.append((name, threading.current_thread().name))
            fakes[name].stop()
            return fakes[name]

        return start

    for name in fakes:
        queries[name] = starter_for(name)

    code = run_with(ctx, ["a", "b"], queries, FakeClock(), threading.Event(), spark)

    assert code == 0
    assert sorted(seen) == [("a", "query-a"), ("b", "query-b")]
    pools = [call.args for call in spark.sparkContext.setLocalProperty.call_args_list]
    assert sorted(pools) == [("spark.scheduler.pool", "a"), ("spark.scheduler.pool", "b")]


def test_stop_stops_every_query_and_returns_zero(ctx: StreamingContext) -> None:
    spark = fake_session()
    fakes = [FakeQuery("a"), FakeQuery("b")]
    stop = threading.Event()
    clock = FakeClock(lambda c: stop.set() if c.elapsed >= 3 else None)

    code = run_with(ctx, ["a", "b"], {q.name: fake_starter(q) for q in fakes}, clock, stop, spark)

    assert code == 0
    assert all(q.stopped for q in fakes)
    spark.streams.removeListener.assert_called_once_with(listener_of(spark))


def test_a_query_that_ends_cleanly_leaves_the_supervision_and_the_run_ends_without_it(
    ctx: StreamingContext,
) -> None:
    done, long_running = FakeQuery("done"), FakeQuery("long")
    stop = threading.Event()
    clock = FakeClock(lambda c: stop.set() if c.elapsed >= 4 else None)

    def start_done(_spark: Any, _ctx: Any) -> Any:
        done.stop()  # a bounded trigger: the query finishes by itself
        return done

    code = run_with(
        ctx, ["done", "long"], {"done": start_done, "long": fake_starter(long_running)}, clock, stop
    )

    assert code == 0
    assert long_running.stopped  # it kept running until stop: the finished one did not end the run


def test_a_stop_that_arrives_while_a_query_is_starting_stops_it_once_started(
    ctx: StreamingContext,
) -> None:
    query = FakeQuery("slow")

    def slow_start(_spark: Any, _ctx: Any) -> Any:
        time.sleep(0.3)
        return query

    stop = threading.Event()
    stop.set()

    code = run_with(ctx, ["slow"], {"slow": slow_start}, FakeClock(), stop)

    assert code == 0
    assert query.stopped


def test_a_query_that_cannot_start_fails_the_run_and_stops_the_others(
    ctx: StreamingContext,
) -> None:
    healthy = FakeQuery("healthy")

    def broken(_spark: Any, _ctx: Any) -> Any:
        raise RuntimeError("Kafka unreachable\n\tat some.java.Frame")

    with capture_logs() as logs:
        code = run_with(
            ctx,
            ["broken", "healthy"],
            {"broken": broken, "healthy": fake_starter(healthy)},
            FakeClock(),
            threading.Event(),
        )

    assert code == 1
    assert healthy.stopped
    errors = [log for log in logs if log["log_level"] == "error"]
    assert errors == [
        {
            "event": "query_failed",
            "query": "broken",
            "error": "RuntimeError: Kafka unreachable",
            "log_level": "error",
        }
    ]


def test_a_failure_recorded_in_the_tick_of_a_stop_still_ends_the_run_with_one(
    ctx: StreamingContext,
) -> None:
    def broken(_spark: Any, _ctx: Any) -> Any:
        raise RuntimeError("Kafka unreachable")

    stop = threading.Event()
    stop.set()  # the stop and the failure land in the same tick

    with capture_logs() as logs:
        code = run_with(ctx, ["broken"], {"broken": broken}, FakeClock(), stop)

    assert code == 1
    failed = [log for log in logs if log["event"] == "query_failed"]
    assert [(log["query"], log["error"]) for log in failed] == [
        ("broken", "RuntimeError: Kafka unreachable")
    ]


def test_a_query_that_cannot_be_stopped_does_not_keep_the_others_running(
    ctx: StreamingContext,
) -> None:
    stubborn = FakeQuery("stubborn", stop_error=RuntimeError("JVM busy"))
    other = FakeQuery("other")
    stop = threading.Event()
    clock = FakeClock(lambda c: stop.set() if c.elapsed >= 2 else None)

    with capture_logs() as logs:
        code = run_with(
            ctx,
            ["stubborn", "other"],
            {"stubborn": fake_starter(stubborn), "other": fake_starter(other)},
            clock,
            stop,
        )

    assert code == 0
    assert other.stopped
    assert [log["event"] for log in logs if log["log_level"] == "warning"] == ["query_stop_failed"]


# --- heartbeat -----------------------------------------------------------------------------------


def test_the_heartbeat_follows_progress_and_stops_when_a_query_stops_progressing(
    ctx: StreamingContext,
) -> None:
    query = FakeQuery("q")
    spark = fake_session()
    stop = threading.Event()
    path = ctx.settings.heartbeat_path
    assert path is not None
    snapshots: dict[int, str] = {}
    registered = threading.Event()

    def starter(_spark: Any, _ctx: Any) -> Any:
        registered.set()
        return query

    def on_sleep(clock: FakeClock) -> None:
        elapsed = int(clock.elapsed)
        if elapsed == 25 and path.exists():
            snapshots[elapsed] = path.read_text(encoding="utf-8")
        if elapsed <= 30:  # a batch ends every second until t0 + 30 s ...
            listener_of(spark).onQueryProgress(progress_event(query))
        if elapsed >= 70:  # ... then nothing, for 40 s
            stop.set()

    with capture_logs() as logs:
        code = run_with(
            ctx, ["q"], {"q": starter}, FakeClock(on_sleep), stop, spark, heartbeat_every_s=10
        )

    assert code == 0
    assert snapshots[25] == (T0 + timedelta(seconds=20)).isoformat()  # refreshed while progressing
    last_beat = datetime.fromisoformat(path.read_text(encoding="utf-8"))
    # Last progress at t0 + 30: the beat at +40 (10 s old) passes, from +50 (20 s > 15 s) none.
    assert T0 + timedelta(seconds=30) <= last_beat <= T0 + timedelta(seconds=45)
    assert any(log["event"] == "heartbeat_withheld" for log in logs)
    assert listener_of(spark).heartbeats_withheld >= 1


def test_a_stale_heartbeat_is_removed_before_start_up_and_rewritten_only_by_the_first_beat(
    ctx: StreamingContext,
) -> None:
    # The container's /tmp is a named volume: a heartbeat from the previous run would make the
    # healthcheck pass while the new JVM is still starting.
    path = ctx.settings.heartbeat_path
    assert path is not None
    stale = "2026-11-06T09:59:50+00:00"
    path.write_text(stale, encoding="utf-8")
    query = FakeQuery("q")
    spark = fake_session()
    stop = threading.Event()
    seen_at_start: list[bool] = []
    contents: list[str] = []

    def factory(*_args: Any, **_kwargs: Any) -> Any:
        seen_at_start.append(path.exists())
        return spark

    def on_sleep(clock: FakeClock) -> None:
        if path.exists():
            contents.append(path.read_text(encoding="utf-8"))
        listener_of(spark).onQueryProgress(progress_event(query))
        if clock.elapsed >= 30:
            stop.set()

    clock = FakeClock(on_sleep)
    code = run_streaming(
        ctx,
        ["q"],
        stop,
        session_factory=factory,
        clock=clock,
        monotonic=clock.monotonic,
        queries={"q": fake_starter(query)},
        heartbeat_every_s=10,
    )

    assert code == 0
    assert seen_at_start == [False]  # gone before the session (the slow part) is created
    assert contents
    assert stale not in contents  # every heartbeat seen afterwards was written by this run
    assert all(datetime.fromisoformat(beat) >= T0 for beat in contents)


def test_an_idle_event_counts_as_progress_and_a_disabled_heartbeat_writes_nothing(
    ctx: StreamingContext, tmp_path: Path
) -> None:
    query = FakeQuery("q")
    spark = fake_session()
    stop = threading.Event()
    no_file = ctx.settings.model_copy(update={"heartbeat_path": None})
    ctx = StreamingContext(no_file, ctx.kafka, ctx.s3)

    def on_sleep(clock: FakeClock) -> None:
        listener_of(spark).onQueryIdle(SimpleNamespace(id=query.id))
        if clock.elapsed >= 30:
            stop.set()

    code = run_with(ctx, ["q"], {"q": fake_starter(query)}, FakeClock(on_sleep), stop, spark)

    assert code == 0
    assert list(tmp_path.iterdir()) == []


# --- the listener --------------------------------------------------------------------------------


def test_the_listener_logs_one_info_line_per_progress_event() -> None:
    query = FakeQuery("bronze")
    listener = ProgressListener(FakeClock())
    listener.register("bronze", str(query.id))

    with capture_logs() as logs:
        listener.onQueryProgress(progress_event(query))
        listener.onQueryProgress(progress_event(query, sink_rows=-1))

    assert logs[0] == {
        "event": "query_progress",
        "log_level": "info",
        "query": "bronze",
        "batch_id": 3,
        "num_input_rows": 7,
        "input_rows_per_second": 1.5,
        "batch_duration_ms": 120,
        "sink_rows": 7,
        "max_offsets_behind_latest": None,
        "offsets_behind_by_topic": None,
        "state_memory_bytes": None,
        "state_rows": None,
    }
    assert logs[1]["sink_rows"] is None  # Spark reports -1 when the sink does not count


def test_query_progress_logs_the_state_of_its_operators() -> None:
    query = FakeQuery("silver")
    listener = ProgressListener(FakeClock())
    listener.register("silver", str(query.id))
    operators = [state_operator(100 * 1024**2, 1000), state_operator(50 * 1024**2, 500)]
    without = progress_event(query)
    del without.progress.stateOperators  # a progress object without the attribute at all

    with capture_logs() as logs:
        listener.onQueryProgress(progress_event(query, state_operators=operators))
        listener.onQueryProgress(progress_event(query))
        listener.onQueryProgress(without)

    assert (logs[0]["state_memory_bytes"], logs[0]["state_rows"]) == (157286400, 1500)
    assert (logs[1]["state_memory_bytes"], logs[1]["state_rows"]) == (None, None)
    assert (logs[2]["state_memory_bytes"], logs[2]["state_rows"]) == (None, None)
    assert driver.state_totals(progress_event(query, state_operators=operators).progress) == (
        driver.StateTotals(memory_bytes=157286400, rows=1500, dropped=0)
    )
    assert set(listener.last_progress("silver") or {}) == {
        "at",
        "age_s",
        "last_input_age_s",
        "batch_id",
        "input_rows",
        "batch_duration_ms",
        "max_offsets_behind_latest",
        "offsets_behind_by_topic",
        "state_memory_bytes",
        "state_rows",
        "rows_dropped_by_watermark_total",
        "healthy",
    }


#: A failure as Spark words it: most of a public line goes before the root cause.
LONG_FAILURE = (
    "[STREAM_FAILED] Query [id = 3f1c, runId = 9a2b] terminated with exception: "
    + "x" * 260
    + " Caused by: java.io.FileNotFoundException: gone"
)


def test_the_driver_keeps_the_root_cause_of_a_failure_past_a_public_line(
    ctx: StreamingContext,
) -> None:
    query = FakeQuery("bronze")
    listener = ProgressListener(FakeClock())
    listener.register("bronze", str(query.id))

    def broken(_spark: Any, _ctx: Any) -> Any:
        raise RuntimeError(LONG_FAILURE)

    with capture_logs() as logs:
        listener.onQueryTerminated(cast(Any, SimpleNamespace(id=query.id, exception=LONG_FAILURE)))
        run_with(ctx, ["broken"], {"broken": broken}, FakeClock(), threading.Event())
    factory = MagicMock(side_effect=RuntimeError(LONG_FAILURE))
    with capture_logs() as starting, pytest.raises(StartupError) as raised:
        run_streaming(
            ctx, ["bronze"], threading.Event(), session_factory=factory, clock=FakeClock()
        )

    errors = {log["event"]: log["error"] for log in logs if log["log_level"] == "error"}
    assert errors == {
        "query_terminated": LONG_FAILURE,
        "query_failed": f"RuntimeError: {LONG_FAILURE}",
    }
    retries = [log["error"] for log in starting if log["event"] == "startup_retry"]
    assert retries == [f"RuntimeError: {LONG_FAILURE}"] * 5
    assert str(raised.value) == (
        f"Spark is not available after 6 attempts: RuntimeError: {LONG_FAILURE}"
    )


def test_the_listener_logs_an_error_only_for_a_query_that_ended_with_an_exception() -> None:
    query = FakeQuery("bronze")
    listener = ProgressListener(FakeClock())
    listener.register("bronze", str(query.id))
    started = cast(Any, SimpleNamespace())
    failed = cast(Any, SimpleNamespace(id=query.id, exception="boom\n  at frame"))
    clean = cast(Any, SimpleNamespace(id=query.id, exception=None))

    with capture_logs() as logs:
        listener.onQueryStarted(started)
        listener.onQueryTerminated(clean)
        listener.onQueryTerminated(failed)

    assert logs == [
        {"event": "query_terminated", "log_level": "error", "query": "bronze", "error": "boom"}
    ]


def test_progress_is_resolved_by_query_id_even_if_spark_names_the_query_differently() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    query = FakeQuery("silver_events")  # Spark's queryName, not the registry key
    listener.register("silver", str(query.id))
    clock.current = T0 + timedelta(seconds=10)
    listener.onQueryProgress(progress_event(query))
    clock.current = T0 + timedelta(seconds=20)  # 10 s since the event, 20 s since the start

    assert listener.healthy(["silver"], timedelta(seconds=15))


def test_progress_for_an_unknown_query_id_warns_once() -> None:
    listener = ProgressListener(FakeClock())
    stranger = FakeQuery("stranger")

    with capture_logs() as logs:
        listener.onQueryProgress(progress_event(stranger))
        listener.onQueryProgress(progress_event(stranger))
        listener.onQueryIdle(cast(Any, SimpleNamespace(id=stranger.id)))

    warnings = [log for log in logs if log["log_level"] == "warning"]
    assert warnings == [
        {
            "event": "progress_for_unknown_query",
            "log_level": "warning",
            "query_id": str(stranger.id),
            "query": "stranger",
        }
    ]


def test_health_needs_every_query_registered_and_recent() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    within = timedelta(seconds=15)

    assert listener.healthy([], within)
    assert not listener.healthy(["a"], within)  # not started yet
    listener.register("a", "id-a")
    listener.register("b", "id-b")
    clock.current = T0 + timedelta(seconds=10)
    listener._touch("id-a")
    clock.current = T0 + timedelta(seconds=20)
    assert not listener.healthy(["a", "b"], within)  # b is 20 s old
    assert listener.healthy(["a"], within)
    listener.forget("a")
    listener._touch("id-a")  # an event of a forgotten query is ignored
    assert not listener.healthy(["a"], within)


def test_a_slow_last_batch_widens_the_health_window_of_its_own_query_only() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    within = timedelta(seconds=15)
    slow, fast = FakeQuery("silver"), FakeQuery("bronze")
    listener.register("silver", str(slow.id))
    listener.register("bronze", str(fast.id))
    listener.onQueryProgress(progress_event(slow, batch_ms=30_000))
    listener.onQueryProgress(progress_event(fast, batch_ms=8_000))

    # A batch can take as long as the last one: three of them, 90 s, before silver is stuck.
    clock.current = T0 + timedelta(seconds=90)
    assert listener.healthy(["silver"], within)
    # 3 x 8 s is 24 s: bronze's window grows too, but not to silver's.
    assert not listener.healthy(["bronze"], within)
    clock.current = T0 + timedelta(seconds=24)
    assert listener.healthy(["silver", "bronze"], within)
    clock.current = T0 + timedelta(seconds=90, milliseconds=1)
    assert not listener.healthy(["silver"], within)


def test_short_batches_keep_the_window_and_a_short_batch_shrinks_it_again() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    within = timedelta(seconds=15)
    query = FakeQuery("silver")
    listener.register("silver", str(query.id))
    listener.onQueryProgress(progress_event(query, batch_ms=30_000))
    listener.onQueryProgress(progress_event(query, batch_ms=120))  # only the last batch counts

    clock.current = T0 + timedelta(seconds=15)
    assert listener.healthy(["silver"], within)
    clock.current = T0 + timedelta(seconds=16)
    assert not listener.healthy(["silver"], within)
    # An idle event and a batch without input rows (the one that only moves the watermark) are
    # progress, but say nothing of how long the next batch with data takes: the duration stays.
    listener.onQueryProgress(progress_event(query, batch_ms=10_000))
    listener.onQueryIdle(cast(Any, SimpleNamespace(id=query.id)))
    listener.onQueryProgress(progress_event(query, batch_ms=500, rows=0))
    clock.current = T0 + timedelta(seconds=16 + 30)
    assert listener.healthy(["silver"], within)
    # A forgotten query starts again from the plain window.
    listener.forget("silver")
    listener.register("silver", str(query.id))
    clock.current = T0 + timedelta(seconds=46 + 16)
    assert not listener.healthy(["silver"], within)


def test_the_learned_window_is_capped_at_ten_minutes() -> None:
    # One 10-minute catch-up batch must not hide a stuck query for 30 minutes.
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    within = timedelta(seconds=15)
    query = FakeQuery("silver")
    listener.register("silver", str(query.id))
    listener.onQueryProgress(progress_event(query, batch_ms=600_000))

    clock.current = T0 + timedelta(minutes=10)
    assert listener.healthy(["silver"], within)
    clock.current = T0 + timedelta(minutes=10, milliseconds=1)
    assert not listener.healthy(["silver"], within)
    # The cap never shrinks a plain window that is already longer.
    assert listener.healthy(["silver"], timedelta(minutes=11))


def test_last_progress_is_json_ready_and_follows_the_events() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock, within=timedelta(seconds=15), monotonic=clock.monotonic)
    query = FakeQuery("silver")

    assert listener.last_progress("silver") is None  # not registered
    listener.register("silver", str(query.id))
    assert listener.last_progress("silver") == {
        "at": T0.isoformat(),
        "age_s": 0.0,
        "last_input_age_s": 0.0,
        "batch_id": None,
        "input_rows": None,
        "batch_duration_ms": None,
        "max_offsets_behind_latest": None,
        "offsets_behind_by_topic": None,
        "state_memory_bytes": None,
        "state_rows": None,
        "rows_dropped_by_watermark_total": None,
        "healthy": True,
    }
    clock.current = T0 + timedelta(seconds=5)
    listener.onQueryProgress(progress_event(query, batch_ms=120, rows=7))
    clock.current = T0 + timedelta(seconds=9)
    listener.onQueryIdle(cast(Any, SimpleNamespace(id=query.id)))  # newer time, same batch
    expected = {
        "at": (T0 + timedelta(seconds=9)).isoformat(),
        "age_s": 0.0,
        "last_input_age_s": 4.0,
        "batch_id": 3,
        "input_rows": 7,
        "batch_duration_ms": 120,
        "max_offsets_behind_latest": None,
        "offsets_behind_by_topic": None,
        "state_memory_bytes": None,
        "state_rows": None,
        "rows_dropped_by_watermark_total": None,
        "healthy": True,
    }
    assert listener.last_progress("silver") == expected
    json.dumps(expected)
    clock.current = T0 + timedelta(seconds=25)
    assert listener.last_progress("silver")["healthy"] is False  # type: ignore[index]
    # an explicit window wins over the listener's own
    assert listener.last_progress("silver", timedelta(seconds=30))["healthy"] is True  # type: ignore[index]
    listener.forget("silver")
    assert listener.last_progress("silver") is None


def test_the_state_reaches_health_with_the_rows_dropped_by_the_watermark() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    query = FakeQuery("silver")
    listener.register("silver", str(query.id))
    operators = [
        state_operator(100 * 1024**2, 1000, dropped=2),
        state_operator(50 * 1024**2, 500, dropped=3),
    ]

    listener.onQueryProgress(progress_event(query, state_operators=operators))
    first = listener.last_progress("silver")
    assert first is not None
    assert first["state_memory_bytes"] == 157_286_400
    assert first["state_rows"] == 1500
    assert first["rows_dropped_by_watermark_total"] == 5

    listener.onQueryProgress(progress_event(query, state_operators=operators))
    second = listener.last_progress("silver")
    assert second is not None
    assert second["state_memory_bytes"] == 157_286_400
    assert second["state_rows"] == 1500
    assert second["rows_dropped_by_watermark_total"] == 10


def test_a_query_without_state_reports_none() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))

    listener.onQueryProgress(progress_event(query))
    last = listener.last_progress("bronze")

    assert last is not None
    assert last["state_memory_bytes"] is None
    assert last["state_rows"] is None
    assert last["rows_dropped_by_watermark_total"] is None


def test_the_kafka_lag_is_given_per_topic() -> None:
    end = json.dumps(
        {
            "ev.telemetry.meter_values": {"0": 100, "1": 200, "2": 50},
            "ev.telemetry.status": {"0": 5},
        }
    )
    latest = json.dumps(
        {
            "ev.telemetry.meter_values": {"0": 150, "1": 300},
            "ev.telemetry.status": {"0": 5},
        }
    )
    clock = FakeClock()
    listener = ProgressListener(clock, monotonic=clock.monotonic)
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))

    with capture_logs() as logs:
        listener.onQueryProgress(
            progress_event(
                query,
                sources=[kafka_source("100", end_offset=end, latest_offset=latest)],
            )
        )

    expected = {"ev.telemetry.meter_values": 150, "ev.telemetry.status": 0}
    assert logs[0]["offsets_behind_by_topic"] == expected
    last = listener.last_progress("bronze")
    assert last is not None
    assert last["offsets_behind_by_topic"] == expected

    # Clamped at zero if endOffset exceeds latestOffset; broken JSON, non-dicts or Delta -> None.
    ahead = progress_event(
        query,
        sources=[
            kafka_source(
                "0",
                end_offset='{"ev.sessions":{"0":10}}',
                latest_offset='{"ev.sessions":{"0":8}}',
            )
        ],
    ).progress
    assert driver.offsets_behind_by_topic(ahead) == {"ev.sessions": 0}
    for bad_sources in (
        [kafka_source("1", end_offset="not-json", latest_offset="{}")],
        [kafka_source("1", end_offset="[]", latest_offset="{}")],
        [kafka_source("1", end_offset='{"t": []}', latest_offset='{"t": {}}')],
        [kafka_source("1", end_offset='{"t": {"0": "x"}}', latest_offset='{"t": {"0": 1}}')],
        [kafka_source("1", end_offset=None, latest_offset=None)],
        [SimpleNamespace(metrics={"numFilesOutstanding": "3"})],
        [],
    ):
        bad_progress = progress_event(query, sources=bad_sources).progress
        assert driver.offsets_behind_by_topic(bad_progress) is None


def test_the_age_of_the_last_progress_is_monotonic_and_ignores_the_wall_clock_steps() -> None:
    clock = FakeClock()
    mono = 100.0
    listener = ProgressListener(clock, within=timedelta(seconds=15), monotonic=lambda: mono)
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))
    listener.onQueryProgress(progress_event(query))

    # Wall clock steps backward by 7 s while monotonic only moves 1 s: age is never negative.
    clock.current = T0 - timedelta(seconds=7)
    mono = 101.0
    back = listener.last_progress("bronze")
    assert back is not None
    assert back["age_s"] == 1.0
    assert back["healthy"] is True

    # Wall clock jumps forward by 20 s (past 15 s window), monotonic is only +3 s: still healthy.
    clock.current = T0 + timedelta(seconds=20)
    mono = 103.0
    jumped = listener.last_progress("bronze")
    assert jumped is not None
    assert jumped["age_s"] == 3.0
    assert jumped["healthy"] is True
    assert listener.healthy(["bronze"], timedelta(seconds=15)) is True


def test_last_input_age_counts_from_the_last_batch_with_rows() -> None:
    clock = FakeClock()
    mono = 0.0
    listener = ProgressListener(clock, monotonic=lambda: mono)
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))
    assert listener.last_progress("bronze")["last_input_age_s"] == 0.0  # type: ignore[index]

    listener.onQueryProgress(progress_event(query, rows=12))  # batch with rows at m = 0
    mono = 40.0
    listener.onQueryProgress(progress_event(query, rows=0, batch_ms=10))  # empty batch
    mono = 98.0
    listener.onQueryIdle(cast(Any, SimpleNamespace(id=query.id)))  # idle event
    mono = 100.0

    last = listener.last_progress("bronze")
    assert last is not None
    assert last["last_input_age_s"] == 100.0
    assert last["age_s"] == 2.0


def test_last_input_age_counts_from_the_start_until_the_first_batch_with_rows() -> None:
    # A driver that starts without traffic is alive (idle events) but has never ingested a row:
    # its input age grows from the start of the query, so the idle rule can see it.
    clock = FakeClock()
    mono = 0.0
    listener = ProgressListener(clock, monotonic=lambda: mono)
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))

    for tick in range(1, 3601):  # ten hours of idle events, one every 10 s
        mono = tick * 10.0
        listener.onQueryIdle(cast(Any, SimpleNamespace(id=query.id)))

    idle = listener.last_progress("bronze")
    assert idle is not None
    assert idle["last_input_age_s"] == 36_000.0
    assert idle["age_s"] == 0.0
    assert idle["healthy"] is True

    listener.onQueryProgress(progress_event(query, rows=12))
    fed = listener.last_progress("bronze")
    assert fed is not None
    assert fed["last_input_age_s"] == 0.0


def test_a_driver_that_never_received_rows_raises_ingest_idle(ctx: StreamingContext) -> None:
    clock = FakeClock()
    mono = 0.0
    listener = ProgressListener(clock, monotonic=lambda: mono)
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))
    for tick in range(1, 191):  # idle events every 10 s up to m = 1 900
        mono = tick * 10.0
        listener.onQueryIdle(cast(Any, SimpleNamespace(id=query.id)))
    token = secrets.token_hex(8)
    server = ControlServer(
        ctx,
        listener,
        cast(Any, {"bronze": SimpleNamespace(isActive=True)}),
        cast(Any, SimpleNamespace(running=None, last=None, last_by_op={})),
        token,
        listener.within,
        queries=["bronze"],
    )

    status, health, _ = server.handle("GET", "/health", f"Bearer {token}")
    observation = Observation(
        health=cast(dict[str, Any], health),
        health_failed=False,
        api_ready_status=None,
        api_watched=False,
        api_metrics=None,
        api_metrics_failed=False,
    )

    assert status == 200  # a healthy driver: every query alive and within its window
    alerts = evaluate(observation, AlertThresholds())
    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("ingest_idle", "warning", {})
    ]


@pytest.mark.parametrize(
    ("sources", "behind"),
    [
        ([kafka_source("1234")], 1234),  # Spark reports the metrics as strings
        ([kafka_source(56)], 56),
        ([SimpleNamespace(metrics={}), kafka_source("7")], 7),  # the first source that has it
        ([SimpleNamespace(metrics={"numFilesOutstanding": "3"})], None),  # a Delta source
        ([SimpleNamespace(metrics=None)], None),
        ([kafka_source("not a number")], None),
        ([], None),
    ],
)
def test_the_kafka_lag_in_offsets_is_logged_and_kept_when_the_source_reports_it(
    sources: list[Any], behind: int | None
) -> None:
    listener = ProgressListener(FakeClock())
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))

    with capture_logs() as logs:
        listener.onQueryProgress(progress_event(query, sources=sources))

    assert logs[0]["max_offsets_behind_latest"] == behind
    last = listener.last_progress("bronze")
    assert last is not None
    assert last["max_offsets_behind_latest"] == behind


def test_a_progress_without_sources_has_no_kafka_lag() -> None:
    listener = ProgressListener(FakeClock())
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))
    event = progress_event(query)
    del event.progress.sources

    listener.onQueryProgress(event)

    assert listener.last_progress("bronze")["max_offsets_behind_latest"] is None  # type: ignore[index]


def test_an_empty_batch_updates_the_batch_id_and_rows_but_keeps_the_duration() -> None:
    clock = FakeClock()
    listener = ProgressListener(clock)
    query = FakeQuery("bronze")
    listener.register("bronze", str(query.id))
    listener.onQueryProgress(progress_event(query, batch_ms=900, rows=4))
    listener.onQueryProgress(progress_event(query, batch_ms=10, rows=0))

    last = listener.last_progress("bronze")

    assert last is not None
    assert (last["batch_id"], last["input_rows"], last["batch_duration_ms"]) == (3, 0, 10)


class FakeControl:
    """A control plane that records how it was built, started and stopped."""

    def __init__(self, *args: Any) -> None:
        self.args = args
        self.events: list[str] = []

    def start(self) -> None:
        self.events.append("start")

    def stop(self) -> None:
        self.events.append("stop")


def test_the_control_plane_starts_after_the_queries_and_stops_before_they_do(
    ctx: StreamingContext,
) -> None:
    ctx = StreamingContext(
        ctx.settings.model_copy(update={"control_port": 8090}), ctx.kafka, ctx.s3
    )
    spark = fake_session()
    built: list[FakeControl] = []
    query = FakeQuery("a")
    stop = threading.Event()
    clock = FakeClock(lambda c: stop.set() if c.elapsed >= 3 else None)
    order: list[str] = []
    original_stop = query.stop

    def stopping() -> None:
        order.append("query stopped")
        original_stop()

    query.stop = stopping  # type: ignore[method-assign]

    def factory(*args: Any) -> FakeControl:
        control = FakeControl(*args)
        original = control.stop
        control.stop = lambda: (order.append("control stopped"), original())  # type: ignore[method-assign]
        built.append(control)
        return control

    code = run_with(
        ctx, ["a"], {"a": fake_starter(query)}, clock, stop, spark, control_factory=factory
    )

    assert code == 0
    [control] = built
    got_ctx, got_spark, listener, handles, within, names = control.args
    assert names == ["a"]
    assert (got_ctx, got_spark) == (ctx, spark)
    assert listener is listener_of(spark)
    assert dict(handles) == {"a": query}
    assert within == timedelta(seconds=3 * ctx.settings.trigger_seconds)
    assert control.events == ["start", "stop"]
    assert order == ["control stopped", "query stopped"]


def test_a_control_port_of_zero_starts_no_control_plane(ctx: StreamingContext) -> None:
    assert ctx.settings.control_port == 0
    factory = MagicMock()
    query = FakeQuery("a")
    stop = threading.Event()
    clock = FakeClock(lambda c: stop.set() if c.elapsed >= 2 else None)

    code = run_with(ctx, ["a"], {"a": fake_starter(query)}, clock, stop, control_factory=factory)

    assert code == 0
    factory.assert_not_called()


def test_a_control_plane_that_cannot_start_stops_the_queries_and_raises(
    ctx: StreamingContext,
) -> None:
    ctx = StreamingContext(
        ctx.settings.model_copy(update={"control_port": 8090}), ctx.kafka, ctx.s3
    )
    query = FakeQuery("a")
    control = MagicMock()
    control.start.side_effect = OSError("address already in use")

    with pytest.raises(OSError, match="address already in use"):
        run_with(
            ctx,
            ["a"],
            {"a": fake_starter(query)},
            FakeClock(),
            threading.Event(),
            control_factory=lambda *_args: control,
        )

    assert query.stopped
    control.stop.assert_called_once_with()


def test_a_control_factory_that_raises_still_stops_and_joins_the_queries(
    ctx: StreamingContext,
) -> None:
    ctx = StreamingContext(
        ctx.settings.model_copy(update={"control_port": 8090}), ctx.kafka, ctx.s3
    )
    query = FakeQuery("a")

    def broken(*_args: Any) -> Any:
        raise RuntimeError("no control plane today")

    with pytest.raises(RuntimeError, match="no control plane today"):
        run_with(
            ctx,
            ["a"],
            {"a": fake_starter(query)},
            FakeClock(),
            threading.Event(),
            control_factory=broken,
        )

    assert query.stopped


def test_a_control_plane_that_fails_to_stop_still_lets_the_queries_stop(
    ctx: StreamingContext,
) -> None:
    ctx = StreamingContext(
        ctx.settings.model_copy(update={"control_port": 8090}), ctx.kafka, ctx.s3
    )
    query = FakeQuery("a")
    control = MagicMock()
    control.stop.side_effect = OSError("socket already closed")
    stop = threading.Event()
    clock = FakeClock(lambda c: stop.set() if c.elapsed >= 2 else None)

    with pytest.raises(OSError, match="socket already closed"):
        run_with(
            ctx,
            ["a"],
            {"a": fake_starter(query)},
            clock,
            stop,
            control_factory=lambda *_args: control,
        )

    assert query.stopped


def test_the_default_control_plane_is_the_real_one() -> None:
    import inspect

    from streamhouse.streaming.control import control_plane

    default = inspect.signature(run_streaming).parameters["control_factory"].default
    assert default is control_plane


def test_the_listener_window_is_the_heartbeat_window(ctx: StreamingContext) -> None:
    spark = fake_session()
    stop = threading.Event()
    stop.set()

    run_with(
        ctx,
        ["a"],
        {"a": fake_starter(FakeQuery("a"))},
        FakeClock(),
        stop,
        spark,
        control_factory=FakeControl,
    )

    assert listener_of(spark).within == timedelta(seconds=3 * ctx.settings.trigger_seconds)


# --- real Spark ----------------------------------------------------------------------------------


def rate_query(name: str, *, batch: Callable[[DataFrame, int], None] | None = None) -> QueryStarter:
    """A query without Kafka: the ``rate`` source into a ``noop`` sink (or ``foreachBatch``)."""

    def start(spark: SparkSession, _ctx: StreamingContext) -> Any:
        writer = (
            spark.readStream.format("rate")
            .option("rowsPerSecond", 5)
            .load()
            .writeStream.queryName(name)
            .trigger(processingTime="1 second")
        )
        writer = writer.foreachBatch(batch) if batch else writer.format("noop")
        return writer.start()

    return start


def test_a_real_query_logs_progress_refreshes_the_heartbeat_and_stops_on_request(
    ctx: StreamingContext, spark: SparkSession
) -> None:
    # Wall time: Spark needs about a second per batch and the heartbeat tick is one second.
    path = ctx.settings.heartbeat_path
    assert path is not None
    stop = threading.Event()
    beats: set[str] = set()
    progressed = threading.Event()

    def watch(logs: list[dict[str, Any]]) -> None:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and not stop.is_set():
            if path.exists():
                beats.add(path.read_text(encoding="utf-8"))
            if any(log["event"] == "query_progress" for log in list(logs)):
                progressed.set()
            if progressed.is_set() and len(beats) >= 2:
                break
            time.sleep(0.2)
        stop.set()

    with capture_logs() as logs:
        watcher = threading.Thread(target=watch, args=(logs,))
        watcher.start()
        code = run_streaming(
            ctx,
            ["rate"],
            stop,
            session_factory=lambda *_a, **_k: spark,
            queries={"rate": rate_query("rate")},
            heartbeat_every_s=1,
        )
        watcher.join()

    assert code == 0
    assert progressed.is_set()
    assert len(beats) >= 2  # the file was refreshed with a newer time
    progress = next(log for log in logs if log["event"] == "query_progress")
    assert progress["query"] == "rate"
    assert set(progress) >= {
        "batch_id",
        "num_input_rows",
        "input_rows_per_second",
        "batch_duration_ms",
        "sink_rows",
        "max_offsets_behind_latest",
    }
    assert not [q for q in spark.streams.active if q.name == "rate"]  # stopped


def test_a_batch_that_raises_ends_the_run_with_one_and_logs_the_error(
    ctx: StreamingContext, spark: SparkSession
) -> None:
    # Wall time: the failure surfaces after the first micro-batch. The watchdog bounds the test:
    # if the failure were never noticed, it stops the run after 60 s (and the code is then 0).
    def explode(_df: DataFrame, _batch_id: int) -> None:
        raise ValueError("bad batch")

    stop = threading.Event()
    watchdog = threading.Timer(60, stop.set)
    watchdog.daemon = True
    watchdog.start()
    try:
        with capture_logs() as logs:
            code = run_streaming(
                ctx,
                ["bad", "ok"],
                stop,
                session_factory=lambda *_a, **_k: spark,
                queries={"bad": rate_query("bad", batch=explode), "ok": rate_query("ok")},
                heartbeat_every_s=1,
            )
    finally:
        watchdog.cancel()

    assert not stop.is_set(), "the failure was not noticed within 60 s"
    assert code == 1
    failed = [log for log in logs if log["event"] == "query_failed"]
    assert [log["query"] for log in failed] == ["bad"]
    assert not [q for q in spark.streams.active if q.name in ("bad", "ok")]
