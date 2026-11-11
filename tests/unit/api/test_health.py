"""Readiness: probes of Postgres and the lakehouse, in threads under one deadline, and /ready."""

import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine
from structlog.testing import capture_logs

from streamhouse.api import health
from streamhouse.api.app import create_app
from streamhouse.api.health import (
    ProbeResult,
    ProbeRunner,
    lakehouse_probe,
    postgres_probe,
    run_probes,
)
from streamhouse.api.migrate import HEAD
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from tests.unit.api.conftest import memory_engine
from tests.unit.api.support import FakeClock, FakeProbe, api_context

LAKEHOUSE_FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "lakehouse"


@dataclass
class Meeting:
    """A probe that only answers once every probe sharing its barrier has started."""

    name: str
    barrier: threading.Barrier

    def __call__(self) -> ProbeResult:
        self.barrier.wait()
        return ProbeResult(self.name, True, "met")


@dataclass
class Failing:
    name: str
    error: Exception

    def __call__(self) -> ProbeResult:
        raise self.error


# --- run_probes -------------------------------------------------------------------------------


def test_each_probe_reports_under_its_name_in_the_order_given() -> None:
    results = run_probes([FakeProbe("b", ok=False, detail="down"), FakeProbe("a")])

    assert results == [ProbeResult("b", False, "down"), ProbeResult("a", True, "fine")]


def test_the_probes_run_at_the_same_time() -> None:
    """Each waits for the other: run one after the other, the first would break the barrier."""
    barrier = threading.Barrier(2, timeout=5)

    results = run_probes([Meeting("a", barrier), Meeting("b", barrier)], timeout_s=5)

    assert results == [ProbeResult("a", True, "met"), ProbeResult("b", True, "met")]


def test_a_probe_that_raises_is_down_with_the_type_of_its_error_only() -> None:
    """The text of an error may name hosts and users, and /ready answers anyone: it is logged."""
    error = RuntimeError("connection to db.internal:5432 refused for user streamhouse")

    with capture_logs() as logs:
        results = run_probes([Failing("postgres", error)])

    assert results == [ProbeResult("postgres", False, "RuntimeError")]
    assert [(log["event"], log["probe"], log["log_level"]) for log in logs] == [
        ("api_probe_failed", "postgres", "warning")
    ]
    assert "db.internal" in logs[0]["error"]


class StartedLongAgo:
    """A monotonic clock whose first reading is long past and whose others are real.

    The first reading is the start of the execution boarded first, that of the first probe: it
    is past its deadline at once, so a test need not wait for it, while the others get theirs.
    """

    def __init__(self) -> None:
        self.readings = 0

    def __call__(self) -> float:
        self.readings += 1
        return -1_000.0 if self.readings == 1 else time.monotonic()


def test_a_probe_still_running_at_the_deadline_is_a_timeout() -> None:
    """Half a second for the fast probe: room enough on a loaded runner, and no wait for it."""
    release = threading.Event()
    slow, fast = FakeProbe("lakehouse", release=release), FakeProbe("postgres")
    runner = ProbeRunner([slow, fast], timeout_s=0.5, monotonic=StartedLongAgo())
    try:
        with capture_logs() as logs:
            results = runner.run()
    finally:
        release.set()

    assert results == [
        ProbeResult("lakehouse", False, "timeout"),
        ProbeResult("postgres", True, "fine"),
    ]
    assert [(log["event"], log["probe"]) for log in logs] == [("api_probe_timed_out", "lakehouse")]


def test_no_probes_is_nothing_to_wait_for() -> None:
    assert run_probes([]) == []


# --- one execution of each probe in flight ----------------------------------------------------


class Ticking:
    """A monotonic clock that moves ``step`` seconds at each reading, until it is frozen."""

    def __init__(self, step: float) -> None:
        self.now = 0.0
        self.step = step
        self.frozen = False

    def __call__(self) -> float:
        if not self.frozen:
            self.now += self.step
        return self.now


def eventually(condition: Callable[[], bool], timeout_s: float = 5.0) -> None:
    """Wait for ``condition`` to hold, looking every millisecond for ``timeout_s`` at most."""
    deadline = time.monotonic() + timeout_s
    while not condition():
        assert time.monotonic() < deadline, "the condition never held"
        time.sleep(0.001)


def test_a_call_while_a_probe_hangs_past_its_deadline_is_a_timeout_at_once_running_nothing() -> (
    None
):
    """Each reading of the clock jumps past any deadline: a call that waited would hang here.

    The deadline is long (30 s) and the probe holds for 5 s: a call that waited for either one,
    rather than for what is left of it, would take seconds and land on the probe's result.
    """
    release = threading.Event()
    held = FakeProbe("lakehouse", release=release)
    runner = ProbeRunner([held], timeout_s=30.0, monotonic=Ticking(step=100.0))
    try:
        with capture_logs() as logs:
            started = time.monotonic()
            first = runner.run()
            first_s = time.monotonic() - started
            assert held.entered.wait(5)
            started = time.monotonic()
            second = runner.run()
            second_s = time.monotonic() - started
        calls_while_hung, in_flight = len(held.calls), runner.in_flight()
    finally:
        release.set()

    assert (first_s < 1, second_s < 1) == (True, True)  # each call came past its deadline
    assert first == second == [ProbeResult("lakehouse", False, "timeout")]
    assert calls_while_hung == 1
    assert in_flight == {"lakehouse": 2}  # the second call joined the first execution
    assert [(log["event"], log["probe"]) for log in logs] == [
        ("api_probe_timed_out", "lakehouse")
    ] * 2
    assert logs[1]["running_s"] > logs[0]["running_s"]  # one execution, still running


def test_calls_at_the_same_time_share_one_execution_and_all_get_its_result() -> None:
    release = threading.Event()
    slow = FakeProbe("postgres", detail=f"revision {HEAD}", release=release)
    runner = ProbeRunner([slow], timeout_s=5.0)
    results: list[list[ProbeResult]] = []
    callers = [threading.Thread(target=lambda: results.append(runner.run())) for _ in range(5)]
    for caller in callers:
        caller.start()
    try:
        eventually(lambda: runner.in_flight() == {"postgres": 5})
    finally:
        release.set()
    for caller in callers:
        caller.join(5)

    assert results == [[ProbeResult("postgres", True, f"revision {HEAD}")]] * 5
    assert len(slow.calls) == 1


def test_once_the_hung_execution_ends_the_next_call_runs_the_probe_again() -> None:
    release = threading.Event()
    held = FakeProbe("lakehouse", release=release)
    clock = Ticking(step=10.0)
    runner = ProbeRunner([held], timeout_s=1.0, monotonic=clock)
    with capture_logs():
        assert runner.run() == [ProbeResult("lakehouse", False, "timeout")]
    release.set()
    eventually(lambda: not runner.in_flight())
    clock.frozen = True  # from now on the deadline of an execution is a second away

    again = runner.run()

    assert again == [ProbeResult("lakehouse", True, "fine")]
    assert len(held.calls) == 2


def test_each_probe_has_its_execution_of_its_own() -> None:
    """A hung probe holds back nobody else: the others run and land on every call."""
    release = threading.Event()
    held, fine = FakeProbe("lakehouse", release=release), FakeProbe("postgres")
    runner = ProbeRunner([held, fine], timeout_s=0.5)
    try:
        with capture_logs():
            results = [runner.run() for _ in range(3)]
    finally:
        release.set()

    assert (
        results
        == [[ProbeResult("lakehouse", False, "timeout"), ProbeResult("postgres", True, "fine")]] * 3
    )
    assert (len(held.calls), len(fine.calls)) == (1, 3)


class Unstartable(threading.Thread):
    """A thread that cannot start, as when the process has no room for one more."""

    def start(self) -> None:
        raise RuntimeError("can't start new thread")


def test_a_probe_whose_thread_did_not_start_runs_again_on_the_next_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The call that could not start it fails; the next one is not left waiting for nothing."""
    probe = FakeProbe("postgres")
    runner = ProbeRunner([probe], timeout_s=1.0)
    with monkeypatch.context() as patched:
        patched.setattr(health.threading, "Thread", Unstartable)
        with pytest.raises(RuntimeError, match="can't start new thread"):
            runner.run()
    in_flight = runner.in_flight()

    again = runner.run()

    assert in_flight == {}
    assert again == [ProbeResult("postgres", True, "fine")]
    assert len(probe.calls) == 1


class Unspeakable(Exception):
    """An error that cannot even be told: its text raises too."""

    def __str__(self) -> str:
        raise RuntimeError("no words for it")


def test_a_probe_whose_failure_escapes_is_down_and_runs_again_on_the_next_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Whatever escapes an execution, it ends: a failed result now, a new execution next time.

    The error still escapes its thread, to the thread's excepthook (stderr), as a bug should.
    """
    escaped: list[type[BaseException] | None] = []
    monkeypatch.setattr(threading, "excepthook", lambda args: escaped.append(args.exc_type))
    runner = ProbeRunner([Failing("lakehouse", Unspeakable())], timeout_s=1.0)

    first = runner.run()
    second = runner.run()

    assert first == second == [ProbeResult("lakehouse", False, "error")]
    eventually(lambda: len(escaped) == 2)  # one execution per call, each ended
    assert escaped == [RuntimeError, RuntimeError]


# --- postgres_probe ---------------------------------------------------------------------------


def test_postgres_is_ready_at_the_head_revision(engine: Engine) -> None:
    probe = postgres_probe(engine)

    assert probe.name == "postgres"
    assert probe() == ProbeResult("postgres", True, f"revision {HEAD}")


def test_postgres_is_not_ready_before_its_migration() -> None:
    engine = memory_engine()

    assert postgres_probe(engine)() == ProbeResult(
        "postgres", False, f"revision none, expected {HEAD}"
    )


def test_postgres_that_does_not_answer_is_down() -> None:
    def refuse() -> sqlite3.Connection:
        raise sqlite3.OperationalError("unable to open database file")

    engine = create_engine("sqlite://", creator=refuse)

    with capture_logs():
        assert run_probes([postgres_probe(engine)]) == [
            ProbeResult("postgres", False, "OperationalError")
        ]


# --- lakehouse_probe --------------------------------------------------------------------------


def test_the_lakehouse_is_ready_when_the_sessions_table_has_a_log() -> None:
    uri = str(LAKEHOUSE_FIXTURES / CHARGING_SESSIONS.path)
    con = duck.connect()
    try:
        log = duck.read_log(con, uri)
    finally:
        con.close()
    assert log is not None

    probe = lakehouse_probe(duck.connect, uri)

    assert probe.name == "lakehouse"
    assert probe() == ProbeResult("lakehouse", True, f"version {log.version}")


def test_the_lakehouse_is_not_ready_without_the_table(tmp_path: Path) -> None:
    probe = lakehouse_probe(duck.connect, str(tmp_path / CHARGING_SESSIONS.path))

    assert probe() == ProbeResult("lakehouse", False, "no Delta table")


@pytest.fixture
def opened() -> Iterator[list[duckdb.DuckDBPyConnection]]:
    """The connections a probe opened through :func:`connecting`, closed at the end if left open."""
    connections: list[duckdb.DuckDBPyConnection] = []
    yield connections
    for con in connections:
        con.close()


def connecting(
    opened: list[duckdb.DuckDBPyConnection],
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """A ``connect`` for the probe that keeps every connection it opens in ``opened``."""

    def connect() -> duckdb.DuckDBPyConnection:
        con = duck.connect()
        opened.append(con)
        return con

    return connect


def is_closed(con: duckdb.DuckDBPyConnection) -> bool:
    try:
        con.execute("SELECT 1")
    except duckdb.ConnectionException:
        return True
    return False


def test_the_lakehouse_probe_opens_a_connection_per_call_and_closes_it(
    opened: list[duckdb.DuckDBPyConnection],
) -> None:
    probe = lakehouse_probe(connecting(opened), str(LAKEHOUSE_FIXTURES / CHARGING_SESSIONS.path))

    probe()
    probe()

    assert len(opened) == 2
    assert all(is_closed(con) for con in opened)


def test_the_lakehouse_probe_closes_its_connection_when_the_read_fails(
    opened: list[duckdb.DuckDBPyConnection], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken_read(con: duckdb.DuckDBPyConnection, uri: str) -> None:
        raise duckdb.IOException("HTTP 403 on the bucket")

    monkeypatch.setattr(health, "read_log", broken_read)
    probe = lakehouse_probe(connecting(opened), "s3://streaming/aggregates/charging_sessions")

    with pytest.raises(duckdb.IOException):
        probe()

    assert len(opened) == 1
    assert is_closed(opened[0])


# --- /ready -----------------------------------------------------------------------------------


def ready(
    clock: FakeClock, *probes: FakeProbe, timeout_s: float = 3.0
) -> tuple[int, Any, dict[str, str]]:
    """Ask /ready of an app with ``probes`` and ``timeout_s``; its status, body and headers."""
    with (
        api_context(clock, probes=probes, probe_timeout_s=timeout_s) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        response = client.get("/ready")
    return response.status_code, response.json(), dict(response.headers)


def test_ready_when_every_probe_is(clock: FakeClock) -> None:
    status, body, _ = ready(
        clock,
        FakeProbe("postgres", detail=f"revision {HEAD}"),
        FakeProbe("lakehouse", detail="version 7"),
    )

    assert status == 200
    assert body == {
        "status": "ready",
        "checks": {
            "postgres": {"ok": True, "detail": f"revision {HEAD}"},
            "lakehouse": {"ok": True, "detail": "version 7"},
        },
    }


def test_not_ready_names_the_probe_that_is_down(clock: FakeClock) -> None:
    status, body, headers = ready(
        clock, FakeProbe("postgres"), FakeProbe("lakehouse", ok=False, detail="no Delta table")
    )

    assert status == 503
    assert headers["retry-after"] == "5"
    assert body == {
        "error": "not_ready",
        "detail": {
            "checks": {
                "postgres": {"ok": True, "detail": "fine"},
                "lakehouse": {"ok": False, "detail": "no Delta table"},
            }
        },
    }


def test_not_ready_when_a_probe_runs_out_of_time(clock: FakeClock) -> None:
    """The probe would take 5 s; the context's deadline, cut to hundredths here, does not wait."""
    release = threading.Event()
    try:
        with capture_logs():
            status, body, headers = ready(
                clock,
                FakeProbe("postgres"),
                FakeProbe("lakehouse", release=release),
                timeout_s=0.05,
            )
    finally:
        release.set()

    assert (status, headers["retry-after"]) == (503, "5")
    assert body["detail"]["checks"]["lakehouse"] == {"ok": False, "detail": "timeout"}


def test_ready_runs_a_hung_probe_once_however_often_it_is_asked(clock: FakeClock) -> None:
    """Anyone may ask /ready: asking again while a probe hangs must not start another thread."""
    release = threading.Event()
    held = FakeProbe("lakehouse", release=release)
    try:
        with (
            capture_logs(),
            api_context(clock, probes=[held], probe_timeout_s=0.5) as ctx,
            TestClient(create_app(ctx)) as client,
        ):
            first = client.get("/ready")
            assert held.entered.wait(5)
            again = [client.get("/ready") for _ in range(3)]
            calls_while_hung = len(held.calls)
            release.set()
            eventually(lambda: not ctx.readiness.in_flight())
            after = client.get("/ready")
    finally:
        release.set()

    for response in (first, *again):
        assert response.status_code == 503
        assert response.json()["detail"]["checks"]["lakehouse"]["detail"] == "timeout"
    assert calls_while_hung == 1
    assert after.status_code == 200
    assert len(held.calls) == 2
