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
from sqlalchemy import Engine, create_engine, text
from structlog.testing import capture_logs

from streamhouse.api import health
from streamhouse.api import migrate as migrate_module
from streamhouse.api.app import create_app
from streamhouse.api.health import (
    PROBE_CACHE_S,
    ProbeResult,
    ProbeRunner,
    lakehouse_probe,
    postgres_probe,
    run_probes,
)
from streamhouse.api.migrate import HEAD
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from tests.unit.api.conftest import memory_engine
from tests.unit.api.support import LAKEHOUSE_FIXTURES, FakeClock, FakeProbe, api_context

SESSIONS = str(LAKEHOUSE_FIXTURES / CHARGING_SESSIONS.path)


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
    """/ready answers anyone: the type of the error is the detail, and its text goes to the log."""
    error = RuntimeError("connection to db.internal:5432 refused for user streamhouse")

    with capture_logs() as logs:
        results = run_probes([Failing("postgres", error)])

    assert results == [ProbeResult("postgres", False, "RuntimeError")]
    assert [(log["event"], log["probe"], log["log_level"]) for log in logs] == [
        ("api_probe_failed", "postgres", "warning")
    ]
    assert (logs[0]["error"], logs[0]["message"]) == (
        "RuntimeError",
        "connection to <location> refused for user streamhouse",
    )


STORE = "store.internal.example"
BUCKET = "streaming-bucket"
TABLE = "aggregates/charging_sessions"


@pytest.mark.parametrize(
    "error",
    [
        duckdb.IOException(
            "IO Error: Could not establish connection error for HTTP HEAD to"
            f" 'http://{STORE}:8333/{BUCKET}/{TABLE}/_delta_log/_last_checkpoint'"
        ),
        duckdb.IOException(
            f"IO Error: No files found that match the pattern s3://{BUCKET}/{TABLE}"
        ),
        duck.DuckDBSetupError(f"{STORE}:8333", "IOException"),
        RuntimeError(f'connection to server at "{STORE}" (172.18.0.3), port 5432 failed'),
    ],
    ids=["http-url", "s3-url", "setup", "server-address"],
)
def test_a_failed_probe_never_logs_where_it_was_reading_or_connecting(error: Exception) -> None:
    """The log of a failed page leaves out the host, the bucket and the path: so does the
    probe's, with the same error."""
    with capture_logs() as logs:
        run_probes([Failing("lakehouse", error)])

    (line,) = logs
    for place in (STORE, BUCKET, TABLE, "172.18.0.3"):
        assert place not in str(line), place
    assert (line["event"], line["error"]) == ("api_probe_failed", type(error).__name__)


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


def test_once_the_hung_execution_ends_and_its_result_ages_the_next_call_runs_the_probe_again() -> (
    None
):
    release = threading.Event()
    held = FakeProbe("lakehouse", release=release)
    clock = Ticking(step=10.0)
    runner = ProbeRunner([held], timeout_s=1.0, monotonic=clock)
    with capture_logs():
        assert runner.run() == [ProbeResult("lakehouse", False, "timeout")]
    release.set()
    eventually(lambda: not runner.in_flight())
    clock.now += PROBE_CACHE_S  # the result of the execution that hung is as old as it is kept
    clock.frozen = True  # from now on the deadline of an execution is a second away

    again = runner.run()

    assert again == [ProbeResult("lakehouse", True, "fine")]
    assert len(held.calls) == 2


class Manual:
    """A monotonic clock that stands still until a test moves it."""

    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


@pytest.mark.parametrize("ok", [True, False], ids=["ready", "down"])
def test_a_result_is_kept_two_seconds_from_its_end_and_then_the_probe_runs_again(ok: bool) -> None:
    """So /ready, which anyone may ask, runs each probe at most once every two seconds."""
    probe = FakeProbe("lakehouse", ok=ok, detail="version 7")
    clock = Manual()
    runner = ProbeRunner([probe], timeout_s=1.0, monotonic=clock)

    first = runner.run()
    clock.now += PROBE_CACHE_S - 0.001
    kept = runner.run()
    calls_while_kept = len(probe.calls)
    clock.now += 0.001
    again = runner.run()

    assert first == kept == again == [ProbeResult("lakehouse", ok, "version 7")]
    assert (calls_while_kept, len(probe.calls)) == (1, 2)


def test_each_probe_has_its_execution_of_its_own() -> None:
    """A hung probe holds back nobody else: the others run and land on every call (with no
    result kept, so that each call runs them)."""
    release = threading.Event()
    held, fine = FakeProbe("lakehouse", release=release), FakeProbe("postgres")
    runner = ProbeRunner([held, fine], timeout_s=0.5, cache_s=0.0)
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
    """Whatever escapes an execution, it ends: a failed result now, a new execution next time
    (here at once: no result is kept).

    The error still escapes its thread, to the thread's excepthook (stderr), as a bug should.
    """
    escaped: list[type[BaseException] | None] = []
    monkeypatch.setattr(threading, "excepthook", lambda args: escaped.append(args.exc_type))
    runner = ProbeRunner([Failing("lakehouse", Unspeakable())], timeout_s=1.0, cache_s=0.0)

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


def at_revision(engine: Engine, revision: str) -> Engine:
    """``engine``, its Alembic revision set to ``revision`` as other code would have left it."""
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE alembic_version SET version_num = :revision"), {"revision": revision}
        )
    return engine


def test_postgres_ahead_of_the_code_is_ready_and_says_so(engine: Engine) -> None:
    """A newer image migrated it: this one runs on it, as each change of the schema only adds."""
    assert postgres_probe(at_revision(engine, "0099"))() == ProbeResult(
        "postgres", True, f"revision 0099 ahead of code {HEAD}"
    )


def test_postgres_behind_the_code_is_not_ready(
    engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With code one revision ahead (its head made 0002 here), a database at 0001 is behind."""
    monkeypatch.setattr(migrate_module, "HEAD", "0002")
    monkeypatch.setattr(health, "HEAD", "0002")

    assert postgres_probe(at_revision(engine, "0001"))() == ProbeResult(
        "postgres", False, "revision 0001, expected 0002"
    )


@pytest.mark.parametrize("revision", ["abcd", "1", "0000"])
def test_postgres_at_a_revision_that_is_not_recognised_is_not_ready(
    engine: Engine, revision: str
) -> None:
    assert postgres_probe(at_revision(engine, revision))() == ProbeResult(
        "postgres", False, f"revision {revision} not recognised"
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


@pytest.fixture
def pool() -> Iterator[DuckPool]:
    """One slot of local DuckDB, waited for a twentieth of a second: a busy probe waits no 2 s."""
    made = DuckPool(duck.connect, max_concurrent=1, wait_s=0.05)
    yield made
    made.close()


def test_the_lakehouse_is_ready_when_the_sessions_table_has_a_log(pool: DuckPool) -> None:
    con = duck.connect()
    try:
        log = duck.read_log(con, SESSIONS)
    finally:
        con.close()
    assert log is not None

    probe = lakehouse_probe(pool, SESSIONS)

    assert probe.name == "lakehouse"
    assert probe() == ProbeResult("lakehouse", True, f"version {log.version}")


def test_the_lakehouse_is_not_ready_without_the_table(pool: DuckPool, tmp_path: Path) -> None:
    probe = lakehouse_probe(pool, str(tmp_path / CHARGING_SESSIONS.path))

    assert probe() == ProbeResult("lakehouse", False, "no Delta table")


def test_the_lakehouse_probe_reads_on_the_one_connection_of_the_pool_and_frees_its_slot() -> None:
    """The probe is one more query of the pool: no connection of its own, no slot kept."""
    opened: list[duckdb.DuckDBPyConnection] = []

    def connect() -> duckdb.DuckDBPyConnection:
        opened.append(duck.connect())
        return opened[-1]

    pool = DuckPool(connect, max_concurrent=1, wait_s=0.05)
    probe = lakehouse_probe(pool, SESSIONS)
    try:
        results = [probe(), probe()]
        with pool.cursor() as con:  # the one slot is free again
            con.execute("SELECT 1")
    finally:
        pool.close()

    assert [result.ok for result in results] == [True, True]
    assert len(opened) == 1


def test_the_lakehouse_probe_frees_its_slot_when_the_read_fails(
    pool: DuckPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken_read(con: duckdb.DuckDBPyConnection, uri: str) -> None:
        raise duckdb.IOException("HTTP 403 on the bucket")

    monkeypatch.setattr(health, "read_log", broken_read)
    probe = lakehouse_probe(pool, "s3://streaming/aggregates/charging_sessions")

    with pytest.raises(duckdb.IOException):
        probe()
    with pool.cursor() as con:
        assert con.execute("SELECT 1").fetchone() == (1,)


def test_the_lakehouse_is_not_ready_but_busy_while_every_slot_of_the_pool_is_taken(
    pool: DuckPool,
) -> None:
    probe = lakehouse_probe(pool, SESSIONS)

    with pool.cursor():  # a query holds the only slot past the wait
        busy = probe()
    free = probe()

    assert busy == ProbeResult("lakehouse", False, "busy")
    assert free.ok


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
    # The execution that hung ended well: its result, or that of a new one once it aged.
    assert after.status_code == 200


def test_ready_asked_again_within_two_seconds_answers_without_running_the_probes(
    clock: FakeClock,
) -> None:
    """Asking /ready in a loop costs one execution of each probe every two seconds at most: the
    context's runner keeps each result, by the monotonic clock it was assembled with."""
    probes = [FakeProbe("postgres"), FakeProbe("lakehouse", ok=False, detail="busy")]
    monotonic = Manual()
    with (
        api_context(clock, probes=probes, monotonic=monotonic) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        answers = [client.get("/ready") for _ in range(3)]
        calls_while_kept = [len(probe.calls) for probe in probes]
        monotonic.now += PROBE_CACHE_S
        client.get("/ready")

    assert {response.status_code for response in answers} == {503}
    assert {response.json()["detail"]["checks"]["lakehouse"]["detail"] for response in answers} == {
        "busy"
    }
    assert calls_while_kept == [1, 1]
    assert [len(probe.calls) for probe in probes] == [2, 2]
