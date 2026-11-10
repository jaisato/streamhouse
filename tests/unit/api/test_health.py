"""Readiness: probes of Postgres and the lakehouse, in threads under one deadline, and /ready."""

import sqlite3
import threading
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
from streamhouse.api.health import ProbeResult, lakehouse_probe, postgres_probe, run_probes
from streamhouse.api.migrate import HEAD
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from tests.unit.api.conftest import FakeClock, memory_engine
from tests.unit.api.support import FakeProbe, api_context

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


def test_a_probe_still_running_at_the_deadline_is_a_timeout() -> None:
    release = threading.Event()
    slow, fast = FakeProbe("lakehouse", release=release), FakeProbe("postgres")
    try:
        with capture_logs() as logs:
            results = run_probes([slow, fast], timeout_s=0.05)
    finally:
        release.set()

    assert results == [
        ProbeResult("lakehouse", False, "timeout"),
        ProbeResult("postgres", True, "fine"),
    ]
    assert [(log["event"], log["probe"]) for log in logs] == [("api_probe_timed_out", "lakehouse")]


def test_no_probes_is_nothing_to_wait_for() -> None:
    assert run_probes([]) == []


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
