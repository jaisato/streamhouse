"""The DuckDB semaphore of the API: one connection per process, at most N queries at a time.

A query takes a slot and a cursor of the one connection, made on first use. When every slot stays
taken for ``wait_s`` the next query gets :class:`PoolBusy` (the routes answer 503 ``busy``): more
simultaneous requests than slots are refused, never queued without end nor run all at once within
the memory of one connection. Every cursor it hands out is in UTC, whatever the factory did.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator

import duckdb
import pytest

from streamhouse.api.portability.duckpool import DuckPool, PoolBusy

#: How long a test waits for another thread before calling it stuck: never reached when it works.
STUCK_S = 10.0


class Factory:
    """Opens in-memory connections and counts them; the first ``failures`` calls raise."""

    def __init__(self, failures: int = 0) -> None:
        self.opened: list[duckdb.DuckDBPyConnection] = []
        self._failures = failures

    def __call__(self) -> duckdb.DuckDBPyConnection:
        if self._failures:
            self._failures -= 1
            raise RuntimeError("DuckDB could not be set up for local: IOException")
        con = duckdb.connect()
        self.opened.append(con)
        return con


@pytest.fixture
def factory() -> Iterator[Factory]:
    made = Factory()
    yield made
    for con in made.opened:
        con.close()


def _hold(pool: DuckPool, entered: threading.Event, leave: threading.Event) -> threading.Thread:
    """A thread that takes a slot of ``pool`` and keeps it until ``leave`` is set."""

    def run() -> None:
        with pool.cursor():
            entered.set()
            leave.wait(STUCK_S)

    thread = threading.Thread(target=run)
    thread.start()
    assert entered.wait(STUCK_S)
    return thread


def test_the_connection_is_made_on_first_use_and_only_once(factory: Factory) -> None:
    pool = DuckPool(factory, max_concurrent=2)
    assert factory.opened == []

    for _ in range(3):
        with pool.cursor() as cur:
            assert cur.execute("SELECT 42").fetchone() == (42,)

    assert len(factory.opened) == 1


def test_each_query_gets_its_own_cursor_of_the_one_database(factory: Factory) -> None:
    pool = DuckPool(factory, max_concurrent=2)

    with pool.cursor() as first, pool.cursor() as second:
        first.execute("CREATE TABLE seen AS SELECT 1 AS n")

        assert first is not second
        assert second.execute("SELECT n FROM seen").fetchone() == (1,)


@pytest.mark.parametrize("scope", ["", "GLOBAL "], ids=["session", "global"])
def test_every_cursor_is_in_utc_whatever_the_zone_of_the_connection(scope: str) -> None:
    # A cursor does not inherit its connection's session zone and does inherit a global one:
    # either way the pool hands it out in UTC, and leaves the connection in its own zone.
    made: list[duckdb.DuckDBPyConnection] = []

    def madrid() -> duckdb.DuckDBPyConnection:
        con = duckdb.connect()
        con.execute(f"SET {scope}TimeZone = 'Europe/Madrid'")
        made.append(con)
        return con

    zone = "SELECT current_setting('TimeZone')"
    pool = DuckPool(madrid, max_concurrent=2)
    try:
        with pool.cursor() as first, pool.cursor() as second:
            cursors = [first.execute(zone).fetchone(), second.execute(zone).fetchone()]
            [parent] = made
            connection = parent.execute(zone).fetchone()
    finally:
        pool.close()

    assert cursors == [("UTC",), ("UTC",)]
    assert connection == ("Europe/Madrid",)


def test_a_cursor_is_closed_when_its_block_ends(factory: Factory) -> None:
    pool = DuckPool(factory, max_concurrent=1)

    with pool.cursor() as cur:
        pass

    with pytest.raises(duckdb.ConnectionException):
        cur.execute("SELECT 1")


def test_a_second_query_waits_for_the_slot_and_then_runs(factory: Factory) -> None:
    pool = DuckPool(factory, max_concurrent=1, wait_s=STUCK_S)
    entered, leave = threading.Event(), threading.Event()
    holder = _hold(pool, entered, leave)
    released_at: list[float] = []

    def release() -> None:
        time.sleep(0.05)
        released_at.append(time.monotonic())
        leave.set()

    releaser = threading.Thread(target=release)
    releaser.start()
    with pool.cursor() as cur:
        entered_at = time.monotonic()
        assert cur.execute("SELECT 1").fetchone() == (1,)
    releaser.join(STUCK_S)
    holder.join(STUCK_S)

    assert entered_at >= released_at[0]


def test_a_second_query_gives_up_after_wait_s_with_pool_busy(factory: Factory) -> None:
    pool = DuckPool(factory, max_concurrent=1, wait_s=0.2)
    entered, leave = threading.Event(), threading.Event()
    holder = _hold(pool, entered, leave)
    started = time.monotonic()
    try:
        with pytest.raises(PoolBusy), pool.cursor():
            pass
        waited = time.monotonic() - started
    finally:
        leave.set()
        holder.join(STUCK_S)

    assert waited >= 0.19
    with pool.cursor() as cur:  # the slot is back once the holder left
        assert cur.execute("SELECT 1").fetchone() == (1,)


def test_more_queries_than_slots_are_refused_not_queued(factory: Factory) -> None:
    pool = DuckPool(factory, max_concurrent=2, wait_s=0.1)
    leave = threading.Event()
    holders = [_hold(pool, threading.Event(), leave) for _ in range(2)]
    outcomes: list[str] = []
    lock = threading.Lock()

    def query() -> None:
        try:
            with pool.cursor():
                outcome = "ran"
        except PoolBusy:
            outcome = "busy"
        with lock:
            outcomes.append(outcome)

    try:
        extra = [threading.Thread(target=query) for _ in range(5)]
        for thread in extra:
            thread.start()
        for thread in extra:
            thread.join(STUCK_S)
    finally:
        leave.set()
        for holder in holders:
            holder.join(STUCK_S)

    assert outcomes == ["busy"] * 5
    assert len(factory.opened) == 1


def test_the_slot_is_freed_when_the_query_fails(factory: Factory) -> None:
    pool = DuckPool(factory, max_concurrent=1, wait_s=0)

    with pytest.raises(duckdb.CatalogException), pool.cursor() as cur:
        cur.execute("SELECT * FROM no_such_table")

    with pool.cursor() as cur:
        assert cur.execute("SELECT 1").fetchone() == (1,)


def test_a_connection_that_cannot_be_made_frees_the_slot_and_is_tried_again() -> None:
    factory = Factory(failures=1)
    pool = DuckPool(factory, max_concurrent=1, wait_s=0)

    with pytest.raises(RuntimeError, match="could not be set up"), pool.cursor():
        pass
    with pool.cursor() as cur:
        assert cur.execute("SELECT 1").fetchone() == (1,)

    assert len(factory.opened) == 1
    pool.close()


def test_close_closes_the_connection_once_and_never_opens_one(factory: Factory) -> None:
    unused = DuckPool(factory, max_concurrent=1)
    unused.close()
    assert factory.opened == []

    pool = DuckPool(factory, max_concurrent=1)
    with pool.cursor():
        pass
    pool.close()
    pool.close()

    [con] = factory.opened
    with pytest.raises(duckdb.ConnectionException):
        con.execute("SELECT 1")


@pytest.mark.parametrize("max_concurrent", [0, -1])
def test_there_is_at_least_one_slot(factory: Factory, max_concurrent: int) -> None:
    with pytest.raises(ValueError, match="at least 1"):
        DuckPool(factory, max_concurrent=max_concurrent)
