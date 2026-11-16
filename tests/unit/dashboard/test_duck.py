"""The gate of the dashboard's DuckDB connection: at most its slots of queries at a time.

Every query of the dashboard takes a slot of :class:`~streamhouse.dashboard.duck.QueryGate` for as
long as its cursor is open, and the others wait their turn. The threads here are synchronised with
barriers, events and conditions, never with sleeps, so no result depends on how long anything
takes: a wait of 0 makes the gate say at once whether a slot is free. Each thread is a daemon,
joined with a bound and then checked to have finished, so a gate that hangs fails its test instead
of holding the suite; :data:`GUARD_S` is only ever reached by a broken gate.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterator

import duckdb
import pytest

from streamhouse.dashboard import duck

SLOTS = 3
#: The bound of every wait of these tests: a gate that works never gets near it.
GUARD_S = 30.0


class Queries:
    """What the threads of a test did: the queries running now, the most at once, those refused."""

    def __init__(self) -> None:
        self._changed = threading.Condition()
        self.running = 0
        self.most = 0
        self.started = 0
        self.refused = 0
        self.order: list[str] = []

    def start(self, name: str = "") -> None:
        with self._changed:
            self.running += 1
            self.started += 1
            self.most = max(self.most, self.running)
            if name:
                self.order.append(f"{name} runs")
            self._changed.notify_all()

    def end(self, name: str = "") -> None:
        with self._changed:
            self.running -= 1
            if name:
                self.order.append(f"{name} ends")
            self._changed.notify_all()

    def refuse(self) -> None:
        with self._changed:
            self.refused += 1
            self._changed.notify_all()

    def until(self, predicate: Callable[[Queries], bool]) -> bool:
        """Whether ``predicate`` came true (only a broken gate leaves it false, at the guard)."""
        with self._changed:
            return self._changed.wait_for(lambda: predicate(self), timeout=GUARD_S)


def _started(*targets: Callable[[], None]) -> list[threading.Thread]:
    threads = [threading.Thread(target=target, daemon=True) for target in targets]
    for thread in threads:
        thread.start()
    return threads


def _joined(threads: list[threading.Thread]) -> None:
    for thread in threads:
        thread.join(GUARD_S)
    assert [thread for thread in threads if thread.is_alive()] == []


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duckdb.connect()
    yield connection
    connection.close()


def test_the_gate_hands_out_a_cursor_of_its_connection_closed_when_the_block_ends(
    con: duckdb.DuckDBPyConnection,
) -> None:
    con.execute("CREATE TABLE answer AS SELECT 42 AS value")
    gate = duck.QueryGate(con, SLOTS, wait_s=0)

    with gate.cursor() as cursor:
        assert cursor.execute("SELECT value FROM answer").fetchall() == [(42,)]

    with pytest.raises(duckdb.ConnectionException):
        cursor.execute("SELECT 1")
    assert gate.slots == SLOTS


def test_never_more_queries_than_its_slots_run_at_once(con: duckdb.DuckDBPyConnection) -> None:
    # SLOTS + 2 queries at once, each holding its slot until the end: SLOTS run and, with no
    # wait, the other two find every slot taken.
    gate = duck.QueryGate(con, SLOTS, wait_s=0)
    queries = Queries()
    together = threading.Barrier(SLOTS + 2)
    finish = threading.Event()

    def query() -> None:
        together.wait(GUARD_S)
        try:
            with gate.cursor() as cursor:
                cursor.execute("SELECT 42").fetchall()
                queries.start()
                finish.wait(GUARD_S)
                queries.end()
        except duck.QueryWaitTimeout:
            queries.refuse()

    threads = _started(*[query] * (SLOTS + 2))
    try:
        assert queries.until(lambda done: done.started + done.refused == SLOTS + 2)
        assert (queries.started, queries.refused, queries.most) == (SLOTS, 2, SLOTS)
    finally:
        finish.set()
        _joined(threads)

    # Every slot came back: as many queries again can run at once.
    with gate.cursor(), gate.cursor(), gate.cursor() as cursor:
        assert cursor.execute("SELECT 1").fetchall() == [(1,)]


class WatchedSlots(threading.BoundedSemaphore):
    """The gate's semaphore, saying when a query finds every slot taken and starts to wait.

    ``waiting`` is set once a try without waiting has failed, inside the gate: from then on the
    query can only run on a slot that frees up after it came.
    """

    def __init__(self, value: int) -> None:
        super().__init__(value)
        self.waiting = threading.Event()

    def acquire(self, blocking: bool = True, timeout: float | None = None) -> bool:
        if super().acquire(blocking=False):
            return True
        self.waiting.set()
        return super().acquire(blocking, timeout)


def test_a_query_that_waits_runs_as_soon_as_a_slot_frees(
    con: duckdb.DuckDBPyConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = duck.QueryGate(con, SLOTS, wait_s=GUARD_S)
    slots = WatchedSlots(SLOTS)
    monkeypatch.setattr(gate, "_free", slots)
    queries = Queries()
    finish = [threading.Event() for _ in range(SLOTS)]
    answers: list[object] = []

    def holder(index: int) -> Callable[[], None]:
        def run() -> None:
            with gate.cursor():
                queries.start()
                finish[index].wait(GUARD_S)
                queries.end(f"holder {index}")

        return run

    def waiter() -> None:
        with gate.cursor() as cursor:
            queries.start("waiter")
            answers.append(cursor.execute("SELECT 42").fetchall())
            queries.end()

    holders = _started(*(holder(index) for index in range(SLOTS)))
    waiters: list[threading.Thread] = []
    try:
        assert queries.until(lambda done: done.running == SLOTS)
        waiters = _started(waiter)
        # Freed only once the query is waiting inside the gate, every slot taken when it came.
        assert slots.waiting.wait(GUARD_S)
        finish[0].set()  # one slot frees: the query that waits takes it
        _joined(waiters)
    finally:
        for event in finish:
            event.set()
        _joined(holders + waiters)

    assert answers == [[(42,)]]
    assert queries.order[:2] == ["holder 0 ends", "waiter runs"]
    assert queries.most == SLOTS


def _failing_query(gate: duck.QueryGate) -> None:
    with gate.cursor() as cursor:
        cursor.execute("SELECT * FROM no_such_table")


def _failing_block(gate: duck.QueryGate) -> None:
    with gate.cursor() as cursor:
        cursor.execute("SELECT 1").fetchall()
        raise ValueError("what the reader does with an answer, failing")


@pytest.mark.parametrize(
    ("fail", "error"),
    [(_failing_query, duckdb.CatalogException), (_failing_block, ValueError)],
    ids=["the-query-fails", "the-block-raises"],
)
def test_a_query_that_raises_gives_its_slot_back(
    con: duckdb.DuckDBPyConnection,
    fail: Callable[[duck.QueryGate], None],
    error: type[Exception],
) -> None:
    gate = duck.QueryGate(con, 1, wait_s=0)

    with pytest.raises(error):
        fail(gate)

    # The only slot is free again: without it, a query with no wait would find none.
    with gate.cursor() as cursor:
        assert cursor.execute("SELECT 1").fetchall() == [(1,)]


def test_a_cursor_that_cannot_be_made_gives_its_slot_back(con: duckdb.DuckDBPyConnection) -> None:
    gate = duck.QueryGate(con, 1, wait_s=0)
    con.close()

    # Twice DuckDB's own error, never a slot that stayed taken.
    for _ in range(2):
        with pytest.raises(duckdb.ConnectionException), gate.cursor():
            pass


def test_a_query_that_finds_no_slot_within_the_wait_says_how_long_it_waited(
    con: duckdb.DuckDBPyConnection,
) -> None:
    gate = duck.QueryGate(con, 1, wait_s=0.05)

    with gate.cursor(), pytest.raises(duck.QueryWaitTimeout) as excinfo, gate.cursor():
        pass

    assert excinfo.value.waited_s == 0.05


@pytest.mark.parametrize("slots", [0, -1])
def test_a_gate_has_at_least_one_slot(con: duckdb.DuckDBPyConnection, slots: int) -> None:
    with pytest.raises(ValueError, match="at least 1"):
        duck.QueryGate(con, slots, wait_s=0)


def test_the_dashboard_duckdb_spills_to_its_directory(tmp_path: pytest.TempPathFactory) -> None:
    import secrets
    from pathlib import Path

    from streamhouse.config import DashboardSettings, S3Settings
    from tests.conftest import isolated_settings

    spill = Path(str(tmp_path)) / "dashboard-spill"
    s3 = isolated_settings(
        S3Settings,
        endpoint="http://objectstore:8333",
        access_key=secrets.token_hex(8),
        secret_key=secrets.token_hex(16),
    )
    with_spill = isolated_settings(
        DashboardSettings,
        duckdb_temp_directory=str(spill),
        duckdb_max_temp_directory_size="2GB",
    )
    without_spill = isolated_settings(DashboardSettings)

    con_spill = duck.open_connection(with_spill, s3)
    con_none = duck.open_connection(without_spill, s3)
    try:
        assert con_spill.execute("SELECT current_setting('temp_directory')").fetchone() == (
            str(spill),
        )
        assert con_spill.execute(
            "SELECT current_setting('max_temp_directory_size')"
        ).fetchone() == ("1.8 GiB",)
        assert con_none.execute("SELECT current_setting('temp_directory')").fetchone() == ("",)
    finally:
        con_spill.close()
        con_none.close()
