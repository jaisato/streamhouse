"""The dashboard's DuckDB connection to the store, without Streamlit: the app and ``serve`` open it.

:func:`open_connection` sets it up as the API's connections for its queries are
(:func:`streamhouse.lakehouse.duck.store_connections`): the S3 secret, the time zone in UTC,
:data:`DUCKDB_THREADS` threads, ``duckdb_memory_limit`` of :class:`DashboardSettings` and the
API's short network timeouts, so a store that does not answer holds a page a few seconds, not
minutes. Setting it up asks the store nothing. The app keeps one per process behind a
:class:`QueryGate` (:func:`streamhouse.dashboard.cache.connection`); ``streamhouse dashboard
serve`` opens one and closes it, to fail at start on settings DuckDB refuses. Nothing here loads
Streamlit, whose caches warn outside a server.

Every browser session runs its page in a thread of its own, and all of them query the one
connection: its memory limit is shared by every query running on it, whatever the session. The
gate lets ``max_concurrent_queries`` of them run at a time and makes the others wait their turn,
so they queue instead of sharing the memory out until one of them fails.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Protocol

import duckdb

from streamhouse.config import DashboardSettings, S3Settings
from streamhouse.lakehouse.duck import store_connections

#: DuckDB's threads, the API's default: the dashboard's queries are small and its memory short.
DUCKDB_THREADS = 2
#: Seconds a query waits for a slot of the gate before its read fails, as the API's queries wait
#: for theirs. A query of a page takes 0.04-0.06 s with a month of Gold and a browser session runs
#: one at a time, so a queue of tens of sessions clears well within it; with the store down each
#: query holds its slot for as long as DuckDB takes to give up on the store (2 s a page with it
#: stopped), and a page still says that it cannot read its source within this plus that.
QUERY_WAIT_S = 2.0


class QueryWaitTimeout(Exception):
    """Every slot of the gate stayed taken for the whole wait, ``waited_s`` seconds."""

    def __init__(self, waited_s: float) -> None:
        super().__init__(f"every slot of the DuckDB connection stayed taken for {waited_s:g} s")
        self.waited_s = waited_s


class Cursors(Protocol):
    """What the dashboard's reads take of a connection: a cursor per query, closed by ``with``.

    The app hands them its :class:`QueryGate`; a bare DuckDB connection has the same shape.
    """

    def cursor(self) -> AbstractContextManager[duckdb.DuckDBPyConnection]: ...


class QueryGate:
    """A DuckDB connection on which at most ``slots`` queries run at a time; the others wait.

    :meth:`cursor` is all it hands out: a query takes a slot before its cursor is made and gives
    it back when the cursor closes, however the block ends, so a read cannot run on the
    connection without one. A query that finds no slot within ``wait_s`` seconds gets
    :class:`QueryWaitTimeout` instead of waiting on. The slots are not handed out in the order the
    queries came (``threading``'s semaphore is not fair): one that wakes up may lose a freed slot
    to one that has just arrived, and the wait is what bounds how long that can go on.
    """

    def __init__(self, con: duckdb.DuckDBPyConnection, slots: int, wait_s: float) -> None:
        if slots < 1:
            raise ValueError("slots must be at least 1")
        self._con = con
        self._slots = slots
        self._wait_s = wait_s
        self._free = threading.BoundedSemaphore(slots)

    @property
    def slots(self) -> int:
        """The queries that may run at a time."""
        return self._slots

    @contextmanager
    def cursor(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """A cursor of the connection, holding a slot until the block ends; then closed.

        The slot covers the query and the fetch of its answer: DuckDB streams a result as it is
        fetched (``fetchall``, ``df``), and holds its memory until then. What a reader does with
        the answer afterwards runs outside, once the block is over.
        """
        if not self._free.acquire(timeout=self._wait_s):
            raise QueryWaitTimeout(self._wait_s)
        try:
            with self._con.cursor() as cursor:
                yield cursor
        finally:
            self._free.release()


def open_connection(settings: DashboardSettings, s3: S3Settings) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection to the store of ``s3``, within ``settings.duckdb_memory_limit``.

    When ``settings.duckdb_temp_directory`` is set, creates the directory if missing and bounds
    disk spill to ``settings.duckdb_max_temp_directory_size``; otherwise leaves spill disabled.
    A :class:`~streamhouse.lakehouse.duck.DuckDBSetupError` if an extension will not load or the
    S3 secret cannot be made, and DuckDB's own error if it refuses the memory limit.
    """
    con = store_connections(s3, memory_limit=settings.duckdb_memory_limit, threads=DUCKDB_THREADS)()
    temp_dir = settings.duckdb_temp_directory.strip()
    if temp_dir:
        Path(temp_dir).mkdir(parents=True, exist_ok=True)
        con.execute("SET temp_directory = ?", [temp_dir])
        con.execute("SET max_temp_directory_size = ?", [settings.duckdb_max_temp_directory_size])
    return con
