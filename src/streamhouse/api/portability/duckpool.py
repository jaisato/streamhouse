"""A DuckDB connection and at most N queries on it at a time.

The API process has two pools, each on an instance of DuckDB of its own: the queries' and the
export worker's (:mod:`streamhouse.api.context`).

DuckDB connections are not shared between threads: each query gets its own cursor of the one
connection, which shares that connection's database, memory limit and threads (DuckDB's global
settings). A semaphore of ``max_concurrent`` slots bounds the queries in flight, and, as the API
writes each page within its slot, the pages being written: a body already written is not bounded
by it. A request that finds no slot within ``wait_s`` gets :class:`PoolBusy` (503 ``busy`` with
``Retry-After``) instead of joining an endless queue.

Every query through the pool runs in UTC: a cursor does not inherit the session settings of its
connection (``SET TimeZone`` is one; only ``SET GLOBAL`` reaches a cursor), so
:meth:`DuckPool.cursor` sets ``TimeZone = 'UTC'`` on each cursor before handing it out, whatever
the factory did. The queries of :mod:`.query` rely on it.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import duckdb


class PoolBusy(RuntimeError):
    """Every slot stayed taken for the whole wait."""


class DuckPool:
    """At most ``max_concurrent`` cursors of one lazily made connection at a time.

    ``factory`` makes the connection (with its extensions, secret and limits) on the first
    :meth:`cursor`, once; if it fails, the next :meth:`cursor` tries again. Each cursor is in UTC.
    """

    def __init__(
        self,
        factory: Callable[[], duckdb.DuckDBPyConnection],
        max_concurrent: int,
        wait_s: float = 2.0,
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be at least 1")
        self._factory = factory
        self._wait_s = wait_s
        self._capacity = max_concurrent
        self._slots = threading.BoundedSemaphore(max_concurrent)
        self._lock = threading.Lock()
        self._in_use = 0
        self._busy_count = 0
        self._connection: duckdb.DuckDBPyConnection | None = None

    @property
    def capacity(self) -> int:
        """Total cursor slots configured on this pool."""
        return self._capacity

    @property
    def in_use(self) -> int:
        """Cursor slots currently held."""
        with self._lock:
            return self._in_use

    @property
    def busy_count(self) -> int:
        """Total :class:`PoolBusy` refusals since the pool was built."""
        with self._lock:
            return self._busy_count

    @contextmanager
    def cursor(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """A cursor of the connection in UTC, holding a slot until the block ends; then closed.

        :class:`PoolBusy` if no slot frees up within ``wait_s``.
        """
        if not self._slots.acquire(timeout=self._wait_s):
            with self._lock:
                self._busy_count += 1
            raise PoolBusy(f"every DuckDB slot stayed taken for {self._wait_s:g} s")
        with self._lock:
            self._in_use += 1
        try:
            with self._lock:
                if self._connection is None:
                    self._connection = self._factory()
                cursor = self._connection.cursor()
            try:
                cursor.execute("SET TimeZone = 'UTC'")
                yield cursor
            finally:
                cursor.close()
        finally:
            with self._lock:
                self._in_use -= 1
            self._slots.release()

    def close(self) -> None:
        """Close the connection, if it was made. Calling it again does nothing."""
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None
