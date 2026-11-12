"""The plan DuckDB makes of a page's query: a Top-N, whose memory is the page's, not the holder's.

A page asks for its rows in key order with ``LIMIT ? + 1``. DuckDB answers that with a Top-N, which
keeps only the rows asked for while it reads, whenever they are at most
:data:`~streamhouse.config.PAGE_QUERY_MAX_ROWS` (5 000), whatever it expects of the table; above,
it sorts every row that passes the filter (all of the holder's) unless the limit is a small share
of the rows it expects, and the memory of that sort grows with the holder. So the largest page the
settings accept is 4 999 rows, 5 000 asked for: the most that never depends on DuckDB's estimate.
These tests read the plan (``EXPLAIN``) of the very statement :func:`fetch_page` and
:func:`fetch_sessions_page` run for that page, on a connection made as the service makes those of
its queries, over the fixtures of the lakehouse: a version of DuckDB that lowers the bound fails
here. What a page one row larger gets is not pinned: it depends on the estimate (a sort with the
few rows of the fixtures, a Top-N on a table of millions).
"""

from __future__ import annotations

import json
import os
import secrets
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID, uuid4

import duckdb
import pyarrow as pa
import pytest
from pydantic import SecretStr

from streamhouse.api.context import duckdb_factory
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.query import fetch_page, fetch_sessions_page
from streamhouse.api.portability.records import RECORD_SPECS, SESSIONS, RecordType
from streamhouse.api.portability.sources import DataSources, relation_sql
from streamhouse.config import PAGE_QUERY_MAX_ROWS, ApiSettings, S3Settings
from tests.unit.api.support import HOLDERS, LAKEHOUSE_FIXTURES

SOURCES = DataSources.from_root(LAKEHOUSE_FIXTURES)
HOLDER_A: str = HOLDERS["HOLDER_A"]
TIE = datetime.fromisoformat(HOLDERS["tied_event_time"])
KEY = secrets.token_bytes(32)
#: After every row of the fixtures.
LATER = datetime(2026, 12, 1, tzinfo=UTC)
#: Where a third party's pages start: 00:00 UTC of its grant's ``data_since``.
DATA_SINCE = datetime(2026, 11, 2, tzinfo=UTC)
#: A ``since`` and an ``until`` asked for: the first after ``DATA_SINCE``, so it bounds a third
#: party's page too, and both around ``TIE``, where a page after a key starts.
SINCE = datetime(2026, 11, 2, 6, tzinfo=UTC)
UNTIL = datetime(2026, 11, 20, tzinfo=UTC)
#: The largest page the settings accept.
LARGEST_PAGE = PAGE_QUERY_MAX_ROWS - 1
KINDS = [*(str(record_type) for record_type in RecordType), SESSIONS]
#: The holder's own way in, and a third party's under a grant, whose page starts at the later of
#: ``since`` and its ``data_since`` (as ``serve_records`` bounds it).
WAYS: dict[str, tuple[datetime | None, UUID | None]] = {
    "holder": (None, None),
    "third-party": (DATA_SINCE, uuid4()),
}
#: The bounds a request may ask for: none, ``since``, ``until`` or both.
BOUNDS: dict[str, tuple[datetime | None, datetime | None]] = {
    "unbounded": (None, None),
    "since": (SINCE, None),
    "until": (None, UNTIL),
    "since-and-until": (SINCE, UNTIL),
}
#: Where a page starts: the first one, after a key, and (sessions only) after a session whose
#: start is not known yet.
CURSORS: dict[str, tuple[datetime | None, str] | None] = {
    "first-page": None,
    "after-a-key": (TIE, "~"),
    "after-a-key-without-a-time": (None, "~"),
}


def _case(kind: str, way: str, bounds: str, cursor: str) -> Any:
    floor, grant_id = WAYS[way]
    since, until = BOUNDS[bounds]
    if floor is not None:
        since = floor if since is None else max(since, floor)
    return pytest.param(
        kind, since, until, grant_id, CURSORS[cursor], id=f"{kind}-{way}-{bounds}-{cursor}"
    )


CASES = [
    _case(kind, way, bounds, cursor)
    for kind in KINDS
    for way in WAYS
    for bounds in BOUNDS
    for cursor in CURSORS
    if kind == SESSIONS or cursor != "after-a-key-without-a-time"
]


@pytest.fixture(scope="module")
def pool() -> Iterator[DuckPool]:
    """A pool on the service's own connections (:func:`duckdb_factory`): its memory limit and
    threads. The tables are local, so the store it is set up for is never asked.

    Made once for the module, before ``tests/conftest.py`` hides the developer's environment from
    each test: its settings hide it themselves, neither a ``.env`` nor a ``STREAMHOUSE_*``
    variable."""
    with pytest.MonkeyPatch.context() as environment:
        for name in [name for name in os.environ if name.startswith("STREAMHOUSE_")]:
            environment.delenv(name)
        settings = ApiSettings(key_pepper=SecretStr(secrets.token_hex(24)), _env_file=None)
        store = S3Settings(
            endpoint="http://127.0.0.1:1",  # nothing listens: the tables are local
            access_key=SecretStr(secrets.token_hex(8)),
            secret_key=SecretStr(secrets.token_hex(16)),
            _env_file=None,
        )
    made = DuckPool(duckdb_factory(settings, store), max_concurrent=1)
    yield made
    made.close()


@pytest.fixture
def con(pool: DuckPool) -> Iterator[duckdb.DuckDBPyConnection]:
    """A cursor of the pool, as a route gets one."""
    with pool.cursor() as cursor:
        yield cursor


class LastStatement:
    """A connection that runs what it is given and keeps the last statement and its parameters.

    It stands for a :class:`duckdb.DuckDBPyConnection` the way the query module uses one:
    ``execute`` and then ``to_arrow_table`` on what it returns.
    """

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con
        self.sql = ""
        self.params: list[object] = []

    def execute(self, sql: str, params: Sequence[object] | None = None) -> LastStatement:
        self.sql, self.params = sql, list(params or ())
        self._con.execute(sql, self.params)
        return self

    def to_arrow_table(self) -> pa.Table:
        return self._con.to_arrow_table()


def _names(node: dict[str, Any]) -> list[str]:
    """The operator of ``node`` and those under it, from the top."""
    return [str(node["name"]), *(name for child in node["children"] for name in _names(child))]


def plan_of_a_page(
    con: duckdb.DuckDBPyConnection,
    kind: str,
    limit: int,
    *,
    since: datetime | None = None,
    until: datetime | None = None,
    grant_id: UUID | None = None,
    after: tuple[datetime | None, str] | None = None,
) -> list[str]:
    """The operators of the physical plan of the statement that reads a page of ``limit`` rows of
    holder A's ``kind`` (a record type or :data:`SESSIONS`), as the routes read it."""
    statement = LastStatement(con)
    reader = cast(duckdb.DuckDBPyConnection, statement)
    if kind == SESSIONS:
        fetch_sessions_page(
            reader,
            relation_sql(SOURCES.sessions),
            [SOURCES.sessions],
            holder=HOLDER_A,
            as_of=LATER,
            complete_until=LATER,
            after=after,
            limit=limit,
            cursor_key=KEY,
            freshness="settled",
            since=since,
            until=until,
            grant_id=grant_id,
        )
    else:
        record_type = RecordType(kind)
        uri = SOURCES.silver[record_type]
        fetch_page(
            reader,
            relation_sql(uri),
            [uri],
            columns=RECORD_SPECS[record_type].columns,
            holder=HOLDER_A,
            as_of=LATER,
            complete_until=LATER,
            after=after,
            limit=limit,
            cursor_key=KEY,
            record_type=kind,
            freshness="settled",
            since=since,
            until=until,
            grant_id=grant_id,
        )
    explain = f"EXPLAIN (FORMAT JSON) {statement.sql}"
    ((_, plan),) = con.execute(explain, statement.params).fetchall()
    return [name for node in json.loads(plan) for name in _names(node)]


@pytest.mark.parametrize(("kind", "since", "until", "grant_id", "after"), CASES)
def test_the_largest_page_is_read_with_a_top_n_whatever_the_type_the_way_in_and_the_bounds(
    con: duckdb.DuckDBPyConnection,
    kind: str,
    since: datetime | None,
    until: datetime | None,
    grant_id: UUID | None,
    after: tuple[datetime | None, str] | None,
) -> None:
    """The settings check their default too (``validate_default``): no page is ever larger."""
    plan = plan_of_a_page(
        con, kind, LARGEST_PAGE, since=since, until=until, grant_id=grant_id, after=after
    )

    assert "TOP_N" in plan, plan
    assert "ORDER_BY" not in plan, plan
