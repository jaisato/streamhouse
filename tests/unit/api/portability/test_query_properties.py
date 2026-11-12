"""Properties of the keyset pages over generated rows, in DuckDB tables in memory.

For every holder, page size and cut, the pages chained by their cursors give exactly the holder's
rows before ``as_of`` (and within ``[since, until)``), each once, in key order; and no cursor of
another query, another holder's included, makes any row of somebody else come out; nor does any
key at all, as a forged cursor would carry were the cursor key to leak. The rows have
one to four holders, times that repeat (so only the id orders them) and fall on both sides of
midnight (so a wrong partition bound would lose some), and random ids; sessions may have no start.
The cuts are often the rows' own times, so a bound off by one row shows. A walk that does not end
fails instead of hanging. The queries run on a cursor of a :class:`DuckPool`, as a route's do.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime

import duckdb
import pyarrow as pa
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from streamhouse.api.portability.cursor import decode
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.query import Page, fetch_page, fetch_sessions_page
from streamhouse.api.portability.records import SESSION_COLUMNS, SESSIONS
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from tests.unit.api.support import LAKEHOUSE_FIXTURES

KEY = secrets.token_bytes(32)
POOL = tuple(c * 64 for c in "abcd")
#: Times around two midnights, to repeat and to cut on: a bound that is a day off loses rows.
INSTANTS = (
    datetime(2026, 11, 1, 23, 59, 59, 999_999, tzinfo=UTC),
    datetime(2026, 11, 2, tzinfo=UTC),
    datetime(2026, 11, 2, 0, 0, 0, 1, tzinfo=UTC),
    datetime(2026, 11, 2, 12, tzinfo=UTC),
    datetime(2026, 11, 3, tzinfo=UTC),
)
TIMES = st.one_of(
    st.sampled_from(INSTANTS),
    st.datetimes(datetime(2026, 11, 1), datetime(2026, 11, 4), timezones=st.just(UTC)),
)
IDS = st.text(alphabet="0123456789abcdefABCDEF-", min_size=1, max_size=6)
EVENT_COLUMNS = ("event_id", "event_time", "driver_pseudo_id", "event_date")
_TIMESTAMP = pa.timestamp("us", tz="UTC")

Key = tuple[datetime | None, str]


@dataclass(frozen=True)
class Reading:
    holder: str
    event_id: str
    event_time: datetime


@dataclass(frozen=True)
class Session:
    holder: str
    session_id: str
    started_at: datetime | None
    ended_at: datetime | None
    receipt_id: str | None
    #: Only the start event brings it: ``started_at`` alone can come from the end event's copy.
    meter_start_wh: int | None

    @property
    def is_complete(self) -> bool:
        return None not in (self.started_at, self.meter_start_wh, self.ended_at, self.receipt_id)


@st.composite
def readings(draw: st.DrawFn) -> list[Reading]:
    holders = POOL[: draw(st.integers(1, len(POOL)))]
    ids = draw(st.lists(IDS, unique=True, max_size=24))
    return [Reading(draw(st.sampled_from(holders)), ident, draw(TIMES)) for ident in ids]


@st.composite
def sessions(draw: st.DrawFn) -> list[Session]:
    holders = POOL[: draw(st.integers(1, len(POOL)))]
    ids = draw(st.lists(IDS, unique=True, max_size=16))
    return [
        Session(
            draw(st.sampled_from(holders)),
            ident,
            draw(st.none() | TIMES),
            draw(st.none() | TIMES),
            draw(st.none() | st.just(f"receipt-{ident}")),
            draw(st.none() | st.just(1000)),
        )
        for ident in ids
    ]


def _cuts(times: list[datetime]) -> st.SearchStrategy[datetime]:
    """Instants to cut at: any of :data:`TIMES`, or exactly the time of a row."""
    return st.one_of(TIMES, st.sampled_from(times)) if times else TIMES


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    """A cursor of a pool, kept for the module, with an empty ``charging_sessions``."""
    pool = DuckPool(duck.connect, max_concurrent=1)
    with pool.cursor() as cursor:
        # The sessions' table with the columns and types of the aggregate.
        cursor.execute(
            "CREATE TABLE charging_sessions AS SELECT * FROM delta_scan(?) LIMIT 0",
            [str(LAKEHOUSE_FIXTURES / CHARGING_SESSIONS.path)],
        )
        yield cursor
    pool.close()


def _load_readings(con: duckdb.DuckDBPyConnection, rows: list[Reading]) -> None:
    generated = pa.table(
        {
            "event_id": pa.array([r.event_id for r in rows], pa.string()),
            "event_time": pa.array([r.event_time for r in rows], _TIMESTAMP),
            "driver_pseudo_id": pa.array([r.holder for r in rows], pa.string()),
            "event_date": pa.array([r.event_time.date() for r in rows], pa.date32()),
        }
    )
    con.register("generated", generated)
    con.execute("CREATE OR REPLACE TABLE readings AS SELECT * FROM generated")
    con.unregister("generated")


def _load_sessions(con: duckdb.DuckDBPyConnection, rows: list[Session]) -> None:
    generated = pa.table(
        {
            "session_id": pa.array([s.session_id for s in rows], pa.string()),
            "driver_pseudo_id": pa.array([s.holder for s in rows], pa.string()),
            "started_at": pa.array([s.started_at for s in rows], _TIMESTAMP),
            "ended_at": pa.array([s.ended_at for s in rows], _TIMESTAMP),
            "receipt_id": pa.array([s.receipt_id for s in rows], pa.string()),
            "meter_start_wh": pa.array([s.meter_start_wh for s in rows], pa.int64()),
            "start_date": pa.array(
                [None if s.started_at is None else s.started_at.date() for s in rows], pa.date32()
            ),
        }
    )
    con.register("generated", generated)
    con.execute("DELETE FROM charging_sessions")
    con.execute("INSERT INTO charging_sessions BY NAME SELECT * FROM generated")
    con.unregister("generated")


def _within(time: datetime | None, since: datetime | None, until: datetime | None) -> bool:
    """``since <= time < until`` for each bound given; a missing time is within no bound."""
    if since is None and until is None:
        return True
    return time is not None and (since is None or since <= time) and (until is None or time < until)


def _reading_page(
    con: duckdb.DuckDBPyConnection,
    holder: str,
    as_of: datetime,
    after: Key | None,
    limit: int,
    since: datetime | None = None,
    until: datetime | None = None,
) -> Page:
    return fetch_page(
        con,
        "readings",
        [],
        columns=EVENT_COLUMNS,
        holder=holder,
        as_of=as_of,
        complete_until=as_of,
        after=after,
        limit=limit,
        cursor_key=KEY,
        record_type="meter_values",
        freshness="live",
        since=since,
        until=until,
    )


def _session_page(
    con: duckdb.DuckDBPyConnection,
    holder: str,
    as_of: datetime,
    after: Key | None,
    limit: int,
    since: datetime | None = None,
    until: datetime | None = None,
) -> Page:
    return fetch_sessions_page(
        con,
        "charging_sessions",
        [],
        holder=holder,
        as_of=as_of,
        complete_until=as_of,
        after=after,
        limit=limit,
        cursor_key=KEY,
        freshness="live",
        since=since,
        until=until,
    )


PageOf = Callable[[str, datetime, Key | None, int], Page]


def _walk(
    page_of: PageOf, record_type: str, holder: str, as_of: datetime, limit: int, rows: int
) -> list[Page]:
    """Every page of ``holder``, each read from the cursor of the one before.

    There are never more pages than rows, plus the last one: a cursor that does not move on
    fails the test instead of walking for ever.
    """
    pages = [page_of(holder, as_of, None, limit)]
    while pages[-1].next_cursor is not None:
        assert len(pages) <= rows, "the pages never end: a cursor does not move on"
        cursor = decode(pages[-1].next_cursor, KEY, record_type=record_type, freshness="live")
        assert cursor.as_of == as_of
        pages.append(page_of(holder, cursor.as_of, cursor.last, limit))
    return pages


def _reading_keys(page: Page) -> list[Key]:
    rows = page.rows
    return list(zip(rows["event_time"].to_pylist(), rows["event_id"].to_pylist(), strict=True))


def _session_order(key: Key) -> tuple[bool, datetime, str]:
    """``started_at NULLS LAST, session_id`` as a Python sort key."""
    time, ident = key
    return (time is None, time or datetime.min.replace(tzinfo=UTC), ident)


def _session_keys(page: Page) -> list[Key]:
    rows = page.rows
    return list(zip(rows["started_at"].to_pylist(), rows["session_id"].to_pylist(), strict=True))


@settings(max_examples=150, deadline=None)  # DuckDB on a loaded machine: no deadline
@given(rows=readings(), limit=st.integers(1, 50), data=st.data())
def test_chained_pages_give_each_row_of_the_holder_once_and_nothing_else(
    con: duckdb.DuckDBPyConnection, rows: list[Reading], limit: int, data: st.DataObject
) -> None:
    cuts = _cuts([r.event_time for r in rows])
    as_of = data.draw(cuts, label="as_of")
    since = data.draw(st.none() | cuts, label="since")
    until = data.draw(st.none() | cuts, label="until")
    _load_readings(con, rows)

    def page_of(holder: str, as_of: datetime, after: Key | None, limit: int) -> Page:
        return _reading_page(con, holder, as_of, after, limit, since, until)

    for holder in POOL:
        expected = sorted(
            (r.event_time, r.event_id)
            for r in rows
            if r.holder == holder and r.event_time < as_of and _within(r.event_time, since, until)
        )
        pages = _walk(page_of, "meter_values", holder, as_of, limit, len(rows))

        assert [key for page in pages for key in _reading_keys(page)] == expected
        assert [page.rows.num_rows for page in pages[:-1]] == [limit] * (len(pages) - 1)
        assert all(set(p.rows["driver_pseudo_id"].to_pylist()) <= {holder} for p in pages)


@settings(max_examples=80, deadline=None)
@given(rows=readings(), limit=st.integers(1, 6), data=st.data())
def test_no_cursor_of_another_query_brings_rows_of_somebody_else(
    con: duckdb.DuckDBPyConnection, rows: list[Reading], limit: int, data: st.DataObject
) -> None:
    as_of = data.draw(_cuts([r.event_time for r in rows]), label="as_of")
    _load_readings(con, rows)

    def page_of(holder: str, as_of: datetime, after: Key | None, limit: int) -> Page:
        return _reading_page(con, holder, as_of, after, limit)

    cursors = [
        decode(page.next_cursor, KEY, record_type="meter_values", freshness="live")
        for holder in POOL
        for page in _walk(page_of, "meter_values", holder, as_of, limit, len(rows))
        if page.next_cursor is not None
    ]
    for holder in POOL:
        mine = sorted((r.event_time, r.event_id) for r in rows if r.holder == holder)
        for cursor in cursors:
            page = page_of(holder, cursor.as_of, cursor.last, limit)

            expected = [key for key in mine if key > cursor.last and key[0] < as_of][:limit]
            assert _reading_keys(page) == expected
            assert set(page.rows["driver_pseudo_id"].to_pylist()) <= {holder}


@settings(max_examples=150, deadline=None)
@given(rows=sessions(), limit=st.integers(1, 20), data=st.data())
def test_chained_pages_of_sessions_give_each_once_those_without_a_start_last(
    con: duckdb.DuckDBPyConnection, rows: list[Session], limit: int, data: st.DataObject
) -> None:
    cuts = _cuts([s.started_at for s in rows if s.started_at is not None])
    as_of = data.draw(cuts, label="as_of")
    since = data.draw(st.none() | cuts, label="since")
    until = data.draw(st.none() | cuts, label="until")
    _load_sessions(con, rows)

    def page_of(holder: str, as_of: datetime, after: Key | None, limit: int) -> Page:
        return _session_page(con, holder, as_of, after, limit, since, until)

    for holder in POOL:
        chosen = [
            s
            for s in rows
            if s.holder == holder
            and (s.started_at is None or s.started_at < as_of)
            and _within(s.started_at, since, until)
        ]
        expected = sorted(((s.started_at, s.session_id) for s in chosen), key=_session_order)
        pages = _walk(page_of, SESSIONS, holder, as_of, limit, len(rows))

        assert [key for page in pages for key in _session_keys(page)] == expected
        assert [page.rows.num_rows for page in pages[:-1]] == [limit] * (len(pages) - 1)
        complete = {s.session_id: s.is_complete for s in chosen}
        for page in pages:
            assert page.rows.column_names == list(SESSION_COLUMNS)
            assert set(page.rows["driver_pseudo_id"].to_pylist()) <= {holder}
            for ident, flag in zip(
                page.rows["session_id"].to_pylist(),
                page.rows["is_complete"].to_pylist(),
                strict=True,
            ):
                assert flag is complete[ident]


@settings(max_examples=80, deadline=None)
@given(rows=sessions(), limit=st.integers(1, 4), data=st.data())
def test_no_cursor_of_sessions_brings_sessions_of_somebody_else(
    con: duckdb.DuckDBPyConnection, rows: list[Session], limit: int, data: st.DataObject
) -> None:
    as_of = data.draw(
        _cuts([s.started_at for s in rows if s.started_at is not None]), label="as_of"
    )
    _load_sessions(con, rows)

    def page_of(holder: str, as_of: datetime, after: Key | None, limit: int) -> Page:
        return _session_page(con, holder, as_of, after, limit)

    cursors = [
        decode(page.next_cursor, KEY, record_type=SESSIONS, freshness="live")
        for holder in POOL
        for page in _walk(page_of, SESSIONS, holder, as_of, limit, len(rows))
        if page.next_cursor is not None
    ]
    for holder in POOL:
        mine = sorted(
            (
                (s.started_at, s.session_id)
                for s in rows
                if s.holder == holder and (s.started_at is None or s.started_at < as_of)
            ),
            key=_session_order,
        )
        for cursor in cursors:
            page = page_of(holder, cursor.as_of, cursor.last, limit)

            after = _session_order(cursor.last)
            expected = [key for key in mine if _session_order(key) > after][:limit]
            assert _session_keys(page) == expected
            assert set(page.rows["driver_pseudo_id"].to_pylist()) <= {holder}


@settings(max_examples=80, deadline=None)
@given(rows=readings(), limit=st.integers(1, 6), data=st.data())
def test_any_key_at_all_brings_only_the_holders_rows_after_it(
    con: duckdb.DuckDBPyConnection, rows: list[Reading], limit: int, data: st.DataObject
) -> None:
    # Defence in depth: a forged cursor could carry any key, not only one the data hold.
    times = [r.event_time for r in rows]
    as_of = data.draw(_cuts(times), label="as_of")
    afters = data.draw(
        st.lists(st.tuples(_cuts(times), IDS), min_size=1, max_size=5), label="after"
    )
    _load_readings(con, rows)

    for holder in POOL:
        mine = sorted(
            (r.event_time, r.event_id) for r in rows if r.holder == holder and r.event_time < as_of
        )
        for after in afters:
            page = _reading_page(con, holder, as_of, after, limit)

            assert _reading_keys(page) == [key for key in mine if key > after][:limit]
            assert set(page.rows["driver_pseudo_id"].to_pylist()) <= {holder}


@settings(max_examples=80, deadline=None)
@given(rows=sessions(), limit=st.integers(1, 4), data=st.data())
def test_any_key_at_all_brings_only_the_holders_sessions_after_it(
    con: duckdb.DuckDBPyConnection, rows: list[Session], limit: int, data: st.DataObject
) -> None:
    # The same with sessions, whose keys may also have no time.
    times = [s.started_at for s in rows if s.started_at is not None]
    as_of = data.draw(_cuts(times), label="as_of")
    keys = st.tuples(st.none() | _cuts(times), IDS)
    afters = data.draw(st.lists(keys, min_size=1, max_size=5), label="after")
    _load_sessions(con, rows)

    for holder in POOL:
        mine = sorted(
            (
                (s.started_at, s.session_id)
                for s in rows
                if s.holder == holder and (s.started_at is None or s.started_at < as_of)
            ),
            key=_session_order,
        )
        for after in afters:
            page = _session_page(con, holder, as_of, after, limit)

            later = [key for key in mine if _session_order(key) > _session_order(after)]
            assert _session_keys(page) == later[:limit]
            assert set(page.rows["driver_pseudo_id"].to_pylist()) <= {holder}
