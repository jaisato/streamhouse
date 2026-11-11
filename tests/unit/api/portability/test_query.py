"""A holder's page of records or sessions, read with DuckDB from the fixtures of the lakehouse.

The holder of a page is the argument the route takes from the key, never the cursor; a page holds
at most ``limit`` rows, in key order (``event_time, event_id``; sessions ``started_at NULLS LAST,
session_id``), strictly before ``as_of`` and within ``[since, until)``, and the one extra row the
query reads decides whether there is a next cursor. The fixtures have two holders whose sessions of
2026-11-02 10:00 tie in ``event_time`` on every event, a session of A across midnight, and a
session of a third driver whose receipt arrived before its start. The queries run on a cursor of a
:class:`DuckPool`, as a route's do, which is what puts them in UTC.
"""

from __future__ import annotations

import secrets
from collections.abc import Iterator, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import SecretStr

from streamhouse.api.portability.cursor import Cursor, Freshness, InvalidCursor, decode
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.query import (
    Page,
    busiest_holder,
    fetch_page,
    fetch_sessions_page,
)
from streamhouse.api.portability.records import (
    RECORD_SPECS,
    SESSION_COLUMNS,
    SESSIONS,
    RecordType,
)
from streamhouse.api.portability.sources import DataSources, check_reachable, relation_sql
from streamhouse.config import S3Settings, StreamingLocationSettings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from tests.unit.api.support import HOLDERS, LAKEHOUSE_FIXTURES

HOLDER_A: str = HOLDERS["HOLDER_A"]
HOLDER_B: str = HOLDERS["HOLDER_B"]
TIE = datetime.fromisoformat(HOLDERS["tied_event_time"])
SOURCES = DataSources.from_root(LAKEHOUSE_FIXTURES)
KEY = secrets.token_bytes(32)
#: After every row of the fixtures.
LATER = datetime(2026, 12, 1, tzinfo=UTC)
METER_VALUES = RecordType.meter_values

Key = tuple[datetime | None, str]


@pytest.fixture(scope="module")
def pool() -> Iterator[DuckPool]:
    made = DuckPool(duck.connect, max_concurrent=2)
    yield made
    made.close()


@pytest.fixture
def con(pool: DuckPool) -> Iterator[duckdb.DuckDBPyConnection]:
    """A cursor of the pool, as a route gets one."""
    with pool.cursor() as cursor:
        yield cursor


class Recording:
    """A connection that keeps every statement, its parameters and the rows each result held.

    It stands for a :class:`duckdb.DuckDBPyConnection` the way the query module uses one:
    ``execute`` and then ``to_arrow_table`` on what it returns.
    """

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con
        self.statements: list[tuple[str, list[object]]] = []
        self.fetched: list[int] = []

    def execute(self, sql: str, params: Sequence[object] | None = None) -> Recording:
        self.statements.append((sql, list(params or ())))
        self._con.execute(sql, params)
        return self

    def to_arrow_table(self) -> pa.Table:
        table = self._con.to_arrow_table()
        self.fetched.append(table.num_rows)
        return table


def _page(
    con: duckdb.DuckDBPyConnection | Recording,
    record_type: RecordType = METER_VALUES,
    *,
    holder: str = HOLDER_A,
    as_of: datetime = LATER,
    complete_until: datetime | None = None,
    after: Key | None = None,
    limit: int = 1000,
    since: datetime | None = None,
    until: datetime | None = None,
    freshness: Freshness = "settled",
    grant_id: UUID | None = None,
) -> Page:
    uri = SOURCES.silver[record_type]
    return fetch_page(
        cast(duckdb.DuckDBPyConnection, con),
        relation_sql(uri),
        [uri],
        columns=RECORD_SPECS[record_type].columns,
        holder=holder,
        as_of=as_of,
        complete_until=as_of if complete_until is None else complete_until,
        after=after,
        limit=limit,
        cursor_key=KEY,
        record_type=str(record_type),
        freshness=freshness,
        since=since,
        until=until,
        grant_id=grant_id,
    )


def _sessions(
    con: duckdb.DuckDBPyConnection | Recording,
    *,
    holder: str = HOLDER_A,
    as_of: datetime = LATER,
    complete_until: datetime | None = None,
    after: Key | None = None,
    limit: int = 1000,
    since: datetime | None = None,
    until: datetime | None = None,
    grant_id: UUID | None = None,
) -> Page:
    return fetch_sessions_page(
        cast(duckdb.DuckDBPyConnection, con),
        relation_sql(SOURCES.sessions),
        [SOURCES.sessions],
        holder=holder,
        as_of=as_of,
        complete_until=as_of if complete_until is None else complete_until,
        after=after,
        limit=limit,
        cursor_key=KEY,
        freshness="settled",
        since=since,
        until=until,
        grant_id=grant_id,
    )


def _next(page: Page, record_type: str) -> Cursor | None:
    if page.next_cursor is None:
        return None
    return decode(page.next_cursor, KEY, record_type=record_type, freshness="settled")


def _walk(con: duckdb.DuckDBPyConnection, holder: str, limit: int) -> list[Page]:
    """Every page of ``holder``'s meter values, each from the cursor of the one before."""
    pages = [_page(con, holder=holder, limit=limit)]
    while (cursor := _next(pages[-1], str(METER_VALUES))) is not None:
        pages.append(_page(con, holder=holder, as_of=cursor.as_of, after=cursor.last, limit=limit))
    return pages


def _keys(page: Page, time: str = "event_time", ident: str = "event_id") -> list[Key]:
    return list(zip(page.rows[time].to_pylist(), page.rows[ident].to_pylist(), strict=True))


def _truth(con: duckdb.DuckDBPyConnection, holder: str) -> list[Key]:
    """Every meter value of ``holder`` in key order, sorted here rather than by the query."""
    rows = con.execute(
        "SELECT event_time, event_id, driver_pseudo_id FROM delta_scan(?)",
        [SOURCES.silver[METER_VALUES]],
    ).fetchall()
    return sorted((time, ident) for time, ident, driver in rows if driver == holder)


def test_the_fixture_sources_are_the_tables_under_the_root() -> None:
    assert set(SOURCES.silver) == set(RecordType)
    for record_type, uri in SOURCES.silver.items():
        assert uri == str(LAKEHOUSE_FIXTURES / RECORD_SPECS[record_type].table.path)
        assert (Path(uri) / "_delta_log").is_dir()
    assert SOURCES.sessions == str(LAKEHOUSE_FIXTURES / CHARGING_SESSIONS.path)


def test_the_sources_in_the_store_are_in_the_streaming_bucket() -> None:
    location = StreamingLocationSettings(bucket="streaming")

    sources = DataSources.from_settings(location)

    assert dict(sources.silver) == {
        RecordType.meter_values: "s3://streaming/silver/meter_values",
        RecordType.session_started: "s3://streaming/silver/session_started",
        RecordType.session_ended: "s3://streaming/silver/session_ended",
        RecordType.payment_receipts: "s3://streaming/silver/payment_receipts",
    }
    assert sources.sessions == "s3://streaming/aggregates/charging_sessions"
    with pytest.raises(TypeError):
        sources.silver[RecordType.meter_values] = "s3://elsewhere/x"


@pytest.mark.parametrize(
    ("uri", "sql"),
    [
        ("s3://streaming/silver/meter_values", "delta_scan(?)"),
        ("/data/silver/meter_values/", "delta_scan(?)"),
        ("/data/reference/sites/part-00000.parquet", "read_parquet(?)"),
        ("/bench/meter_values/*/*.parquet", "read_parquet(?)"),
    ],
)
def test_a_relation_reads_delta_or_parquet_with_the_uri_as_a_parameter(uri: str, sql: str) -> None:
    assert relation_sql(uri) == sql


def test_a_store_that_answers_has_its_table_reachable_whether_or_not_it_has_a_checkpoint(
    tmp_path: Path,
) -> None:
    con = duck.connect()
    try:
        check_reachable(con, SOURCES.silver[METER_VALUES])
        check_reachable(con, str(tmp_path / "not_written_yet"))  # delta_scan says that, not this
    finally:
        con.close()


def test_a_store_that_does_not_answer_is_unreachable_at_once_through_httpfs() -> None:
    """The question goes through httpfs, so it keeps to the connection's http_timeout
    and http_retries (delta-kernel keeps to its own: about a minute). Asked by listing, not by
    name: a path without a wildcard is never sent to the store."""
    store = S3Settings(
        endpoint="http://127.0.0.1:1",  # nothing listens: refused at once, no wait
        access_key=SecretStr(secrets.token_hex(8)),
        secret_key=SecretStr(secrets.token_hex(16)),
    )
    con = duck.connect(store)
    con.execute("SET GLOBAL http_retries = 0")
    try:
        with pytest.raises(duckdb.IOException, match="Could not connect"):
            check_reachable(con.cursor(), "s3://lakehouse/silver/meter_values")
    finally:
        con.close()


@pytest.mark.parametrize("holder", [HOLDER_A, HOLDER_B], ids=["A", "B"])
@pytest.mark.parametrize("record_type", list(RecordType))
def test_a_page_has_only_the_rows_of_its_holder_in_key_order(
    con: duckdb.DuckDBPyConnection, record_type: RecordType, holder: str
) -> None:
    page = _page(con, record_type, holder=holder)

    assert page.rows.column_names == list(RECORD_SPECS[record_type].columns)
    assert set(page.rows["driver_pseudo_id"].to_pylist()) == {holder}
    assert page.rows.num_rows == HOLDERS["rows"][holder][str(record_type)]
    assert _keys(page) == sorted(_keys(page))
    assert page.next_cursor is None


@pytest.mark.parametrize("holder", [HOLDER_A, HOLDER_B], ids=["A", "B"])
def test_pages_of_seven_give_every_row_once_through_the_tie_with_the_other_holder(
    con: duckdb.DuckDBPyConnection, holder: str
) -> None:
    pages = _walk(con, holder, limit=7)
    keys = [key for page in pages for key in _keys(page)]

    assert keys == _truth(con, holder)
    assert TIE in {time for time, _ in keys}
    assert [page.rows.num_rows for page in pages[:-1]] == [7] * (len(pages) - 1)
    assert 1 <= pages[-1].rows.num_rows <= 7


def test_a_cursor_of_the_other_holder_never_brings_their_rows(
    con: duckdb.DuckDBPyConnection,
) -> None:
    # The cursor says where to start, never whose rows: B's cursors, some at times A's rows share,
    # read by A give A's own rows after that key.
    cursors = [
        cursor
        for page in _walk(con, HOLDER_B, limit=7)
        if (cursor := _next(page, str(METER_VALUES))) is not None
    ]
    mine = _truth(con, HOLDER_A)
    assert any(cursor.last[0] in {time for time, _ in mine} for cursor in cursors)

    for cursor in cursors:
        page = _page(con, holder=HOLDER_A, as_of=cursor.as_of, after=cursor.last, limit=7)

        assert set(page.rows["driver_pseudo_id"].to_pylist()) <= {HOLDER_A}
        assert _keys(page) == [key for key in mine if key > cursor.last][:7]


def test_as_of_leaves_out_what_happened_at_or_after_it(con: duckdb.DuckDBPyConnection) -> None:
    truth = _truth(con, HOLDER_A)
    assert TIE in {time for time, _ in truth}

    page = _page(con, as_of=TIE)

    assert _keys(page) == [key for key in truth if key[0] < TIE]
    assert page.as_of == TIE


def test_since_and_until_bound_the_rows_across_midnight(con: duckdb.DuckDBPyConnection) -> None:
    # A's session of 2026-11-02 23:50 ends after midnight: the rows sit in two partitions.
    since = datetime(2026, 11, 2, 23, 55, tzinfo=UTC)
    until = datetime(2026, 11, 3, 0, 5, tzinfo=UTC)

    page = _page(con, since=since, until=until)

    assert _keys(page) == [key for key in _truth(con, HOLDER_A) if since <= key[0] < until]
    assert set(page.rows["event_date"].to_pylist()) == {date(2026, 11, 2), date(2026, 11, 3)}


def test_until_at_midnight_leaves_out_the_day_it_starts(con: duckdb.DuckDBPyConnection) -> None:
    midnight = datetime(2026, 11, 3, tzinfo=UTC)

    by_until = _page(con, until=midnight)
    by_as_of = _page(con, as_of=midnight)

    assert _keys(by_until) == [key for key in _truth(con, HOLDER_A) if key[0] < midnight]
    assert _keys(by_as_of) == _keys(by_until)
    assert max(by_until.rows["event_date"].to_pylist()) == date(2026, 11, 2)


def test_times_come_back_in_utc_whatever_the_zone_of_the_connection() -> None:
    # The factory leaves its connection in another zone, for its cursors too (SET GLOBAL): the
    # pool's cursor is in UTC all the same.
    def elsewhere() -> duckdb.DuckDBPyConnection:
        connection = duck.connect()
        connection.execute("SET GLOBAL TimeZone = 'America/New_York'")
        return connection

    pool = DuckPool(elsewhere, max_concurrent=1)
    try:
        with pool.cursor() as cursor:
            page = _page(cursor, RecordType.session_ended)
            sessions = _sessions(cursor)
    finally:
        pool.close()

    utc = pa.timestamp("us", tz="UTC")
    assert page.rows.schema.field("event_time").type == utc
    assert page.rows.schema.field("started_at").type == utc
    assert sessions.rows.schema.field("started_at").type == utc
    assert sessions.rows.schema.field("updated_at").type == utc
    first = page.rows["event_time"][0].as_py()
    assert first.utcoffset() == timedelta(0)


def test_the_sql_holds_placeholders_never_the_holder_the_uri_or_a_time(
    con: duckdb.DuckDBPyConnection,
) -> None:
    recording = Recording(con)
    since = datetime(2026, 11, 2, tzinfo=UTC)
    first = _page(recording, limit=7, since=since, until=LATER)
    cursor = _next(first, str(METER_VALUES))
    assert cursor is not None
    _page(recording, limit=7, after=cursor.last, since=since)
    _sessions(recording, limit=1, since=since, until=LATER)
    session_cursor = _next(_sessions(recording, limit=1), SESSIONS)
    assert session_cursor is not None
    _sessions(recording, limit=1, after=session_cursor.last)

    queries = [(sql, params) for sql, params in recording.statements if sql.startswith("SELECT")]
    assert len(queries) == 5
    for sql, params in queries:
        assert HOLDER_A not in sql
        assert str(LAKEHOUSE_FIXTURES) not in sql
        assert "2026" not in sql
        assert "'" not in sql  # no literal at all
        assert HOLDER_A in params
        assert params[0] in {SOURCES.silver[METER_VALUES], SOURCES.sessions}


def test_a_page_reads_at_most_limit_rows_and_the_probe(con: duckdb.DuckDBPyConnection) -> None:
    recording = Recording(con)

    page = _page(recording, limit=7)
    sessions = _sessions(recording, limit=2)

    assert HOLDERS["rows"][HOLDER_A]["meter_values"] > 8
    assert recording.fetched == [8, 3]
    assert (page.rows.num_rows, sessions.rows.num_rows) == (7, 2)
    selects = [sql for sql, _ in recording.statements if sql.startswith("SELECT")]
    assert all(sql.endswith("LIMIT ? + 1") for sql in selects)


def test_the_page_is_partial_while_complete_until_is_before_as_of(
    con: duckdb.DuckDBPyConnection,
) -> None:
    live = _page(con, as_of=LATER, complete_until=LATER - timedelta(hours=2), freshness="live")
    settled = _page(con, as_of=LATER, complete_until=LATER)

    assert (live.as_of, live.complete_until, live.partial) == (
        LATER,
        LATER - timedelta(hours=2),
        True,
    )
    assert (settled.complete_until, settled.partial) == (LATER, False)


def test_the_next_cursor_says_the_type_the_freshness_and_the_as_of_of_the_page(
    con: duckdb.DuckDBPyConnection,
) -> None:
    as_of = datetime(2026, 11, 20, tzinfo=UTC)
    page = _page(con, RecordType.payment_receipts, as_of=as_of, limit=1, freshness="live")
    assert page.next_cursor is not None

    cursor = decode(page.next_cursor, KEY, record_type="payment_receipts", freshness="live")

    assert (cursor.record_type, cursor.freshness, cursor.as_of) == (
        "payment_receipts",
        "live",
        as_of,
    )
    assert cursor.last == _keys(page)[0]


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"limit": 0}, "limit"),
        ({"as_of": datetime(2026, 12, 1)}, "time zone"),
        ({"since": datetime(2026, 11, 1)}, "time zone"),
        ({"until": datetime(2026, 11, 3)}, "time zone"),
        ({"complete_until": datetime(2026, 12, 1)}, "time zone"),
        ({"after": (datetime(2026, 11, 2), "x")}, "time zone"),
    ],
    ids=["limit", "as_of", "since", "until", "complete_until", "after"],
)
def test_a_page_refuses_a_limit_below_one_and_times_without_a_zone(
    con: duckdb.DuckDBPyConnection, changes: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _page(con, **changes)
    with pytest.raises(ValueError, match=message):
        _sessions(con, **changes)


def test_a_page_of_records_refuses_a_key_without_a_time(con: duckdb.DuckDBPyConnection) -> None:
    # A cursor's ``last`` goes in as it comes; only a session's key may lack a time.
    with pytest.raises(ValueError, match="starts after a time"):
        _page(con, after=(None, "01a19bb3-9500-7000-8000-5e550000001b"))


def test_a_page_needs_the_columns_of_its_key(con: duckdb.DuckDBPyConnection) -> None:
    uri = SOURCES.silver[METER_VALUES]

    with pytest.raises(ValueError, match="event_time and event_id"):
        fetch_page(
            con,
            relation_sql(uri),
            [uri],
            columns=("event_time", "meter_wh"),
            holder=HOLDER_A,
            as_of=LATER,
            complete_until=LATER,
            after=None,
            limit=10,
            cursor_key=KEY,
            record_type="meter_values",
            freshness="settled",
        )


@pytest.mark.parametrize("holder", [HOLDER_A, HOLDER_B], ids=["A", "B"])
def test_the_sessions_of_a_holder_in_start_order_with_is_complete(
    con: duckdb.DuckDBPyConnection, holder: str
) -> None:
    page = _sessions(con, holder=holder)

    assert page.rows.column_names == list(SESSION_COLUMNS)
    assert page.rows["session_id"].to_pylist() == HOLDERS["sessions"][holder]
    assert set(page.rows["driver_pseudo_id"].to_pylist()) == {holder}
    assert page.rows["is_complete"].to_pylist() == [True] * page.rows.num_rows
    assert page.next_cursor is None


def test_sessions_one_per_page_follow_the_cursor(con: duckdb.DuckDBPyConnection) -> None:
    pages = [_sessions(con, limit=1)]
    while (cursor := _next(pages[-1], SESSIONS)) is not None:
        pages.append(_sessions(con, as_of=cursor.as_of, after=cursor.last, limit=1))

    ids = [ident for page in pages for ident in page.rows["session_id"].to_pylist()]
    assert ids == HOLDERS["sessions"][HOLDER_A]


def test_as_of_since_and_until_bound_the_sessions_by_their_start(
    con: duckdb.DuckDBPyConnection,
) -> None:
    # A's sessions start on 2026-11-01 11:00, 2026-11-02 10:00 and 2026-11-02 23:50.
    first, second, third = HOLDERS["sessions"][HOLDER_A]
    day = datetime(2026, 11, 2, tzinfo=UTC)

    def ids(page: Page) -> list[str]:
        return list(page.rows["session_id"].to_pylist())

    assert ids(_sessions(con, as_of=datetime(2026, 11, 2, 10, tzinfo=UTC))) == [first]
    assert ids(_sessions(con, since=day)) == [second, third]
    assert ids(_sessions(con, until=datetime(2026, 11, 2, 23, 50, tzinfo=UTC))) == [first, second]
    assert ids(_sessions(con, since=day, until=day + timedelta(hours=12))) == [second]


def _driver_of_the_session_without_a_start(con: duckdb.DuckDBPyConnection) -> str:
    [(driver,)] = con.execute(
        "SELECT driver_pseudo_id FROM delta_scan(?) WHERE started_at IS NULL", [SOURCES.sessions]
    ).fetchall()
    return str(driver)


def test_a_session_without_a_start_is_its_holders_whatever_the_as_of(
    con: duckdb.DuckDBPyConnection,
) -> None:
    # A receipt that arrived before the start: the row has no start yet, and is still the
    # holder's data, in every page whatever its as_of.
    holder = _driver_of_the_session_without_a_start(con)

    page = _sessions(con, holder=holder, as_of=datetime(2026, 10, 1, tzinfo=UTC))

    assert page.rows["started_at"].to_pylist() == [None]
    assert page.rows["is_complete"].to_pylist() == [False]
    assert page.rows["receipt_id"].to_pylist() != [None]


def test_since_or_until_leave_out_a_session_without_a_start(
    con: duckdb.DuckDBPyConnection,
) -> None:
    holder = _driver_of_the_session_without_a_start(con)
    day = datetime(2026, 11, 2, tzinfo=UTC)

    assert _sessions(con, holder=holder, since=day).rows.num_rows == 0
    assert _sessions(con, holder=holder, until=LATER).rows.num_rows == 0


# --- the busiest holder -----------------------------------------------------------------------


def test_the_busiest_holder_is_the_driver_with_most_sessions(
    con: duckdb.DuckDBPyConnection,
) -> None:
    """A has three sessions in the fixtures; B two; every other driver one."""
    uri = SOURCES.sessions

    assert busiest_holder(con, relation_sql(uri), [uri]) == HOLDER_A


def test_a_tie_of_sessions_goes_to_the_lowest_pseudonym_and_no_driver_never_counts(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    tied, empty = tmp_path / "tied.parquet", tmp_path / "empty.parquet"
    drivers = ["c" * 64, "b" * 64, None, None, None, "c" * 64, "b" * 64]
    pq.write_table(pa.table({"driver_pseudo_id": pa.array(drivers, pa.string())}), tied)
    pq.write_table(pa.table({"driver_pseudo_id": pa.array([], pa.string())}), empty)

    assert busiest_holder(con, relation_sql(str(tied)), [str(tied)]) == "b" * 64
    assert busiest_holder(con, relation_sql(str(empty)), [str(empty)]) is None


def test_the_cursor_of_a_page_names_the_way_in_it_was_read_by(
    con: duckdb.DuckDBPyConnection,
) -> None:
    """A page read under a grant gives a cursor of that grant, and one of the holder's own routes
    a cursor of none: neither continues the other's walk."""
    grant = uuid4()
    pages = {
        str(METER_VALUES): (_page(con, limit=1, grant_id=grant), _page(con, limit=1)),
        SESSIONS: (_sessions(con, limit=1, grant_id=grant), _sessions(con, limit=1)),
    }

    for record_type, (granted, own) in pages.items():
        assert granted.next_cursor is not None
        assert own.next_cursor is not None
        under = decode(
            granted.next_cursor, KEY, record_type=record_type, freshness="settled", grant_id=grant
        )
        assert under.grant_id == grant
        assert under.last == _keys(granted, *_KEY_OF[record_type])[0]
        assert _next(own, record_type) == replace(under, grant_id=None)
        with pytest.raises(InvalidCursor, match="another way in"):
            _next(granted, record_type)


_KEY_OF = {str(METER_VALUES): ("event_time", "event_id"), SESSIONS: ("started_at", "session_id")}
