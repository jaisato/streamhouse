"""A page of a holder's records or sessions: keyset pagination over DuckDB.

A page is at most ``limit`` rows of one holder, in key order (records ``event_time, event_id``;
sessions ``started_at NULLS LAST, session_id``), strictly before ``as_of`` and within ``[since,
until)``, starting after the key ``after``. The query reads one row more than the page: that
probe row says whether a next page exists, and the page's last key, signed into a
:class:`~.cursor.Cursor` with the same ``as_of`` and the same way in (the grant read under, or
none), is where the next one starts. So a page never holds more than ``limit + 1`` rows in memory,
whatever the holder has, and nor does DuckDB while it reads them: up to
:data:`~streamhouse.config.PAGE_QUERY_MAX_ROWS` rows asked for, it answers the ``LIMIT`` with a
Top-N, which keeps only those, where a larger one makes it sort every row of the holder. The
settings keep the largest page within that bound.

The holder is the ``holder`` argument, which the route takes from the key or from the grant it
reads under: never a cursor. Every
value (the holder, the times, the bounds, the source's URI, the limit) is a prepared parameter;
the SQL text is made only of this module's column names, the caller's ``columns`` (from
:mod:`.records`, quoted) and ``source_sql``, the ``FROM`` item of :func:`.sources.relation_sql`.
``event_date`` (``start_date`` for sessions) is bounded too, so DuckDB skips the partitions out of
range. The connection must be in UTC (:meth:`.duckpool.DuckPool.cursor` sees to it): then times
come back as ``timestamp[us, tz=UTC]``.

For sessions, ``as_of``, ``since`` and ``until`` bound the start alone. Each row is the session as
it is now: ``charging_sessions`` is an aggregate that a ``MERGE`` rewrites as the end and the
receipt arrive, so a session that started before the cut may come with an end, a receipt and an
``updated_at`` after it, and the same page asked for again may differ; ``is_complete`` says
whether the session may still change. A session whose start is not known yet (its receipt came
first) has a NULL ``started_at``: it is in every page's cut, sorts after the dated ones and leaves
a cursor with a NULL time; a ``since`` or ``until`` bound, which is about the start, leaves it
out. When its start arrives it moves to its place in the order, so a walk under way may miss it.

:func:`records_query` and :func:`sessions_query` are those queries without the ``LIMIT``: the one
definition of a holder's rows, which the exports read whole
(:mod:`streamhouse.api.sharing.export_worker`). :func:`busiest_holder` is the one query about no
single holder: the driver with most sessions, the holder of the demo keys.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from uuid import UUID

import duckdb
import pyarrow as pa

from streamhouse.api.portability.cursor import Cursor, Freshness, encode
from streamhouse.api.portability.records import SESSION_SELECT, SESSIONS

#: The order of a page of records and of a page of sessions: a time, then an id that breaks ties.
RECORD_KEY = ("event_time", "event_id")
SESSION_KEY = ("started_at", "session_id")


@dataclass(frozen=True)
class Page:
    """A page of rows, the cursor of the next one (``None`` at the end) and its cut.

    Rows are complete up to ``complete_until``; ``as_of`` is the cut. A live page cuts at the
    present and is complete only up to ``as_of`` minus the settling time.
    """

    rows: pa.Table
    next_cursor: str | None
    as_of: datetime
    complete_until: datetime

    @property
    def partial(self) -> bool:
        """Whether rows between ``complete_until`` and ``as_of`` may still arrive."""
        return self.as_of > self.complete_until


def fetch_page(
    con: duckdb.DuckDBPyConnection,
    source_sql: str,
    params: Sequence[object],
    *,
    columns: Sequence[str],
    holder: str,
    as_of: datetime,
    complete_until: datetime,
    after: tuple[datetime | None, str] | None,
    limit: int,
    cursor_key: bytes,
    record_type: str,
    freshness: Freshness,
    since: datetime | None = None,
    until: datetime | None = None,
    grant_id: UUID | None = None,
) -> Page:
    """The page of ``holder``'s records of ``source_sql`` (with ``params``) after ``after``.

    ``con`` must be in UTC (a cursor of :class:`~.duckpool.DuckPool` is). ``columns`` are the
    record's (they must include ``event_time`` and ``event_id``, the key). ``after`` takes a
    :attr:`.cursor.Cursor.last` as it comes; a record's key always has a time. ``grant_id`` is the
    grant the page is read under, which its cursor names (``None``: the holder's own routes).
    :class:`ValueError` for a ``limit`` below 1, a time without a zone or a key without a time.
    """
    _check(limit, as_of, complete_until, since, until, None if after is None else after[0])
    if not set(RECORD_KEY) <= set(columns):
        raise ValueError("the columns of a page must include event_time and event_id: its key")
    if after is not None and after[0] is None:
        raise ValueError("a page of records starts after a time: only a session's key may lack one")
    sql, args = records_query(
        source_sql, columns, holder=holder, as_of=as_of, after=after, since=since, until=until
    )
    rows, last = _run(con, f"{sql} LIMIT ? + 1", [*params, *args, limit], limit, *RECORD_KEY)
    return _page(rows, last, record_type, freshness, as_of, complete_until, cursor_key, grant_id)


def fetch_sessions_page(
    con: duckdb.DuckDBPyConnection,
    source_sql: str,
    params: Sequence[object],
    *,
    holder: str,
    as_of: datetime,
    complete_until: datetime,
    after: tuple[datetime | None, str] | None,
    limit: int,
    cursor_key: bytes,
    freshness: Freshness,
    since: datetime | None = None,
    until: datetime | None = None,
    grant_id: UUID | None = None,
) -> Page:
    """The page of ``holder``'s sessions of ``source_sql`` (``charging_sessions``) after ``after``.

    ``con`` must be in UTC (a cursor of :class:`~.duckpool.DuckPool` is). Its columns are
    :data:`~.records.SESSION_COLUMNS`: the stored ones and ``is_complete``, derived by the one
    definition of :mod:`.records`. Its cursors name :data:`~.records.SESSIONS` and ``grant_id``,
    as :func:`fetch_page`'s do. :class:`ValueError` for a ``limit`` below 1 or a time without a
    zone.
    """
    _check(limit, as_of, complete_until, since, until, None if after is None else after[0])
    sql, args = sessions_query(
        source_sql, holder=holder, as_of=as_of, after=after, since=since, until=until
    )
    rows, last = _run(con, f"{sql} LIMIT ? + 1", [*params, *args, limit], limit, *SESSION_KEY)
    return _page(rows, last, SESSIONS, freshness, as_of, complete_until, cursor_key, grant_id)


def records_query(
    source_sql: str,
    columns: Sequence[str],
    *,
    holder: str,
    as_of: datetime,
    after: tuple[datetime | None, str] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> tuple[str, list[object]]:
    """The ``SELECT`` of ``holder``'s records of ``source_sql`` before ``as_of``, in key order.

    With the values of its ``?`` markers, which come after those of ``source_sql``: the one
    definition of the holder filter, the cut, the bounds, the keyset after ``after`` and the order
    that a page (with a ``LIMIT``) and an export (the whole of it) both read. No value is checked
    here: :func:`fetch_page` does that before it asks.
    """
    where = ["driver_pseudo_id = ?", "event_time < ?"]
    args: list[object] = [holder, as_of]
    if after is not None:
        where.append("(event_time > ? OR (event_time = ? AND event_id > ?))")
        args += [after[0], after[0], after[1]]
    if since is not None:
        where.append("event_time >= ?")
        args.append(since)
    if until is not None:
        where.append("event_time < ?")
        args.append(until)
    # event_date is the UTC date of event_time, so the bounds of event_time (since and after
    # below, as_of and until above) bound it too and DuckDB skips the other days' partitions.
    lower = [t for t in (since, None if after is None else after[0]) if t is not None]
    if lower:
        where.append("event_date >= ?")
        args.append(_utc_date(max(lower)))
    where.append("event_date <= ?")
    args.append(_utc_date(as_of if until is None else min(as_of, until)))
    select = ", ".join(_quoted(column) for column in columns)
    # Only the quoted ``columns`` and relation_sql's FROM item go into the text; values are ?.
    sql = (
        f"SELECT {select} FROM {source_sql} WHERE {' AND '.join(where)} "  # noqa: S608
        "ORDER BY event_time, event_id"
    )
    return sql, args


def sessions_query(
    source_sql: str,
    *,
    holder: str,
    as_of: datetime,
    after: tuple[datetime | None, str] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> tuple[str, list[object]]:
    """The ``SELECT`` of ``holder``'s sessions of ``source_sql`` started before ``as_of``, or
    not known to have started, in key order; :func:`records_query` for sessions.

    Its columns are :data:`~.records.SESSION_SELECT`, ``is_complete`` included.
    """
    where = ["driver_pseudo_id = ?", "(started_at < ? OR started_at IS NULL)"]
    args: list[object] = [holder, as_of]
    if after is not None and after[0] is None:
        where.append("started_at IS NULL AND session_id > ?")
        args.append(after[1])
    elif after is not None:
        where.append(
            "(started_at > ? OR (started_at = ? AND session_id > ?) OR started_at IS NULL)"
        )
        args += [after[0], after[0], after[1]]
    if since is not None:
        where += ["started_at >= ?", "start_date >= ?"]
        args += [since, _utc_date(since)]
    if until is not None:
        where.append("started_at < ?")
        args.append(until)
    # start_date is the UTC date of started_at, NULL while that is unknown: the bounds of
    # started_at bound it too, and the partition of the sessions without a start stays in.
    where.append("(start_date <= ? OR start_date IS NULL)")
    args.append(_utc_date(as_of if until is None else min(as_of, until)))
    # Only records.SESSION_SELECT and relation_sql's FROM item go into the text; values are ?.
    sql = (
        f"SELECT {', '.join(SESSION_SELECT)} FROM {source_sql} WHERE {' AND '.join(where)} "  # noqa: S608
        "ORDER BY started_at NULLS LAST, session_id"
    )
    return sql, args


def busiest_holder(
    con: duckdb.DuckDBPyConnection, source_sql: str, params: Sequence[object]
) -> str | None:
    """The ``driver_pseudo_id`` with most sessions in ``source_sql``; ``None`` if none has one.

    A tie goes to the lowest pseudonym, so the same sessions always give the same holder. A
    session without a driver counts for nobody. ``streamhouse api keys demo`` picks its holder
    with it.
    """
    # Only relation_sql's FROM item goes into the text; the URI is a parameter.
    sql = (
        f"SELECT driver_pseudo_id FROM {source_sql} WHERE driver_pseudo_id IS NOT NULL "  # noqa: S608
        "GROUP BY driver_pseudo_id ORDER BY count(*) DESC, driver_pseudo_id LIMIT 1"
    )
    row = con.execute(sql, list(params)).fetchone()
    return None if row is None else str(row[0])


def _check(limit: int, *times: datetime | None) -> None:
    if limit < 1:
        raise ValueError("the limit of a page must be at least 1")
    if any(t is not None and t.tzinfo is None for t in times):
        raise ValueError("the times of a page need a time zone: a naive datetime is no instant")


def _utc_date(value: datetime) -> date:
    return value.astimezone(UTC).date()


def _quoted(column: str) -> str:
    return '"' + column.replace('"', '""') + '"'


def _run(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    args: list[object],
    limit: int,
    time_column: str,
    id_column: str,
) -> tuple[pa.Table, tuple[datetime | None, str] | None]:
    """The first ``limit`` rows of ``sql`` and, if it had one more, the key of the last of them."""
    table = con.execute(sql, args).to_arrow_table()
    if table.num_rows <= limit:
        return table, None
    rows = table.slice(0, limit)
    return rows, (rows[time_column][limit - 1].as_py(), rows[id_column][limit - 1].as_py())


def _page(
    rows: pa.Table,
    last: tuple[datetime | None, str] | None,
    record_type: str,
    freshness: Freshness,
    as_of: datetime,
    complete_until: datetime,
    cursor_key: bytes,
    grant_id: UUID | None,
) -> Page:
    next_cursor = (
        None
        if last is None
        else encode(Cursor(record_type, freshness, as_of, last, grant_id), cursor_key)
    )
    return Page(rows, next_cursor, as_of, complete_until)
