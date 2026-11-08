"""Per-layer frames for Great Expectations: a day's partition as pandas ``DataFrame`` objects.

For each table of a layer :func:`load_layer` returns two frames, keyed by suite name:

- ``<suite>``, the rows the row-by-row expectations see: a deterministic sample of the day's
  partition (``USING SAMPLE reservoir(<n> ROWS) REPEATABLE (42)``), so a day that would not fit in
  a small container still validates; the marts (:data:`Layer` ``gold``) are read whole.
- ``<suite>__profile`` (:data:`PROFILE_SUFFIX`), one row of table invariants computed by DuckDB
  over the whole partition, not the sample: ``rows``, ``duplicate_keys`` (keys of the table seen
  more than once, ignoring rows with a NULL key column). Bronze adds ``quarantine_rows`` (the
  records of ``silver_quarantine`` with the same ``ingest_date``), and the quarantine's own profile
  ``quarantine_rows`` (its ``rows``), ``bronze_rows`` and ``quarantine_rate`` (their ratio, 0.0 on a
  day without Bronze records).

A session whose start has not arrived (a receipt came first) has no start date, so no day's start
partition holds it. The session tables (``aggregates_charging_sessions`` and
``gold_fact_charging_session``) therefore also load, on the day of its ``updated_at``, every session
with an unknown start: otherwise nothing would ever validate those rows.

Bronze, Silver and the aggregates are Delta tables under ``lakehouse_uri`` (in production the
streaming bucket); the marts are Parquet files under ``gold_root`` (in production
``s3://<lakehouse_bucket>/gold``). The two are never mixed, and the bucket settings are the
caller's to resolve. The session is put on UTC, so ``TIMESTAMP WITH TIME ZONE`` columns reach
pandas as UTC instants.
"""

# Every SQL below interpolates only this module's table and column names and a sample size that
# has been converted with int(); the location and the partition value are prepared parameters.
# ruff: noqa: S608

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from typing import Literal

import duckdb
import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group

from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import (
    BRONZE_EVENTS,
    CHARGING_SESSIONS,
    CP_METRICS_1M,
    SILVER_METER_VALUES,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_QUARANTINE,
)

Layer = Literal["bronze", "silver", "aggregates", "gold"]

#: Rows of a partition the row-by-row expectations see (ADR-0010): a day may not fit in memory.
ROW_SAMPLE_SIZE = 200_000
#: Name of the frame of table invariants of a suite, after the suite's own name.
PROFILE_SUFFIX = "__profile"
#: Seed of the deterministic reservoir samples.
SAMPLE_SEED = 42
#: The unknown member of a dimension has the key ``md5('__unknown__')`` (``streamhouse.unknown_key``
#: in the dbt project); the date and time dimensions use -1.
UNKNOWN_KEY = hashlib.md5(b"__unknown__", usedforsecurity=False).hexdigest()

MEMORY_LIMIT = "1GB"
TEMP_DIRECTORY = "/tmp/duckdb"  # noqa: S108 - the container's writable scratch space
#: Raw record payloads: bulky, personal-adjacent and never validated.
_RAW_PAYLOAD = ("value", "headers")


class SourceUnreadable(Exception):
    """A table of a layer could not be read: ``table`` is its suite name, ``uri`` where it lives.

    ``cause`` is the type name of DuckDB's error and nothing else: its text can carry the object
    store's answer, which may quote a key. ``uri`` holds a bucket and a path, never credentials.
    """

    def __init__(self, table: str, uri: str, cause: str) -> None:
        super().__init__(f"{table} could not be read at {uri} ({cause})")
        self.table = table
        self.uri = uri
        self.cause = cause


@dataclass(frozen=True)
class _Table:
    """A table of a layer: the suite that validates it and how to read it for a day."""

    suite: str
    location: str  # relative to the root of the lakehouse (Delta) or of Gold (a mart's file name)
    partition: str
    key: tuple[str, ...]
    is_gold: bool = False
    hidden: tuple[str, ...] = ()
    #: SQL that is true for a session whose start is unknown: the table also loads those rows on
    #: the UTC day of their ``updated_at``.
    unstarted: str | None = None

    def uri(self, *, lakehouse_uri: str, gold_root: str) -> str:
        if self.is_gold:
            return duck.delta_uri(f"{gold_root.rstrip('/')}/{self.location}.parquet")
        return duck.delta_uri(f"{lakehouse_uri.rstrip('/')}/{self.location}")


_BRONZE = _Table(
    "bronze_events",
    BRONZE_EVENTS.path,
    "ingest_date",
    ("topic", "partition", "offset"),
    hidden=_RAW_PAYLOAD,
)

_QUARANTINE = _Table(
    "silver_quarantine",
    SILVER_QUARANTINE.path,
    "ingest_date",
    ("topic", "partition", "offset"),
    hidden=_RAW_PAYLOAD,
)

_LAYERS: dict[Layer, tuple[_Table, ...]] = {
    "bronze": (_BRONZE,),
    "silver": (
        _Table("silver_meter_values", SILVER_METER_VALUES.path, "event_date", ("event_id",)),
        _Table(
            "silver_payment_receipts", SILVER_PAYMENT_RECEIPTS.path, "event_date", ("receipt_id",)
        ),
        _QUARANTINE,
    ),
    "aggregates": (
        _Table(
            "aggregates_cp_metrics_1m",
            CP_METRICS_1M.path,
            "event_date",
            ("charge_point_id", "connector_id", "window_start"),
        ),
        _Table(
            "aggregates_charging_sessions",
            CHARGING_SESSIONS.path,
            "start_date",
            ("session_id",),
            unstarted='"start_date" IS NULL',
        ),
    ),
    "gold": (
        _Table(
            "gold_fact_charging_session",
            "fact_charging_session",
            "start_date_key",
            ("session_key",),
            is_gold=True,
            unstarted='"start_date_key" = -1',
        ),
        _Table(
            "gold_fact_meter_reading_1min",
            "fact_meter_reading_1min",
            "date_key",
            ("meter_reading_key",),
            is_gold=True,
        ),
    ),
}


def load_layer(
    con: duckdb.DuckDBPyConnection,
    layer: Layer,
    *,
    lakehouse_uri: str,
    gold_root: str,
    day: date,
    sample_size: int = ROW_SAMPLE_SIZE,
) -> dict[str, pd.DataFrame]:
    """Every suite's frame and profile of ``layer`` for ``day``: see the module docstring.

    Raises :class:`SourceUnreadable` if DuckDB cannot read a table (it is missing, or the store
    refuses); a table that exists but holds nothing for ``day`` gives empty frames instead.
    """
    configure_session(con)
    frames: dict[str, pd.DataFrame] = {}
    for table in _LAYERS[layer]:
        uri = table.uri(lakehouse_uri=lakehouse_uri, gold_root=gold_root)
        with _reading(table, uri):
            frames[table.suite] = _rows(con, table, uri, day, sample_size)
            profile = _profile(con, table, uri, day)
        if table is _BRONZE:
            quarantine_uri = _QUARANTINE.uri(lakehouse_uri=lakehouse_uri, gold_root=gold_root)
            with _reading(_QUARANTINE, quarantine_uri):
                profile["quarantine_rows"] = _count(con, _QUARANTINE, quarantine_uri, day)
        elif table is _QUARANTINE:
            bronze_uri = _BRONZE.uri(lakehouse_uri=lakehouse_uri, gold_root=gold_root)
            profile["quarantine_rows"] = profile["rows"]
            with _reading(_BRONZE, bronze_uri):
                profile["bronze_rows"] = _count(con, _BRONZE, bronze_uri, day)
            profile["quarantine_rate"] = _rate(profile["quarantine_rows"], profile["bronze_rows"])
        frames[f"{table.suite}{PROFILE_SUFFIX}"] = profile
    return frames


@contextmanager
def _reading(table: _Table, uri: str) -> Iterator[None]:
    """Turn DuckDB's IO and catalog errors of a read into :class:`SourceUnreadable`."""
    try:
        yield
    except (duckdb.IOException, duckdb.CatalogException) as error:
        raise SourceUnreadable(table.suite, uri, type(error).__name__) from None


def _rate(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    """``numerator / denominator`` as floats, 0.0 where the denominator is zero."""
    return (numerator / denominator.where(denominator > 0)).fillna(0.0).astype("float64")


def configure_session(con: duckdb.DuckDBPyConnection) -> None:
    """Put the session on UTC with the validation's memory limit and spill directory.

    ``temp_directory`` is set only if it differs: DuckDB refuses to set it again once it has been
    used, even to the same value, and the same connection loads every layer in turn.
    """
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
    current = con.execute("SELECT current_setting('temp_directory')").fetchone()
    if current is None or current[0] != TEMP_DIRECTORY:
        con.execute(f"SET temp_directory = '{TEMP_DIRECTORY}'")


def date_key(day: date) -> int:
    """The ``yyyymmdd`` integer of ``streamhouse.date_key``, the facts' partition values."""
    return day.year * 10_000 + day.month * 100 + day.day


def _partition_filter(table: _Table, day: date) -> tuple[str, list[date | int]]:
    """The ``WHERE`` condition (with ``?`` markers) that picks ``day``'s rows, and its parameters.

    The partition column equals ``day`` (``yyyymmdd`` in Gold); a session table also takes the
    sessions whose start is unknown and whose ``updated_at`` falls on ``day`` (see the module).
    """
    value = date_key(day) if table.is_gold else day
    condition = f"{_q(table.partition)} = ?"
    if table.unstarted is None:
        return condition, [value]
    return (
        f'({condition} OR ({table.unstarted} AND CAST("updated_at" AS DATE) = ?))',
        [value, day],
    )


def _scan(table: _Table) -> str:
    return "read_parquet(?)" if table.is_gold else "delta_scan(?)"


def _q(column: str) -> str:
    return f'"{column}"'


def _rows(
    con: duckdb.DuckDBPyConnection,
    table: _Table,
    uri: str,
    day: date,
    sample_size: int,
) -> pd.DataFrame:
    """The row-by-row frame: the marts whole, the other tables through the seeded reservoir sample.

    Sorted by the key after sampling, so the same sample comes back in the same order. A reservoir
    with a seed and a stable input order is repeatable (checked with DuckDB 1.5.6 on 12 threads and
    several files); a compaction that reorders the files changes which rows are drawn, not the
    frame's size.
    """
    projection = "*"
    if table.hidden:
        projection = f"* EXCLUDE ({', '.join(_q(c) for c in table.hidden)})"
    condition, parameters = _partition_filter(table, day)
    partition = f"SELECT {projection} FROM {_scan(table)} WHERE {condition}"
    sample = ""
    if not table.is_gold:
        sample = f" USING SAMPLE reservoir({int(sample_size)} ROWS) REPEATABLE ({SAMPLE_SEED})"
    order = ", ".join(_q(column) for column in table.key)
    query = f"SELECT * FROM ({partition}){sample} ORDER BY {order}"
    return con.execute(query, [uri, *parameters]).df()


def _profile(con: duckdb.DuckDBPyConnection, table: _Table, uri: str, day: date) -> pd.DataFrame:
    """One row: the partition's ``rows`` and the keys seen more than once (``duplicate_keys``)."""
    keys = ", ".join(_q(column) for column in table.key)
    not_null = " AND ".join(f"{_q(column)} IS NOT NULL" for column in table.key)
    condition, parameters = _partition_filter(table, day)
    query = (
        "SELECT coalesce(sum(n), 0)::BIGINT AS rows, "
        f"count(*) FILTER (WHERE n > 1 AND {not_null})::BIGINT AS duplicate_keys "
        f"FROM (SELECT {keys}, count(*) AS n FROM {_scan(table)} "
        f"WHERE {condition} GROUP BY {keys})"
    )
    return con.execute(query, [uri, *parameters]).df()


def _count(con: duckdb.DuckDBPyConnection, table: _Table, uri: str, day: date) -> int:
    condition, parameters = _partition_filter(table, day)
    rows = con.execute(
        f"SELECT count(*) FROM {_scan(table)} WHERE {condition}", [uri, *parameters]
    ).fetchone()
    return int(rows[0]) if rows else 0
