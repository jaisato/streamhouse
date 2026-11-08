"""Loads the inputs of the Art. 10 report: the only module of the report that holds SQL.

Three locations, resolved by the caller: the marts are Parquet under ``gold_root``; the reference
tables are under ``reference_root`` (``<root>/charge_points/*.parquet``, in the lakehouse bucket);
``bronze_events`` and ``silver_quarantine`` are Delta tables under ``lakehouse_uri`` (the streaming
bucket in production).

A day's sessions are the ones that start that day plus, as in ``frames.load_layer``, those whose
start is unknown and whose ``updated_at`` falls on that day. The PSI series (the reference
especially may be a large table) are capped at ``ROW_SAMPLE_SIZE`` values by the same deterministic
reservoir as the row-by-row expectations.

The days of the window with data are counted per source, and each metric looks at its own:
sessions by ``start_date_key``, meter readings by ``date_key`` and Bronze by ``ingest_date``.

Before the first Gold build there are no marts: the sessions and meter readings count as empty and
``marts_present`` is false, so every Gold metric is ``insufficient_data`` with the reason
``no_marts`` instead of an error. Sessions without a region are left out of the region shares and
counted apart.
"""

# Every SQL below interpolates only this module's table and column names, an int() sample size and
# a condition built here; locations, dates and date keys are prepared parameters.
# ruff: noqa: S608

from __future__ import annotations

from datetime import date, timedelta
from typing import Final

import duckdb

from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import BRONZE_EVENTS, SILVER_QUARANTINE
from streamhouse.quality.art10 import REFERENCE_DAYS, Art10Inputs
from streamhouse.quality.frames import (
    ROW_SAMPLE_SIZE,
    SAMPLE_SEED,
    UNKNOWN_KEY,
    configure_session,
    date_key,
)

_SESSION_VARIABLES: Final = ("energy_kwh", "duration_min", "price_total")


def load_inputs(
    con: duckdb.DuckDBPyConnection,
    *,
    gold_root: str,
    lakehouse_uri: str,
    reference_root: str,
    report_date: date,
    reference_days: int = REFERENCE_DAYS,
) -> Art10Inputs:
    """The report's inputs for ``report_date``, with the ``reference_days`` days before it."""
    configure_session(con)
    reference_start = report_date - timedelta(days=reference_days)
    reference_end = report_date - timedelta(days=1)
    gold = gold_root.rstrip("/")
    sessions = duck.delta_uri(f"{gold}/fact_charging_session.parquet")
    readings = duck.delta_uri(f"{gold}/fact_meter_reading_1min.parquet")
    lakehouse = lakehouse_uri.rstrip("/")
    bronze = duck.delta_uri(f"{lakehouse}/{BRONZE_EVENTS.path}")
    quarantine = duck.delta_uri(f"{lakehouse}/{SILVER_QUARANTINE.path}")
    first_key, last_key = date_key(reference_start), date_key(reference_end)
    malformed_current = _malformed(con, quarantine, bronze, report_date, report_date)
    malformed_reference = _malformed(con, quarantine, bronze, reference_start, reference_end)
    bronze_days = _distinct_days(
        con, "delta_scan", bronze, "ingest_date", reference_start, reference_end
    )
    if not (_exists(con, sessions) and _exists(con, readings)):
        # A stack just created: the first `silver_to_gold_dbt` has not run yet. There is nothing
        # to compare, and the report says so; the Delta tables and the reference must be there.
        return Art10Inputs(
            report_date=report_date,
            reference_start=reference_start,
            reference_end=reference_end,
            current={},
            reference={},
            sessions_by_region={},
            connectors_by_region=_connectors_by_region(con, reference_root),
            null_rates={},
            malformed_current=malformed_current,
            malformed_reference=malformed_reference,
            reference_days={"sessions": 0, "readings": 0, "bronze": bronze_days},
            marts_present=False,
        )

    def series(start: date, end: date) -> dict[str, list[float]]:
        condition, parameters = _sessions_between(start, end)
        values = {
            variable: _series(con, sessions, variable, condition, parameters)
            for variable in _SESSION_VARIABLES
        }
        window = "date_key BETWEEN ? AND ?"
        values["avg_power_w"] = _series(
            con, readings, "avg_power_w", window, [date_key(start), date_key(end)]
        )
        return values

    return Art10Inputs(
        report_date=report_date,
        reference_start=reference_start,
        reference_end=reference_end,
        current=series(report_date, report_date),
        reference=series(reference_start, reference_end),
        sessions_by_region=_sessions_by_region(con, sessions, report_date),
        null_regions=_null_regions(con, sessions, report_date),
        connectors_by_region=_connectors_by_region(con, reference_root),
        null_rates=_null_rates(con, sessions, report_date),
        malformed_current=malformed_current,
        malformed_reference=malformed_reference,
        reference_days={
            "sessions": _distinct_days(
                con, "read_parquet", sessions, "start_date_key", first_key, last_key
            ),
            "readings": _distinct_days(
                con, "read_parquet", readings, "date_key", first_key, last_key
            ),
            "bronze": bronze_days,
        },
    )


def _exists(con: duckdb.DuckDBPyConnection, uri: str) -> bool:
    """Whether the object is there; a store that cannot be listed still raises.

    The pattern needs a wildcard: over S3, ``glob`` of a plain path returns it without looking.
    """
    row = con.execute("SELECT count(*) FROM glob(?)", [f"{uri}*"]).fetchone()
    return bool(row and row[0])


def _sessions_between(start: date, end: date) -> tuple[str, list[int | date]]:
    """The ``WHERE`` condition (with ``?`` markers) of the sessions of a range of days."""
    condition = (
        "(start_date_key BETWEEN ? AND ? "
        "OR (start_date_key = -1 AND CAST(updated_at AS DATE) BETWEEN ? AND ?))"
    )
    return condition, [date_key(start), date_key(end), start, end]


def _series(
    con: duckdb.DuckDBPyConnection,
    uri: str,
    column: str,
    condition: str,
    parameters: list[int | date],
) -> list[float]:
    """The column's non-null values as ``DOUBLE``s, sorted, sampled above ``ROW_SAMPLE_SIZE``."""
    query = (
        f'SELECT value FROM (SELECT CAST("{column}" AS DOUBLE) AS value '
        f'FROM read_parquet(?) WHERE {condition} AND "{column}" IS NOT NULL) '
        f"USING SAMPLE reservoir({int(ROW_SAMPLE_SIZE)} ROWS) REPEATABLE ({SAMPLE_SEED}) "
        "ORDER BY value"
    )
    return [row[0] for row in con.execute(query, [uri, *parameters]).fetchall()]


def _sessions_by_region(con: duckdb.DuckDBPyConnection, uri: str, day: date) -> dict[str, int]:
    condition, parameters = _sessions_between(day, day)
    query = (
        f"SELECT region, count(*) FROM read_parquet(?) WHERE {condition} "
        "AND region IS NOT NULL GROUP BY region"
    )
    return dict(con.execute(query, [uri, *parameters]).fetchall())


def _null_regions(con: duckdb.DuckDBPyConnection, uri: str, day: date) -> int:
    """The day's sessions without a region, which ``_sessions_by_region`` leaves out."""
    condition, parameters = _sessions_between(day, day)
    query = f"SELECT count(*) FROM read_parquet(?) WHERE {condition} AND region IS NULL"
    row = con.execute(query, [uri, *parameters]).fetchone()
    return int(row[0]) if row else 0


def _connectors_by_region(con: duckdb.DuckDBPyConnection, reference_root: str) -> dict[str, int]:
    """Connectors per region of the network: the sum of ``reference/charge_points.connectors``."""
    glob = duck.parquet_glob(f"{reference_root.rstrip('/')}/charge_points")
    query = "SELECT region, sum(connectors) FROM read_parquet(?) GROUP BY region"
    return dict(con.execute(query, [glob]).fetchall())


def _null_rates(
    con: duckdb.DuckDBPyConnection, uri: str, day: date
) -> dict[str, tuple[float, int]]:
    """``(share, sessions of the day)`` without energy, without price and on the unknown site."""
    condition, parameters = _sessions_between(day, day)
    query = (
        "SELECT count(*), count(*) FILTER (energy_kwh IS NULL), "
        "count(*) FILTER (price_total IS NULL), count(*) FILTER (site_key = ?) "
        f"FROM read_parquet(?) WHERE {condition}"
    )
    row = con.execute(query, [UNKNOWN_KEY, uri, *parameters]).fetchone()
    rows, no_energy, no_price, unknown_site = row if row else (0, 0, 0, 0)
    return {
        "energy_kwh": (no_energy / rows if rows else 0.0, rows),
        "price_total": (no_price / rows if rows else 0.0, rows),
        "site_key": (unknown_site / rows if rows else 0.0, rows),
    }


def _delta_count(con: duckdb.DuckDBPyConnection, uri: str, start: date, end: date) -> int:
    query = "SELECT count(*) FROM delta_scan(?) WHERE ingest_date BETWEEN ? AND ?"
    row = con.execute(query, [uri, start, end]).fetchone()
    return int(row[0]) if row else 0


def _malformed(
    con: duckdb.DuckDBPyConnection, quarantine: str, bronze: str, start: date, end: date
) -> tuple[int, int]:
    """``(quarantined records, Bronze records)`` by ``ingest_date`` in a range of days."""
    return _delta_count(con, quarantine, start, end), _delta_count(con, bronze, start, end)


def _distinct_days(
    con: duckdb.DuckDBPyConnection,
    scan: str,
    uri: str,
    column: str,
    first: date | int,
    last: date | int,
) -> int:
    """How many distinct values of a day column (a date or a ``yyyymmdd`` key) a range holds."""
    query = f"SELECT count(DISTINCT {column}) FROM {scan}(?) WHERE {column} BETWEEN ? AND ?"
    row = con.execute(query, [uri, first, last]).fetchone()
    return int(row[0]) if row else 0
