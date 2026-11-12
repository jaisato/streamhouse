"""What the dashboard reads from Gold: the Parquet marts of the star schema, with DuckDB.

Gold is one Parquet file per mart under a root, ``<gold_uri>/<mart>.parquet``
(``s3://<lakehouse>/gold`` in the stack). Only Gold is read here: never Silver, Delta or Postgres,
and no answer carries a column of the driver; a holder's own data are seen only through the API.

Each query takes a cursor of the process's one connection, which ``con_factory`` hands out (in the
app, behind its :class:`~streamhouse.dashboard.duck.QueryGate`: the cursor waits for a slot), and
first puts that cursor on UTC: a cursor does not inherit its connection's settings, and DuckDB
truncates ``TIMESTAMP WITH TIME ZONE`` values, and returns them, in the zone of the session.
Values, the paths of the marts among them, are always parameters (``?``, ``read_parquet(?)``) and
never SQL text. A range of days is whole UTC days, from ``start`` at 00:00 to the end of ``end``.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import duckdb
import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group

from streamhouse.api.error_text import log_fields
from streamhouse.dashboard.duck import Cursors, QueryWaitTimeout
from streamhouse.lakehouse.duck import DuckDBSetupError
from streamhouse.logging import get_logger

_log = get_logger(__name__)

SESSIONS_FACT = "fact_charging_session"
READINGS_FACT = "fact_meter_reading_1min"
CHARGE_POINT_DIM = "dim_charge_point"
SITE_DIM = "dim_site"

# The unknown member of dim_charge_point has no charge_point_id: count(DISTINCT) leaves it out.
_NETWORK_KPIS = """
SELECT count(*),
       coalesce(sum(f.energy_kwh), 0),
       coalesce(sum(f.price_total), 0),
       count(DISTINCT cp.charge_point_id)
FROM read_parquet(?) AS f
LEFT JOIN read_parquet(?) AS cp ON f.charge_point_key = cp.charge_point_key
WHERE f.started_at >= ? AND f.started_at < ?
"""
_SESSIONS_BY_REGION = """
SELECT region,
       count(*) AS sessions,
       CAST(coalesce(sum(energy_kwh), 0) AS DOUBLE) AS energy_kwh
FROM read_parquet(?)
WHERE started_at >= ? AND started_at < ?
GROUP BY region
ORDER BY region
"""
_CHARGE_POINT_IDS = """
SELECT charge_point_id
FROM read_parquet(?)
WHERE charge_point_id IS NOT NULL
ORDER BY charge_point_id
"""
_CHARGE_POINT_ENERGY = """
SELECT date_trunc('hour', m.window_start) AS hour,
       CAST(coalesce(sum(m.energy_wh), 0) AS DOUBLE) / 1000 AS energy_kwh
FROM read_parquet(?) AS m
JOIN read_parquet(?) AS cp ON m.charge_point_key = cp.charge_point_key
WHERE cp.charge_point_id = ? AND m.window_start >= ? AND m.window_start < ?
GROUP BY hour
ORDER BY hour
"""
_SESSIONS = """
SELECT f.session_id,
       cp.charge_point_id,
       s.site_id,
       f.region,
       f.started_at,
       f.ended_at,
       f.duration_min,
       f.energy_kwh,
       f.price_total,
       f.stop_reason,
       f.is_complete
FROM read_parquet(?) AS f
LEFT JOIN read_parquet(?) AS cp ON f.charge_point_key = cp.charge_point_key
LEFT JOIN read_parquet(?) AS s ON f.site_key = s.site_key
WHERE f.started_at >= ? AND f.started_at < ?
  AND (CAST(? AS VARCHAR) IS NULL OR f.region = ?)
  AND (CAST(? AS VARCHAR) IS NULL OR cp.charge_point_id = ?)
ORDER BY f.started_at DESC, f.session_id DESC
LIMIT ?
"""
_LAST_UPDATE = "SELECT max(updated_at) FROM read_parquet(?)"


class GoldUnreadable(Exception):
    """Gold could not be read: a mart's file is missing or is not Parquet, the store refused, or
    the connection could not be set up.

    The text is fixed, so a page can show it as it is: it never names a path, nor repeats DuckDB's
    text, which can quote the store's answer. ``cause`` is the type name of the error.
    """

    MESSAGE = "No se ha podido leer Gold."

    def __init__(self, cause: str) -> None:
        super().__init__(self.MESSAGE)
        self.cause = cause


@dataclass(frozen=True)
class NetworkKpis:
    """The network over a window of time: see :meth:`GoldReader.network_kpis`."""

    sessions: int
    energy_kwh: Decimal
    revenue_eur: Decimal
    active_charge_points: int


def _require_aware(now: datetime) -> None:
    """Refuse a ``now`` without a zone: its instant would depend on whoever reads it."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be an aware datetime, such as datetime.now(UTC)")


def _whole_days(start: date, end: date) -> tuple[datetime, datetime]:
    """``start`` at 00:00 UTC and the instant ``end`` is over: the half-open range of the days."""
    return (
        datetime.combine(start, time(), UTC),
        datetime.combine(end + timedelta(days=1), time(), UTC),
    )


class GoldReader:
    """The dashboard's questions to Gold, one query each (see the module docstring).

    ``con_factory`` returns the process's one connection, set up for where Gold is (the S3 secret
    and its extensions, for ``s3://``); every query takes a cursor of it, and of the app's gate a
    slot with it. ``gold_uri`` is the root of the marts, without a trailing ``/``, which an object
    store would read as part of the key. Whatever stops a query from reading Gold is a
    :class:`GoldUnreadable`, a slot that does not free up within the gate's wait among it.
    """

    def __init__(self, con_factory: Callable[[], Cursors], gold_uri: str) -> None:
        root = gold_uri.strip().rstrip("/")
        if not root:
            raise ValueError("gold_uri must name the root of Gold, such as s3://lakehouse/gold")
        self._con_factory = con_factory
        self.gold_uri = root

    def network_kpis(self, now: datetime, window: timedelta) -> NetworkKpis:
        """The sessions that started in ``[now - window, now)``; one without a start never counts.

        How many there are, their energy (``energy_kwh``, the receipt's) and their revenue
        (``price_total``, in euros with VAT), a null counting 0, and how many charge points they
        used, the unknown member of ``dim_charge_point`` not among them. ``now`` must be aware
        (any zone): one without a zone is a :class:`ValueError`.
        """
        _require_aware(now)
        row = self._run(
            "network_kpis",
            _NETWORK_KPIS,
            [self._mart(SESSIONS_FACT), self._mart(CHARGE_POINT_DIM), now - window, now],
            lambda cursor: cursor.fetchall()[0],
        )
        return NetworkKpis(
            sessions=int(row[0]),
            energy_kwh=Decimal(row[1]),
            revenue_eur=Decimal(row[2]),
            active_charge_points=int(row[3]),
        )

    def network_by_region(self, now: datetime, window: timedelta) -> pd.DataFrame:
        """The sessions of :meth:`network_kpis` (``[now - window, now)``) per region.

        The same columns as :meth:`sessions_by_region`: they add up to the KPIs' sessions and
        energy for the same ``now`` and ``window``. ``now`` must be aware, as there.
        """
        _require_aware(now)
        return self._run(
            "network_by_region",
            _SESSIONS_BY_REGION,
            [self._mart(SESSIONS_FACT), now - window, now],
            lambda cursor: cursor.df(),
        )

    def sessions_by_region(self, start: date, end: date) -> pd.DataFrame:
        """Per region (``region``), the sessions that started in the days and their energy.

        ``sessions`` counts them and ``energy_kwh`` adds up their energy (a null counting 0), as
        :meth:`network_kpis` does; ordered by region, and only the regions with a session.
        """
        since, until = _whole_days(start, end)
        return self._run(
            "sessions_by_region",
            _SESSIONS_BY_REGION,
            [self._mart(SESSIONS_FACT), since, until],
            lambda cursor: cursor.df(),
        )

    def charge_point_ids(self) -> list[str]:
        """The natural id of every charge point of ``dim_charge_point``, in order.

        Those of the reference and those seen only in the data; not the unknown member.
        """
        rows = self._run(
            "charge_point_ids",
            _CHARGE_POINT_IDS,
            [self._mart(CHARGE_POINT_DIM)],
            lambda cursor: cursor.fetchall(),
        )
        return [str(charge_point_id) for (charge_point_id,) in rows]

    def charge_point_energy(self, cp_id: str, start: date, end: date) -> pd.DataFrame:
        """The energy of the charge point ``cp_id`` (its natural id) per UTC hour of the days.

        ``hour`` is the start of the hour (aware, in UTC) and ``energy_kwh`` the ``energy_wh`` of
        its closed minutes over 1000. Hours without readings are not there; a charge point without
        readings in the days, or unknown, gives an empty frame with both columns and their types.
        """
        since, until = _whole_days(start, end)
        return self._run(
            "charge_point_energy",
            _CHARGE_POINT_ENERGY,
            [self._mart(READINGS_FACT), self._mart(CHARGE_POINT_DIM), cp_id, since, until],
            lambda cursor: cursor.df(),
        )

    def sessions(
        self,
        start: date,
        end: date,
        region: str | None,
        limit: int = 500,
        charge_point_id: str | None = None,
    ) -> pd.DataFrame:
        """The sessions that started in the days, newest first, at most ``limit`` (at least 1).

        Only those of ``region``, unless it is ``None``, and only those of the charge point whose
        natural id is ``charge_point_id``, unless it is ``None``. A row has the session's id, the
        natural ids of its charge point and site (``None`` for the unknown member), its region,
        start, end, duration, energy, amount with VAT, reason to stop and whether it is complete;
        no column of the driver.
        """
        if limit < 1:
            raise ValueError("limit must be at least 1")
        since, until = _whole_days(start, end)
        return self._run(
            "sessions",
            _SESSIONS,
            [
                self._mart(SESSIONS_FACT),
                self._mart(CHARGE_POINT_DIM),
                self._mart(SITE_DIM),
                since,
                until,
                region,
                region,
                charge_point_id,
                charge_point_id,
                limit,
            ],
            lambda cursor: cursor.df(),
        )

    def gold_age(self, now: datetime) -> timedelta | None:
        """``now`` minus the last ``updated_at`` of ``fact_charging_session``.

        That is the newest change to a session that Gold holds; ``None`` if it holds none. ``now``
        must be aware, as in :meth:`network_kpis`.
        """
        _require_aware(now)
        rows = self._run(
            "gold_age",
            _LAST_UPDATE,
            [self._mart(SESSIONS_FACT)],
            lambda cursor: cursor.fetchall(),
        )
        last_update: datetime | None = rows[0][0]
        return None if last_update is None else now - last_update

    def _mart(self, name: str) -> str:
        return f"{self.gold_uri}/{name}.parquet"

    def _run[T](
        self,
        query: str,
        sql: str,
        params: list[object],
        fetch: Callable[[duckdb.DuckDBPyConnection], T],
    ) -> T:
        """``sql`` with ``params`` on a new cursor in UTC, and ``fetch`` of it before it closes."""
        try:
            with self._con_factory().cursor() as cursor:
                cursor.execute("SET TimeZone = 'UTC'")
                cursor.execute(sql, params)
                return fetch(cursor)
        except QueryWaitTimeout as timeout:
            # Gold was not asked: the other queries kept every slot of the connection.
            _log.warning(
                "dashboard_query_wait_timeout",
                source="gold",
                query=query,
                waited_s=timeout.waited_s,
            )
            raise GoldUnreadable(type(timeout).__name__) from None
        except (duckdb.Error, DuckDBSetupError) as error:
            # What failed, without where: log_fields takes out the root of Gold and any other
            # place DuckDB's text names (a file, the store's URL).
            _log.warning(
                "dashboard_gold_unreadable", query=query, **log_fields(error, self.gold_uri)
            )
            raise GoldUnreadable(type(error).__name__) from None
