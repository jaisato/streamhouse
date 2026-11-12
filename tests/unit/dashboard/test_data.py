"""``GoldReader``: the dashboard's questions to Gold, over the session's build of the fixtures.

Each answer is checked against a query written here over the same marts (``db``) or against the
pinned cases of ``tests/fixtures/lakehouse/README.md``. Copies of Gold with one change
(``_copy_gold``) give the cases the fixtures lack: an unknown charge point in a window, an empty
fact of sessions, a file that is not Parquet.
"""

from __future__ import annotations

import shutil
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import duckdb
import pandas as pd
import pytest
from structlog.testing import capture_logs

from streamhouse.dashboard.data import GoldReader, GoldUnreadable, NetworkKpis
from streamhouse.dashboard.duck import QueryGate
from streamhouse.lakehouse.duck import DuckDBSetupError
from tests.unit.conftest import Gold
from tests.unit.dashboard.conftest import MARTS

FIRST_DAY = date(2026, 11, 1)
DAY = date(2026, 11, 2)
LAST_DAY = date(2026, 11, 3)
#: The end of ``DAY``: a window of one day up to it is ``DAY``.
END_OF_DAY = datetime(2026, 11, 3, tzinfo=UTC)
SESSION_COLUMNS = [
    "session_id",
    "charge_point_id",
    "site_id",
    "region",
    "started_at",
    "ended_at",
    "duration_min",
    "energy_kwh",
    "price_total",
    "stop_reason",
    "is_complete",
]
ENERGY_DTYPES = {"hour": "datetime64[us, UTC]", "energy_kwh": "float64"}
#: Pinned cases of the fixtures (README): VLC's end without a start, which has neither energy nor
#: price, and ZAZ's session on a charge point the reference lacks (so its site is the unknown one).
ORPHAN_END = "01a19c8f-4f00-7000-8000-5e5500000013"
UNKNOWN_CHARGE_POINT = "01a1a25a-7680-7000-8000-5e5500000016"


def _one(db: duckdb.DuckDBPyConnection, sql: str, *params: object) -> tuple[Any, ...]:
    row = db.execute(sql, list(params)).fetchone()
    assert row is not None
    return row


def _copy_gold(
    source: Path, target: Path, fact: str = "SELECT * FROM read_parquet(?)", *params: object
) -> Path:
    """The marts of ``source`` in ``target``, with the fact of sessions rewritten by ``fact``."""
    target.mkdir(parents=True)
    for mart in MARTS:
        if mart != "fact_charging_session":
            shutil.copy(source / f"{mart}.parquet", target / f"{mart}.parquet")
    with duckdb.connect() as con:
        con.execute("SET TimeZone = 'UTC'")
        relation = con.sql(fact, params=[str(source / "fact_charging_session.parquet"), *params])
        relation.write_parquet(str(target / "fact_charging_session.parquet"))
    return target


def _dtypes(frame: pd.DataFrame) -> dict[str, str]:
    return {str(column): str(dtype) for column, dtype in frame.dtypes.items()}


# --- network KPIs ------------------------------------------------------------------------------


def test_the_network_kpis_of_a_day_match_a_reference_query(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    kpis = reader.network_kpis(END_OF_DAY, timedelta(days=1))

    reference = _one(
        db,
        "SELECT count(*), sum(coalesce(energy_kwh, 0)), sum(coalesce(price_total, 0)), "
        "count(DISTINCT charge_point_key) FILTER (WHERE charge_point_key <> md5('__unknown__')) "
        "FROM fact_charging_session WHERE started_at >= TIMESTAMPTZ '2026-11-02 00:00:00+00' "
        "AND started_at < TIMESTAMPTZ '2026-11-03 00:00:00+00'",
    )
    assert kpis == NetworkKpis(*reference)
    assert kpis == NetworkKpis(
        sessions=11,
        energy_kwh=Decimal("17.640"),
        revenue_eur=Decimal("7.36"),
        active_charge_points=9,
    )
    assert isinstance(kpis.energy_kwh, Decimal)
    assert isinstance(kpis.revenue_eur, Decimal)
    # The day holds a session without energy nor price: a null counts 0, it does not void a sum.
    assert _one(
        db,
        "SELECT count(*) FROM fact_charging_session "
        "WHERE session_id = ? AND energy_kwh IS NULL AND price_total IS NULL",
        ORPHAN_END,
    ) == (1,)


def test_a_session_is_in_the_window_by_its_start_from_its_first_instant_to_now_excluded(
    reader: GoldReader,
) -> None:
    # MAD at 08:00 and BCN at 09:00 are in [08:00, 10:00); the three sessions at 10:00 are not.
    ten = datetime(2026, 11, 2, 10, tzinfo=UTC)

    assert reader.network_kpis(ten, timedelta(hours=2)).sessions == 2
    # A microsecond later MAD's 08:00 is out and the three at 10:00 are in.
    assert reader.network_kpis(ten + timedelta(microseconds=1), timedelta(hours=2)).sessions == 4


def test_sessions_without_a_start_never_count(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    kpis = reader.network_kpis(datetime(2026, 11, 4, tzinfo=UTC), timedelta(days=7))

    # The receipt that arrived before its start and end has no started_at (README).
    assert _one(db, "SELECT count(*), count(started_at) FROM fact_charging_session") == (29, 28)
    assert kpis.sessions == 28


def test_the_unknown_member_is_not_an_active_charge_point(
    built: Gold, tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    # BCN's session at 09:00 moved to the unknown charge point: still a session, not a point.
    copy = _copy_gold(
        built.root,
        tmp_path / "gold",
        "SELECT * REPLACE (CASE WHEN region = 'BCN' "
        "AND started_at = TIMESTAMPTZ '2026-11-02 09:00:00+00' "
        "THEN md5('__unknown__') ELSE charge_point_key END AS charge_point_key) "
        "FROM read_parquet(?)",
    )
    reader = GoldReader(lambda: con, str(copy))

    kpis = reader.network_kpis(datetime(2026, 11, 2, 10, tzinfo=UTC), timedelta(hours=2))

    assert (kpis.sessions, kpis.active_charge_points) == (2, 1)


def test_an_empty_fact_of_sessions_gives_zero_kpis_and_no_age(
    built: Gold, tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    copy = _copy_gold(built.root, tmp_path / "gold", "SELECT * FROM read_parquet(?) WHERE false")
    reader = GoldReader(lambda: con, str(copy))

    assert reader.network_kpis(END_OF_DAY, timedelta(days=1)) == NetworkKpis(
        sessions=0, energy_kwh=Decimal(0), revenue_eur=Decimal(0), active_charge_points=0
    )
    assert reader.gold_age(END_OF_DAY) is None


# --- age of Gold -------------------------------------------------------------------------------


def test_the_age_of_gold_is_now_minus_the_last_update_of_a_session(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    now = datetime(2026, 11, 4, tzinfo=UTC)

    (last_update,) = _one(db, "SELECT max(updated_at) FROM fact_charging_session")
    # BIO's late completion, updated at 23:55 (README).
    assert reader.gold_age(now) == now - last_update == timedelta(minutes=5)


def test_a_now_in_another_zone_is_the_same_instant_in_utc(reader: GoldReader) -> None:
    kolkata = timezone(timedelta(hours=5, minutes=30))
    now = END_OF_DAY.astimezone(kolkata)  # 2026-11-03 05:30 there

    assert reader.network_kpis(now, timedelta(days=1)) == reader.network_kpis(
        END_OF_DAY, timedelta(days=1)
    )
    assert reader.network_kpis(now, timedelta(days=1)).sessions == 11
    assert reader.gold_age(now) == reader.gold_age(END_OF_DAY)


NAIVE_NOW_CALLS: dict[str, Callable[[GoldReader], object]] = {
    "network_kpis": lambda reader: reader.network_kpis(datetime(2026, 11, 3), timedelta(days=1)),
    "network_by_region": lambda reader: reader.network_by_region(
        datetime(2026, 11, 3), timedelta(days=1)
    ),
    "gold_age": lambda reader: reader.gold_age(datetime(2026, 11, 3)),
}


@pytest.mark.parametrize("call", NAIVE_NOW_CALLS.values(), ids=list(NAIVE_NOW_CALLS))
def test_a_now_without_a_zone_is_refused_before_any_query(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, call: Callable[[GoldReader], object]
) -> None:
    # Over a Gold that is not there: a query would have been a GoldUnreadable.
    reader = GoldReader(lambda: con, str(tmp_path / "gold-que-no-esta"))

    with pytest.raises(ValueError, match="now"):
        call(reader)


# --- sessions by region ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("now", "sessions", "energy_kwh"),
    [
        (datetime(2026, 11, 2, 15, tzinfo=UTC), 10, Decimal("13.320")),
        (datetime(2026, 11, 3, 12, tzinfo=UTC), 9, Decimal("12.960")),
        (END_OF_DAY, 11, Decimal("17.640")),
    ],
    ids=["02-11-15h", "03-11-12h", "midnight"],
)
def test_the_network_by_region_adds_up_to_the_kpis_of_the_same_window(
    reader: GoldReader,
    db: duckdb.DuckDBPyConnection,
    now: datetime,
    sessions: int,
    energy_kwh: Decimal,
) -> None:
    frame = reader.network_by_region(now, timedelta(days=1))

    kpis = reader.network_kpis(now, timedelta(days=1))
    reference = db.execute(
        "SELECT region, count(*), sum(coalesce(energy_kwh, 0)) FROM fact_charging_session "
        "WHERE started_at >= ? AND started_at < ? GROUP BY region ORDER BY region",
        [now - timedelta(days=1), now],
    ).fetchall()
    assert list(frame.columns) == ["region", "sessions", "energy_kwh"]
    assert frame.to_dict("records") == [
        {"region": region, "sessions": count, "energy_kwh": pytest.approx(float(energy))}
        for region, count, energy in reference
    ]
    assert (kpis.sessions, kpis.energy_kwh) == (sessions, energy_kwh)
    assert frame["sessions"].sum() == kpis.sessions
    assert frame["energy_kwh"].sum() == pytest.approx(float(kpis.energy_kwh))


def test_sessions_by_region_add_up_to_the_sessions_of_the_fact(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    frame = reader.sessions_by_region(DAY, DAY)

    reference = db.execute(
        "SELECT region, count(*), sum(coalesce(energy_kwh, 0)) FROM fact_charging_session "
        "WHERE started_at >= TIMESTAMPTZ '2026-11-02 00:00:00+00' "
        "AND started_at < TIMESTAMPTZ '2026-11-03 00:00:00+00' GROUP BY region ORDER BY region"
    ).fetchall()
    assert list(frame.columns) == ["region", "sessions", "energy_kwh"]
    assert frame.to_dict("records") == [
        {"region": region, "sessions": sessions, "energy_kwh": pytest.approx(float(energy))}
        for region, sessions, energy in reference
    ]
    assert frame["sessions"].sum() == 11


def test_sessions_by_region_take_whole_utc_days_from_start_to_end(reader: GoldReader) -> None:
    first = reader.sessions_by_region(FIRST_DAY, FIRST_DAY).set_index("region")["sessions"]
    second = reader.sessions_by_region(DAY, DAY).set_index("region")["sessions"]

    # BCN's session from 2026-11-01 23:58 to 00:01 is of the day it starts (README).
    assert (first["BCN"], second["BCN"]) == (2, 1)
    assert reader.sessions_by_region(FIRST_DAY, LAST_DAY)["sessions"].sum() == 28


# --- charge points -----------------------------------------------------------------------------


def test_charge_point_ids_are_the_natural_ids_in_order_without_the_unknown_member(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    ids = reader.charge_point_ids()

    reference = db.execute(
        "SELECT charge_point_id FROM dim_charge_point "
        "WHERE charge_point_id IS NOT NULL ORDER BY charge_point_id"
    ).fetchall()
    assert ids == [charge_point_id for (charge_point_id,) in reference]
    # The 48 of the reference and the one seen only in the sessions and the readings.
    assert len(ids) == 49
    assert "CP-ES-ZAZ-0999" in ids


def test_the_energy_of_a_charge_point_is_its_kwh_per_utc_hour(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    frame = reader.charge_point_energy("CP-ES-BIO-0003", DAY, DAY)

    reference = db.execute(
        "SELECT date_trunc('hour', m.window_start), sum(m.energy_wh) / 1000 "
        "FROM fact_meter_reading_1min AS m "
        "JOIN dim_charge_point AS c ON m.charge_point_key = c.charge_point_key "
        "WHERE c.charge_point_id = 'CP-ES-BIO-0003' GROUP BY 1 ORDER BY 1"
    ).fetchall()
    assert list(frame.columns) == ["hour", "energy_kwh"]
    assert _dtypes(frame) == ENERGY_DTYPES
    assert [(hour.to_pydatetime(), energy) for hour, energy in frame.itertuples(index=False)] == [
        (hour, pytest.approx(float(energy))) for hour, energy in reference
    ]
    # Holder B's two sessions of the day, at 10:00 and at 18:00 (README).
    assert [hour.hour for hour in frame["hour"]] == [10, 18]


def test_the_energy_of_a_charge_point_keeps_to_the_utc_days_asked(reader: GoldReader) -> None:
    # Holder A charges there on 2026-11-01 at 11:00, and from 2026-11-02 23:50 to 00:09:30.
    one_day = reader.charge_point_energy("CP-ES-MAD-0003", DAY, DAY)
    two_days = reader.charge_point_energy("CP-ES-MAD-0003", DAY, LAST_DAY)

    assert one_day["hour"].min() == pd.Timestamp("2026-11-02 10:00", tz="UTC")
    assert one_day["hour"].max() == pd.Timestamp("2026-11-02 23:00", tz="UTC")
    assert two_days["hour"].max() == pd.Timestamp("2026-11-03 00:00", tz="UTC")


@pytest.mark.parametrize(
    "charge_point_id",
    ["CP-ES-XXX-9999", "CP-ES-BIO-0002"],
    ids=["unknown-charge-point", "no-readings-that-day"],
)
def test_a_charge_point_without_readings_gives_an_empty_frame_with_its_columns_and_types(
    reader: GoldReader, charge_point_id: str
) -> None:
    frame = reader.charge_point_energy(charge_point_id, DAY, DAY)

    assert frame.empty
    assert list(frame.columns) == ["hour", "energy_kwh"]
    assert _dtypes(frame) == ENERGY_DTYPES


class _CursorsInKolkata:
    """A connection whose cursors start at UTC+05:30, as those of a host in that zone would."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con

    def cursor(self) -> duckdb.DuckDBPyConnection:
        cursor = self._con.cursor()
        cursor.execute("SET TimeZone = 'Asia/Kolkata'")
        return cursor


def test_the_reader_answers_in_utc_whatever_the_zone_of_its_cursors(
    built: Gold, con: duckdb.DuckDBPyConnection
) -> None:
    def factory() -> duckdb.DuckDBPyConnection:
        return cast(duckdb.DuckDBPyConnection, _CursorsInKolkata(con))

    frame = GoldReader(factory, str(built.root)).charge_point_energy("CP-ES-BIO-0003", DAY, DAY)

    # Whole UTC hours, not Kolkata's, which start at half past the UTC hour.
    assert [(hour.hour, hour.minute) for hour in frame["hour"]] == [(10, 0), (18, 0)]
    assert _dtypes(frame) == ENERGY_DTYPES


# --- sessions ----------------------------------------------------------------------------------


def test_the_sessions_show_no_column_of_the_driver(reader: GoldReader) -> None:
    frame = reader.sessions(FIRST_DAY, LAST_DAY, None)

    assert list(frame.columns) == SESSION_COLUMNS
    assert [column for column in frame.columns if "driver" in column] == []


def test_the_sessions_are_those_started_in_the_days_newest_first(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    frame = reader.sessions(FIRST_DAY, LAST_DAY, None)

    reference = db.execute(
        "SELECT session_id FROM fact_charging_session WHERE started_at IS NOT NULL "
        "ORDER BY started_at DESC, session_id DESC"
    ).fetchall()
    assert list(frame["session_id"]) == [session_id for (session_id,) in reference]
    assert len(frame) == 28
    assert frame["started_at"].is_monotonic_decreasing


def test_the_sessions_of_a_region_and_at_most_the_limit(reader: GoldReader) -> None:
    every = reader.sessions(FIRST_DAY, LAST_DAY, None)

    bio = reader.sessions(DAY, DAY, "BIO")
    newest = reader.sessions(FIRST_DAY, LAST_DAY, None, limit=3)

    # BIO on 2026-11-02: holder B at 10:00 and 18:00 and the regular session at 12:00.
    assert (len(bio), set(bio["region"])) == (3, {"BIO"})
    assert list(newest["session_id"]) == list(every["session_id"][:3])


def test_the_sessions_of_a_charge_point_are_those_of_its_natural_id(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    frame = reader.sessions(FIRST_DAY, LAST_DAY, None, charge_point_id="CP-ES-MAD-0003")
    bio = reader.sessions(DAY, DAY, "BIO", charge_point_id="CP-ES-BIO-0003")

    reference = db.execute(
        "SELECT f.session_id FROM fact_charging_session AS f "
        "JOIN dim_charge_point AS c ON f.charge_point_key = c.charge_point_key "
        "WHERE c.charge_point_id = 'CP-ES-MAD-0003' AND f.started_at IS NOT NULL "
        "ORDER BY f.started_at DESC, f.session_id DESC"
    ).fetchall()
    assert list(frame["session_id"]) == [session_id for (session_id,) in reference]
    assert set(frame["charge_point_id"]) == {"CP-ES-MAD-0003"}
    # Holder B's two sessions of the day at that charge point, at 10:00 and at 18:00 (README).
    assert len(bio) == 2
    assert set(bio["charge_point_id"]) == {"CP-ES-BIO-0003"}
    # The region and the charge point together: none of that point is in another region.
    assert reader.sessions(DAY, DAY, "MAD", charge_point_id="CP-ES-BIO-0003").empty


def test_a_region_or_a_charge_point_is_a_value_and_never_sql(reader: GoldReader) -> None:
    assert reader.sessions(FIRST_DAY, LAST_DAY, "MAD' OR '1'='1").empty
    assert reader.sessions(FIRST_DAY, LAST_DAY, None, charge_point_id="x' OR '1'='1").empty


def test_the_sessions_name_charge_points_and_sites_by_their_natural_ids(
    reader: GoldReader, db: duckdb.DuckDBPyConnection
) -> None:
    frame = reader.sessions(FIRST_DAY, LAST_DAY, None)

    reference = db.execute(
        "SELECT f.session_id, c.charge_point_id, s.site_id FROM fact_charging_session AS f "
        "JOIN dim_charge_point AS c ON f.charge_point_key = c.charge_point_key "
        "JOIN dim_site AS s ON f.site_key = s.site_key WHERE f.started_at IS NOT NULL"
    ).fetchall()
    shown = frame[["session_id", "charge_point_id", "site_id"]].itertuples(index=False, name=None)
    assert sorted(shown) == sorted(reference, key=lambda row: row[0])
    unknown = frame.set_index("session_id").loc[UNKNOWN_CHARGE_POINT]
    assert (unknown["charge_point_id"], unknown["site_id"]) == ("CP-ES-ZAZ-0999", None)


def test_a_limit_below_one_is_refused(reader: GoldReader) -> None:
    with pytest.raises(ValueError, match="limit"):
        reader.sessions(DAY, DAY, None, limit=0)


# --- where Gold is, and when it cannot be read ------------------------------------------------


def test_the_location_of_gold_is_a_parameter_and_never_sql(
    built: Gold, tmp_path: Path, con: duckdb.DuckDBPyConnection, reader: GoldReader
) -> None:
    copy = _copy_gold(built.root, tmp_path / "o'ro")

    quoted = GoldReader(lambda: con, str(copy))

    assert quoted.network_kpis(END_OF_DAY, timedelta(days=1)) == reader.network_kpis(
        END_OF_DAY, timedelta(days=1)
    )


def test_the_location_of_gold_loses_a_trailing_slash(con: duckdb.DuckDBPyConnection) -> None:
    # An object store would take s3://lakehouse/gold//<mart>.parquet for another key.
    assert GoldReader(lambda: con, "s3://lakehouse/gold/").gold_uri == "s3://lakehouse/gold"


@pytest.mark.parametrize("gold_uri", ["", "   ", "/"])
def test_a_reader_needs_a_location_of_gold(con: duckdb.DuckDBPyConnection, gold_uri: str) -> None:
    with pytest.raises(ValueError, match="gold_uri"):
        GoldReader(lambda: con, gold_uri)


CALLS: dict[str, Callable[[GoldReader], object]] = {
    "network_kpis": lambda reader: reader.network_kpis(END_OF_DAY, timedelta(days=1)),
    "sessions_by_region": lambda reader: reader.sessions_by_region(DAY, DAY),
    "charge_point_ids": lambda reader: reader.charge_point_ids(),
    "charge_point_energy": lambda reader: reader.charge_point_energy("CP-ES-BIO-0003", DAY, DAY),
    "sessions": lambda reader: reader.sessions(DAY, DAY, None),
    "gold_age": lambda reader: reader.gold_age(END_OF_DAY),
}


@pytest.mark.parametrize("call", CALLS.values(), ids=list(CALLS))
def test_a_missing_gold_is_one_typed_error_with_a_fixed_text(
    tmp_path: Path, con: duckdb.DuckDBPyConnection, call: Callable[[GoldReader], object]
) -> None:
    missing = tmp_path / "gold-que-no-esta"

    with pytest.raises(GoldUnreadable) as excinfo:
        call(GoldReader(lambda: con, str(missing)))

    error = excinfo.value
    assert str(error) == "No se ha podido leer Gold."
    assert str(missing) not in f"{error}\n{error!r}"
    assert error.__cause__ is None
    assert error.__suppress_context__
    assert error.cause == "IOException"


def test_a_mart_that_is_not_parquet_is_the_same_error(
    built: Gold, tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    copy = _copy_gold(built.root, tmp_path / "gold")
    (copy / "fact_charging_session.parquet").write_text("esto no es un Parquet")

    with pytest.raises(GoldUnreadable) as excinfo:
        GoldReader(lambda: con, str(copy)).network_kpis(END_OF_DAY, timedelta(days=1))

    assert str(excinfo.value) == "No se ha podido leer Gold."
    assert excinfo.value.cause == "InvalidInputException"


def test_a_connection_that_cannot_be_set_up_is_the_same_error(built: Gold) -> None:
    def refuse() -> duckdb.DuckDBPyConnection:
        raise DuckDBSetupError("objectstore:8333", "IOException")

    with pytest.raises(GoldUnreadable) as excinfo:
        GoldReader(refuse, str(built.root)).charge_point_ids()

    assert str(excinfo.value) == "No se ha podido leer Gold."
    assert excinfo.value.cause == "DuckDBSetupError"


# --- what the log says when Gold cannot be read -----------------------------------------------


def test_the_warning_of_a_missing_mart_says_what_failed_and_not_where(
    tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    missing = tmp_path / "gold-que-no-esta"

    with capture_logs() as logs, pytest.raises(GoldUnreadable):
        GoldReader(lambda: con, str(missing)).network_kpis(END_OF_DAY, timedelta(days=1))

    (line,) = logs
    assert (line["event"], line["log_level"], line["query"]) == (
        "dashboard_gold_unreadable",
        "warning",
        "network_kpis",
    )
    assert line["error"] == "IOException"
    assert line["message"].startswith("IO Error: No files found that match the pattern ")
    assert str(tmp_path) not in repr(line)


@pytest.mark.parametrize(
    ("name", "mart", "error"),
    [
        # DuckDB quotes the path with single quotes, and the cleaning cuts at the first one it
        # finds inside it: of ``'<tmp>/gold del o'brien/<mart>'`` it would leave ``brien/<mart>'``.
        ("gold del o'brien", "fact_charging_session.parquet", "InvalidInputException"),
        # The same with double quotes, which DuckDB uses for the pattern of a missing file.
        ('gold del "doble"', "no_existe.parquet", "IOException"),
    ],
    ids=["single_quote", "double_quote"],
)
def test_the_warning_hides_a_root_that_the_cleaning_alone_would_only_half_remove(
    built: Gold, tmp_path: Path, con: duckdb.DuckDBPyConnection, name: str, mart: str, error: str
) -> None:
    # Only the root given to ``log_fields`` as a known place takes out the whole of it.
    copy = _copy_gold(built.root, tmp_path / name)
    if error == "InvalidInputException":
        (copy / mart).write_text("esto no es un Parquet")
    else:
        (copy / "fact_charging_session.parquet").unlink()

    with capture_logs() as logs, pytest.raises(GoldUnreadable):
        GoldReader(lambda: con, str(copy)).network_kpis(END_OF_DAY, timedelta(days=1))

    (line,) = logs
    assert line["error"] == error
    assert "gold del" not in repr(line)
    assert "brien" not in repr(line)
    assert "doble" not in repr(line)
    assert str(tmp_path) not in repr(line)


def test_the_warning_of_a_mart_without_a_column_says_what_failed_and_not_where(
    built: Gold, tmp_path: Path, con: duckdb.DuckDBPyConnection
) -> None:
    # Gold written before a column existed, or a query that names a column it does not have.
    copy = _copy_gold(
        built.root, tmp_path / "gold", "SELECT * EXCLUDE (region) FROM read_parquet(?)"
    )

    with capture_logs() as logs, pytest.raises(GoldUnreadable):
        GoldReader(lambda: con, str(copy)).sessions_by_region(DAY, DAY)

    (line,) = logs
    assert (line["query"], line["error"]) == ("sessions_by_region", "BinderException")
    assert line["message"].startswith("Binder Error: Referenced column ")
    assert str(tmp_path) not in repr(line)


def test_the_warning_of_a_connection_that_cannot_be_set_up_gives_its_cause(built: Gold) -> None:
    def refuse() -> duckdb.DuckDBPyConnection:
        raise DuckDBSetupError("objectstore:8333", "HTTPException")

    with capture_logs() as logs, pytest.raises(GoldUnreadable):
        GoldReader(refuse, str(built.root)).charge_point_ids()

    (line,) = logs
    assert (line["error"], line["cause"]) == ("DuckDBSetupError", "HTTPException")
    assert "objectstore" not in repr(line)


# --- a read that waits its turn for too long ---------------------------------------------------


@pytest.mark.parametrize(("query", "call"), CALLS.items(), ids=list(CALLS))
def test_a_read_that_finds_no_slot_within_the_wait_is_the_same_error_and_says_so_once(
    built: Gold,
    con: duckdb.DuckDBPyConnection,
    query: str,
    call: Callable[[GoldReader], object],
) -> None:
    # Every slot of the gate taken for the whole wait: the read gives up before any query, on a
    # Gold it would have read.
    gate = QueryGate(con, 1, wait_s=0.01)
    reader = GoldReader(lambda: gate, str(built.root))

    with gate.cursor(), capture_logs() as logs, pytest.raises(GoldUnreadable) as excinfo:
        call(reader)

    assert str(excinfo.value) == "No se ha podido leer Gold."
    assert excinfo.value.cause == "QueryWaitTimeout"
    assert excinfo.value.__suppress_context__
    assert logs == [
        {
            "event": "dashboard_query_wait_timeout",
            "log_level": "warning",
            "source": "gold",
            "query": query,
            "waited_s": 0.01,
        }
    ]
    # The slot it waited for, once free, reads Gold as ever.
    call(reader)
