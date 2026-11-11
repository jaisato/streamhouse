"""tests/fixtures/lakehouse: the small lakehouse dbt's ``ci`` target and the GX tests read.

The versioned copy must be what ``scripts/lakehouse_fixtures.py`` writes today: the Spark tests
regenerate it into a temporary directory and compare every table, row by row, with DuckDB (and
``holders.json`` byte by byte). Each Delta table keeps the legacy protocol (1, 2) and its spec's
schema as DuckDB reads it, and each pinned case, and the two holders of the portability tests, are
where the module docstring says they are.
"""

from __future__ import annotations

import contextlib
import io
import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from types import ModuleType
from typing import Any

import duckdb
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from streamhouse.contracts.enums import EventType
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import (
    CHARGING_SESSIONS,
    CP_METRICS_1M,
    SUPPORTED_READER,
    SUPPORTED_WRITER,
    TableSpec,
)
from streamhouse.lakehouse.tables import assert_compatible
from streamhouse.producer.network import Region
from tests.unit.script_modules import script

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"
DAYS = {date(2026, 11, 1), date(2026, 11, 2), date(2026, 11, 3)}


@pytest.fixture(scope="module")
def fixtures() -> Iterator[ModuleType]:
    with script("lakehouse_fixtures") as module:
        yield module


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duck.connect()
    # TIMESTAMP WITH TIME ZONE comes back in the session's zone: UTC, not the machine's.
    connection.execute("SET TimeZone = 'UTC'")
    yield connection
    connection.close()


def _rows(con: duckdb.DuckDBPyConnection, sql: str, *params: Any) -> list[tuple[Any, ...]]:
    return con.execute(sql, list(params)).fetchall()


def _delta(base: Path, spec: TableSpec) -> str:
    return str(base / spec.path)


def _session(fixtures: ModuleType, case: str) -> str:
    return str(fixtures.PINNED[case])


# --- the pure part: the events, without Spark ----------------------------------------------------


def test_the_events_are_the_same_on_every_build(fixtures: ModuleType) -> None:
    first, second = fixtures.build_fixtures(), fixtures.build_fixtures()

    assert first == second
    assert len(first.events) == len({event.event_id for event in first.events})


def test_the_events_cover_three_utc_days_and_the_six_regions(fixtures: ModuleType) -> None:
    built = fixtures.build_fixtures()
    sessions = [e for e in built.events if e.event_type is EventType.SessionStarted]

    assert {e.event_time.date() for e in built.events} == DAYS
    assert {e.event_time.tzinfo is not None for e in built.events} == {True}
    for day in DAYS:
        regions = {e.charge_point_id.split("-")[2] for e in sessions if e.event_time.date() == day}
        assert regions == {region.value for region in Region}, day


def test_every_pinned_case_has_its_events(fixtures: ModuleType) -> None:
    built = fixtures.build_fixtures()
    kinds: dict[str, Counter[EventType]] = {}
    for event in built.events:
        session_id = getattr(event.payload, "session_id", None)
        if session_id is not None and event.event_type is not EventType.MeterValues:
            kinds.setdefault(str(session_id), Counter())[event.event_type] += 1

    def of(case: str) -> Counter[EventType]:
        return kinds[_session(fixtures, case)]

    complete = Counter([EventType.SessionStarted, EventType.SessionEnded, EventType.PaymentReceipt])
    assert of("complete") == complete
    assert of("midnight") == complete
    assert of("late_completion") == complete
    assert of("unknown_charge_point") == complete
    assert of("zero_energy_minute") == complete
    assert of("orphan_end") == Counter([EventType.SessionEnded])
    assert of("receipt_first") == Counter([EventType.PaymentReceipt])
    # The end and the receipt of the late session are merged in a second commit.
    late = {
        e.event_id
        for e in built.events
        if str(getattr(e.payload, "session_id", "")) == _session(fixtures, "late_completion")
        and e.event_type in {EventType.SessionEnded, EventType.PaymentReceipt}
    }
    assert set(built.late_event_ids) == late
    unknown = fixtures.UNKNOWN_CHARGE_POINT
    assert unknown not in {cp.charge_point_id for cp in built.network.charge_points}


def test_the_rejected_records_are_quarantined_with_a_reason(fixtures: ModuleType) -> None:
    built = fixtures.build_fixtures()

    assert {rejected.reason for rejected in built.rejected} == {
        "INVALID_JSON",
        "VALIDATION_FAILED",
    }


# --- the two holders of the portability tests ----------------------------------------------------


def _holders(fixtures: ModuleType) -> tuple[str, str]:
    return fixtures.HOLDER_A, fixtures.HOLDER_B


def _of_driver(events: Iterable[Any], pseudo: str | None) -> list[Any]:
    return [e for e in events if getattr(e.payload, "driver_pseudo_id", None) == pseudo]


def _sessions_of(events: Iterable[Any]) -> dict[str, Counter[EventType]]:
    """The events of each session of ``events``, readings included, by session id."""
    sessions: dict[str, Counter[EventType]] = {}
    for event in events:
        sessions.setdefault(str(event.payload.session_id), Counter())[event.event_type] += 1
    return sessions


def test_the_holders_have_fixed_pseudonyms_of_a_real_shape(fixtures: ModuleType) -> None:
    holder_a, holder_b = _holders(fixtures)

    assert holder_a == "a" * 64
    assert holder_b == "b" * 64
    assert all(re.fullmatch(r"[0-9a-f]{64}", holder) for holder in (holder_a, holder_b))


def test_each_holder_has_two_complete_sessions_on_the_second_day(fixtures: ModuleType) -> None:
    built = fixtures.build_fixtures()
    complete = {
        EventType.MeterValues: 40,
        EventType.SessionStarted: 1,
        EventType.SessionEnded: 1,
        EventType.PaymentReceipt: 1,
    }
    for holder in _holders(fixtures):
        events = _of_driver(built.events, holder)
        sessions = _sessions_of(events)
        starts = {
            str(e.payload.session_id): e.event_time.date()
            for e in events
            if e.event_type is EventType.SessionStarted
        }
        second_day = [s for s, day in starts.items() if day == date(2026, 11, 2)]

        assert set(starts) == set(sessions), holder  # every session of a holder has its start
        assert len(second_day) == 2, holder
        assert all(sessions[s] == complete for s in second_day), holder


def test_a_session_of_the_holder_a_crosses_midnight(fixtures: ModuleType) -> None:
    built = fixtures.build_fixtures()
    holder_a, holder_b = _holders(fixtures)

    def crossing(holder: str) -> list[Any]:
        return [
            e
            for e in _of_driver(built.events, holder)
            if e.event_type is EventType.SessionEnded
            and e.payload.started_at.date() == date(2026, 11, 2)
            and e.event_time.date() == date(2026, 11, 3)
        ]

    assert len(crossing(holder_a)) == 1
    assert crossing(holder_b) == []


def test_a_session_of_the_holder_b_ties_one_of_the_holder_a(fixtures: ModuleType) -> None:
    built = fixtures.build_fixtures()
    holder_a, holder_b = _holders(fixtures)
    a_times = {e.event_time: e.event_id for e in _of_driver(built.events, holder_a)}
    b_starts = {
        e.event_time
        for e in _of_driver(built.events, holder_b)
        if e.event_type is EventType.SessionStarted
    }
    tied = [e for e in _of_driver(built.events, holder_b) if e.event_time in a_times]

    assert b_starts & set(a_times)
    assert len(tied) == 43  # the start, 40 readings, the end and the receipt
    assert all(e.event_id != a_times[e.event_time] for e in tied)


def test_five_readings_have_no_driver(fixtures: ModuleType) -> None:
    built = fixtures.build_fixtures()
    driverless = _of_driver(
        (e for e in built.events if e.event_type is EventType.MeterValues), None
    )

    assert len(driverless) == 5
    assert {e.payload.session_id for e in driverless} == {None}
    assert {e.payload.power_w for e in driverless} == {0.0}


# --- the versioned copy ------------------------------------------------------------------------


@dataclass(frozen=True)
class Regenerated:
    """What ``main --out <tmp>`` wrote and printed, run on the tests' Spark session."""

    out: Path
    printed: str


@pytest.fixture(scope="module")
def regeneration(
    fixtures: ModuleType, spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> Regenerated:
    out = tmp_path_factory.mktemp("lakehouse-fixtures")
    printed = io.StringIO()
    # main() stops the session it is given: the shared one must survive for the other tests.
    with pytest.MonkeyPatch.context() as patch, contextlib.redirect_stdout(printed):
        patch.setattr(spark, "stop", lambda: None)
        assert fixtures.main(["--out", str(out)], session=lambda _work: spark) == 0
    return Regenerated(out, printed.getvalue())


@pytest.fixture(scope="module")
def regenerated(regeneration: Regenerated) -> Path:
    return regeneration.out


def test_main_prints_the_inventory_of_what_it_wrote(
    fixtures: ModuleType, regeneration: Regenerated
) -> None:
    tables = {table.name: table for table in fixtures.inventory(regeneration.out)}
    lines = regeneration.printed.splitlines()

    assert set(tables) == {spec.path for spec in fixtures.DELTA_TABLES} | {
        f"reference/{name}" for name in fixtures.REFERENCE_TABLES
    }
    sessions = tables["aggregates/charging_sessions"]
    assert (sessions.rows, sessions.version) == (29, 2)
    metrics, charge_points = tables["aggregates/cp_metrics_1m"], tables["reference/charge_points"]
    assert (metrics.rows, metrics.version) == (179, 1)
    assert (charge_points.rows, charge_points.version) == (48, None)
    assert all(table.size > 0 for table in tables.values())
    assert len(lines) == len(tables) + 1
    assert lines[0].split()[:3] == ["bronze/events", "418", "rows"]
    assert " v 1 " in lines[0]  # the version, right-aligned in two characters
    assert lines[-1].startswith("total ")
    assert lines[-1].endswith(f"bytes under {regeneration.out}")


def test_the_versioned_fixtures_are_what_the_script_writes(
    fixtures: ModuleType, regenerated: Path, con: duckdb.DuckDBPyConnection
) -> None:
    for spec in fixtures.DELTA_TABLES:
        sql = "SELECT * FROM delta_scan(?) ORDER BY ALL"
        expected = _rows(con, sql, _delta(regenerated, spec))
        assert expected, spec.name
        assert _rows(con, sql, _delta(FIXTURES, spec)) == expected, spec.name
    for name in fixtures.REFERENCE_TABLES:
        sql = "SELECT * FROM read_parquet(?) ORDER BY ALL"
        part = f"reference/{name}/part-00000.parquet"
        expected = _rows(con, sql, str(regenerated / part))
        assert expected, name
        assert _rows(con, sql, str(FIXTURES / part)) == expected, name


def _describe_parquet(con: duckdb.DuckDBPyConnection, path: Path) -> list[tuple[Any, ...]]:
    literal = str(path).replace("'", "''")  # DESCRIBE takes no parameters
    return _rows(con, f"DESCRIBE SELECT * FROM read_parquet('{literal}')")  # noqa: S608


def test_the_versioned_fixtures_have_the_scripts_versions_and_reference_schemas(
    fixtures: ModuleType, regenerated: Path, con: duckdb.DuckDBPyConnection
) -> None:
    for spec in fixtures.DELTA_TABLES:
        expected = duck.read_log(con, _delta(regenerated, spec))
        versioned = duck.read_log(con, _delta(FIXTURES, spec))
        assert expected is not None, spec.name
        assert versioned is not None, spec.name
        assert versioned.version == expected.version, spec.name
    for name in fixtures.REFERENCE_TABLES:
        part = Path("reference") / name / "part-00000.parquet"
        expected_schema = _describe_parquet(con, regenerated / part)
        assert expected_schema, name
        assert _describe_parquet(con, FIXTURES / part) == expected_schema, name


def test_the_versioned_tree_has_no_stray_files(fixtures: ModuleType, regenerated: Path) -> None:
    def tree(base: Path) -> set[str]:
        return {
            str(path.relative_to(base).parent)
            for path in base.rglob("*")
            if path.is_file() and path.suffix in {".parquet", ".json"}
        }

    assert not list(FIXTURES.rglob("*.crc"))
    assert tree(FIXTURES) == tree(regenerated)


def test_the_versioned_holders_file_is_what_the_script_writes(
    fixtures: ModuleType, regenerated: Path
) -> None:
    name = fixtures.HOLDERS_FILE

    assert name == "holders.json"
    assert (FIXTURES / name).read_bytes() == (regenerated / name).read_bytes()


def test_the_holders_file_gives_the_holders_their_sessions_and_rows(
    fixtures: ModuleType, con: duckdb.DuckDBPyConnection
) -> None:
    document = json.loads((FIXTURES / fixtures.HOLDERS_FILE).read_text(encoding="utf-8"))
    sessions = _delta(FIXTURES, CHARGING_SESSIONS)
    tables = {
        f"silver/{name}" for holder in _holders(fixtures) for name in document["rows"][holder]
    }

    assert (document["HOLDER_A"], document["HOLDER_B"]) == _holders(fixtures)
    assert tables == {
        "silver/meter_values",
        "silver/session_started",
        "silver/session_ended",
        "silver/payment_receipts",
    }
    for holder in _holders(fixtures):
        listed = _rows(
            con,
            "SELECT session_id FROM delta_scan(?) WHERE driver_pseudo_id = ? ORDER BY started_at",
            sessions,
            holder,
        )
        assert [session_id for (session_id,) in listed] == document["sessions"][holder]
        for name, count in document["rows"][holder].items():
            sql = "SELECT count(*) FROM delta_scan(?) WHERE driver_pseudo_id = ?"
            [(rows,)] = _rows(con, sql, str(FIXTURES / "silver" / name), holder)
            assert rows == count, (holder, name)
    [(driverless,)] = _rows(
        con,
        "SELECT count(*) FROM delta_scan(?) WHERE driver_pseudo_id IS NULL",
        str(FIXTURES / "silver" / "meter_values"),
    )
    assert driverless == document["driverless_readings"] == 5
    tied = _rows(
        con,
        "SELECT driver_pseudo_id FROM delta_scan(?) WHERE event_time = ?",
        str(FIXTURES / "silver" / "session_started"),
        datetime.fromisoformat(document["tied_event_time"]),
    )
    assert set(_holders(fixtures)) <= {driver for (driver,) in tied}


def test_the_holder_a_has_more_sessions_than_any_other_driver(
    fixtures: ModuleType, con: duckdb.DuckDBPyConnection
) -> None:
    holder_a, holder_b = _holders(fixtures)
    counts = dict(
        _rows(
            con,
            "SELECT driver_pseudo_id, count(*) FROM delta_scan(?) GROUP BY 1",
            _delta(FIXTURES, CHARGING_SESSIONS),
        )
    )
    others = [n for driver, n in counts.items() if driver != holder_a]

    assert (counts[holder_a], counts[holder_b]) == (3, 2)
    assert max(others) < counts[holder_a]  # `api keys demo` picks the driver with most sessions


def test_the_fixtures_stay_small() -> None:
    # The data only: the README may grow with the documentation of the cases.
    total = sum(
        path.stat().st_size
        for path in FIXTURES.rglob("*")
        if path.is_file() and path != FIXTURES / "README.md"
    )

    assert total < 300_000


def test_every_delta_table_keeps_the_protocol_duckdb_reads(
    fixtures: ModuleType, spark: SparkSession, con: duckdb.DuckDBPyConnection
) -> None:
    for spec in fixtures.DELTA_TABLES:
        uri = _delta(FIXTURES, spec)
        protocol = assert_compatible(spark, uri)
        log = duck.read_log(con, uri)
        assert (protocol.min_reader, protocol.min_writer) == (SUPPORTED_READER, SUPPORTED_WRITER)
        assert log is not None, spec.name
        assert (log.min_reader, log.min_writer) == (SUPPORTED_READER, SUPPORTED_WRITER), spec.name


def _duck_type(data_type: T.DataType) -> str:
    """The type DuckDB's ``delta`` extension gives a Spark type."""
    simple: dict[type[T.DataType], str] = {
        T.StringType: "VARCHAR",
        T.IntegerType: "INTEGER",
        T.LongType: "BIGINT",
        T.DoubleType: "DOUBLE",
        T.DateType: "DATE",
        T.TimestampType: "TIMESTAMP WITH TIME ZONE",
        T.BinaryType: "BLOB",
    }
    if isinstance(data_type, T.DecimalType):
        return f"DECIMAL({data_type.precision},{data_type.scale})"
    if isinstance(data_type, T.ArrayType):
        return f"{_duck_type(data_type.elementType)}[]"
    if isinstance(data_type, T.StructType):
        fields = ", ".join(f'"{f.name}" {_duck_type(f.dataType)}' for f in data_type.fields)
        return f"STRUCT({fields})"
    return simple[type(data_type)]


def test_duckdb_reads_each_table_with_its_spec_schema(
    fixtures: ModuleType, spark: SparkSession, con: duckdb.DuckDBPyConnection
) -> None:
    for spec in fixtures.DELTA_TABLES:
        uri = _delta(FIXTURES, spec).replace("'", "''")  # DESCRIBE takes no parameters
        sql = f"DESCRIBE SELECT * FROM delta_scan('{uri}')"  # noqa: S608 - a fixture path
        described = [(name, kind) for name, kind, *_ in _rows(con, sql)]
        schema = T.StructType.fromDDL(spec.schema_ddl)
        assert described == [(f.name, _duck_type(f.dataType)) for f in schema.fields], spec.name


def test_the_reference_tables_are_the_producer_export(
    fixtures: ModuleType, con: duckdb.DuckDBPyConnection
) -> None:
    built = fixtures.build_fixtures()
    glob = str(FIXTURES / "reference" / "charge_points" / "*.parquet")
    ids = [
        row[0] for row in _rows(con, "SELECT charge_point_id FROM read_parquet(?) ORDER BY 1", glob)
    ]
    regions = _rows(con, "SELECT DISTINCT region FROM read_parquet(?) ORDER BY 1", glob)

    assert ids == sorted(cp.charge_point_id for cp in built.network.charge_points)
    assert {region for (region,) in regions} == {region.value for region in Region}
    for name in fixtures.REFERENCE_TABLES:
        assert [p.name for p in (FIXTURES / "reference" / name).iterdir()] == ["part-00000.parquet"]


# --- the pinned cases, where the dbt and GX tests will look for them -----------------------------


def _session_row(fixtures: ModuleType, con: duckdb.DuckDBPyConnection, case: str) -> dict[str, Any]:
    cursor = con.execute(
        "SELECT * FROM delta_scan(?) WHERE session_id = ?",
        [_delta(FIXTURES, CHARGING_SESSIONS), _session(fixtures, case)],
    )
    names = [column[0] for column in cursor.description]
    [row] = cursor.fetchall()
    return dict(zip(names, row, strict=True))


def test_a_complete_session_has_every_column(
    fixtures: ModuleType, con: duckdb.DuckDBPyConnection
) -> None:
    row = _session_row(fixtures, con, "complete")

    assert all(value is not None for value in row.values()), row
    assert row["energy_kwh"] * 1000 == row["meter_stop_wh"] - row["meter_start_wh"]
    assert row["price_total"] == row["price_energy"] + row["price_time"]


def test_a_session_crosses_midnight(fixtures: ModuleType, con: duckdb.DuckDBPyConnection) -> None:
    row = _session_row(fixtures, con, "midnight")
    minutes = _rows(
        con,
        "SELECT DISTINCT event_date FROM delta_scan(?) WHERE charge_point_id = ? "
        "AND window_start BETWEEN ? AND ? ORDER BY 1",
        _delta(FIXTURES, CP_METRICS_1M),
        row["charge_point_id"],
        row["started_at"],
        row["ended_at"],
    )

    assert row["start_date"] == row["started_at"].date() == date(2026, 11, 1)
    assert row["ended_at"].date() == date(2026, 11, 2)
    assert [day for (day,) in minutes] == [date(2026, 11, 1), date(2026, 11, 2)]


def test_an_orphan_end_has_its_start_time_but_nothing_of_the_start(
    fixtures: ModuleType, con: duckdb.DuckDBPyConnection
) -> None:
    row = _session_row(fixtures, con, "orphan_end")

    assert row["started_at"] is not None
    assert row["ended_at"] is not None
    assert row["start_date"] == row["started_at"].date()
    assert (row["pepper_version"], row["id_tag_type"], row["meter_start_wh"]) == (None, None, None)
    assert row["receipt_id"] is None


def test_a_receipt_before_its_start_has_no_start_date(
    fixtures: ModuleType, con: duckdb.DuckDBPyConnection
) -> None:
    row = _session_row(fixtures, con, "receipt_first")

    assert (row["started_at"], row["start_date"], row["ended_at"]) == (None, None, None)
    assert row["receipt_id"] is not None
    assert row["site_id"] is not None


def test_a_session_is_completed_in_a_later_version(
    fixtures: ModuleType, spark: SparkSession, con: duckdb.DuckDBPyConnection
) -> None:
    uri = _delta(FIXTURES, CHARGING_SESSIONS)
    session_id = _session(fixtures, "late_completion")
    log = duck.read_log(con, uri)
    assert log is not None
    assert log.version >= 2
    before = (
        spark.read.format("delta")
        .option("versionAsOf", log.version - 1)
        .load(uri)
        .where(f"session_id = '{session_id}'")
        .selectExpr("ended_at IS NULL", "receipt_id IS NULL", "CAST(updated_at AS STRING)")
        .collect()
    )
    after = _session_row(fixtures, con, "late_completion")

    assert [tuple(row) for row in before] == [(True, True, "2026-11-03 23:50:00")]
    assert datetime(2026, 11, 3, 23, 50, tzinfo=UTC) == fixtures.FIRST_MERGE_AT
    assert after["ended_at"] is not None
    assert after["receipt_id"] is not None
    assert after["updated_at"] == fixtures.SECOND_MERGE_AT


def test_a_charge_point_absent_from_the_reference_has_no_site(
    fixtures: ModuleType, con: duckdb.DuckDBPyConnection
) -> None:
    row = _session_row(fixtures, con, "unknown_charge_point")

    assert row["charge_point_id"] == fixtures.UNKNOWN_CHARGE_POINT
    assert row["site_id"] is None
    assert row["started_at"] is not None


def test_a_minute_without_energy(fixtures: ModuleType, con: duckdb.DuckDBPyConnection) -> None:
    row = _session_row(fixtures, con, "zero_energy_minute")
    minutes = _rows(
        con,
        "SELECT energy_wh, samples FROM delta_scan(?) WHERE charge_point_id = ? "
        "AND connector_id = ? AND window_start >= ? AND window_end <= ? ORDER BY window_start",
        _delta(FIXTURES, CP_METRICS_1M),
        row["charge_point_id"],
        row["connector_id"],
        row["started_at"],
        row["ended_at"],
    )

    assert any(energy == 0 and samples > 0 for energy, samples in minutes)
    assert any(energy > 0 for energy, _ in minutes)


def test_every_day_has_sessions_in_the_six_regions(con: duckdb.DuckDBPyConnection) -> None:
    rows = _rows(
        con,
        "SELECT start_date, count(DISTINCT region) FROM delta_scan(?) "
        "WHERE start_date IS NOT NULL GROUP BY 1 ORDER BY 1",
        _delta(FIXTURES, CHARGING_SESSIONS),
    )

    assert rows == [(day, 6) for day in sorted(DAYS)]


def test_the_timestamps_are_utc(con: duckdb.DuckDBPyConnection) -> None:
    [(first, last)] = _rows(
        con,
        "SELECT min(started_at), max(ended_at) FROM delta_scan(?)",
        _delta(FIXTURES, CHARGING_SESSIONS),
    )

    assert isinstance(first, datetime)
    assert first.utcoffset() is not None
    assert first.utcoffset().total_seconds() == 0  # type: ignore[union-attr]
    assert last.date() <= date(2026, 11, 3)
