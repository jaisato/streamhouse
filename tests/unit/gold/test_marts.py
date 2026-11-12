"""The Gold star schema: a real ``gold build --target ci`` over ``tests/fixtures/lakehouse``.

The module builds once (``built``) and queries the Parquet marts under ``target/gold`` with
DuckDB. The pinned cases of the fixtures (``tests/fixtures/lakehouse/README.md``) are asserted
by their ``session_id``. dbt's own tests run in the same build: the generic ones of ``_marts.yml``,
the singular ones of ``dbt/tests`` and the unit tests of ``_unit_tests.yml``. Two more builds check
that a rebuild gives the same marts and that a repeated minute in a copy of the fixtures fails the
build on its singular test; the last tests check that the ``accepted_values`` lists are the
contract enums.
"""

# The SQL here interpolates only this module's mart and column names and fixture paths.
# ruff: noqa: S608

from __future__ import annotations

import json
import os
import shutil
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.contracts.enums import PaymentMethod, PaymentStatus, StopReason
from streamhouse.lakehouse.specs import CP_METRICS_1M
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.producer.network import Region

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"
MARTS_YML = ROOT / "dbt" / "models" / "marts" / "_marts.yml"
DIMENSIONS = (
    "dim_charge_point",
    "dim_site",
    "dim_driver",
    "dim_tariff",
    "dim_date",
    "dim_time",
)
FACTS = ("fact_charging_session", "fact_meter_reading_1min")
MARTS = (*DIMENSIONS, *FACTS)
STAGING = (
    "stg_charging_sessions",
    "stg_cp_metrics_1m",
    "stg_charge_points",
    "stg_sites",
    "stg_tariffs",
)
#: Each fact key and the dimension column it points at.
FACT_KEYS = {
    "fact_charging_session": {
        "charge_point_key": ("dim_charge_point", "charge_point_key"),
        "site_key": ("dim_site", "site_key"),
        "driver_key": ("dim_driver", "driver_key"),
        "tariff_key": ("dim_tariff", "tariff_key"),
        "start_date_key": ("dim_date", "date_key"),
        "start_time_key": ("dim_time", "time_key"),
        "end_date_key": ("dim_date", "date_key"),
    },
    "fact_meter_reading_1min": {
        "charge_point_key": ("dim_charge_point", "charge_point_key"),
        "site_key": ("dim_site", "site_key"),
        "date_key": ("dim_date", "date_key"),
        "time_key": ("dim_time", "time_key"),
    },
}
OWN_KEY = {
    "dim_charge_point": "charge_point_key",
    "dim_site": "site_key",
    "dim_driver": "driver_key",
    "dim_tariff": "tariff_key",
    "dim_date": "date_key",
    "dim_time": "time_key",
    "fact_charging_session": "session_key",
    "fact_meter_reading_1min": "meter_reading_key",
}
COMPLETE = "01a1961f-5c00-7000-8000-5e5500000000"
MIDNIGHT = "01a1998c-6f40-7000-8000-5e5500000012"
ORPHAN_END = "01a19c8f-4f00-7000-8000-5e5500000013"
RECEIPT_FIRST = "01a19cc6-3d80-7000-8000-5e5500000014"
LATE_COMPLETION = "01a1a223-8800-7000-8000-5e5500000015"
UNKNOWN_CHARGE_POINT = "01a1a25a-7680-7000-8000-5e5500000016"
ABSENT_CHARGE_POINT_ID = "CP-ES-ZAZ-0999"
#: The singular tests of ``dbt/tests``.
SINGULAR_TESTS = (
    "assert_session_energy_matches_meter",
    "assert_every_session_in_fact",
    "assert_meter_minutes_unique_per_connector",
)
#: The unit tests of ``dbt/models/marts/_unit_tests.yml``, by the model they test.
UNIT_TESTS = {
    "fact_charging_session": (
        "a_session_without_an_end_has_no_duration_and_is_incomplete",
        "an_end_and_a_receipt_without_the_start_event_are_not_a_complete_session",
        "a_session_crossing_midnight_ends_on_the_next_day",
        "an_unknown_tariff_gets_the_unknown_key",
    ),
    "dim_date": ("the_calendar_keys_iso_weekdays_and_weekends",),
}


@dataclass(frozen=True)
class Build:
    exit_code: int
    output: str
    gold: Path
    target: Path

    def results(self) -> dict[str, str]:
        run = json.loads((self.target / "run_results.json").read_text())
        return {r["unique_id"]: r["status"] for r in run["results"]}


def _gold_build(root: Path, *options: str) -> Build:
    """A real ``gold build --target ci`` in ``root``: marts in ``root/target/gold``."""
    with pytest.MonkeyPatch.context() as patch:
        for name in list(os.environ):
            if name.startswith("STREAMHOUSE_"):
                patch.delenv(name)
        patch.chdir(root)
        patch.setenv("DBT_TARGET_PATH", str(root / "dbt-target"))
        patch.setenv("DBT_LOG_PATH", str(root / "dbt-logs"))
        result = CliRunner().invoke(app, ["gold", "build", "--target", "ci", *options])
    return Build(result.exit_code, result.output, root / "target" / "gold", root / "dbt-target")


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Build:
    """One real ``gold build --target ci`` for the whole module, in its own directory."""
    return _gold_build(tmp_path_factory.mktemp("gold"))


@pytest.fixture(scope="module")
def db(built: Build) -> Iterator[duckdb.DuckDBPyConnection]:
    """The marts as views named after them, in a UTC session."""
    assert built.exit_code == 0, built.output
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for mart in MARTS:
        path = built.gold / f"{mart}.parquet"
        connection.execute(f"CREATE VIEW {mart} AS SELECT * FROM read_parquet('{path}')")
    yield connection
    connection.close()


def _one(db: duckdb.DuckDBPyConnection, sql: str, *params: object) -> Any:
    row = db.execute(sql, list(params)).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


def _unknown(db: duckdb.DuckDBPyConnection) -> str:
    return str(_one(db, "SELECT md5('__unknown__')"))


# --- the build ---------------------------------------------------------------------------------


def test_the_build_writes_one_parquet_file_per_mart_and_every_test_passes(built: Build) -> None:
    assert built.exit_code == 0, built.output
    statuses = built.results()
    models = {uid: s for uid, s in statuses.items() if uid.startswith("model.")}
    tests = {uid: s for uid, s in statuses.items() if uid.startswith("test.")}
    unit_tests = {uid: s for uid, s in statuses.items() if uid.startswith("unit_test.")}
    assert models == {f"model.streamhouse.{name}": "success" for name in (*STAGING, *MARTS)}
    assert tests
    assert set(tests.values()) == {"pass"}
    for name in SINGULAR_TESTS:
        assert tests.get(f"test.streamhouse.{name}") == "pass", name
    assert unit_tests == {
        f"unit_test.streamhouse.{model}.{name}": "pass"
        for model, names in UNIT_TESTS.items()
        for name in names
    }
    assert sorted(p.name for p in built.gold.iterdir()) == sorted(f"{m}.parquet" for m in MARTS)
    manifest = json.loads((built.target / "manifest.json").read_text())
    for mart in MARTS:
        config = manifest["nodes"][f"model.streamhouse.{mart}"]["config"]
        assert (config["materialized"], config["format"]) == ("external", "parquet"), mart


def test_the_marts_have_generic_tests_on_every_key_and_relationship(built: Build) -> None:
    manifest = json.loads((built.target / "manifest.json").read_text())
    tests = [
        node
        for node in manifest["nodes"].values()
        if node["resource_type"] == "test" and node.get("test_metadata")
    ]

    def has(model: str, column: str, name: str) -> bool:
        return any(
            t["test_metadata"]["name"] == name
            and t.get("column_name") == column
            and f"model.streamhouse.{model}" in t["depends_on"]["nodes"]
            for t in tests
        )

    for mart, key in OWN_KEY.items():
        assert has(mart, key, "unique"), mart
        assert has(mart, key, "not_null"), mart
    for fact, keys in FACT_KEYS.items():
        for column in keys:
            assert has(fact, column, "not_null"), (fact, column)
            assert has(fact, column, "relationships"), (fact, column)
    for column in (
        "duration_min",
        "energy_kwh",
        "meter_energy_kwh",
        "price_energy",
        "price_time",
        "price_total",
        "vat_rate",
    ):
        assert has("fact_charging_session", column, "non_negative"), column
    for column in ("energy_wh", "samples", "meter_start_wh", "meter_end_wh", "max_power_w"):
        assert has("fact_meter_reading_1min", column, "non_negative"), column
    for column in ("stop_reason", "payment_method", "payment_status"):
        assert has("fact_charging_session", column, "accepted_values"), column


# --- grain, keys and unknown members ----------------------------------------------------------


def test_the_session_fact_has_one_row_per_session_of_the_fixture(
    db: duckdb.DuckDBPyConnection,
) -> None:
    sessions = FIXTURES / "aggregates" / "charging_sessions"
    db.execute("LOAD delta")
    expected = _one(db, f"SELECT count(DISTINCT session_id) FROM delta_scan('{sessions}')")

    assert expected == 29  # 24 sessions of the network and 5 of the two holders
    assert _one(db, "SELECT count(*) FROM fact_charging_session") == expected
    assert _one(db, "SELECT count(DISTINCT session_id) FROM fact_charging_session") == expected


def test_the_reading_fact_has_one_row_per_connector_minute(db: duckdb.DuckDBPyConnection) -> None:
    rows, minutes = _one(
        db,
        "SELECT count(*), count(DISTINCT (charge_point_key, connector_id, window_start)) "
        "FROM fact_meter_reading_1min",
    )

    # 92 minutes of the network's sessions, 84 of the holders' and 3 of readings without a driver.
    assert rows == minutes == 179


@pytest.mark.parametrize(("dimension", "key"), [(d, OWN_KEY[d]) for d in DIMENSIONS])
def test_every_dimension_has_exactly_one_unknown_member(
    db: duckdb.DuckDBPyConnection, dimension: str, key: str
) -> None:
    unknown: object = -1 if dimension in {"dim_date", "dim_time"} else _unknown(db)

    assert _one(db, f"SELECT count(*) FROM {dimension} WHERE {key} = ?", unknown) == 1


@pytest.mark.parametrize(
    ("fact", "column", "dimension", "key"),
    [(f, c, d, k) for f, keys in FACT_KEYS.items() for c, (d, k) in keys.items()],
)
def test_every_fact_key_is_set_and_found_in_its_dimension(
    db: duckdb.DuckDBPyConnection, fact: str, column: str, dimension: str, key: str
) -> None:
    assert _one(db, f"SELECT count(*) FROM {fact} WHERE {column} IS NULL") == 0
    orphans = _one(
        db,
        f"SELECT count(*) FROM {fact} f ANTI JOIN {dimension} d ON f.{column} = d.{key}",
    )
    assert orphans == 0


def test_the_keys_have_the_star_schema_types(db: duckdb.DuckDBPyConnection) -> None:
    def types(mart: str) -> dict[str, str]:
        return {name: kind for name, kind, *_ in db.execute(f"DESCRIBE {mart}").fetchall()}

    session = types("fact_charging_session")
    reading = types("fact_meter_reading_1min")
    for column in ("session_key", "charge_point_key", "site_key", "driver_key", "tariff_key"):
        assert session[column] == "VARCHAR", column
    for column in ("start_date_key", "start_time_key", "end_date_key"):
        assert session[column] == "INTEGER", column
    assert session["duration_min"] == "DOUBLE"
    assert session["energy_kwh"] == session["meter_energy_kwh"] == "DECIMAL(12,3)"
    assert session["price_total"] == "DECIMAL(12,2)"
    assert session["is_complete"] == "BOOLEAN"
    assert (reading["meter_reading_key"], reading["date_key"], reading["time_key"]) == (
        "VARCHAR",
        "INTEGER",
        "INTEGER",
    )
    assert types("dim_charge_point")["in_reference"] == "BOOLEAN"
    assert types("dim_date")["is_weekend"] == "BOOLEAN"


def test_the_marts_have_the_columns_of_the_design(db: duckdb.DuckDBPyConnection) -> None:
    def columns(mart: str) -> list[str]:
        return [name for name, *_ in db.execute(f"DESCRIBE {mart}").fetchall()]

    # dim_driver is pseudonymous: the HMAC and its pepper version, never anything else.
    assert columns("dim_driver") == [
        "driver_key",
        "driver_pseudo_id",
        "pepper_version",
        "id_tag_type",
        "first_session_at",
        "last_session_at",
        "sessions",
    ]
    assert columns("dim_site") == ["site_key", "site_id", "region"]
    assert columns("dim_time") == ["time_key", "hour", "minute", "minute_of_day", "day_part"]
    assert columns("dim_date") == [
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "day",
        "iso_week",
        "iso_day_of_week",
        "is_weekend",
    ]
    assert "receipt_id" not in columns("fact_charging_session")


# --- the pinned cases -----------------------------------------------------------------------------


def _session(db: duckdb.DuckDBPyConnection, session_id: str, columns: str) -> Any:
    return _one(db, f"SELECT {columns} FROM fact_charging_session WHERE session_id = ?", session_id)


def test_a_complete_session_has_its_keys_duration_and_meter_energy(
    db: duckdb.DuckDBPyConnection,
) -> None:
    row = _session(
        db,
        COMPLETE,
        "start_date_key, start_time_key, end_date_key, duration_min, energy_kwh, "
        "meter_energy_kwh, is_complete",
    )

    assert row[:3] == (20261101, 800, 20261101)
    assert row[3] == pytest.approx(3.0)
    assert str(row[4]) == str(row[5]) == "0.360"
    assert row[6] is True


def test_the_receipt_before_the_start_has_the_unknown_start_date(
    db: duckdb.DuckDBPyConnection,
) -> None:
    row = _session(
        db, RECEIPT_FIRST, "start_date_key, start_time_key, end_date_key, duration_min, is_complete"
    )

    assert row == (-1, -1, -1, None, False)


def test_the_session_crossing_midnight_ends_on_the_next_day(
    db: duckdb.DuckDBPyConnection,
) -> None:
    row = _session(db, MIDNIGHT, "start_date_key, start_time_key, end_date_key, duration_min")

    assert row[:3] == (20261101, 2358, 20261102)
    assert row[3] == pytest.approx(3.0)


def test_the_orphan_end_has_the_unknown_tariff_and_no_meter_energy(
    db: duckdb.DuckDBPyConnection,
) -> None:
    row = _session(db, ORPHAN_END, "tariff_key, meter_energy_kwh, is_complete")

    assert row == (_unknown(db), None, False)


def test_the_session_completed_by_a_later_merge_is_complete(
    db: duckdb.DuckDBPyConnection,
) -> None:
    assert _session(db, LATE_COMPLETION, "is_complete, end_date_key") == (True, 20261103)


def test_the_session_completed_by_a_later_merge_has_one_row(
    db: duckdb.DuckDBPyConnection,
) -> None:
    # The MERGE of version 2 rewrote the row of version 1: Gold reads the latest snapshot only.
    sessions = FIXTURES / "aggregates" / "charging_sessions"
    versions = sorted((sessions / "_delta_log").glob("*.json"))
    assert len(versions) >= 3, versions  # create, first MERGE, second MERGE

    assert (
        _one(db, "SELECT count(*) FROM fact_charging_session WHERE session_id = ?", LATE_COMPLETION)
        == 1
    )
    assert (
        _one(
            db,
            "SELECT count(*) FROM fact_charging_session WHERE session_id = ? AND is_complete",
            LATE_COMPLETION,
        )
        == 1
    )


def test_the_charge_point_absent_from_the_reference_is_a_data_only_member(
    db: duckdb.DuckDBPyConnection,
) -> None:
    key, in_reference, site_id, region, vendor = _one(
        db,
        "SELECT charge_point_key, in_reference, site_id, region, vendor FROM dim_charge_point "
        "WHERE charge_point_id = ?",
        ABSENT_CHARGE_POINT_ID,
    )
    unknown = _unknown(db)

    assert in_reference is False
    assert (site_id, vendor) == (None, None)
    # The region is the one of its sessions; only the reference attributes stay NULL.
    assert region == "ZAZ"
    assert key not in {unknown, None}
    assert _session(db, UNKNOWN_CHARGE_POINT, "charge_point_key, site_key") == (key, unknown)
    # The session keeps its own region although neither its site nor its charge point is known.
    assert _session(db, UNKNOWN_CHARGE_POINT, "region") == "ZAZ"
    assert _one(db, "SELECT count(*) FROM fact_charging_session WHERE region IS NULL") == 0
    readings = db.execute(
        "SELECT DISTINCT site_key FROM fact_meter_reading_1min WHERE charge_point_key = ?", [key]
    ).fetchall()
    assert readings == [(unknown,)]
    in_reference_rows = _one(db, "SELECT count(*) FROM dim_charge_point WHERE in_reference")
    assert in_reference_rows == 48


def test_the_readings_take_their_site_from_the_reference(db: duckdb.DuckDBPyConnection) -> None:
    mismatched = _one(
        db,
        """
        SELECT count(*)
        FROM fact_meter_reading_1min f
        JOIN dim_charge_point c USING (charge_point_key)
        JOIN dim_site s ON f.site_key = s.site_key
        WHERE c.in_reference AND s.site_id IS DISTINCT FROM c.site_id
        """,
    )

    assert mismatched == 0


def test_the_zero_energy_minute_is_kept(db: duckdb.DuckDBPyConnection) -> None:
    row = _one(
        db,
        """
        SELECT f.samples, f.energy_wh, f.date_key, f.time_key
        FROM fact_meter_reading_1min f JOIN dim_charge_point c USING (charge_point_key)
        WHERE c.charge_point_id = 'CP-ES-MAD-0002'
          AND f.window_start = TIMESTAMPTZ '2026-11-03 18:02:00+00'
        """,
    )

    assert row == (2, 0, 20261103, 1802)


# --- the calendar dimensions --------------------------------------------------------------------


def test_the_date_dimension_spans_the_dates_of_both_facts(db: duckdb.DuckDBPyConnection) -> None:
    rows = db.execute(
        "SELECT date_key, date, year, quarter, month, day, iso_week, iso_day_of_week, is_weekend "
        "FROM dim_date ORDER BY date_key"
    ).fetchall()

    assert [r[0] for r in rows] == [-1, 20261101, 20261102, 20261103]
    assert rows[0][1:] == (None,) * 8
    # 2026-11-01 is a Sunday of ISO week 44; the 2nd a Monday of week 45.
    assert [tuple(map(str, r[1:])) for r in rows[1:3]] == [
        ("2026-11-01", "2026", "4", "11", "1", "44", "7", "True"),
        ("2026-11-02", "2026", "4", "11", "2", "45", "1", "False"),
    ]


def test_the_time_dimension_has_every_minute_and_the_unknown_one(
    db: duckdb.DuckDBPyConnection,
) -> None:
    assert _one(db, "SELECT count(*) FROM dim_time") == 1441
    assert _one(db, "SELECT count(*) FROM dim_time WHERE time_key >= 0") == 1440
    assert _one(
        db, "SELECT hour, minute, minute_of_day, day_part FROM dim_time WHERE time_key = 2359"
    ) == (23, 59, 1439, "noche")
    parts = dict(
        db.execute(
            "SELECT day_part, count(*) FROM dim_time WHERE time_key >= 0 GROUP BY day_part"
        ).fetchall()
    )
    assert parts == {"madrugada": 360, "mañana": 480, "tarde": 420, "noche": 180}
    bounds = dict(
        db.execute(
            "SELECT day_part, min(hour) FROM dim_time WHERE time_key >= 0 GROUP BY day_part"
        ).fetchall()
    )
    assert bounds == {"madrugada": 0, "mañana": 6, "tarde": 14, "noche": 21}


# --- rebuilds: idempotence and a broken lakehouse ----------------------------------------------


def _rows(path: Path) -> tuple[list[tuple[str, str]], list[tuple[Any, ...]]]:
    """The schema and the rows of a Parquet file, in the file's order."""
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        relation = f"read_parquet('{path}')"
        schema = [
            (n, t)
            for n, t, *_ in connection.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
        ]
        return schema, connection.execute(f"SELECT * FROM {relation}").fetchall()


def test_a_second_build_into_the_same_target_gives_the_same_marts(
    built: Build, tmp_path: Path
) -> None:
    assert built.exit_code == 0, built.output
    first = tmp_path / "first"
    shutil.copytree(built.gold, first)

    again = _gold_build(built.gold.parent.parent)

    assert again.exit_code == 0, again.output
    assert sorted(p.name for p in again.gold.iterdir()) == sorted(p.name for p in first.iterdir())
    for mart in MARTS:
        before, after = _rows(first / f"{mart}.parquet"), _rows(again.gold / f"{mart}.parquet")
        assert before[1], mart
        # Same columns, types and rows, in the same order (every mart ends in ORDER BY its key).
        assert after == before, mart


@pytest.fixture(scope="module")
def repeated_minute(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Build:
    """A build over a copy of the fixtures whose ``cp_metrics_1m`` has one minute twice.

    The copy gets a third Delta version: the row of MAD-0002 at 2026-11-03 18:02, appended again
    with the project's Spark, as the fixtures script writes the table (``ensure_table``, a no-op on
    the existing table, then an append).
    """
    root = tmp_path_factory.mktemp("repeated-minute")
    lakehouse = root / "lakehouse"
    shutil.copytree(FIXTURES, lakehouse)
    uri = str(lakehouse / CP_METRICS_1M.path)
    assert not ensure_table(spark, uri, CP_METRICS_1M)
    minute = (
        spark.read.format("delta")
        .load(uri)
        .where(
            (F.col("charge_point_id") == "CP-ES-MAD-0002")
            & (F.col("window_start") == F.lit("2026-11-03 18:02:00+00:00").cast("timestamp"))
        )
    )
    assert minute.count() == 1
    minute.write.format("delta").mode("append").save(uri)
    return _gold_build(root, "--fixtures", str(lakehouse))


def test_a_repeated_minute_fails_the_build_on_its_singular_test(repeated_minute: Build) -> None:
    statuses = repeated_minute.results()
    failed = {uid for uid, status in statuses.items() if status in {"fail", "error"}}

    # run_results.json is the proof: the singular test of the grain is among the failed nodes.
    assert repeated_minute.exit_code == 1
    assert "test.streamhouse.assert_meter_minutes_unique_per_connector" in failed
    # The fact is still written; only the tests of its grain fail.
    assert statuses["model.streamhouse.fact_meter_reading_1min"] == "success"


# --- accepted values: the contract enums, written in _marts.yml ---------------------------------


def _accepted_values() -> dict[str, list[str]]:
    """Column -> the ``accepted_values`` list of ``fact_charging_session`` in ``_marts.yml``."""
    document = yaml.safe_load(MARTS_YML.read_text())
    [model] = [m for m in document["models"] if m["name"] == "fact_charging_session"]
    found: dict[str, list[str]] = {}
    for column in model["columns"]:
        for test in column.get("data_tests", []):
            if isinstance(test, dict) and "accepted_values" in test:
                found[column["name"]] = test["accepted_values"]["arguments"]["values"]
    return found


@pytest.mark.parametrize(
    ("column", "enum"),
    [
        ("stop_reason", StopReason),
        ("payment_method", PaymentMethod),
        ("payment_status", PaymentStatus),
        ("region", Region),
    ],
)
def test_the_accepted_values_are_the_contract_enums(column: str, enum: type[StrEnum]) -> None:
    assert _accepted_values()[column] == [member.value for member in enum]
