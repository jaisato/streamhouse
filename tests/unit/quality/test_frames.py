"""``load_layer`` over the versioned fixtures: partitions, the sample and the table profiles.

The fixtures hold three UTC days, 2026-11-01 to 2026-11-03 (``tests/fixtures/lakehouse/README.md``);
the tests use 2026-11-02. Gold comes from one real ``gold build --target ci``, built once for the
session by the ``gold`` fixture of ``conftest.py``.
"""

# The SQL here interpolates only fixture paths and dates.
# ruff: noqa: S608

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pandas as pd
import pytest
import yaml
from pandas.testing import assert_frame_equal

from streamhouse.lakehouse import duck
from streamhouse.quality import frames
from streamhouse.quality.frames import load_layer
from tests.unit.quality.conftest import Gold

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"
MARTS_YML = ROOT / "dbt" / "models" / "marts" / "_marts.yml"
DAY = date(2026, 11, 2)
PROFILE = frames.PROFILE_SUFFIX
#: The ``receipt_first`` session (fixtures README): a receipt, no start yet, updated on 2026-11-03.
RECEIPT_FIRST = "01a19cc6-3d80-7000-8000-5e5500000014"
RECEIPT_FIRST_UPDATED = date(2026, 11, 3)
SUITES_BY_LAYER = {
    "bronze": {"bronze_events"},
    "silver": {"silver_meter_values", "silver_payment_receipts", "silver_quarantine"},
    "aggregates": {"aggregates_cp_metrics_1m", "aggregates_charging_sessions"},
}


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duck.connect()
    yield connection
    connection.close()


def _load(
    con: duckdb.DuckDBPyConnection, layer: frames.Layer, day: date = DAY
) -> dict[str, pd.DataFrame]:
    return load_layer(con, layer, lakehouse_uri=str(FIXTURES), gold_root="/absent/gold", day=day)


# --- partitions and frame names -------------------------------------------------------------------


@pytest.mark.parametrize("layer", ["bronze", "silver", "aggregates"])
def test_a_layer_gives_a_frame_and_a_profile_per_suite(
    con: duckdb.DuckDBPyConnection, layer: frames.Layer
) -> None:
    loaded = _load(con, layer)
    assert set(loaded) == SUITES_BY_LAYER[layer] | {f"{s}{PROFILE}" for s in SUITES_BY_LAYER[layer]}


@pytest.mark.parametrize(
    ("layer", "suite", "column", "rows"),
    [
        ("bronze", "bronze_events", "ingest_date", 230),
        ("silver", "silver_meter_values", "event_date", 197),
        ("silver", "silver_quarantine", "ingest_date", 1),
        ("aggregates", "aggregates_cp_metrics_1m", "event_date", 103),
        ("aggregates", "aggregates_charging_sessions", "start_date", 11),
    ],
)
def test_only_the_partition_of_the_day_is_loaded(
    con: duckdb.DuckDBPyConnection, layer: frames.Layer, suite: str, column: str, rows: int
) -> None:
    frame = _load(con, layer)[suite]
    assert len(frame) == rows
    assert frame[column].dt.date.unique().tolist() == [DAY]


def test_a_day_without_data_gives_empty_frames_and_zero_profiles(
    con: duckdb.DuckDBPyConnection,
) -> None:
    loaded = _load(con, "silver", date(2026, 10, 1))
    assert loaded["silver_meter_values"].empty
    assert "event_id" in loaded["silver_meter_values"].columns
    profile = loaded[f"silver_meter_values{PROFILE}"]
    assert profile.to_dict("records") == [{"rows": 0, "duplicate_keys": 0}]


def test_the_timestamps_are_utc_instants(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("SET TimeZone = 'Asia/Tokyo'")  # load_layer has to put the session back on UTC
    frame = _load(con, "silver")["silver_meter_values"]
    assert str(frame["event_time"].dt.tz) == "UTC"
    first = frame.sort_values("event_time")["event_time"].iloc[0].to_pydatetime()
    assert first == datetime(2026, 11, 2, 0, 0, tzinfo=UTC)


def test_the_raw_payload_of_the_records_is_not_loaded(con: duckdb.DuckDBPyConnection) -> None:
    columns = set(_load(con, "bronze")["bronze_events"].columns)
    assert not columns & {"value", "headers"}
    assert {"topic", "partition", "offset", "ingest_date"} <= columns


# --- the sample and the profile -------------------------------------------------------------------


def test_the_sample_respects_its_size_and_repeats_while_the_profile_counts_the_whole_partition(
    con: duckdb.DuckDBPyConnection,
) -> None:
    first = load_layer(
        con,
        "silver",
        lakehouse_uri=str(FIXTURES),
        gold_root="/absent/gold",
        day=DAY,
        sample_size=10,
    )
    second = load_layer(
        con,
        "silver",
        lakehouse_uri=str(FIXTURES),
        gold_root="/absent/gold",
        day=DAY,
        sample_size=10,
    )
    assert len(first["silver_meter_values"]) == 10
    assert_frame_equal(first["silver_meter_values"], second["silver_meter_values"])
    assert first["silver_meter_values"]["event_id"].is_monotonic_increasing
    assert first[f"silver_meter_values{PROFILE}"]["rows"].item() == 197


def test_a_key_seen_three_times_counts_as_one_duplicate_key(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    lakehouse = tmp_path / "lakehouse"
    shutil.copytree(FIXTURES, lakehouse)
    _append_copies_of_the_first_event(
        con, lakehouse / "silver" / "meter_values", DAY, copies=2, version=2
    )
    loaded = load_layer(
        con, "silver", lakehouse_uri=str(lakehouse), gold_root="/absent/gold", day=DAY
    )
    profile = loaded[f"silver_meter_values{PROFILE}"]
    assert profile.to_dict("records") == [{"rows": 199, "duplicate_keys": 1}]
    assert loaded[f"silver_payment_receipts{PROFILE}"]["duplicate_keys"].item() == 0
    assert loaded[f"silver_quarantine{PROFILE}"]["duplicate_keys"].item() == 0


def test_rows_without_a_key_are_not_duplicates(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    lakehouse = tmp_path / "lakehouse"
    shutil.copytree(FIXTURES, lakehouse)
    _append_copies_of_the_first_event(
        con, lakehouse / "silver" / "meter_values", DAY, copies=2, version=2, event_id="NULL"
    )
    loaded = load_layer(
        con, "silver", lakehouse_uri=str(lakehouse), gold_root="/absent/gold", day=DAY
    )
    profile = loaded[f"silver_meter_values{PROFILE}"]
    assert profile.to_dict("records") == [{"rows": 199, "duplicate_keys": 0}]


def test_the_bronze_profile_counts_the_quarantined_records_of_the_day(
    con: duckdb.DuckDBPyConnection,
) -> None:
    profile = _load(con, "bronze")[f"bronze_events{PROFILE}"]
    assert profile.to_dict("records") == [{"rows": 230, "duplicate_keys": 0, "quarantine_rows": 1}]
    clean_day = _load(con, "bronze", date(2026, 11, 3))[f"bronze_events{PROFILE}"]
    assert clean_day["quarantine_rows"].item() == 0


def test_the_quarantine_profile_has_the_rate_over_the_bronze_records_of_the_day(
    con: duckdb.DuckDBPyConnection,
) -> None:
    profile = _load(con, "silver")[f"silver_quarantine{PROFILE}"]
    assert profile.to_dict("records") == [
        {
            "rows": 1,
            "duplicate_keys": 0,
            "quarantine_rows": 1,
            "bronze_rows": 230,
            "quarantine_rate": pytest.approx(1 / 230),
        }
    ]


def test_the_quarantine_rate_is_zero_when_the_day_has_no_bronze_records(
    con: duckdb.DuckDBPyConnection,
) -> None:
    profile = _load(con, "silver", date(2026, 10, 1))[f"silver_quarantine{PROFILE}"]
    assert profile.to_dict("records") == [
        {
            "rows": 0,
            "duplicate_keys": 0,
            "quarantine_rows": 0,
            "bronze_rows": 0,
            "quarantine_rate": 0.0,
        }
    ]


# --- sessions whose start has not arrived ---------------------------------------------------------


def test_a_session_without_start_is_loaded_on_the_day_it_was_last_updated(
    con: duckdb.DuckDBPyConnection,
) -> None:
    for day in (date(2026, 11, 1), DAY):
        loaded = _load(con, "aggregates", day)
        assert RECEIPT_FIRST not in set(loaded["aggregates_charging_sessions"]["session_id"])
    loaded = _load(con, "aggregates", RECEIPT_FIRST_UPDATED)
    sessions = loaded["aggregates_charging_sessions"]
    pending = sessions[sessions["session_id"] == RECEIPT_FIRST]
    assert len(pending) == 1
    assert pending["start_date"].isna().all()
    assert pending["started_at"].isna().all()
    profile = loaded[f"aggregates_charging_sessions{PROFILE}"]
    assert profile.to_dict("records") == [{"rows": len(sessions), "duplicate_keys": 0}]
    assert sessions["started_at"].notna().sum() == len(sessions) - 1


def test_a_session_updated_late_is_loaded_with_its_start_day_not_twice(
    con: duckdb.DuckDBPyConnection,
) -> None:
    """``late_completion`` starts and is updated on 2026-11-03: the start date is what loads it."""
    sessions = _load(con, "aggregates", RECEIPT_FIRST_UPDATED)["aggregates_charging_sessions"]
    assert sessions["session_id"].is_unique
    assert sessions["start_date"].dropna().dt.date.unique().tolist() == [RECEIPT_FIRST_UPDATED]


def test_gold_loads_a_session_without_start_on_the_day_it_was_last_updated(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    assert gold.exit_code == 0, gold.output
    for day in (date(2026, 11, 1), DAY):
        facts = load_layer(con, "gold", lakehouse_uri="/absent", gold_root=str(gold.root), day=day)[
            "gold_fact_charging_session"
        ]
        assert RECEIPT_FIRST not in set(facts["session_id"])
    loaded = load_layer(
        con, "gold", lakehouse_uri="/absent", gold_root=str(gold.root), day=RECEIPT_FIRST_UPDATED
    )
    facts = loaded["gold_fact_charging_session"]
    pending = facts[facts["session_id"] == RECEIPT_FIRST]
    assert pending["start_date_key"].tolist() == [-1]
    assert set(facts["start_date_key"]) == {20261103, -1}
    assert loaded[f"gold_fact_charging_session{PROFILE}"]["rows"].item() == len(facts)
    # The meter readings are partitioned by their own minute: no such rule there.
    readings = loaded["gold_fact_meter_reading_1min"]
    assert set(readings["date_key"]) == {20261103}


def _append_copies_of_the_first_event(
    con: duckdb.DuckDBPyConnection,
    table: Path,
    day: date,
    *,
    copies: int,
    version: int,
    event_id: str = "event_id",
) -> None:
    """Commit ``copies`` more rows repeating the day's first row (no Spark needed).

    ``event_id`` is the SQL for the copies' key: the row's own ``event_id`` by default.
    """
    partition = table / f"event_date={day.isoformat()}"
    part = partition / "part-copies.parquet"
    # The partition column does not go in the file: Delta keeps it in the commit.
    con.execute(
        f"COPY (SELECT * EXCLUDE (event_date) REPLACE ({event_id} AS event_id) "
        f"FROM delta_scan('{table}') "
        f"WHERE event_date = DATE '{day.isoformat()}' ORDER BY event_id LIMIT 1) "
        f"TO '{part}' (FORMAT PARQUET)"
    )
    commits = [
        {
            "add": {
                "path": f"event_date={day.isoformat()}/{part.stem}-{n}.parquet",
                "partitionValues": {"event_date": day.isoformat()},
                "size": part.stat().st_size,
                "modificationTime": 1794138539700,
                "dataChange": True,
            }
        }
        for n in range(copies)
    ]
    for n in range(copies):
        shutil.copy(part, partition / f"{part.stem}-{n}.parquet")
    part.unlink()
    log = table / "_delta_log" / f"{version:020d}.json"
    log.write_text("".join(json.dumps(commit) + "\n" for commit in commits))


# --- Gold ----------------------------------------------------------------------------------


def _load_gold(
    con: duckdb.DuckDBPyConnection, gold: Gold, **options: int
) -> dict[str, pd.DataFrame]:
    assert gold.exit_code == 0, gold.output
    return load_layer(
        con, "gold", lakehouse_uri="/absent/lakehouse", gold_root=str(gold.root), day=DAY, **options
    )


def _contract_columns(model: str) -> list[str]:
    """The columns ``_marts.yml``, the contract of Gold, declares for ``model``.

    A subset of what the marts hold: they also carry undocumented columns (``connector_id``,
    the ``started_at``/``window_start`` instants...), which the frame keeps.
    """
    models = yaml.safe_load(MARTS_YML.read_text())["models"]
    return next([c["name"] for c in m["columns"]] for m in models if m["name"] == model)


@pytest.mark.parametrize(
    ("suite", "model", "partition"),
    [
        ("gold_fact_charging_session", "fact_charging_session", "start_date_key"),
        ("gold_fact_meter_reading_1min", "fact_meter_reading_1min", "date_key"),
    ],
)
def test_gold_loads_whole_day_partitions_with_the_contract_columns(
    con: duckdb.DuckDBPyConnection, gold: Gold, suite: str, model: str, partition: str
) -> None:
    loaded = _load_gold(con, gold)
    frame = loaded[suite]
    assert set(_contract_columns(model)) <= set(frame.columns)
    assert set(frame[partition]) == {20261102}
    assert loaded[f"{suite}{PROFILE}"].to_dict("records") == [
        {"rows": len(frame), "duplicate_keys": 0}
    ]
    assert not frame.empty


def test_gold_is_validated_whole_whatever_the_sample_size(
    con: duckdb.DuckDBPyConnection, gold: Gold
) -> None:
    whole = _load_gold(con, gold)
    sampled = _load_gold(con, gold, sample_size=1)
    assert len(whole["gold_fact_meter_reading_1min"]) > 1
    assert_frame_equal(
        whole["gold_fact_meter_reading_1min"], sampled["gold_fact_meter_reading_1min"]
    )


def test_each_layer_reads_only_its_own_location(con: duckdb.DuckDBPyConnection, gold: Gold) -> None:
    assert gold.exit_code == 0, gold.output
    silver = load_layer(
        con, "silver", lakehouse_uri=str(FIXTURES), gold_root="/absent/gold", day=DAY
    )
    golden = load_layer(
        con, "gold", lakehouse_uri="/absent/lakehouse", gold_root=str(gold.root), day=DAY
    )
    assert len(silver["silver_meter_values"]) == 197
    assert not golden["gold_fact_charging_session"].empty


# --- the DuckDB session ------------------------------------------------------------------------


def test_the_session_is_set_for_the_validation_memory_and_time_zone(
    con: duckdb.DuckDBPyConnection,
) -> None:
    _load(con, "bronze")
    assert con.execute(
        "SELECT current_setting('TimeZone'), current_setting('memory_limit'), "
        "current_setting('temp_directory')"
    ).fetchone() == ("UTC", "953.6 MiB", frames.TEMP_DIRECTORY)


def test_a_session_that_has_already_spilled_to_disk_can_load_another_layer(
    con: duckdb.DuckDBPyConnection,
) -> None:
    """DuckDB refuses to set ``temp_directory`` again once it has been used, even to its value."""
    con.execute(f"SET temp_directory = '{frames.TEMP_DIRECTORY}'")
    con.execute("SET memory_limit = '100MB'")
    con.execute("SET threads = 1")  # the single sort is what fills the limit and spills
    con.execute(
        "SELECT sum(a), max(length(b)) FROM (SELECT range AS a, repeat('x', 200) AS b "
        "FROM range(1000000) ORDER BY b, a DESC LIMIT 950000)"
    )
    with pytest.raises(duckdb.NotImplementedException, match="temporary directory"):
        con.execute(f"SET temp_directory = '{frames.TEMP_DIRECTORY}'")
    assert len(_load(con, "aggregates")["aggregates_cp_metrics_1m"]) == 103


# --- unreadable sources --------------------------------------------------------------------------


def test_a_missing_delta_table_is_an_unreadable_source_that_names_the_table(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    lakehouse = tmp_path / "lakehouse"
    shutil.copytree(FIXTURES, lakehouse)
    shutil.rmtree(lakehouse / "silver" / "payment_receipts")

    with pytest.raises(frames.SourceUnreadable) as caught:
        load_layer(con, "silver", lakehouse_uri=str(lakehouse), gold_root="/absent", day=DAY)

    assert caught.value.table == "silver_payment_receipts"
    assert caught.value.uri == str(lakehouse / "silver" / "payment_receipts")
    assert caught.value.cause == "IOException"
    assert str(caught.value) == (
        f"silver_payment_receipts could not be read at {lakehouse / 'silver' / 'payment_receipts'} "
        "(IOException)"
    )


def test_missing_marts_are_an_unreadable_source(con: duckdb.DuckDBPyConnection) -> None:
    with pytest.raises(frames.SourceUnreadable) as caught:
        load_layer(con, "gold", lakehouse_uri="/absent", gold_root="/absent/gold", day=DAY)

    assert caught.value.table == "gold_fact_charging_session"


@pytest.mark.parametrize(
    ("missing", "named"),
    [("quarantine", "silver_quarantine"), ("events", "bronze_events")],
)
def test_the_table_that_fails_is_named_even_when_it_is_read_for_another(
    con: duckdb.DuckDBPyConnection, tmp_path: Path, missing: str, named: str
) -> None:
    # The Bronze profile counts the quarantine, and the quarantine's the Bronze records.
    lakehouse = tmp_path / "lakehouse"
    shutil.copytree(FIXTURES, lakehouse)
    shutil.rmtree(lakehouse / ("silver" if missing == "quarantine" else "bronze") / missing)
    layer: frames.Layer = "bronze" if missing == "quarantine" else "silver"

    with pytest.raises(frames.SourceUnreadable) as caught:
        load_layer(con, layer, lakehouse_uri=str(lakehouse), gold_root="/absent", day=DAY)

    assert caught.value.table == named
