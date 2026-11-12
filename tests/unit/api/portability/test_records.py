"""The catalogue of a holder's records: which Silver tables are their data, and which columns.

The perimeter is ADR-0012's: the four Silver tables of events that carry a driver, every column of
each but the Kafka coordinates and the pipeline's own times, and the sessions with every column of
``charging_sessions`` plus ``is_complete``. The tables of the charge point alone
(status notifications, heartbeats) are not a holder's data.
"""

from __future__ import annotations

import itertools

import duckdb
import pytest

from streamhouse.api.portability.records import (
    EXCLUDED_COLUMNS,
    GRANT_SCOPES,
    RECORD_SPECS,
    SESSION_COLUMNS,
    SESSION_DERIVED_COLUMNS,
    SESSION_SELECT,
    SESSION_STORED_COLUMNS,
    RecordType,
)
from streamhouse.contracts.enums import EventType
from streamhouse.lakehouse.specs import (
    CHARGING_SESSIONS,
    SILVER_BY_TYPE,
    SILVER_HEARTBEATS,
    SILVER_STATUS_NOTIFICATIONS,
    TableSpec,
)


def _ddl_names(spec: TableSpec) -> list[str]:
    """The column names of a flat DDL: no type of these tables has a space after a comma."""
    return [column.split()[0] for column in spec.schema_ddl.split(", ")]


def test_the_record_types_are_the_four_silver_tables_with_a_driver() -> None:
    assert [str(t) for t in RecordType] == [
        "meter_values",
        "session_started",
        "session_ended",
        "payment_receipts",
    ]
    assert set(RECORD_SPECS) == set(RecordType)
    for record_type, spec in RECORD_SPECS.items():
        assert spec.table is SILVER_BY_TYPE[spec.event_type], record_type
        assert spec.table.path == f"silver/{record_type}", record_type
        assert "driver_pseudo_id" in spec.columns, record_type


def test_the_tables_of_the_charge_point_alone_are_not_record_types() -> None:
    values = {str(t) for t in RecordType}
    tables = {spec.table.path for spec in RECORD_SPECS.values()}
    event_types = {spec.event_type for spec in RECORD_SPECS.values()}

    assert values.isdisjoint({"status_notifications", "heartbeats"})
    assert tables.isdisjoint({SILVER_STATUS_NOTIFICATIONS.path, SILVER_HEARTBEATS.path})
    assert event_types.isdisjoint({EventType.StatusNotification, EventType.Heartbeat})


@pytest.mark.parametrize("record_type", list(RecordType))
def test_the_columns_are_the_tables_but_the_kafka_coordinates_and_pipeline_times(
    record_type: RecordType,
) -> None:
    spec = RECORD_SPECS[record_type]
    table = _ddl_names(spec.table)

    assert set(spec.columns) <= set(table)
    assert set(spec.columns).isdisjoint(EXCLUDED_COLUMNS)
    assert list(spec.columns) == [name for name in table if name not in EXCLUDED_COLUMNS]
    assert set(EXCLUDED_COLUMNS) <= set(table)


def test_the_excluded_columns_are_the_coordinates_and_the_times_of_the_pipeline() -> None:
    assert EXCLUDED_COLUMNS == (
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "ingested_at",
        "processed_at",
        "produced_at",
    )


def test_a_meter_reading_exposes_its_envelope_and_payload() -> None:
    assert RECORD_SPECS[RecordType.meter_values].columns == (
        "event_id",
        "event_type",
        "schema_version",
        "event_time",
        "charge_point_id",
        "region",
        "connector_id",
        "event_date",
        "session_id",
        "driver_pseudo_id",
        "meter_wh",
        "power_w",
        "voltage_v",
        "current_a",
        "soc_pct",
        "temperature_c",
    )


def test_a_session_start_exposes_the_pseudonym_and_its_pepper_version() -> None:
    columns = RECORD_SPECS[RecordType.session_started].columns

    assert {"driver_pseudo_id", "pepper_version"} <= set(columns)


def test_a_session_is_every_column_of_charging_sessions_and_is_complete() -> None:
    assert list(SESSION_STORED_COLUMNS) == _ddl_names(CHARGING_SESSIONS)
    assert list(SESSION_DERIVED_COLUMNS) == ["is_complete"]
    assert list(SESSION_COLUMNS) == [*SESSION_STORED_COLUMNS, "is_complete"]
    assert set(SESSION_STORED_COLUMNS).isdisjoint(SESSION_DERIVED_COLUMNS)


def test_the_select_list_has_one_item_per_column_and_derives_is_complete() -> None:
    assert len(SESSION_SELECT) == len(SESSION_COLUMNS)
    assert SESSION_SELECT[: len(SESSION_STORED_COLUMNS)] == SESSION_STORED_COLUMNS
    assert SESSION_SELECT[-1] == f"({SESSION_DERIVED_COLUMNS['is_complete']}) AS is_complete"


def test_a_session_is_complete_only_when_its_three_events_have_arrived() -> None:
    # A complete session, one without its end, one without its receipt and one whose end and
    # receipt arrived but not its start: ``started_at`` is filled in from the end event's copy, so
    # only ``meter_start_wh``, which just the start event brings, says the start arrived.
    con = duckdb.connect()
    try:
        con.execute(
            "CREATE TABLE charging_sessions ("
            "session_id VARCHAR, started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, "
            "receipt_id VARCHAR, meter_start_wh BIGINT)"
        )
        con.execute(
            "INSERT INTO charging_sessions VALUES "
            "('complete', TIMESTAMPTZ '2026-11-02 10:00:00+00', "
            "TIMESTAMPTZ '2026-11-02 10:19:30+00', 'r', 1000), "
            "('no_end', TIMESTAMPTZ '2026-11-02 10:00:00+00', NULL, NULL, 1000), "
            "('no_receipt', TIMESTAMPTZ '2026-11-02 10:00:00+00', "
            "TIMESTAMPTZ '2026-11-02 10:19:30+00', NULL, 1000), "
            "('no_start_event', TIMESTAMPTZ '2026-11-02 10:00:00+00', "
            "TIMESTAMPTZ '2026-11-02 10:19:30+00', 'r', NULL)"
        )
        values = dict(
            con.execute(
                f"SELECT session_id, {SESSION_DERIVED_COLUMNS['is_complete']} "  # noqa: S608
                "FROM charging_sessions"
            ).fetchall()
        )
    finally:
        con.close()

    assert values == {
        "complete": True,
        "no_end": False,
        "no_receipt": False,
        "no_start_event": False,
    }


def test_is_complete_is_never_null_whatever_columns_are_missing() -> None:
    # Every combination of the four columns present or NULL, through DuckDB as the API runs it.
    cases = list(itertools.product([True, False], repeat=4))
    rows = ", ".join(
        "({}, {}, {}, {}, {})".format(
            number,
            "TIMESTAMPTZ '2026-11-02 10:00:00+00'" if started else "NULL",
            "TIMESTAMPTZ '2026-11-02 10:19:30+00'" if ended else "NULL",
            "'r'" if receipt else "NULL",
            "1000" if meter else "NULL",
        )
        for number, (started, ended, receipt, meter) in enumerate(cases)
    )
    con = duckdb.connect()
    try:
        values = con.execute(
            f"SELECT {SESSION_DERIVED_COLUMNS['is_complete']} "  # noqa: S608 - fixed literals
            "FROM (VALUES "
            f"{rows}) AS s(number, started_at, ended_at, receipt_id, meter_start_wh) "
            "ORDER BY number"
        ).fetchall()
    finally:
        con.close()

    assert [value for (value,) in values] == [all(case) for case in cases]


def test_a_grant_covers_the_record_types_and_the_sessions() -> None:
    assert GRANT_SCOPES == (
        "meter_values",
        "session_started",
        "session_ended",
        "payment_receipts",
        "sessions",
    )
