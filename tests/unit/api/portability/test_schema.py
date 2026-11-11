"""The JSON Schema of an exported record: the columns of its type, with the contract's spellings.

Each row the fixtures hold for the holder A, written as the API's formats write it (``_as_json``:
a decimal as text with its column's scale, a time in UTC with ``Z``, a date in ISO 8601), must
validate against the schema of its type with ``jsonschema`` (Draft 2020-12); so must every row of
``charging_sessions`` against the sessions' schema, a receipt that arrived before its start
included, with its ``is_complete`` derived by DuckDB from the one definition of ``records``. A time
is UTC with a final ``Z`` in every schema (ruling R28): an offset, even ``+00:00``, does not
validate.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest
from jsonschema import Draft202012Validator

from streamhouse.api.portability.records import (
    RECORD_SPECS,
    SESSION_COLUMNS,
    SESSION_SELECT,
    RecordType,
)
from streamhouse.api.portability.schema import SCHEMA_VERSION, record_schema, sessions_schema
from streamhouse.contracts.enums import IdTagType, PaymentMethod, StopReason
from streamhouse.contracts.events import WIRE_DECIMAL_REGEX
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS

FIXTURES = Path(__file__).resolve().parents[3] / "fixtures" / "lakehouse"
HOLDERS = json.loads((FIXTURES / "holders.json").read_text(encoding="utf-8"))
HOLDER_A: str = HOLDERS["HOLDER_A"]


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duck.connect()
    connection.execute("SET TimeZone = 'UTC'")
    yield connection
    connection.close()


def _json_value(value: object) -> object:
    """A value as the formats of the API write it in JSON (task 14.3's ``to_json_value``)."""
    if isinstance(value, Decimal):
        return format(value, "f")  # the scale of the column: 12.30 stays "12.30"
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    return value


def _as_json(row: dict[str, Any]) -> dict[str, Any]:
    """A row as a client reads it from the JSON the API writes."""
    loaded: dict[str, Any] = json.loads(json.dumps({k: _json_value(v) for k, v in row.items()}))
    return loaded


def _rows(
    con: duckdb.DuckDBPyConnection,
    path: str,
    columns: Sequence[str],
    where: str = "TRUE",
    *params: object,
) -> list[dict[str, Any]]:
    names = ", ".join(columns)
    cursor = con.execute(
        f"SELECT {names} FROM delta_scan(?) WHERE {where} ORDER BY ALL",  # noqa: S608 - names of a spec
        [str(FIXTURES / path), *params],
    )
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _holder_rows(con: duckdb.DuckDBPyConnection, record_type: RecordType) -> list[dict[str, Any]]:
    spec = RECORD_SPECS[record_type]
    return _rows(con, spec.table.path, spec.columns, "driver_pseudo_id = ?", HOLDER_A)


def _sessions(
    con: duckdb.DuckDBPyConnection, where: str = "TRUE", *params: object
) -> list[dict[str, Any]]:
    """The sessions of the fixtures as the API selects them: ``is_complete`` derived by DuckDB."""
    cursor = con.execute(
        f"SELECT {', '.join(SESSION_SELECT)} FROM delta_scan(?) "  # noqa: S608 - the select list
        f"WHERE {where} ORDER BY session_id",
        [str(FIXTURES / CHARGING_SESSIONS.path), *params],
    )
    return [dict(zip(SESSION_COLUMNS, row, strict=True)) for row in cursor.fetchall()]


def _date_time_columns(schema: dict[str, Any]) -> list[str]:
    """The columns of ``schema`` that hold a time, nullable or not."""
    return [
        column
        for column, prop in schema["properties"].items()
        if any(s.get("format") == "date-time" for s in prop.get("anyOf", [prop]))
    ]


def _validator(schema: dict[str, Any]) -> Draft202012Validator:
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def _allowed(schema: dict[str, Any], column: str) -> list[str]:
    """The values of the enum a column refers to (``$ref`` to the schema's ``$defs``)."""
    prop = schema["properties"][column]
    ref = next(s["$ref"] for s in prop.get("anyOf", [prop]) if "$ref" in s)
    values: list[str] = schema["$defs"][ref.removeprefix("#/$defs/")]["enum"]
    return values


# --- one schema per record type ----------------------------------------------------------------


@pytest.mark.parametrize("record_type", list(RecordType))
def test_the_properties_are_exactly_the_columns_of_the_type(record_type: RecordType) -> None:
    schema = record_schema(record_type)
    columns = list(RECORD_SPECS[record_type].columns)

    assert list(schema["properties"]) == columns
    assert schema["required"] == columns
    assert schema["additionalProperties"] is False
    assert schema["type"] == "object"


@pytest.mark.parametrize("record_type", list(RecordType))
def test_a_schema_names_its_dialect_and_its_versioned_id(record_type: RecordType) -> None:
    schema = record_schema(record_type)

    assert SCHEMA_VERSION == "1"
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert schema["$id"] == f"https://streamhouse.jasato.com/schemas/export/{record_type}.v1.json"
    Draft202012Validator.check_schema(schema)


@pytest.mark.parametrize("record_type", list(RecordType))
def test_every_row_of_the_holder_validates(
    con: duckdb.DuckDBPyConnection, record_type: RecordType
) -> None:
    validator = _validator(record_schema(record_type))
    rows = _holder_rows(con, record_type)

    assert rows, record_type
    for row in rows:
        validator.validate(_as_json(row))


def test_a_payment_method_outside_the_contract_does_not_validate(
    con: duckdb.DuckDBPyConnection,
) -> None:
    schema = record_schema(RecordType.payment_receipts)
    validator = _validator(schema)
    receipt = _as_json(_holder_rows(con, RecordType.payment_receipts)[0])

    assert _allowed(schema, "payment_method") == [m.value for m in PaymentMethod]
    assert validator.is_valid(receipt)
    assert not validator.is_valid({**receipt, "payment_method": "CASH"})


def test_the_enums_are_the_contracts() -> None:
    started = record_schema(RecordType.session_started)
    ended = record_schema(RecordType.session_ended)

    assert _allowed(started, "id_tag_type") == [t.value for t in IdTagType]
    assert _allowed(ended, "stop_reason") == [r.value for r in StopReason]
    assert record_schema(RecordType.meter_values)["properties"]["event_type"]["const"] == (
        "MeterValues"
    )


def test_an_amount_is_text_with_the_contracts_pattern(con: duckdb.DuckDBPyConnection) -> None:
    schema = record_schema(RecordType.payment_receipts)
    validator = _validator(schema)
    receipt = _as_json(_holder_rows(con, RecordType.payment_receipts)[0])

    assert schema["properties"]["price_total"] == {
        "type": "string",
        "pattern": f"^{WIRE_DECIMAL_REGEX}$",
    }
    assert isinstance(receipt["price_total"], str)
    assert not validator.is_valid({**receipt, "price_total": float(receipt["price_total"])})
    assert not validator.is_valid({**receipt, "price_total": "-1.00"})


def test_a_time_is_a_utc_date_time_with_a_final_z(con: duckdb.DuckDBPyConnection) -> None:
    schema = record_schema(RecordType.meter_values)
    validator = _validator(schema)
    reading = _as_json(_holder_rows(con, RecordType.meter_values)[0])

    assert schema["properties"]["event_time"]["type"] == "string"
    assert schema["properties"]["event_time"]["format"] == "date-time"
    assert schema["properties"]["event_date"]["format"] == "date"
    assert reading["event_time"].endswith("Z")
    assert validator.is_valid({**reading, "event_time": "2026-11-02T23:58:00.123456Z"})
    assert validator.is_valid({**reading, "event_time": "2026-11-02T23:58:00.1Z"})
    for wrong in (
        "2026-11-02T23:58:00+00:00",
        "2026-11-02T23:58:00.123456+05:00",
        "2026-11-02T23:58:00",
        "2026-11-02 23:58:00Z",
        "2026-11-02T23:58Z",
    ):
        assert not validator.is_valid({**reading, "event_time": wrong}), wrong
    assert not validator.is_valid({**reading, "event_date": "02/11/2026"})


def _schemas_and_rows(con: duckdb.DuckDBPyConnection) -> list[tuple[str, dict[str, Any], Any]]:
    rows = [(str(t), record_schema(t), _as_json(_holder_rows(con, t)[0])) for t in RecordType]
    [session] = _sessions(con, "session_id = ?", HOLDERS["sessions"][HOLDER_A][0])
    return [*rows, ("sessions", sessions_schema(), _as_json(session))]


def test_no_time_of_any_schema_takes_an_offset(con: duckdb.DuckDBPyConnection) -> None:
    for name, schema, row in _schemas_and_rows(con):
        validator = _validator(schema)
        columns = _date_time_columns(schema)

        assert columns, name
        assert validator.is_valid(row), name
        for column in columns:
            utc = row[column].removesuffix("Z")
            assert validator.is_valid({**row, column: f"{utc}.123456Z"}), (name, column)
            for offset in ("+00:00", "+05:00"):
                assert not validator.is_valid({**row, column: utc + offset}), (name, column)


def test_null_only_where_the_contract_allows_it(con: duckdb.DuckDBPyConnection) -> None:
    validator = _validator(record_schema(RecordType.meter_values))
    reading = _as_json(_holder_rows(con, RecordType.meter_values)[0])

    for column in ("session_id", "soc_pct", "temperature_c"):
        assert validator.is_valid({**reading, column: None}), column
    for column in ("event_id", "event_time", "region", "connector_id", "event_date", "meter_wh"):
        assert not validator.is_valid({**reading, column: None}), column


def test_a_column_more_or_less_does_not_validate(con: duckdb.DuckDBPyConnection) -> None:
    validator = _validator(record_schema(RecordType.session_ended))
    ended = _as_json(_holder_rows(con, RecordType.session_ended)[0])
    missing = {k: v for k, v in ended.items() if k != "stop_reason"}

    assert validator.is_valid(ended)
    assert not validator.is_valid({**ended, "ingested_at": ended["event_time"]})
    assert not validator.is_valid(missing)


# --- the sessions ------------------------------------------------------------------------------


def test_the_sessions_schema_has_the_session_columns() -> None:
    schema = sessions_schema()

    assert list(schema["properties"]) == list(SESSION_COLUMNS)
    assert schema["required"] == list(SESSION_COLUMNS)
    assert schema["additionalProperties"] is False
    assert schema["$id"] == "https://streamhouse.jasato.com/schemas/export/sessions.v1.json"
    Draft202012Validator.check_schema(schema)


def test_every_session_of_the_fixtures_validates(con: duckdb.DuckDBPyConnection) -> None:
    validator = _validator(sessions_schema())
    rows = _sessions(con)

    assert any(row["started_at"] is None for row in rows)  # the receipt that came first
    assert {row["is_complete"] for row in rows} == {True, False}
    for row in rows:
        validator.validate(_as_json(row))


def test_is_complete_is_a_boolean_never_null(con: duckdb.DuckDBPyConnection) -> None:
    schema = sessions_schema()
    validator = _validator(schema)
    [session] = _sessions(con, "session_id = ?", HOLDERS["sessions"][HOLDER_A][0])
    row = _as_json(session)

    assert schema["properties"]["is_complete"]["type"] == "boolean"
    assert row["is_complete"] is True
    assert validator.is_valid({**row, "is_complete": False})
    for wrong in (None, "true", 1, 0):
        assert not validator.is_valid({**row, "is_complete": wrong}), wrong


def test_a_session_may_lack_what_its_events_bring_but_not_its_key(
    con: duckdb.DuckDBPyConnection,
) -> None:
    schema = sessions_schema()
    validator = _validator(schema)
    [session] = _sessions(con, "session_id = ?", HOLDERS["sessions"][HOLDER_A][0])
    row = _as_json(session)

    assert validator.is_valid(row)
    for column in ("started_at", "start_date", "ended_at", "receipt_id", "site_id", "price_total"):
        assert validator.is_valid({**row, column: None}), column
    for column in (
        "session_id",
        "charge_point_id",
        "connector_id",
        "region",
        "driver_pseudo_id",
        "updated_at",
        "is_complete",
    ):
        assert not validator.is_valid({**row, column: None}), column
    assert _allowed(schema, "payment_status") == ["CAPTURED", "FAILED", "REFUNDED"]
    assert not validator.is_valid({**row, "payment_method": "CASH"})
