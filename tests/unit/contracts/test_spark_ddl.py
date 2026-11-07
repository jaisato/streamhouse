"""Spark DDL of the wire format: the schema string that ``from_json`` needs to read an event.

These tests pin the exact strings without Spark. That Spark parses them, and that ``from_json``
reads the six event types with ``payload_ddl``, is checked by the Silver tests
(``tests/unit/streaming/silver/test_tables.py``, with the ``streaming`` extra).
"""

from __future__ import annotations

import re
from decimal import Decimal
from enum import IntEnum, StrEnum
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

import pytest
from pydantic import AwareDatetime, BaseModel, Field

from streamhouse.contracts import EVENT_MODELS, BaseEvent, EventType, payload_ddl, wire_ddl

#: The first seven columns, which every event type shares. A Heartbeat has no connector, but its
#: ``connector_id`` stays a ``BIGINT`` (always null) so that these columns are the same everywhere.
ENVELOPE = (
    "event_id STRING, event_type STRING, schema_version STRING, event_time STRING, "
    "produced_at STRING, charge_point_id STRING, connector_id BIGINT"
)

PAYLOADS = {
    EventType.MeterValues: (
        "session_id: STRING, driver_pseudo_id: STRING, meter_wh: BIGINT, power_w: DOUBLE, "
        "voltage_v: DOUBLE, current_a: DOUBLE, soc_pct: DOUBLE, temperature_c: DOUBLE"
    ),
    EventType.StatusNotification: "status: STRING, error_code: STRING, info: STRING",
    EventType.Heartbeat: "firmware_version: STRING, uptime_s: BIGINT, signal_dbm: BIGINT",
    EventType.SessionStarted: (
        "session_id: STRING, driver_pseudo_id: STRING, pepper_version: BIGINT, "
        "id_tag_type: STRING, meter_start_wh: BIGINT, tariff_id: STRING"
    ),
    EventType.SessionEnded: (
        "session_id: STRING, driver_pseudo_id: STRING, meter_stop_wh: BIGINT, "
        "stop_reason: STRING, started_at: STRING"
    ),
    EventType.PaymentReceipt: (
        "receipt_id: STRING, session_id: STRING, driver_pseudo_id: STRING, energy_kwh: STRING, "
        "tariff_id: STRING, price_energy: STRING, price_time: STRING, price_total: STRING, "
        "currency: STRING, vat_rate: STRING, payment_method: STRING, status: STRING"
    ),
}


def test_wire_ddl_meter_values() -> None:
    assert wire_ddl(EVENT_MODELS[EventType.MeterValues]) == (
        "event_id STRING, event_type STRING, schema_version STRING, event_time STRING, "
        "produced_at STRING, charge_point_id STRING, connector_id BIGINT, "
        "payload STRUCT<session_id: STRING, driver_pseudo_id: STRING, meter_wh: BIGINT, "
        "power_w: DOUBLE, voltage_v: DOUBLE, current_a: DOUBLE, soc_pct: DOUBLE, "
        "temperature_c: DOUBLE>"
    )


@pytest.mark.parametrize("event_type", list(EventType))
def test_wire_ddl_of_each_event_type(event_type: EventType) -> None:
    expected = f"{ENVELOPE}, payload STRUCT<{PAYLOADS[event_type]}>"

    assert wire_ddl(EVENT_MODELS[event_type]) == expected


@pytest.mark.parametrize("event_type", list(EventType))
def test_wire_ddl_covers_every_payload_field(event_type: EventType) -> None:
    model = EVENT_MODELS[event_type]
    payload_model = model.model_fields["payload"].annotation
    assert payload_model is not None

    envelope, separator, struct = wire_ddl(model).partition(", payload STRUCT<")

    # The columns are the fields of the event, in order, then the members of the payload, in order.
    assert separator
    assert [column.split()[0] for column in envelope.split(", ")] == [
        name for name in model.model_fields if name != "payload"
    ]
    assert struct.endswith(">")
    assert [member.split(":")[0] for member in struct.removesuffix(">").split(", ")] == list(
        payload_model.model_fields
    )


def test_the_envelope_columns_are_the_same_in_every_event_type() -> None:
    envelopes = {
        wire_ddl(model).partition(", payload STRUCT<")[0] for model in EVENT_MODELS.values()
    }

    assert envelopes == {ENVELOPE}


@pytest.mark.parametrize("event_type", list(EventType))
def test_the_ddl_is_a_flat_list_of_columns_and_one_struct(event_type: EventType) -> None:
    ddl = wire_ddl(EVENT_MODELS[event_type])

    assert re.fullmatch(r"[a-z_]+ [A-Z]+(, [a-z_]+ [A-Z]+)*, payload STRUCT<[^<>]+>", ddl)
    assert "NOT NULL" not in ddl  # every column accepts null


# --- how each kind of field is mapped --------------------------------------------------------


class _Color(StrEnum):
    RED = "red"


class _Level(IntEnum):
    LOW = 1


class _Inner(BaseModel):
    count: Annotated[int, Field(ge=0, le=100)]
    names: str


class _Everything(BaseEvent):
    """Every kind of field in one model, after the seven of the envelope."""

    text: str
    identifier: UUID
    moment: AwareDatetime
    amount: Annotated[Decimal, Field(max_digits=5, decimal_places=2)]
    color: _Color
    level: _Level
    flag: bool
    whole: Annotated[int, Field(ge=0, le=100)]
    ratio: float
    currency: Literal["EUR"]
    maybe_whole: Annotated[int, Field(ge=0, le=100)] | None = None
    maybe_moment: AwareDatetime | None = None
    inner: _Inner
    maybe_inner: _Inner | None = None


def test_every_kind_of_field_has_the_type_that_goes_on_the_wire() -> None:
    ddl = wire_ddl(_Everything)

    assert ddl.startswith(f"{ENVELOPE}, ")
    assert ddl.removeprefix(f"{ENVELOPE}, ") == (
        "text STRING, identifier STRING, moment STRING, amount STRING, color STRING, "
        "level BIGINT, flag BOOLEAN, whole BIGINT, ratio DOUBLE, currency STRING, "
        "maybe_whole BIGINT, maybe_moment STRING, "
        "inner STRUCT<count: BIGINT, names: STRING>, "
        "maybe_inner STRUCT<count: BIGINT, names: STRING>"
    )


class _ListOfNumbers(BaseEvent):
    values: list[int]


class _Either(BaseEvent):
    value: int | str


class _FreeForm(BaseEvent):
    anything: dict[str, int]


@pytest.mark.parametrize("model", [_ListOfNumbers, _Either, _FreeForm])
def test_a_field_with_no_spark_type_is_an_error(model: type[BaseEvent]) -> None:
    with pytest.raises(ValueError, match="Spark"):
        wire_ddl(model)


# --- the DDL of the payload alone ------------------------------------------------------------


def test_payload_ddl_meter_values() -> None:
    assert payload_ddl(EVENT_MODELS[EventType.MeterValues]) == (
        "session_id STRING, driver_pseudo_id STRING, meter_wh BIGINT, power_w DOUBLE, "
        "voltage_v DOUBLE, current_a DOUBLE, soc_pct DOUBLE, temperature_c DOUBLE"
    )


@pytest.mark.parametrize("event_type", list(EventType))
def test_payload_ddl_is_the_payload_struct_of_wire_ddl(event_type: EventType) -> None:
    model = EVENT_MODELS[event_type]
    struct = wire_ddl(model).partition(", payload STRUCT<")[2].removesuffix(">")

    # The members of the struct are written ``name: TYPE``; the DDL of the payload ``name TYPE``.
    assert payload_ddl(model) == struct.replace(": ", " ")
    assert payload_ddl(model) == PAYLOADS[event_type].replace(": ", " ")


def test_payload_ddl_is_documented_and_the_docs_do_not_drift() -> None:
    docs = (Path(__file__).parents[3] / "docs" / "contracts.md").read_text(encoding="utf-8")
    block = re.search(r"```text\n(session_id STRING.*?)```", docs, re.DOTALL)

    assert block is not None
    documented = " ".join(block.group(1).split())
    assert documented == payload_ddl(EVENT_MODELS[EventType.MeterValues])
