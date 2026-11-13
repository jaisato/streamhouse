"""Validation rules of the event models: patterns, ranges, connector rules and cross-field rules."""

from __future__ import annotations

import contextlib
import decimal
import functools
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal, get_args

import pytest
from pydantic import ValidationError

import streamhouse.contracts as contracts
from streamhouse.contracts import (
    EVENT_MODELS,
    ChargePointErrorCode,
    ChargePointStatus,
    Event,
    EventType,
    IdTagType,
    MeterValues,
    PaymentMethod,
    PaymentReceipt,
    PaymentStatus,
    SessionEnded,
    SessionStarted,
    StopReason,
    new_event_id,
)
from tests.unit.contracts.factories import (
    ALL_EVENTS,
    BUILDERS,
    EVENT_TIME,
    case,
    drop_path,
    heartbeat,
    meter_values,
    payment_receipt,
    session_ended,
    session_started,
    set_path,
    status_notification,
    wire,
)
from tests.unit.wall_clock import WALL_CLOCK_SLACK

type FieldPath = tuple[str, ...]

#: Digits that a bare ``\d`` matches in pydantic but that a JSON Schema validator rejects.
ARABIC_INDIC_DIGITS = "".join(chr(0x660 + digit) for digit in (0, 0, 0, 1))


def failing_locations(model: type[Any], document: dict[str, Any]) -> list[FieldPath]:
    """Validate ``document`` against ``model``, expect it to fail and return where it failed."""
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(document)
    return [tuple(error["loc"]) for error in excinfo.value.errors()]


def type_name(event: Any) -> str:
    return str(event.event_type.value)


# --- enums -----------------------------------------------------------------------------------

ENUM_VALUES: dict[type[StrEnum], list[str]] = {
    EventType: [
        "MeterValues",
        "StatusNotification",
        "Heartbeat",
        "SessionStarted",
        "SessionEnded",
        "PaymentReceipt",
    ],
    # OCPP 1.6 ChargePointStatus.
    ChargePointStatus: [
        "Available",
        "Preparing",
        "Charging",
        "SuspendedEVSE",
        "SuspendedEV",
        "Finishing",
        "Reserved",
        "Unavailable",
        "Faulted",
    ],
    # OCPP 1.6 ChargePointErrorCode, including NoError.
    ChargePointErrorCode: [
        "ConnectorLockFailure",
        "EVCommunicationError",
        "GroundFailure",
        "HighTemperature",
        "InternalError",
        "LocalListConflict",
        "NoError",
        "OtherError",
        "OverCurrentFailure",
        "PowerMeterFailure",
        "PowerSwitchFailure",
        "ReaderFailure",
        "ResetFailure",
        "UnderVoltage",
        "OverVoltage",
        "WeakSignal",
    ],
    IdTagType: ["RFID", "APP", "PLUG_AND_CHARGE"],
    # OCPP 1.6 Reason of StopTransaction.
    StopReason: [
        "EmergencyStop",
        "EVDisconnected",
        "HardReset",
        "Local",
        "Other",
        "PowerLoss",
        "Reboot",
        "Remote",
        "SoftReset",
        "UnlockCommand",
        "DeAuthorized",
    ],
    PaymentMethod: ["CARD", "APP_WALLET", "RFID_CONTRACT"],
    PaymentStatus: ["CAPTURED", "FAILED", "REFUNDED"],
}


@pytest.mark.parametrize("enum", ENUM_VALUES, ids=lambda enum: enum.__name__)
def test_enum_values_are_the_wire_values(enum: type[StrEnum]) -> None:
    assert [member.value for member in enum] == ENUM_VALUES[enum]
    # Each member is named exactly as its wire value, so it can be checked against OCPP verbatim.
    assert all(member.name == member.value for member in enum)


def test_ocpp_enums_have_the_sizes_of_the_specification() -> None:
    assert len(ChargePointStatus) == 9
    assert len(ChargePointErrorCode) == 16
    assert len(StopReason) == 11


def test_contracts_package_exports_the_public_api() -> None:
    expected = {
        "EventType",
        "ChargePointStatus",
        "ChargePointErrorCode",
        "IdTagType",
        "StopReason",
        "PaymentMethod",
        "PaymentStatus",
        "SCHEMA_VERSION",
        "BaseEvent",
        "MeterValues",
        "StatusNotification",
        "Heartbeat",
        "SessionStarted",
        "SessionEnded",
        "PaymentReceipt",
        "Event",
        "EVENT_MODELS",
        "new_event_id",
        "ContractErrorReason",
        "ContractError",
        "encode_event",
        "decode_event",
    }

    assert expected <= set(contracts.__all__)
    assert all(hasattr(contracts, name) for name in contracts.__all__)


# --- datetimes -------------------------------------------------------------------------------

DATETIME_FIELDS = [
    pytest.param(meter_values, ("event_time",), id="event_time"),
    pytest.param(meter_values, ("produced_at",), id="produced_at"),
    pytest.param(session_ended, ("payload", "started_at"), id="started_at"),
]


@pytest.mark.parametrize(("build", "path"), DATETIME_FIELDS)
@pytest.mark.parametrize(
    ("naive", "error_type"),
    [
        # Text without an offset is not in the form of the wire at all...
        pytest.param("2026-11-03T10:15:30", "datetime_format", id="iso-string"),
        # ...while a datetime object has the right type and only lacks the time zone.
        pytest.param(datetime(2026, 11, 3, 10, 15, 30), "timezone_aware", id="datetime-object"),
    ],
)
def test_naive_datetime_rejected(
    build: Any, path: FieldPath, naive: object, error_type: str
) -> None:
    event = build()
    document = wire(event)
    set_path(document, path, naive)

    with pytest.raises(ValidationError) as excinfo:
        type(event).model_validate(document)

    [error] = excinfo.value.errors()
    assert tuple(error["loc"]) == path
    assert error["type"] == error_type


UTC_INSTANT = datetime(2026, 11, 3, 10, 15, 30, tzinfo=UTC)
OFFSET_INPUTS = [
    pytest.param("2026-11-03T12:15:30+02:00", id="iso-plus-02:00"),
    pytest.param("2026-11-03T10:15:30Z", id="iso-zulu"),
    pytest.param("2026-11-03T05:45:30-04:30", id="iso-minus-04:30"),
    pytest.param(
        datetime(2026, 11, 3, 5, 15, 30, tzinfo=timezone(timedelta(hours=-5))),
        id="datetime-minus-05:00",
    ),
]


@pytest.mark.parametrize(("build", "path"), DATETIME_FIELDS)
@pytest.mark.parametrize("value", OFFSET_INPUTS)
def test_event_time_normalized_to_utc(build: Any, path: FieldPath, value: object) -> None:
    event = build()
    document = wire(event)
    set_path(document, path, value)

    parsed = functools.reduce(getattr, path, type(event).model_validate(document))

    assert parsed == UTC_INSTANT
    assert parsed.tzinfo is UTC
    assert parsed.utcoffset() == timedelta(0)


@pytest.mark.parametrize(
    "value",
    ["0001-01-01T00:00:00+02:00", "9999-12-31T23:59:59-02:00"],
    ids=["before-year-1-in-utc", "after-year-9999-in-utc"],
)
def test_datetime_outside_the_utc_range_rejected(value: str) -> None:
    """Normalising these to UTC overflows ``datetime``; that must be a field error, not a crash."""
    document = wire(meter_values())
    document["event_time"] = value

    assert failing_locations(MeterValues, document) == [("event_time",)]


# The text of a date-time has one form on the wire, the one the JSON Schema publishes as a
# ``pattern``: ``T`` and ``Z`` in capitals, seconds, an optional fraction and an offset (``Z``, or
# a sign and ``hh:mm`` up to 18:00, where ``java.time`` and Spark stop). Pydantic's own parser would
# also read the epoch, a space, no seconds, ``+0200`` or +23:59; the schema rejects them, and Spark
# turns some of them into ``NULL``.

DATETIME_MESSAGE = (
    "Input should be an RFC 3339 date-time with seconds and an offset, "
    "such as '2026-11-03T10:15:30Z'"
)

CANONICAL_DATETIMES = [
    pytest.param("2026-11-03T10:15:30Z", UTC_INSTANT, id="zulu"),
    pytest.param("2026-11-03T10:15:30+00:00", UTC_INSTANT, id="plus-zero-offset"),
    pytest.param("2026-11-03T10:15:30-00:00", UTC_INSTANT, id="minus-zero-offset"),
    pytest.param("2026-11-03T12:15:30+02:00", UTC_INSTANT, id="plus-02:00"),
    pytest.param("2026-11-03T13:14:30+02:59", UTC_INSTANT, id="plus-02:59"),
    pytest.param("2026-11-03T10:15:30+18:00", UTC_INSTANT - timedelta(hours=18), id="max"),
    pytest.param("2026-11-03T10:15:30-18:00", UTC_INSTANT + timedelta(hours=18), id="min"),
    pytest.param(
        "2026-11-03T10:15:30+17:59", UTC_INSTANT - timedelta(hours=17, minutes=59), id="below-max"
    ),
    pytest.param("2026-11-03T10:15:30.1Z", UTC_INSTANT.replace(microsecond=100_000), id="1-digit"),
    pytest.param(
        "2026-11-03T10:15:30.250000Z", UTC_INSTANT.replace(microsecond=250_000), id="6-digits"
    ),
    # The reader keeps microseconds and drops the rest, as Spark does: it never rounds up.
    pytest.param(
        "2026-11-03T10:15:30.123456789Z", UTC_INSTANT.replace(microsecond=123_456), id="9-digits"
    ),
    pytest.param(
        "2026-11-03T10:15:30.9999999Z", UTC_INSTANT.replace(microsecond=999_999), id="7-nines"
    ),
    pytest.param("2026-11-03T10:15:30.0000009Z", UTC_INSTANT, id="below-a-microsecond"),
]

NON_CANONICAL_DATETIMES = [
    pytest.param("1700000000", id="epoch-seconds"),
    pytest.param("2026-11-03 10:15:30Z", id="space-instead-of-T"),
    pytest.param("2026-11-03t10:15:30Z", id="lowercase-t"),
    pytest.param("2026-11-03T10:15:30z", id="lowercase-z"),
    pytest.param("2026-11-03T10:15Z", id="no-seconds"),
    pytest.param("2026-11-03T10:15:30+0200", id="offset-without-colon"),
    pytest.param("2026-11-03T10:15:30+02", id="offset-without-minutes"),
    pytest.param("2026-11-03T10:15:30+02:00:00", id="offset-with-seconds"),
    pytest.param("2026-11-03T10:15:30,250Z", id="comma-fraction"),
    pytest.param("2026-11-03T10:15:30.Z", id="point-without-digits"),
    pytest.param("20261103T101530Z", id="basic-format"),
    pytest.param("2026-11-03", id="date-only"),
    pytest.param("", id="empty"),
    pytest.param(" 2026-11-03T10:15:30Z", id="leading-space"),
    pytest.param("2026-11-03T10:15:30Z ", id="trailing-space"),
    pytest.param("2026-11-03T10:15:30Z\n", id="trailing-newline"),
    pytest.param(f"2026-11-03T10:15:{ARABIC_INDIC_DIGITS[:2]}Z", id="non-ascii-digits"),
    # The right shape with a value that does not exist.
    pytest.param("0000-01-01T00:00:00Z", id="year-0"),
    pytest.param("2026-13-03T10:15:30Z", id="month-13"),
    pytest.param("2026-02-30T10:15:30Z", id="february-30"),
    pytest.param("2026-11-03T24:00:00Z", id="hour-24"),
    pytest.param("2026-11-03T10:60:00Z", id="minute-60"),
    pytest.param("2026-11-03T23:59:60Z", id="leap-second"),
    # An offset beyond 18:00, which Spark reads as NULL, or with minutes of 60 or more: Python
    # reads +02:60 as +03:00, and neither pydantic's parser nor Spark does.
    pytest.param("2026-11-03T10:15:30+18:01", id="offset-18:01"),
    pytest.param("2026-11-03T10:15:30-18:01", id="offset-minus-18:01"),
    pytest.param("2026-11-03T10:15:30+19:00", id="offset-19:00"),
    pytest.param("2026-11-03T10:15:30+23:59", id="offset-23:59"),
    pytest.param("2026-11-03T10:15:30-23:59", id="offset-minus-23:59"),
    pytest.param("2026-11-03T10:15:30+24:00", id="offset-of-24-hours"),
    pytest.param("2026-11-03T10:15:30+02:60", id="offset-minutes-60"),
    pytest.param("2026-11-03T10:15:30-02:99", id="offset-minutes-99"),
]


@pytest.mark.parametrize("name", ["event_time", "produced_at"])
@pytest.mark.parametrize(("text", "instant"), CANONICAL_DATETIMES)
def test_datetime_text_in_the_canonical_form_is_read(
    name: str, text: str, instant: datetime
) -> None:
    document = wire(meter_values())
    document[name] = text

    parsed = getattr(MeterValues.model_validate(document), name)

    assert parsed == instant
    assert parsed.tzinfo is UTC


@pytest.mark.parametrize(("build", "path"), DATETIME_FIELDS)
@pytest.mark.parametrize("text", NON_CANONICAL_DATETIMES)
def test_datetime_text_in_another_form_is_rejected(build: Any, path: FieldPath, text: str) -> None:
    event = build()
    document = wire(event)
    set_path(document, path, text)

    with pytest.raises(ValidationError) as excinfo:
        type(event).model_validate(document)

    [error] = excinfo.value.errors()
    assert tuple(error["loc"]) == path
    assert error["type"] == "datetime_format"
    # One fixed text for every input, so that it cannot quote the message it rejects, and no
    # wrapped exception either: the one that ``fromisoformat`` raises names the text.
    assert error["msg"] == DATETIME_MESSAGE
    assert "ctx" not in error


@pytest.mark.parametrize(
    "value",
    [
        1_700_000_000,
        1_700_000_000.5,
        True,
        None,
        b"2026-11-03T10:15:30Z",
        date(2026, 11, 3),
        [],
        {},
    ],
    ids=["int", "float", "bool", "null", "bytes", "date", "list", "dict"],
)
def test_datetime_of_another_type_is_rejected(value: object) -> None:
    document = wire(meter_values())
    document["event_time"] = value

    with pytest.raises(ValidationError) as excinfo:
        MeterValues.model_validate(document)

    [error] = excinfo.value.errors()
    assert (tuple(error["loc"]), error["type"]) == (("event_time",), "datetime_format")


# The text of a UUID has one form on the wire as well: 8-4-4-4-12 hexadecimal digits with hyphens.
# The UUID class would also read it without hyphens, in braces, as ``urn:uuid:...`` or as 16 bytes.

UUID_MESSAGE = "Input should be a UUID in the hyphenated 8-4-4-4-12 form"
UUID_TEXT = "0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b"

UUID_FIELDS = [
    pytest.param(build, path, id=f"{build.__name__}.{'.'.join(path)}")
    for build, path in [
        (meter_values, ("event_id",)),
        (meter_values, ("payload", "session_id")),
        (session_started, ("payload", "session_id")),
        (session_ended, ("payload", "session_id")),
        (payment_receipt, ("payload", "session_id")),
        (payment_receipt, ("payload", "receipt_id")),
    ]
]

NON_CANONICAL_UUIDS = [
    pytest.param("0198a1f27b3c7d4e8a5f1c2d3e4f5a6b", id="no-hyphens"),
    pytest.param("0198a1f2-7b3c7d4e-8a5f-1c2d3e4f5a6b", id="hyphens-in-the-wrong-places"),
    pytest.param(f"urn:uuid:{UUID_TEXT}", id="urn"),
    pytest.param(f"{{{UUID_TEXT}}}", id="braces"),
    pytest.param(f" {UUID_TEXT}", id="leading-space"),
    pytest.param(f"{UUID_TEXT} ", id="trailing-space"),
    pytest.param(f"{UUID_TEXT}\n", id="trailing-newline"),
    pytest.param("0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6g", id="not-hexadecimal"),
    pytest.param(f"{chr(0x661)}198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b", id="non-ascii-digit"),
    pytest.param("not-a-uuid", id="word"),
    pytest.param("", id="empty"),
]


@pytest.mark.parametrize(("build", "path"), UUID_FIELDS)
@pytest.mark.parametrize(
    "text",
    [UUID_TEXT, UUID_TEXT.upper(), "00000000-0000-0000-0000-000000000000"],
    ids=["lower", "upper", "nil"],
)
def test_uuid_text_in_the_canonical_form_is_read(build: Any, path: FieldPath, text: str) -> None:
    event = build()
    document = wire(event)
    set_path(document, path, text)

    parsed = functools.reduce(getattr, path, type(event).model_validate(document))

    assert parsed == uuid.UUID(text)
    assert type(parsed) is uuid.UUID


@pytest.mark.parametrize(("build", "path"), UUID_FIELDS)
@pytest.mark.parametrize("text", NON_CANONICAL_UUIDS)
def test_uuid_text_in_another_form_is_rejected(build: Any, path: FieldPath, text: str) -> None:
    event = build()
    document = wire(event)
    set_path(document, path, text)

    with pytest.raises(ValidationError) as excinfo:
        type(event).model_validate(document)

    [error] = excinfo.value.errors()
    assert (tuple(error["loc"]), error["type"], error["msg"]) == (path, "uuid_format", UUID_MESSAGE)
    assert "ctx" not in error


@pytest.mark.parametrize(
    "value",
    [uuid.UUID(UUID_TEXT).bytes, uuid.UUID(UUID_TEXT).int, 1.5, True, [], {}],
    ids=["16-bytes", "int", "float", "bool", "list", "dict"],
)
def test_uuid_of_another_type_is_rejected(value: object) -> None:
    document = wire(meter_values())
    document["event_id"] = value

    with pytest.raises(ValidationError) as excinfo:
        MeterValues.model_validate(document)

    [error] = excinfo.value.errors()
    assert (tuple(error["loc"]), error["type"]) == (("event_id",), "uuid_format")


def test_a_datetime_object_may_have_any_offset_because_it_is_written_in_utc() -> None:
    """The limit of 18 hours is about the text of the wire: an object is converted to UTC."""
    moment = datetime(2026, 11, 3, 23, 59, 30, tzinfo=timezone(timedelta(hours=23, minutes=59)))
    document = {**wire(meter_values()), "event_time": moment}

    event = MeterValues.model_validate(document)

    assert event.event_time == moment
    assert event.event_time.tzinfo is UTC
    assert event.model_dump(mode="json")["event_time"] == "2026-11-03T00:00:30Z"


def test_python_code_builds_events_from_uuid_and_datetime_objects() -> None:
    """The gates are about text: the objects that Python code has at hand need no spelling."""
    event_id = uuid.UUID(int=7)
    moment = datetime(2026, 11, 3, 12, 15, 30, tzinfo=timezone(timedelta(hours=2)))
    document = {**wire(meter_values()), "event_id": event_id, "event_time": moment}

    event = MeterValues.model_validate(document)

    assert event.event_id is event_id
    assert event.event_time == moment
    assert event.event_time.tzinfo is UTC


# --- connector rules -------------------------------------------------------------------------

CONNECTOR_CASES = [
    # A heartbeat belongs to the charge point, so it has no connector at all.
    (heartbeat, None, True),
    (heartbeat, 0, False),
    (heartbeat, 1, False),
    # A status notification may address the whole charge point (0) or one of its 8 connectors.
    (status_notification, 0, True),
    (status_notification, 1, True),
    (status_notification, 8, True),
    (status_notification, 9, False),
    (status_notification, -1, False),
    (status_notification, None, False),
    # Everything else belongs to one connector, 1 to 8.
    *[
        (build, connector_id, accepted)
        for build in (meter_values, session_started, session_ended, payment_receipt)
        for connector_id, accepted in (
            (None, False),
            (0, False),
            (1, True),
            (8, True),
            (9, False),
        )
    ],
]


@pytest.mark.parametrize(
    ("build", "connector_id", "accepted"),
    CONNECTOR_CASES,
    ids=[f"{build.__name__}-{connector_id}" for build, connector_id, _ in CONNECTOR_CASES],
)
def test_connector_rules(build: Any, connector_id: int | None, accepted: bool) -> None:
    event = build()
    document = wire(event)
    document["connector_id"] = connector_id

    if accepted:
        assert type(event).model_validate(document).connector_id == connector_id
    else:
        assert failing_locations(type(event), document) == [("connector_id",)]


# --- cross-field rules -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("price_energy", "price_time", "price_total", "accepted"),
    [
        ("18.44", "1.00", "19.44", True),
        ("18.44", "1.00", "19.440", True),  # trailing zeros are not a different amount
        ("0.1", "0.2", "0.3", True),  # exact decimal arithmetic, unlike floats
        ("18.44", "0", "18.44", True),
        ("0", "0", "0", True),
        ("18.44", "1.00", "19.45", False),
        ("18.44", "1.00", "19.43", False),
        ("18.44", "1.00", "18.44", False),  # the time part is missing from the total
    ],
)
def test_payment_total_must_match_parts(
    price_energy: str, price_time: str, price_total: str, accepted: bool
) -> None:
    document = wire(payment_receipt())
    document["payload"].update(
        price_energy=price_energy, price_time=price_time, price_total=price_total
    )

    if accepted:
        assert type(payment_receipt()).model_validate(document)
        return
    with pytest.raises(ValidationError) as excinfo:
        type(payment_receipt()).model_validate(document)
    [error] = excinfo.value.errors()
    assert tuple(error["loc"]) == ("payload",)
    assert "price_total" in error["msg"]
    assert "price_energy + price_time" in error["msg"]


@contextlib.contextmanager
def ambient_decimal_context(
    *,
    prec: int | None = None,
    emax: int | None = None,
    traps: tuple[type[decimal.DecimalException], ...] = (),
) -> Iterator[None]:
    """Run with the thread's decimal context changed, as any other code in the process may do."""
    with decimal.localcontext() as context:
        if prec is not None:
            context.prec = prec
        if emax is not None:
            context.Emax = emax
        for signal in traps:
            context.traps[signal] = True
        yield


AMBIENT_CONTEXTS = [
    pytest.param({"prec": 1}, id="precision-1"),
    pytest.param({"prec": 3}, id="precision-3"),
    pytest.param({"prec": 6}, id="precision-6"),
    pytest.param({"emax": 3}, id="exponent-limit-3"),
    pytest.param({"traps": (decimal.Inexact, decimal.Rounded)}, id="trap-rounding"),
]
SMALL_PRICES = {"price_energy": "12345.67", "price_time": "0.01", "price_total": "12345.68"}


@pytest.mark.parametrize("ambient", AMBIENT_CONTEXTS)
def test_payment_total_does_not_depend_on_the_decimal_context(ambient: dict[str, Any]) -> None:
    """Whatever precision, exponent limit or traps other code set, 12345.67 + 0.01 is 12345.68."""
    document = wire(payment_receipt())
    document["payload"].update(SMALL_PRICES)

    with ambient_decimal_context(**ambient):
        assert PaymentReceipt.model_validate(document)


def test_payment_total_mismatch_is_not_hidden_by_a_coarse_decimal_context() -> None:
    """At precision 3 the sum rounds to 1.23E+4, which must not make a total of 12300.00 pass."""
    document = wire(payment_receipt())
    document["payload"].update(SMALL_PRICES, price_total="12300.00")

    with ambient_decimal_context(prec=3):
        assert failing_locations(PaymentReceipt, document) == [("payload",)]


#: (price_energy, price_time, price_total, fields reported; none when the receipt is valid).
PRICE_CASES = [
    pytest.param("9999999999.99", "0", "9999999999.99", [], id="largest-amount"),
    pytest.param("0.01", "0.01", "0.02", [], id="smallest-amounts"),
    pytest.param("0", "0", "0.00", [], id="zero"),
    pytest.param(
        "10000000000.00",
        "0",
        "10000000000.00",
        ["price_energy", "price_total"],
        id="eleven-whole-digits",
    ),
    pytest.param(
        "9999999999.99",
        "0.01",
        "10000000000.00",
        ["price_total"],
        id="total-above-the-bound",
    ),
    pytest.param("1.234", "0", "1.234", ["price_energy", "price_total"], id="three-decimals"),
    pytest.param("0", "0.001", "0.001", ["price_time", "price_total"], id="three-decimals-time"),
    pytest.param(
        "1.0000000000000000000000000001",
        "0",
        "1.0000000000000000000000000001",
        ["price_energy", "price_total"],
        id="28-decimals",
    ),
    pytest.param("1E+1000000", "0", "0", ["price_energy"], id="huge-exponent-energy"),
    pytest.param("0", "1E+1000000", "0", ["price_time"], id="huge-exponent-time"),
    pytest.param("0", "0", "1E+1000000", ["price_total"], id="huge-exponent-total"),
    pytest.param(
        "1E+999999",
        "9E+999999",
        "0",
        ["price_energy", "price_time"],
        id="exponents-that-overflow-when-added",
    ),
]


@pytest.mark.parametrize(("price_energy", "price_time", "price_total", "reported"), PRICE_CASES)
def test_prices_are_bounded_to_cents(
    price_energy: str, price_time: str, price_total: str, reported: list[str]
) -> None:
    """Amounts have at most 12 digits and 2 decimals, so no price can break the arithmetic."""
    document = wire(payment_receipt())
    document["payload"].update(
        price_energy=price_energy, price_time=price_time, price_total=price_total
    )

    if not reported:
        assert PaymentReceipt.model_validate(document)
        return
    assert failing_locations(PaymentReceipt, document) == [("payload", name) for name in reported]


@pytest.mark.parametrize(
    ("started_at_shift", "accepted"),
    [
        (timedelta(microseconds=1), False),  # started one microsecond after the event time
        (timedelta(0), True),  # an instantaneous session is still a session
        (-timedelta(minutes=42), True),
    ],
    ids=["after-event-time", "at-event-time", "before-event-time"],
)
def test_session_end_before_start_rejected(started_at_shift: timedelta, accepted: bool) -> None:
    document = wire(session_ended())
    document["payload"]["started_at"] = (EVENT_TIME + started_at_shift).isoformat()

    if accepted:
        assert SessionEnded.model_validate(document)
        return
    with pytest.raises(ValidationError) as excinfo:
        SessionEnded.model_validate(document)
    [error] = excinfo.value.errors()
    assert tuple(error["loc"]) == ()
    assert "started_at" in error["msg"]
    assert "event_time" in error["msg"]


# --- ranges and patterns ---------------------------------------------------------------------


#: Each of these is rejected, and only the named field is reported.
INVALID_VALUES = [
    case(meter_values, "payload.meter_wh", -1, "negative"),
    case(meter_values, "payload.power_w", -0.1, "below-min"),
    case(meter_values, "payload.power_w", 400_000.1, "above-max"),
    case(meter_values, "payload.voltage_v", -0.1, "below-min"),
    case(meter_values, "payload.voltage_v", 1_000.1, "above-max"),
    case(meter_values, "payload.current_a", -0.1, "below-min"),
    case(meter_values, "payload.current_a", 600.1, "above-max"),
    case(meter_values, "payload.soc_pct", -0.1, "below-min"),
    case(meter_values, "payload.soc_pct", 100.1, "above-max"),
    case(meter_values, "payload.temperature_c", float("nan"), "nan"),
    case(meter_values, "payload.temperature_c", float("inf"), "infinity"),
    case(meter_values, "payload.session_id", "not-a-uuid", "not-a-uuid"),
    case(meter_values, "payload.driver_pseudo_id", "a" * 63, "too-short"),
    case(meter_values, "payload.driver_pseudo_id", "a" * 65, "too-long"),
    case(status_notification, "payload.status", "Sleeping", "unknown"),
    case(status_notification, "payload.status", "available", "wrong-case"),
    case(status_notification, "payload.error_code", "Melted", "unknown"),
    case(status_notification, "payload.info", "x" * 51, "above-50-chars"),
    case(status_notification, "payload.info", "", "empty"),
    case(heartbeat, "payload.firmware_version", "", "empty"),
    case(heartbeat, "payload.firmware_version", "x" * 51, "above-50-chars"),
    case(session_started, "payload.tariff_id", "", "empty"),
    case(session_started, "payload.tariff_id", "x" * 37, "above-36-chars"),
    case(payment_receipt, "payload.tariff_id", "", "empty"),
    case(payment_receipt, "payload.tariff_id", "x" * 37, "above-36-chars"),
    case(heartbeat, "payload.uptime_s", -1, "negative"),
    case(heartbeat, "payload.signal_dbm", -121, "below-min"),
    case(heartbeat, "payload.signal_dbm", 1, "above-max"),
    case(session_started, "payload.pepper_version", 0, "zero"),
    case(session_started, "payload.meter_start_wh", -1, "negative"),
    case(session_started, "payload.id_tag_type", "NFC", "unknown"),
    case(session_started, "payload.session_id", None, "null"),
    case(session_started, "payload.driver_pseudo_id", None, "null"),
    case(session_ended, "payload.meter_stop_wh", -1, "negative"),
    case(session_ended, "payload.stop_reason", "Boredom", "unknown"),
    case(session_ended, "payload.session_id", None, "null"),
    case(meter_values, "payload.meter_wh", 2**63, "above-int64"),
    case(heartbeat, "payload.uptime_s", 2**63, "above-int64"),
    case(session_started, "payload.pepper_version", 2**63, "above-int64"),
    case(session_started, "payload.meter_start_wh", 2**63, "above-int64"),
    case(session_ended, "payload.meter_stop_wh", 2**63, "above-int64"),
    case(payment_receipt, "payload.energy_kwh", Decimal("-0.001"), "negative"),
    case(payment_receipt, "payload.energy_kwh", Decimal("NaN"), "nan"),
    case(payment_receipt, "payload.energy_kwh", Decimal("sNaN"), "signalling-nan"),
    case(payment_receipt, "payload.energy_kwh", "1000000000", "ten-whole-digits"),
    case(payment_receipt, "payload.energy_kwh", "1.2345", "four-decimals"),
    case(payment_receipt, "payload.price_energy", Decimal("-0.01"), "negative"),
    case(payment_receipt, "payload.price_time", Decimal("-0.01"), "negative"),
    case(payment_receipt, "payload.price_total", Decimal("-0.01"), "negative"),
    case(payment_receipt, "payload.price_total", Decimal("Infinity"), "infinity"),
    case(payment_receipt, "payload.vat_rate", Decimal("-0.01"), "below-min"),
    case(payment_receipt, "payload.vat_rate", Decimal("1.01"), "above-max"),
    case(payment_receipt, "payload.vat_rate", "1.0001", "just-above-max"),
    case(payment_receipt, "payload.vat_rate", "10", "two-whole-digits"),
    case(payment_receipt, "payload.vat_rate", "0.12345", "five-decimals"),
    # An exponent like these used to escape as decimal.Overflow when the prices were added.
    *[
        case(payment_receipt, f"payload.{name}", Decimal(text), label)
        for name in ("energy_kwh", "price_energy", "price_time", "price_total", "vat_rate")
        for text, label in (("1E+1000000", "huge-exponent"), ("1E-1000000", "tiny-exponent"))
    ],
    case(payment_receipt, "payload.currency", "USD", "not-eur"),
    case(payment_receipt, "payload.payment_method", "CASH", "unknown"),
    case(payment_receipt, "payload.status", "PENDING", "unknown"),
    case(payment_receipt, "payload.receipt_id", "R-1", "not-a-uuid"),
    case(payment_receipt, "payload.session_id", None, "null"),
    case(meter_values, "event_id", "not-a-uuid", "not-a-uuid"),
    case(meter_values, "charge_point_id", None, "null"),
]


@pytest.mark.parametrize(("build", "path", "value"), INVALID_VALUES)
def test_invalid_value_rejected(build: Any, path: FieldPath, value: object) -> None:
    event = build()
    document = wire(event)
    set_path(document, path, value)

    assert failing_locations(type(event), document) == [path]


#: The edges of every range, all accepted.
BOUNDARY_VALUES = [
    case(meter_values, "payload.meter_wh", 0, "zero"),
    case(meter_values, "payload.power_w", 0, "min"),
    case(meter_values, "payload.power_w", 400_000, "max"),
    case(meter_values, "payload.voltage_v", 0, "min"),
    case(meter_values, "payload.voltage_v", 1_000, "max"),
    case(meter_values, "payload.current_a", 0, "min"),
    case(meter_values, "payload.current_a", 600, "max"),
    case(meter_values, "payload.soc_pct", 0, "min"),
    case(meter_values, "payload.soc_pct", 100, "max"),
    case(meter_values, "payload.soc_pct", None, "null"),
    case(meter_values, "payload.temperature_c", -45.5, "below-zero"),
    case(meter_values, "payload.temperature_c", None, "null"),
    case(meter_values, "payload.session_id", None, "null"),
    case(meter_values, "payload.driver_pseudo_id", None, "null"),
    case(status_notification, "payload.info", "x", "1-char"),
    case(status_notification, "payload.info", "x" * 50, "50-chars"),
    case(status_notification, "payload.info", None, "null"),
    case(heartbeat, "payload.firmware_version", "1", "1-char"),
    case(heartbeat, "payload.firmware_version", "x" * 50, "50-chars"),
    # The bounds count characters, as JSON Schema does, and not the bytes of the UTF-8 text.
    case(heartbeat, "payload.firmware_version", "\u00f1" * 50, "50-multibyte-chars"),
    case(session_started, "payload.tariff_id", "x", "1-char"),
    case(session_started, "payload.tariff_id", "x" * 36, "36-chars"),
    case(payment_receipt, "payload.tariff_id", "x", "1-char"),
    case(payment_receipt, "payload.tariff_id", "x" * 36, "36-chars"),
    case(heartbeat, "payload.uptime_s", 0, "zero"),
    case(heartbeat, "payload.signal_dbm", -120, "min"),
    case(heartbeat, "payload.signal_dbm", 0, "max"),
    case(heartbeat, "payload.signal_dbm", None, "null"),
    case(session_started, "payload.pepper_version", 1, "min"),
    case(session_started, "payload.meter_start_wh", 0, "zero"),
    case(session_ended, "payload.meter_stop_wh", 0, "zero"),
    case(meter_values, "payload.meter_wh", 2**63 - 1, "int64-max"),
    case(heartbeat, "payload.uptime_s", 2**63 - 1, "int64-max"),
    case(session_started, "payload.pepper_version", 2**63 - 1, "int64-max"),
    case(session_started, "payload.meter_start_wh", 2**63 - 1, "int64-max"),
    case(session_ended, "payload.meter_stop_wh", 2**63 - 1, "int64-max"),
    case(payment_receipt, "payload.energy_kwh", "0", "zero"),
    case(payment_receipt, "payload.energy_kwh", "999999999.999", "12-digits"),
    case(payment_receipt, "payload.vat_rate", "0", "min"),
    case(payment_receipt, "payload.vat_rate", "1", "max"),
    case(payment_receipt, "payload.vat_rate", "0.0001", "smallest-rate"),
    case(payment_receipt, "payload.vat_rate", "1.0000", "one-with-zeros"),
    case(payment_receipt, "payload.vat_rate", "0.2100", "four-decimals"),
]


@pytest.mark.parametrize(("build", "path", "value"), BOUNDARY_VALUES)
def test_boundary_value_accepted(build: Any, path: FieldPath, value: object) -> None:
    event = build()
    document = wire(event)
    set_path(document, path, value)

    assert type(event).model_validate(document)


# --- decimals --------------------------------------------------------------------------------
# A decimal field takes a ``Decimal`` or plain canonical text (digits, then an optional fraction).
# Anything else would first go through a float, which loses the scale and the digits of the text.

CANONICAL_DECIMALS = ["0", "7", "19.44", "31.250", "007.50", "999999999.999"]

NON_CANONICAL_DECIMALS = [
    pytest.param("", id="empty"),
    pytest.param(" ", id="space"),
    pytest.param("+31.25", id="plus-sign"),
    pytest.param("-31.25", id="minus-sign"),
    pytest.param("-0", id="negative-zero"),
    pytest.param(" 31.25", id="leading-space"),
    pytest.param("31.25 ", id="trailing-space"),
    pytest.param("31.25\n", id="trailing-newline"),
    pytest.param("3_1.25", id="underscore"),
    pytest.param("1,5", id="comma"),
    pytest.param("1E+3", id="exponent"),
    pytest.param("1e3", id="lowercase-exponent"),
    pytest.param(".5", id="no-integer-part"),
    pytest.param("5.", id="no-fraction-digits"),
    pytest.param("0x10", id="hexadecimal"),
    pytest.param("NaN", id="nan"),
    pytest.param("Infinity", id="infinity"),
    pytest.param(ARABIC_INDIC_DIGITS, id="arabic-indic-digits"),
    pytest.param("".join(chr(0xFF10 + digit) for digit in (3, 1)), id="fullwidth-digits"),
]


@pytest.mark.parametrize("text", CANONICAL_DECIMALS)
def test_decimal_accepts_plain_canonical_text(text: str) -> None:
    document = wire(payment_receipt())
    document["payload"]["energy_kwh"] = text

    parsed = PaymentReceipt.model_validate(document).payload.energy_kwh

    assert parsed.as_tuple() == Decimal(text).as_tuple()  # same digits and same scale


@pytest.mark.parametrize("text", NON_CANONICAL_DECIMALS)
def test_decimal_rejects_text_that_is_not_plain_canonical(text: str) -> None:
    document = wire(payment_receipt())
    document["payload"]["energy_kwh"] = text

    assert failing_locations(PaymentReceipt, document) == [("payload", "energy_kwh")]


@pytest.mark.parametrize(
    "value",
    [31.25, 31, True, None, [], {"a": 1}, b"31.25"],
    ids=["float", "int", "bool", "null", "list", "dict", "bytes"],
)
def test_decimal_rejects_values_that_are_neither_text_nor_decimal(value: object) -> None:
    document = wire(payment_receipt())
    document["payload"]["energy_kwh"] = value

    assert failing_locations(PaymentReceipt, document) == [("payload", "energy_kwh")]


def test_decimal_error_describes_the_wire_form_and_not_a_python_type() -> None:
    """A producer that is not written in Python reads this message in the dead-letter queue."""
    document = wire(payment_receipt())
    document["payload"]["energy_kwh"] = 31.25

    with pytest.raises(ValidationError) as excinfo:
        PaymentReceipt.model_validate(document)

    [error] = excinfo.value.errors()
    assert error["msg"] == "Input should be a decimal string such as '19.44'"


@pytest.mark.parametrize(
    "value",
    [Decimal("31.250"), Decimal("1E+2"), Decimal("0E+2"), Decimal("-0")],
    ids=["trailing-zero", "positive-exponent", "zero-with-exponent", "negative-zero"],
)
def test_decimal_accepts_decimal_instances(value: Decimal) -> None:
    document = wire(payment_receipt())
    document["payload"]["energy_kwh"] = value

    assert PaymentReceipt.model_validate(document).payload.energy_kwh == value


@pytest.mark.parametrize("ambient", AMBIENT_CONTEXTS)
def test_decimals_are_parsed_and_bounded_exactly_whatever_the_decimal_context(
    ambient: dict[str, Any],
) -> None:
    document = wire(payment_receipt())
    # Zero prices keep the total check out of the way: this is about parsing and bounds only.
    document["payload"].update(
        energy_kwh="999999999.999",
        vat_rate="0.0001",
        price_energy="0",
        price_time="0",
        price_total="0",
    )

    with ambient_decimal_context(**ambient):
        payload = PaymentReceipt.model_validate(document).payload

    assert payload.energy_kwh.as_tuple() == Decimal("999999999.999").as_tuple()
    assert payload.vat_rate.as_tuple() == Decimal("0.0001").as_tuple()


@pytest.mark.parametrize("value", ["CP-ES-MAD-0001", "CP-FR-PAR-9999", "CP-DE-BER-0000"])
def test_charge_point_id_accepts_the_contract_format(value: str) -> None:
    document = wire(meter_values())
    document["charge_point_id"] = value

    assert MeterValues.model_validate(document).charge_point_id == value


@pytest.mark.parametrize(
    "value",
    [
        "",
        "cp-es-mad-0001",
        "CP-es-MAD-0001",
        "CP-ES-MAD-001",
        "CP-ES-MAD-00001",
        "CP-E-MAD-0001",
        "CP-ESP-MAD-0001",
        "CP-ES-MA-0001",
        "CP-ES-MADR-0001",
        "CP-ES-MAD-000a",
        f"CP-ES-MAD-{ARABIC_INDIC_DIGITS}",
        "CP-ES-MAD-0001\n",
        " CP-ES-MAD-0001",
        "XX-ES-MAD-0001",
        "CP-ES-MAD_0001",
    ],
)
def test_charge_point_id_rejects_other_formats(value: str) -> None:
    document = wire(meter_values())
    document["charge_point_id"] = value

    assert failing_locations(MeterValues, document) == [("charge_point_id",)]


@pytest.mark.parametrize("value", ["1.0", "1.1", "1.25", "1.0000"])
def test_schema_version_accepts_major_1(value: str) -> None:
    document = wire(meter_values())
    document["schema_version"] = value

    assert MeterValues.model_validate(document).schema_version == value


@pytest.mark.parametrize(
    "value",
    [
        "",
        "2.0",
        "0.9",
        "1",
        "1.",
        "1.x",
        "1.0.0",
        "v1.0",
        " 1.0",
        "1.0\n",
        f"1.{ARABIC_INDIC_DIGITS}",
        "01.0",
        "10.0",
    ],
)
def test_schema_version_rejects_other_majors_and_formats(value: str) -> None:
    document = wire(meter_values())
    document["schema_version"] = value

    assert failing_locations(MeterValues, document) == [("schema_version",)]


@pytest.mark.parametrize(
    "value",
    ["A" * 64, "a" * 63 + "g", "0123456789abcdef" * 4 + " ", "", "0x" + "a" * 62],
    ids=["uppercase", "non-hex", "trailing-space", "empty", "prefixed"],
)
def test_driver_pseudo_id_must_be_64_lowercase_hex(value: str) -> None:
    document = wire(session_started())
    document["payload"]["driver_pseudo_id"] = value

    assert failing_locations(SessionStarted, document) == [("payload", "driver_pseudo_id")]


# --- structure of the models -----------------------------------------------------------------

ALL_PATHS = [
    pytest.param(event, path, id=f"{type_name(event)}-{'.'.join(path)}")
    for event in ALL_EVENTS
    for path in [
        *((key,) for key in wire(event)),
        *(("payload", key) for key in wire(event)["payload"]),
    ]
]

#: Fields a producer may leave out; every other field of every event is required.
OPTIONAL_PATHS = {
    (EventType.MeterValues, ("payload", "session_id")),
    (EventType.MeterValues, ("payload", "driver_pseudo_id")),
    (EventType.MeterValues, ("payload", "soc_pct")),
    (EventType.MeterValues, ("payload", "temperature_c")),
    (EventType.StatusNotification, ("payload", "info")),
    (EventType.Heartbeat, ("connector_id",)),
    (EventType.Heartbeat, ("payload", "signal_dbm")),
}


@pytest.mark.parametrize(("event", "path"), ALL_PATHS)
def test_only_the_optional_fields_may_be_left_out(event: Any, path: FieldPath) -> None:
    document = wire(event)
    drop_path(document, path)

    if (event.event_type, path) in OPTIONAL_PATHS:
        parsed = type(event).model_validate(document)
        assert functools.reduce(getattr, path, parsed) is None
    else:
        assert failing_locations(type(event), document) == [path]


@pytest.mark.parametrize(
    ("build", "other"),
    [
        (build, other)
        for event_type, build in BUILDERS.items()
        for other in EventType
        if other is not event_type
    ],
    ids=lambda value: getattr(value, "__name__", str(value)),
)
def test_event_type_must_match_the_model(build: Any, other: EventType) -> None:
    event = build()
    document = wire(event)
    document["event_type"] = other.value

    assert failing_locations(type(event), document) == [("event_type",)]


@pytest.mark.parametrize("event", ALL_EVENTS, ids=type_name)
def test_models_are_frozen_and_hashable(event: Any) -> None:
    with pytest.raises(ValidationError) as excinfo:
        event.connector_id = 3
    assert excinfo.value.errors()[0]["type"] == "frozen_instance"

    payload_field = next(iter(type(event.payload).model_fields))
    with pytest.raises(ValidationError) as payload_excinfo:
        setattr(event.payload, payload_field, None)
    assert payload_excinfo.value.errors()[0]["type"] == "frozen_instance"

    assert hash(event) == hash(type(event).model_validate(wire(event)))


@pytest.mark.parametrize("event", ALL_EVENTS, ids=type_name)
def test_unknown_fields_are_ignored(event: Any) -> None:
    document = wire(event)
    document["added_in_a_minor_version"] = "x"
    document["payload"]["also_added"] = {"nested": [1, 2]}

    parsed = type(event).model_validate(document)

    assert parsed == event
    assert not hasattr(parsed, "added_in_a_minor_version")
    assert "also_added" not in parsed.payload.model_dump()


def test_event_models_cover_every_event_type() -> None:
    assert set(EVENT_MODELS) == set(EventType)
    for event_type, model in EVENT_MODELS.items():
        assert model.__name__ == event_type.value
        assert model.model_fields["event_type"].annotation == Literal[event_type]

    with pytest.raises(TypeError):
        EVENT_MODELS[EventType.Heartbeat] = EVENT_MODELS[EventType.MeterValues]


def test_event_is_a_union_discriminated_by_event_type() -> None:
    union, discriminator = get_args(Event)

    assert set(get_args(union)) == set(EVENT_MODELS.values())
    assert discriminator.discriminator == "event_type"


def test_validation_errors_do_not_echo_the_input() -> None:
    """The events carry pseudonymised personal data; even a logged ``ValidationError`` hides it."""
    document = wire(session_started())
    document["payload"]["driver_pseudo_id"] = "not-a-pseudonym"
    document["payload"]["tariff_id"] = 12345
    document["event_id"] = "not-an-id-7f3a"
    document["event_time"] = "not-a-time-7f3a"
    document["produced_at"] = "2026-13-45T25:61:61Z"

    with pytest.raises(ValidationError) as excinfo:
        SessionStarted.model_validate(document)

    messages = [error["msg"] for error in excinfo.value.errors()]
    for rendered in (str(excinfo.value), repr(excinfo.value), *messages):
        assert "not-a-pseudonym" not in rendered
        assert "12345" not in rendered
        assert "7f3a" not in rendered
        assert "2026-13-45" not in rendered


# --- identifiers -----------------------------------------------------------------------------


def test_new_event_id_is_a_standard_library_uuid7() -> None:
    event_id = new_event_id()

    assert type(event_id) is uuid.UUID
    assert event_id.version == 7
    assert event_id.variant == uuid.RFC_4122


def test_new_event_id_embeds_the_current_time() -> None:
    before = time.time()
    event_id = new_event_id()
    after = time.time()

    embedded_seconds = (event_id.int >> 80) / 1000  # the 48 most significant bits are Unix ms
    slack = WALL_CLOCK_SLACK.total_seconds()
    assert before - slack <= embedded_seconds <= after + slack


def test_new_event_ids_are_unique() -> None:
    assert len({new_event_id() for _ in range(1_000)}) == 1_000


def test_new_event_id_at_embeds_the_given_time() -> None:
    at = datetime(2026, 11, 3, 10, 15, 30, 123_000, tzinfo=UTC)

    event_id = new_event_id(at)

    assert event_id.version == 7
    assert (event_id.int >> 80) == int(at.timestamp() * 1000)
    assert new_event_id(at) != event_id
