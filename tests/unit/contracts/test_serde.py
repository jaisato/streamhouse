"""JSON serde of the events: compact output, typed contract errors and a defensive decoder."""

from __future__ import annotations

import collections
import copy
import json
import random
import re
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from streamhouse.contracts import (
    ContractError,
    ContractErrorReason,
    EventType,
    PaymentReceipt,
    SessionEnded,
    StatusNotification,
    decode_event,
    encode_event,
)
from tests.unit.contracts.factories import (
    ALL_EVENTS,
    EVENT_TIME,
    SESSION_ID,
    case,
    drop_path,
    dumps,
    heartbeat,
    meter_values,
    payment_receipt,
    session_ended,
    set_path,
    status_notification,
    wire,
)

REASONS = ContractErrorReason


def contract_error(raw: bytes | str) -> ContractError:
    """Decode ``raw``, expect a contract error and return it."""
    with pytest.raises(ContractError) as excinfo:
        decode_event(raw)
    return excinfo.value


def type_name(event: Any) -> str:
    return str(event.event_type.value)


# --- encoding --------------------------------------------------------------------------------


@pytest.mark.parametrize("event", ALL_EVENTS, ids=type_name)
def test_roundtrip_each_event_type(event: Any) -> None:
    decoded = decode_event(encode_event(event))

    assert decoded == event
    assert type(decoded) is type(event)


def test_encode_event_is_compact_utf8_json() -> None:
    document = wire(status_notification())
    document["payload"]["info"] = "Überstrom ñ"
    event = StatusNotification.model_validate(document)

    raw = encode_event(event)

    assert isinstance(raw, bytes)
    assert "Überstrom ñ" in raw.decode("utf-8")  # raw UTF-8, not \u escapes
    assert raw == json.dumps(json.loads(raw), separators=(",", ":"), ensure_ascii=False).encode()


def test_encoded_envelope_follows_the_contract_order() -> None:
    assert list(json.loads(encode_event(meter_values()))) == [
        "event_id",
        "event_type",
        "schema_version",
        "event_time",
        "produced_at",
        "charge_point_id",
        "connector_id",
        "payload",
    ]


def test_datetimes_are_serialized_in_utc_with_z_suffix() -> None:
    document = wire(session_ended())
    document["event_time"] = "2026-11-03T12:15:30.250000+02:00"
    document["produced_at"] = "2026-11-03T05:15:30.500000-05:00"
    document["payload"]["started_at"] = "2026-11-03T11:33:30+02:00"

    encoded = json.loads(encode_event(SessionEnded.model_validate(document)))

    utc_with_z = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{6})?Z")
    expected = {
        "event_time": (
            encoded["event_time"],
            datetime(2026, 11, 3, 10, 15, 30, 250_000, tzinfo=UTC),
        ),
        "produced_at": (
            encoded["produced_at"],
            datetime(2026, 11, 3, 10, 15, 30, 500_000, tzinfo=UTC),
        ),
        "started_at": (
            encoded["payload"]["started_at"],
            datetime(2026, 11, 3, 9, 33, 30, tzinfo=UTC),
        ),
    }
    for name, (value, instant) in expected.items():
        assert utc_with_z.fullmatch(value), f"{name}: {value}"
        assert datetime.fromisoformat(value) == instant


def test_decimal_serialized_as_string() -> None:
    encoded = encode_event(payment_receipt())
    payload = json.loads(encoded)["payload"]

    # Exact text, trailing zeros included, and never a JSON number that could lose precision.
    assert payload["energy_kwh"] == "31.250"
    assert payload["price_energy"] == "18.44"
    assert payload["price_time"] == "1.00"
    assert payload["price_total"] == "19.44"
    assert payload["vat_rate"] == "0.21"
    assert b'"price_total":"19.44"' in encoded


# --- decoding: the four reasons --------------------------------------------------------------

NOT_A_JSON_OBJECT = [
    pytest.param(b"", id="empty"),
    pytest.param("", id="empty-str"),
    pytest.param(b"   ", id="blank"),
    pytest.param(b"not json", id="garbage"),
    pytest.param(b'{"event_type": "Heartbeat"', id="truncated"),
    pytest.param(b'{"event_type": "Heartbeat",}', id="trailing-comma"),
    pytest.param(b"\xff\xfe\x00\x01", id="not-utf8"),
    pytest.param(b'{"temperature_c": NaN}', id="nan-literal"),
    pytest.param(b"[1, 2]", id="array"),
    pytest.param(b"null", id="null"),
    pytest.param(b"42", id="number"),
    pytest.param(b'"MeterValues"', id="string"),
    pytest.param(b"[" * 100_000, id="deeply-nested"),
    pytest.param("\ud800", id="lone-surrogate"),
]


@pytest.mark.parametrize("raw", NOT_A_JSON_OBJECT)
def test_decode_invalid_json_reason(raw: bytes | str) -> None:
    error = contract_error(raw)

    assert error.reason is REASONS.INVALID_JSON
    assert error.detail


MISSING = object()


@pytest.mark.parametrize(
    "value",
    [MISSING, "Unknown", "meter_values", "meterValues", "", None, 7, ["MeterValues"], {"a": 1}],
    ids=[
        "missing",
        "unknown",
        "snake-case",
        "wrong-case",
        "empty",
        "null",
        "number",
        "list",
        "dict",
    ],
)
def test_decode_unknown_event_type_reason(value: object) -> None:
    document = wire(meter_values())
    if value is MISSING:
        drop_path(document, ("event_type",))
    else:
        set_path(document, ("event_type",), value)

    error = contract_error(dumps(document))

    assert error.reason is REASONS.UNKNOWN_EVENT_TYPE
    assert all(event_type.value in error.detail for event_type in EventType)


@pytest.mark.parametrize("version", ["2.0", "2.7", "9.0", "10.1", "0.9", "2", "01.0"])
def test_decode_major_2_unsupported(version: str) -> None:
    document = wire(meter_values())
    document["schema_version"] = version

    error = contract_error(dumps(document))

    assert error.reason is REASONS.UNSUPPORTED_SCHEMA_VERSION


def test_decode_unsupported_major_wins_over_every_other_problem() -> None:
    """A payload of a newer major cannot be read at all, so no other finding is meaningful."""
    document = wire(meter_values())
    document["schema_version"] = "2.0"
    document["payload"]["meter_wh"] = "broken"
    del document["charge_point_id"]
    assert contract_error(dumps(document)).reason is REASONS.UNSUPPORTED_SCHEMA_VERSION

    new_event_type = {"schema_version": "2.0", "event_type": "FutureEvent", "payload": [1]}
    assert contract_error(dumps(new_event_type)).reason is REASONS.UNSUPPORTED_SCHEMA_VERSION


@pytest.mark.parametrize(
    "version",
    [MISSING, "1", "1.x", "abc", "1.0.0", "", None, 2, 1.0, ["1.0"]],
    ids=[
        "missing",
        "no-minor",
        "bad-minor",
        "word",
        "three-parts",
        "empty",
        "null",
        "int",
        "float",
        "list",
    ],
)
def test_decode_malformed_schema_version_is_a_field_error(version: object) -> None:
    document = wire(meter_values())
    if version is MISSING:
        drop_path(document, ("schema_version",))
    else:
        set_path(document, ("schema_version",), version)

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("schema_version: ")


@pytest.mark.parametrize("event", ALL_EVENTS, ids=type_name)
def test_decode_minor_1_1_accepted_and_unknown_field_ignored(event: Any) -> None:
    document = wire(event)
    document["schema_version"] = "1.1"
    document["added_in_1_1"] = {"nested": [1, 2]}
    document["payload"]["also_added_in_1_1"] = "x"

    decoded = decode_event(dumps(document))

    assert decoded.schema_version == "1.1"
    assert decoded == event.model_copy(update={"schema_version": "1.1"})


def test_decode_wrong_type_reports_field_path() -> None:
    document = wire(meter_values())
    set_path(document, ("payload", "meter_wh"), "lots")

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("payload.meter_wh: ")
    assert "MeterValues" not in error.detail  # the union tag is not part of the path


def test_decode_reports_every_failing_field_in_one_error() -> None:
    document = wire(meter_values())
    set_path(document, ("connector_id",), 0)
    set_path(document, ("payload", "meter_wh"), -1)
    set_path(document, ("payload", "power_w"), "fast")

    error = contract_error(dumps(document))

    paths = [part.split(": ")[0] for part in error.detail.split("; ")]
    assert sorted(paths) == ["connector_id", "payload.meter_wh", "payload.power_w"]


def test_decode_missing_field_reports_its_path() -> None:
    document = wire(meter_values())
    drop_path(document, ("payload", "power_w"))

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("payload.power_w: ")
    assert "required" in error.detail


def test_decode_session_end_before_start_is_reported_for_the_event() -> None:
    document = wire(session_ended())
    document["payload"]["started_at"] = EVENT_TIME.replace(second=31).isoformat()

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("event: ")
    assert "started_at" in error.detail
    assert "event_time" in error.detail


def test_decode_payment_total_mismatch_is_reported_for_the_payload() -> None:
    document = wire(payment_receipt())
    document["payload"]["price_total"] = "19.45"

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("payload: ")
    assert "price_total" in error.detail


def test_decode_naive_datetime_is_a_field_error() -> None:
    document = wire(meter_values())
    document["event_time"] = "2026-11-03T10:15:30"

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("event_time: ")


@pytest.mark.parametrize(
    "value",
    ["0001-01-01T00:00:00+02:00", "9999-12-31T23:59:59-02:00"],
    ids=["before-year-1-in-utc", "after-year-9999-in-utc"],
)
def test_decode_datetime_outside_the_utc_range_is_a_field_error(value: str) -> None:
    document = wire(meter_values())
    document["event_time"] = value

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("event_time: ")


@pytest.mark.parametrize(
    ("path", "text"),
    [
        pytest.param(("event_time",), "1700000000", id="epoch-seconds"),
        pytest.param(("event_time",), "2026-11-03 10:15:30Z", id="space-instead-of-T"),
        pytest.param(("event_time",), "2026-11-03t10:15:30z", id="lowercase-t-and-z"),
        pytest.param(("produced_at",), "2026-11-03T10:15Z", id="no-seconds"),
        pytest.param(("payload", "started_at"), "2026-11-03T09:33:30+0200", id="offset-no-colon"),
        pytest.param(("event_time",), "2026-11-03T10:15:30,250Z", id="comma-fraction"),
        pytest.param(("event_time",), "2026-11-03T10:15:30+19:00", id="offset-beyond-18-hours"),
        pytest.param(("produced_at",), "2026-11-03T10:15:30+02:60", id="offset-minutes-60"),
        pytest.param(("event_id",), "0198a1f27b3c7d4e8a5f1c2d3e4f5a6b", id="uuid-no-hyphens"),
        pytest.param(("payload", "session_id"), f"urn:uuid:{SESSION_ID}", id="uuid-urn"),
        pytest.param(("payload", "session_id"), f"{{{SESSION_ID}}}", id="uuid-braces"),
    ],
)
def test_decode_rejects_a_date_or_uuid_that_is_not_in_the_canonical_form(
    path: tuple[str, ...], text: str
) -> None:
    """Pydantic reads these spellings, and the JSON Schema rejects them."""
    document = wire(session_ended())
    set_path(document, path, text)

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith(".".join(path) + ": ")
    assert text not in error.detail


def test_decode_says_which_spelling_a_date_and_a_uuid_must_have() -> None:
    """A producer in another language reads this in the dead-letter queue."""
    document = wire(meter_values())
    document["event_time"] = "yesterday"
    document["event_id"] = "tomorrow"

    error = contract_error(dumps(document))

    assert sorted(error.detail.split("; ")) == [
        "event_id: Input should be a UUID in the hyphenated 8-4-4-4-12 form",
        "event_time: Input should be an RFC 3339 date-time with seconds and an offset, "
        "such as '2026-11-03T10:15:30Z'",
    ]


@pytest.mark.parametrize(
    "text",
    [
        "2026-13-45T25:61:61Z",
        "2026-11-03T23:59:60Z",
        "2026-02-30T10:15:30Z",
        "2026-04-31T10:15:30Z",
    ],
)
def test_decode_never_quotes_a_date_with_the_right_shape_and_an_impossible_value(text: str) -> None:
    """The ``ValueError`` of ``fromisoformat`` names the text, so it must neither leak nor chain."""
    document = wire(meter_values())
    document["event_time"] = text

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("event_time: ")
    assert text not in error.detail
    assert text not in str(error)
    assert text not in repr(error)
    assert error.__cause__ is None
    assert error.__context__ is None


def test_decode_keeps_the_microseconds_of_a_fraction_and_drops_the_rest() -> None:
    """The reader truncates to microseconds, like Spark, instead of rejecting a longer fraction."""
    document = wire(meter_values())
    document["event_time"] = "2026-11-03T10:15:30.123456789Z"

    decoded = decode_event(dumps(document))

    assert decoded.event_time == datetime(2026, 11, 3, 10, 15, 30, 123_456, tzinfo=UTC)


# --- decoding: JSON types are not coerced ----------------------------------------------------

WRONG_JSON_TYPES = [
    case(meter_values, "payload.meter_wh", "1234", "numeric-string-for-integer"),
    case(meter_values, "payload.meter_wh", True, "boolean-for-integer"),
    case(meter_values, "payload.meter_wh", 1234.0, "float-for-integer"),
    case(meter_values, "payload.power_w", "7360.5", "string-for-float"),
    case(meter_values, "connector_id", "2", "string-for-connector"),
    case(meter_values, "event_time", 1_790_000_000, "unix-timestamp"),
    case(heartbeat, "payload.uptime_s", "864000", "string-for-integer"),
    case(payment_receipt, "payload.currency", ["EUR"], "list-for-string"),
    case(payment_receipt, "payload.receipt_id", 12345, "number-for-uuid"),
    case(payment_receipt, "payload.energy_kwh", 31.25, "number-for-decimal"),
    case(payment_receipt, "payload.price_total", 19, "integer-for-decimal"),
    case(payment_receipt, "payload.vat_rate", 0.21, "number-for-vat-rate"),
    case(payment_receipt, "payload.price_energy", True, "boolean-for-decimal"),
    case(payment_receipt, "payload.price_time", None, "null-for-decimal"),
]


@pytest.mark.parametrize(("build", "path", "value"), WRONG_JSON_TYPES)
def test_decode_does_not_coerce_json_types(
    build: Any, path: tuple[str, ...], value: object
) -> None:
    document = wire(build())
    set_path(document, path, value)

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith(".".join(path) + ": ")


def test_decode_accepts_an_integer_where_a_float_is_expected() -> None:
    document = wire(meter_values())
    document["payload"]["power_w"] = 7000

    decoded = decode_event(dumps(document))

    assert decoded.payload.power_w == 7000.0


@pytest.mark.parametrize(
    ("field", "text", "number"),
    [
        ("energy_kwh", "31.250", "31.250"),
        ("energy_kwh", "31.250", "123456789012345678.123456789"),
        ("price_energy", "18.44", "18"),
        ("price_total", "19.44", "19.44"),
        ("vat_rate", "0.21", "0.21"),
    ],
)
def test_decode_rejects_a_decimal_sent_as_a_json_number(field: str, text: str, number: str) -> None:
    """A JSON number goes through a float first, so ``31.250`` would arrive as ``31.25``."""
    raw = dumps(wire(payment_receipt()))
    quoted = f'"{field}": "{text}"'.encode()
    assert quoted in raw

    error = contract_error(raw.replace(quoted, f'"{field}": {number}'.encode()))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith(f"payload.{field}: ")


@pytest.mark.parametrize(
    "text",
    ["+31.25", " 31.25", "3_1.25", "1E+3", "-0", "".join(chr(0x660 + digit) for digit in (3, 1))],
    ids=["plus-sign", "leading-space", "underscore", "exponent", "negative-zero", "arabic-digits"],
)
def test_decode_rejects_decimal_text_that_is_not_plain_canonical(text: str) -> None:
    document = wire(payment_receipt())
    document["payload"]["energy_kwh"] = text

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("payload.energy_kwh: ")


#: Amounts whose exponent used to escape as ``decimal.Overflow`` when the two prices were added.
EXTREME_DECIMALS = [
    pytest.param({"price_energy": "1E+1000000"}, ["price_energy"], id="price-energy"),
    pytest.param({"price_time": "1E+1000000"}, ["price_time"], id="price-time"),
    pytest.param(
        {"price_energy": "1E+999999", "price_time": "9E+999999"},
        ["price_energy", "price_time"],
        id="prices-that-overflow-together",
    ),
    pytest.param({"price_total": "1E+1000000"}, ["price_total"], id="price-total"),
    pytest.param({"energy_kwh": "1E-1000000"}, ["energy_kwh"], id="tiny-energy"),
    pytest.param({"vat_rate": "9E+999999"}, ["vat_rate"], id="vat-rate"),
]


@pytest.mark.parametrize(("changes", "reported"), EXTREME_DECIMALS)
def test_decode_extreme_decimal_exponents_are_field_errors(
    changes: dict[str, str], reported: list[str]
) -> None:
    document = wire(payment_receipt())
    document["payload"].update(changes)

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    paths = [part.split(": ")[0] for part in error.detail.split("; ")]
    assert paths == [f"payload.{name}" for name in reported]


@pytest.mark.parametrize(
    ("value", "accepted"), [(2**63 - 1, True), (2**63, False)], ids=["int64-max", "above-int64"]
)
def test_decode_integers_must_fit_a_bigint(value: int, accepted: bool) -> None:
    document = wire(meter_values())
    document["payload"]["meter_wh"] = value

    if accepted:
        assert decode_event(dumps(document)).payload.meter_wh == value
        return
    error = contract_error(dumps(document))
    assert error.reason is REASONS.VALIDATION_FAILED
    assert error.detail.startswith("payload.meter_wh: ")


@pytest.mark.parametrize(
    "amount",
    [Decimal("1E+2"), Decimal("0E+2"), Decimal("-0"), Decimal("-0.00"), Decimal("1.50")],
    ids=[
        "positive-exponent",
        "zero-with-exponent",
        "negative-zero",
        "negative-zero-scale",
        "scale",
    ],
)
def test_decimals_round_trip_as_plain_canonical_text(amount: Decimal) -> None:
    """Whatever the model accepts is written as text that the decoder accepts again."""
    document = wire(payment_receipt())
    document["payload"].update(
        energy_kwh=amount,
        price_energy=amount,
        price_time=Decimal(0),
        price_total=amount,
        vat_rate=amount if amount <= 1 else Decimal(1),
    )
    event = PaymentReceipt.model_validate(document)

    encoded = encode_event(event)

    payload = json.loads(encoded)["payload"]
    for name in ("energy_kwh", "price_energy", "price_time", "price_total", "vat_rate"):
        assert re.fullmatch(r"[0-9]+(\.[0-9]+)?", payload[name]), f"{name}: {payload[name]}"
    assert decode_event(encoded) == event


# --- decoding: nothing from the input is ever echoed -----------------------------------------

SENTINEL = "SENTINEL-" + "7f3a9c"


def test_decode_error_detail_never_contains_input_values() -> None:
    document = wire(session_ended())
    paths = [
        ("event_id",),
        ("charge_point_id",),
        ("event_time",),
        ("connector_id",),
        ("payload", "session_id"),
        ("payload", "driver_pseudo_id"),
        ("payload", "meter_stop_wh"),
        ("payload", "stop_reason"),
        ("payload", "started_at"),
    ]
    for path in paths:
        set_path(document, path, SENTINEL)

    error = contract_error(dumps(document))

    assert error.reason is REASONS.VALIDATION_FAILED
    assert all(".".join(path) in error.detail for path in paths)  # every field is reported...
    assert "SENTINEL" not in error.detail  # ...but none of the values is
    assert "7f3a9c" not in error.detail
    assert "found" not in error.detail  # the UUID parser quotes the first bad character


def _raw_with_sentinel(kind: str) -> bytes:
    document = wire(meter_values())
    if kind == "invalid-json":
        return b'{"driver": "' + SENTINEL.encode() + b'"'
    if kind == "event-type":
        document["event_type"] = SENTINEL
    elif kind == "major":
        document["schema_version"] = "2.0-" + SENTINEL
    else:
        document["schema_version"] = SENTINEL
    return dumps(document)


@pytest.mark.parametrize(
    ("kind", "reason"),
    [
        ("invalid-json", REASONS.INVALID_JSON),
        ("event-type", REASONS.UNKNOWN_EVENT_TYPE),
        ("major", REASONS.UNSUPPORTED_SCHEMA_VERSION),
        ("version-format", REASONS.VALIDATION_FAILED),
    ],
)
def test_every_reason_keeps_the_input_out_of_the_error(
    kind: str, reason: ContractErrorReason
) -> None:
    error = contract_error(_raw_with_sentinel(kind))

    assert error.reason is reason
    assert "SENTINEL" not in error.detail
    assert "SENTINEL" not in str(error)
    assert "SENTINEL" not in repr(error)


@pytest.mark.parametrize("kind", ["invalid-json", "event-type", "major", "version-format"])
def test_contract_error_chains_nothing(kind: str) -> None:
    """The pydantic and JSON errors hold the offending input; the contract error must not."""
    error = contract_error(_raw_with_sentinel(kind))

    assert error.__cause__ is None
    assert error.__context__ is None


# --- decoding: the malformed messages the simulator injects ----------------------------------


def _malformed_variants() -> dict[str, tuple[bytes, ContractErrorReason]]:
    missing_field = wire(meter_values())
    drop_path(missing_field, ("payload", "voltage_v"))
    wrong_type = wire(meter_values())
    set_path(wrong_type, ("payload", "current_a"), "high")
    unknown_version = wire(meter_values())
    unknown_version["schema_version"] = "9.0"
    return {
        "broken-json": (encode_event(meter_values())[:-7], REASONS.INVALID_JSON),
        "missing-field": (dumps(missing_field), REASONS.VALIDATION_FAILED),
        "wrong-type": (dumps(wrong_type), REASONS.VALIDATION_FAILED),
        "unknown-schema-version": (dumps(unknown_version), REASONS.UNSUPPORTED_SCHEMA_VERSION),
    }


@pytest.mark.parametrize("variant", list(_malformed_variants()))
def test_malformed_variants_map_to_their_reason(variant: str) -> None:
    raw, reason = _malformed_variants()[variant]

    assert contract_error(raw).reason is reason


# --- decoding: input forms -------------------------------------------------------------------


def test_decode_accepts_bytes_and_str() -> None:
    raw = encode_event(heartbeat())

    assert decode_event(raw) == decode_event(raw.decode()) == heartbeat()


def test_decode_uses_the_last_of_two_equal_keys_for_every_check() -> None:
    """The version gate and the typed validation must read the same value of a repeated key."""
    valid = dumps(wire(meter_values()))

    later_v2 = valid[:-1] + b', "schema_version": "2.0"}'
    assert contract_error(later_v2).reason is REASONS.UNSUPPORTED_SCHEMA_VERSION

    earlier_v2 = b'{"schema_version": "2.0", ' + valid[1:]
    assert decode_event(earlier_v2) == meter_values()


def test_decode_only_ever_raises_contract_error() -> None:
    """Random damage to valid messages is either decoded or rejected with a ``ContractError``."""
    rng = random.Random(20261103)
    seeds = [encode_event(event) for event in ALL_EVENTS]
    outcomes: collections.Counter[str] = collections.Counter()

    for _ in range(3_000):
        raw = bytearray(rng.choice(seeds))
        for _ in range(rng.randint(1, 8)):
            action, position = rng.random(), rng.randrange(len(raw))
            if action < 0.5:
                raw[position] = rng.getrandbits(8)
            elif action < 0.75:
                del raw[position]
            else:
                raw.insert(position, rng.getrandbits(8))
        try:
            decode_event(bytes(raw))
        except ContractError:
            outcomes["rejected"] += 1
        else:
            outcomes["decoded"] += 1

    assert outcomes["rejected"] > 0
    assert outcomes["decoded"] > 0


HOSTILE_VALUES = {
    "integer": [2**63, 10**20, 10**400, -(10**400), 0.5, 1e400, True, None, [], {}, "x"],
    "float": [10**400, -(10**400), 1e400, -1e400, 1e-400, True, None, [], {}, "x"],
    "decimal": [
        *["1E+1000000", "1E-1000000", "9E+999999", "9" * 5000, "0." + "0" * 5000 + "1"],
        *["NaN", "sNaN", "Infinity", "-0", 1, 1.5, 10**400, True, None, [], {}],
    ],
    "datetime": [
        *["0001-01-01T00:00:00+23:59", "9999-12-31T23:59:59-23:59", "0000-01-01T00:00:00Z"],
        *["0001-01-01T00:00:00+18:00", "9999-12-31T23:59:59-18:00"],
        *["2026-13-45T25:61:61Z", "2026-11-03T10:15:30+25:00", "20261103T101530Z", "2026-11-03"],
        *["2026-11-03T10:15:30.123456789Z", "", 0, -1, 10**400, None, [], {}],
    ],
    "uuid": ["", "x" * 10_000, 5, None, [], {}],
    "string": ["x" * 100_000, chr(0), 5, None, [], {}],
}
FIELDS_BY_KIND = {
    "integer": (
        *("meter_wh", "uptime_s", "pepper_version", "meter_start_wh", "meter_stop_wh"),
        *("signal_dbm", "connector_id"),
    ),
    "float": ("power_w", "voltage_v", "current_a", "soc_pct", "temperature_c"),
    "decimal": ("energy_kwh", "price_energy", "price_time", "price_total", "vat_rate"),
    "datetime": ("event_time", "produced_at", "started_at"),
    "uuid": ("event_id", "session_id", "receipt_id"),
    "string": ("firmware_version", "tariff_id", "info"),
}


def field_path(document: dict[str, Any], name: str) -> tuple[str, ...] | None:
    """Where ``name`` sits in ``document``: in the envelope, in the payload, or nowhere."""
    if name in document:
        return (name,)
    if name in document["payload"]:
        return ("payload", name)
    return None


def test_decode_survives_hostile_values_in_every_typed_field() -> None:
    """Extreme numbers, dates and ids are rejected with a ``ContractError``, never another error."""
    escaped = []
    for event in ALL_EVENTS:
        base = wire(event)
        for kind, names in FIELDS_BY_KIND.items():
            for name in names:
                if (path := field_path(base, name)) is None:
                    continue  # this event type does not have the field
                for value in HOSTILE_VALUES[kind]:
                    document = json.loads(json.dumps(base))
                    set_path(document, path, value)
                    try:
                        decode_event(json.dumps(document).encode())
                    except ContractError:
                        pass
                    except Exception as error:
                        escaped.append(f"{type(error).__name__} at {event.event_type}.{name}")

    assert not escaped, sorted(set(escaped))


# --- ContractError ---------------------------------------------------------------------------


def test_contract_error_reasons() -> None:
    assert [reason.value for reason in ContractErrorReason] == [
        "INVALID_JSON",
        "UNKNOWN_EVENT_TYPE",
        "UNSUPPORTED_SCHEMA_VERSION",
        "VALIDATION_FAILED",
    ]


def test_contract_error_exposes_reason_and_detail() -> None:
    error = ContractError(REASONS.INVALID_JSON, "boom")

    assert isinstance(error, Exception)
    assert error.reason is REASONS.INVALID_JSON
    assert error.detail == "boom"
    assert str(error) == "INVALID_JSON: boom"


def test_contract_error_survives_copying() -> None:
    """Exceptions are rebuilt from ``args`` when copied or sent between processes."""
    error = ContractError(REASONS.VALIDATION_FAILED, "payload.meter_wh: bad")

    copied = copy.copy(error)

    assert (copied.reason, copied.detail) == (error.reason, error.detail)
