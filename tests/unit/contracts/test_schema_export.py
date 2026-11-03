"""JSON Schema export: the files describe the wire format, agree with the decoder and never drift.

The schemas under ``schemas/`` are the contract a producer validates against, so they describe the
JSON that ``encode_event`` writes and ``decode_event`` reads, not what pydantic would coerce in
Python. The tests below check the committed files against the models, then check the schema and
the decoder against each other on the same documents.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from pydantic import TypeAdapter, ValidationError

from streamhouse.contracts import (
    EVENT_MODELS,
    BaseEvent,
    ContractError,
    Event,
    EventType,
    decode_event,
    encode_event,
    export_schemas,
    wire_json_schema,
)
from streamhouse.contracts.events import (
    INT64_MAX,
    WIRE_DATETIME_REGEX,
    WIRE_DECIMAL_REGEX,
    WIRE_UUID_REGEX,
    UtcDatetime,
)
from tests.unit.contracts.factories import (
    ALL_EVENTS,
    BUILDERS,
    DRIVER_PSEUDO_ID,
    EVENT_ID,
    case,
    drop_path,
    dumps,
    heartbeat,
    meter_values,
    payment_receipt,
    session_ended,
    session_started,
    set_path,
    status_notification,
    wire,
)

SCHEMAS_DIR = Path(__file__).resolve().parents[3] / "schemas"
FILE_NAMES = [f"{event_type.value}.v1.json" for event_type in EventType]
DRAFT_2020_12 = "https://json-schema.org/draft/2020-12/schema"
DECIMAL_PATTERN = r"^[0-9]+(\.[0-9]+)?$"
INT64_MIN = -(2**63)

#: Characters that look like digits and are not ASCII, built with ``chr`` so that the source file
#: stays free of ambiguous Unicode.
ARABIC_INDIC_ONE = chr(0x0661)
FULLWIDTH_ONE = chr(0xFF11)


# --- helpers ---------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def exported(tmp_path_factory: pytest.TempPathFactory) -> list[Path]:
    """The files that one export writes, in the order of ``EventType``."""
    return export_schemas(tmp_path_factory.mktemp("schemas"))


@pytest.fixture(scope="module")
def schemas(exported: list[Path]) -> Mapping[EventType, dict[str, Any]]:
    """The schema of each event type, read back from the files that the export writes."""
    return {
        event_type: json.loads(path.read_text(encoding="utf-8"))
        for event_type, path in zip(EventType, exported, strict=True)
    }


@pytest.fixture(scope="module")
def validators(
    schemas: Mapping[EventType, dict[str, Any]],
) -> Mapping[EventType, Draft202012Validator]:
    """A validator per event type that, like most, treats ``format`` as an annotation only.

    That is the weakest validator a producer may use, so what it rejects, any of them rejects.
    """
    return {event_type: Draft202012Validator(schema) for event_type, schema in schemas.items()}


def payload_schema(schema: Mapping[str, Any]) -> dict[str, Any]:
    """The schema of the ``payload`` object, resolved from ``$defs``."""
    reference = schema["properties"]["payload"]["$ref"]
    return dict(schema["$defs"][reference.rsplit("/", 1)[-1]])


def payload_property(schema: Mapping[str, Any], name: str) -> dict[str, Any]:
    return dict(payload_schema(schema)["properties"][name])


def without_null(schema: Mapping[str, Any]) -> dict[str, Any]:
    """The non-null alternative of an optional property (``anyOf`` of the type and ``null``)."""
    (only,) = (alternative for alternative in schema["anyOf"] if alternative["type"] != "null")
    return dict(only)


def walk(node: object) -> Iterator[dict[str, Any]]:
    """Every object nested anywhere in a JSON document."""
    if isinstance(node, dict):
        yield node
        for child in node.values():
            yield from walk(child)
    elif isinstance(node, list):
        for child in node:
            yield from walk(child)


def is_sorted_everywhere(node: object) -> bool:
    if isinstance(node, dict):
        keys = list(node)
        return keys == sorted(keys) and all(is_sorted_everywhere(child) for child in node.values())
    if isinstance(node, list):
        return all(is_sorted_everywhere(child) for child in node)
    return True


# --- the files -------------------------------------------------------------------------------


def test_export_writes_one_versioned_file_per_event_type(tmp_path: Path) -> None:
    written = export_schemas(tmp_path)

    assert written == [tmp_path / name for name in FILE_NAMES]
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(FILE_NAMES)


def test_export_creates_the_output_directory(tmp_path: Path) -> None:
    out_dir = tmp_path / "does" / "not" / "exist"

    written = export_schemas(out_dir)

    assert all(path.is_file() for path in written)
    assert all(path.parent == out_dir for path in written)


def test_export_overwrites_and_is_repeatable(tmp_path: Path) -> None:
    first = export_schemas(tmp_path)
    expected = {path: path.read_bytes() for path in first}
    first[0].write_text("stale", encoding="utf-8")

    second = export_schemas(tmp_path)

    assert second == first
    assert {path: path.read_bytes() for path in second} == expected


def test_committed_schemas_match_models(tmp_path: Path) -> None:
    exported = export_schemas(tmp_path)

    committed = sorted(path.name for path in SCHEMAS_DIR.glob("*.json"))
    assert committed == sorted(path.name for path in exported), (
        "schemas/ holds files that no event type produces, or lacks some: run `make schemas`"
    )
    for path in exported:
        assert (SCHEMAS_DIR / path.name).read_bytes() == path.read_bytes(), (
            f"schemas/{path.name} is out of date with the models: run `make schemas` and commit it"
        )


@pytest.mark.parametrize("index", range(len(FILE_NAMES)), ids=FILE_NAMES)
def test_files_have_sorted_keys_two_space_indent_and_one_final_newline(
    exported: list[Path], index: int
) -> None:
    # The committed files are the same bytes (see the test above), so this holds for them too.
    text = exported[index].read_bytes().decode("utf-8")

    assert text.endswith("}\n")
    assert "\r" not in text
    assert not any(line != line.rstrip() for line in text.splitlines())
    assert is_sorted_everywhere(json.loads(text))
    assert text == json.dumps(json.loads(text), indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    assert text.splitlines()[1].startswith('  "')  # two spaces, not one tab or four spaces


# --- what the schemas say --------------------------------------------------------------------


@pytest.mark.parametrize("event_type", list(EventType))
def test_schemas_are_valid_draft_2020_12_documents(
    schemas: Mapping[EventType, dict[str, Any]], event_type: EventType
) -> None:
    schema = schemas[event_type]

    assert schema["$schema"] == DRAFT_2020_12
    assert "make schemas" in schema["$comment"]  # whoever opens the file learns where it comes from
    Draft202012Validator.check_schema(schema)


@pytest.mark.parametrize("event_type", list(EventType))
def test_each_schema_pins_its_event_type(
    schemas: Mapping[EventType, dict[str, Any]], event_type: EventType
) -> None:
    schema = schemas[event_type]

    assert schema["title"] == event_type.value
    assert schema["properties"]["event_type"]["const"] == event_type.value
    assert schema["type"] == "object"


@pytest.mark.parametrize("event_type", list(EventType))
def test_required_fields_are_the_ones_without_a_default(
    schemas: Mapping[EventType, dict[str, Any]], event_type: EventType
) -> None:
    model = EVENT_MODELS[event_type]
    payload_model = model.model_fields["payload"].annotation
    assert payload_model is not None
    schema = schemas[event_type]

    assert schema["required"] == [n for n, f in model.model_fields.items() if f.is_required()]
    assert payload_schema(schema)["required"] == [
        n for n, f in payload_model.model_fields.items() if f.is_required()
    ]


def test_optional_fields_accept_null(schemas: Mapping[EventType, dict[str, Any]]) -> None:
    schema = schemas[EventType.MeterValues]

    for name in ("session_id", "driver_pseudo_id", "soc_pct", "temperature_c"):
        assert {"type": "null"} in payload_property(schema, name)["anyOf"], name


@pytest.mark.parametrize(
    ("event_type", "expected"),
    [
        (EventType.MeterValues, {"type": "integer", "minimum": 1, "maximum": 8}),
        (EventType.StatusNotification, {"type": "integer", "minimum": 0, "maximum": 8}),
        (EventType.Heartbeat, {"type": "null", "default": None}),
        (EventType.SessionStarted, {"type": "integer", "minimum": 1, "maximum": 8}),
        (EventType.SessionEnded, {"type": "integer", "minimum": 1, "maximum": 8}),
        (EventType.PaymentReceipt, {"type": "integer", "minimum": 1, "maximum": 8}),
    ],
)
def test_connector_rule_of_each_event_type(
    schemas: Mapping[EventType, dict[str, Any]], event_type: EventType, expected: dict[str, Any]
) -> None:
    connector = dict(schemas[event_type]["properties"]["connector_id"])
    connector.pop("title")

    assert connector == expected


@pytest.mark.parametrize(
    ("name", "digits", "places", "limits"),
    [
        ("energy_kwh", 12, 3, ["not less than 0"]),
        ("price_energy", 12, 2, ["not less than 0"]),
        ("price_time", 12, 2, ["not less than 0"]),
        ("price_total", 12, 2, ["not less than 0"]),
        ("vat_rate", 5, 4, ["not less than 0", "not greater than 1"]),
    ],
)
def test_decimals_are_plain_text_with_their_bounds_in_the_description(
    schemas: Mapping[EventType, dict[str, Any]],
    name: str,
    digits: int,
    places: int,
    limits: list[str],
) -> None:
    prop = payload_property(schemas[EventType.PaymentReceipt], name)

    assert prop["type"] == "string"
    assert prop["pattern"] == DECIMAL_PATTERN
    # One definition, in ``events``, for the decoder and for the schema, like the UUID and the date.
    assert prop["pattern"] == f"^{WIRE_DECIMAL_REGEX}$"
    assert not {"anyOf", "oneOf", "minimum", "maximum", "format"} & set(prop)
    assert f"at most {digits} digits, {places} of them after the point" in prop["description"]
    assert all(limit in prop["description"] for limit in limits)
    assert "never a JSON number" in prop["description"]


def test_no_decimal_is_left_as_a_number_or_string_anywhere(
    schemas: Mapping[EventType, dict[str, Any]],
) -> None:
    # The pydantic default for a decimal is ``anyOf [number, string]``, which the decoder rejects.
    for schema in schemas.values():
        for node in walk(schema):
            alternatives = {alternative.get("type") for alternative in node.get("anyOf", [])}
            assert not {"number", "string"} <= alternatives


@pytest.mark.parametrize(
    ("event_type", "name", "minimum", "maximum"),
    [
        (EventType.MeterValues, "meter_wh", 0, INT64_MAX),
        (EventType.Heartbeat, "uptime_s", 0, INT64_MAX),
        (EventType.Heartbeat, "signal_dbm", -120, 0),
        (EventType.SessionStarted, "pepper_version", 1, INT64_MAX),
        (EventType.SessionStarted, "meter_start_wh", 0, INT64_MAX),
        (EventType.SessionEnded, "meter_stop_wh", 0, INT64_MAX),
    ],
)
def test_integers_carry_their_bounds(
    schemas: Mapping[EventType, dict[str, Any]],
    event_type: EventType,
    name: str,
    minimum: int,
    maximum: int,
) -> None:
    prop = payload_property(schemas[event_type], name)
    prop = without_null(prop) if "anyOf" in prop else prop

    assert (prop["type"], prop["minimum"], prop["maximum"]) == ("integer", minimum, maximum)


#: Free text: the event type, the name in its payload and the longest text it takes.
BOUNDED_TEXTS = [
    pytest.param(EventType.Heartbeat, "firmware_version", 50, id="firmware_version"),
    pytest.param(EventType.SessionStarted, "tariff_id", 36, id="session-started-tariff_id"),
    pytest.param(EventType.PaymentReceipt, "tariff_id", 36, id="payment-receipt-tariff_id"),
    pytest.param(EventType.StatusNotification, "info", 50, id="info"),
]


@pytest.mark.parametrize(("event_type", "name", "longest"), BOUNDED_TEXTS)
def test_free_text_carries_its_length_bounds(
    schemas: Mapping[EventType, dict[str, Any]], event_type: EventType, name: str, longest: int
) -> None:
    prop = payload_property(schemas[event_type], name)
    prop = without_null(prop) if "anyOf" in prop else prop

    assert (prop["type"], prop["minLength"], prop["maxLength"]) == ("string", 1, longest)


def test_every_free_text_has_a_length_bound(schemas: Mapping[EventType, dict[str, Any]]) -> None:
    # A string that is not an enumeration, a constant or in a fixed form is free text. A new one
    # without bounds would be tightened later at the cost of the readers, so it must not pass.
    free_texts = [
        node
        for schema in schemas.values()
        for node in walk(schema)
        if node.get("type") == "string" and not {"pattern", "format", "enum", "const"} & set(node)
    ]

    assert len(free_texts) >= len(BOUNDED_TEXTS)
    for node in free_texts:
        assert 1 <= node.get("minLength", 0) <= node.get("maxLength", 0), f"unbounded: {node}"


def test_every_integer_fits_a_bigint(schemas: Mapping[EventType, dict[str, Any]]) -> None:
    # A new unbounded ``int`` would make the Spark ``BIGINT`` column lossy: it must not pass.
    integers = [
        node
        for schema in schemas.values()
        for node in walk(schema)
        if node.get("type") == "integer"
    ]

    assert len(integers) >= 11
    for node in integers:
        assert INT64_MIN <= node["minimum"] <= node["maximum"] <= INT64_MAX


@pytest.mark.parametrize(
    ("event_type", "name", "in_payload"),
    [
        (EventType.MeterValues, "event_time", False),
        (EventType.MeterValues, "produced_at", False),
        (EventType.SessionEnded, "started_at", True),
    ],
)
def test_datetimes_are_date_time_strings_with_an_offset(
    schemas: Mapping[EventType, dict[str, Any]], event_type: EventType, name: str, in_payload: bool
) -> None:
    schema = schemas[event_type]
    prop = payload_property(schema, name) if in_payload else schema["properties"][name]

    assert prop["type"] == "string"
    assert prop["format"] == "date-time"
    # ``format`` is only an annotation for most validators: the pattern is what rejects naive times.
    assert prop["pattern"].endswith("(?:Z|[+-](?:(?:0[0-9]|1[0-7]):[0-5][0-9]|18:00))$")


@pytest.mark.parametrize(
    ("event_type", "name", "in_payload"),
    [
        (EventType.MeterValues, "event_id", False),
        (EventType.PaymentReceipt, "receipt_id", True),
        (EventType.PaymentReceipt, "session_id", True),
        (EventType.SessionStarted, "session_id", True),
    ],
)
def test_uuids_are_uuid_strings(
    schemas: Mapping[EventType, dict[str, Any]], event_type: EventType, name: str, in_payload: bool
) -> None:
    schema = schemas[event_type]
    prop = payload_property(schema, name) if in_payload else schema["properties"][name]

    assert prop["type"] == "string"
    assert prop["format"] == "uuid"
    assert prop["pattern"].startswith("^[0-9a-fA-F]{8}-")


def test_the_rule_that_ties_the_total_to_its_parts_is_in_the_published_description(
    schemas: Mapping[EventType, dict[str, Any]],
) -> None:
    # JSON Schema cannot express ``price_total == price_energy + price_time``: the text says it.
    description = payload_schema(schemas[EventType.PaymentReceipt])["description"]

    assert "price_total" in description
    assert "price_energy" in description
    assert "price_time" in description


# --- the schema and the decoder agree --------------------------------------------------------


@pytest.mark.parametrize("event", ALL_EVENTS, ids=lambda event: event.event_type.value)
def test_encoded_events_validate_against_schema(
    validators: Mapping[EventType, Draft202012Validator], event: Event
) -> None:
    document = json.loads(encode_event(event))

    validators[event.event_type].validate(document)
    # A validator that asserts ``format`` agrees: the formats are not just decoration.
    Draft202012Validator(
        validators[event.event_type].schema, format_checker=FormatChecker(formats=("uuid",))
    ).validate(document)


def _every_path() -> Iterator[tuple[Any, tuple[str, ...], bool]]:
    """Each builder with each field of the event and of its payload, and whether it is required."""
    for build in BUILDERS.values():
        model = type(build())
        payload_model = model.model_fields["payload"].annotation
        assert payload_model is not None
        for name, field in model.model_fields.items():
            yield build, (name,), field.is_required()
        for name, field in payload_model.model_fields.items():
            yield build, ("payload", name), field.is_required()


REQUIRED_PATHS = [
    pytest.param(build, path, id=f"{build.__name__}.{'.'.join(path)}")
    for build, path, required in _every_path()
    if required
]
OPTIONAL_PATHS = [
    pytest.param(build, path, id=f"{build.__name__}.{'.'.join(path)}")
    for build, path, required in _every_path()
    if not required
]


@pytest.mark.parametrize(("build", "path"), REQUIRED_PATHS)
def test_a_missing_required_field_is_rejected_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator], build: Any, path: tuple[str, ...]
) -> None:
    document = wire(build())
    drop_path(document, path)

    assert not validators[build().event_type].is_valid(document)
    with pytest.raises(ContractError):
        decode_event(dumps(document))


@pytest.mark.parametrize(("build", "path"), REQUIRED_PATHS)
def test_null_in_a_required_field_is_rejected_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator], build: Any, path: tuple[str, ...]
) -> None:
    document = wire(build())
    set_path(document, path, None)

    assert not validators[build().event_type].is_valid(document)
    with pytest.raises(ContractError):
        decode_event(dumps(document))


@pytest.mark.parametrize("how", ["missing", "null"])
@pytest.mark.parametrize(("build", "path"), OPTIONAL_PATHS)
def test_an_optional_field_may_be_missing_or_null_for_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator],
    build: Any,
    path: tuple[str, ...],
    how: str,
) -> None:
    document = wire(build())
    if how == "missing":
        drop_path(document, path)
    else:
        set_path(document, path, None)

    assert validators[build().event_type].is_valid(document)
    decode_event(dumps(document))


#: Documents that break the contract in a way the schema can express: both must refuse them.
INVALID_DOCUMENTS = [
    # A JSON number goes through a float and loses the scale and digits of the text it came from.
    case(payment_receipt, "payload.price_total", 19.44, "json-number"),
    case(payment_receipt, "payload.price_total", 19, "json-integer"),
    case(payment_receipt, "payload.price_energy", 18.44, "json-number"),
    case(payment_receipt, "payload.price_time", 1.0, "json-number"),
    case(payment_receipt, "payload.energy_kwh", 31.25, "json-number"),
    case(payment_receipt, "payload.vat_rate", 0.21, "json-number"),
    case(payment_receipt, "payload.price_total", None, "null"),
    # Decimal text must be plain: no sign, exponent, spaces or missing digits.
    case(payment_receipt, "payload.price_total", "-19.44", "negative"),
    case(payment_receipt, "payload.price_total", "1.944E+1", "exponent"),
    case(payment_receipt, "payload.price_total", " 19.44", "leading-space"),
    case(payment_receipt, "payload.price_total", "19,44", "comma"),
    case(payment_receipt, "payload.price_total", ".44", "no-integer-part"),
    case(payment_receipt, "payload.price_total", "19.", "no-fraction-digits"),
    case(payment_receipt, "payload.price_total", "", "empty"),
    # A datetime needs an offset: a naive one is ambiguous.
    case(meter_values, "event_time", "2026-11-03T10:15:30", "naive"),
    case(meter_values, "produced_at", "2026-11-03T10:15:30.250000", "naive-with-fraction"),
    case(session_ended, "payload.started_at", "2026-11-03T09:33:30", "naive"),
    case(meter_values, "event_time", "2026-11-03", "date-only"),
    case(meter_values, "event_time", 1793700930, "number"),
    # The type of the event is one of the six, and the schema of a type takes only its own.
    *(case(build, "event_type", "Bogus", "unknown") for build in BUILDERS.values()),
    case(meter_values, "event_type", "meterValues", "wrong-case"),
    # Version: major 1 only, written without leading zeros and with a minor.
    case(meter_values, "schema_version", "2.0", "major-2"),
    case(meter_values, "schema_version", "01.0", "leading-zero-major"),
    case(meter_values, "schema_version", "1", "no-minor"),
    case(meter_values, "schema_version", "1.x", "non-numeric-minor"),
    case(meter_values, "schema_version", 1.0, "number"),
    # Identifiers.
    case(meter_values, "event_id", "not-a-uuid", "not-a-uuid"),
    case(meter_values, "event_id", "", "empty-uuid"),
    case(meter_values, "charge_point_id", "CP-es-MAD-0001", "lowercase-country"),
    case(meter_values, "charge_point_id", "CP-ES-MAD-001", "three-digits"),
    case(session_started, "payload.driver_pseudo_id", DRIVER_PSEUDO_ID.upper(), "uppercase-hex"),
    case(session_started, "payload.driver_pseudo_id", DRIVER_PSEUDO_ID[:-1], "short"),
    # Connectors.
    case(meter_values, "connector_id", 0, "zero"),
    case(meter_values, "connector_id", 9, "above-eight"),
    case(status_notification, "connector_id", 9, "above-eight"),
    case(status_notification, "connector_id", -1, "negative"),
    case(heartbeat, "connector_id", 1, "heartbeat-has-no-connector"),
    # Integers: 64 bits, whole, and numbers.
    case(meter_values, "payload.meter_wh", 2**63, "above-int64"),
    case(meter_values, "payload.meter_wh", -1, "negative"),
    case(session_started, "payload.pepper_version", 0, "zero"),
    case(session_started, "payload.pepper_version", 2**63, "above-int64"),
    case(meter_values, "payload.meter_wh", "7", "string"),
    case(meter_values, "payload.meter_wh", True, "boolean"),
    case(meter_values, "payload.meter_wh", 7.5, "fraction"),
    case(heartbeat, "payload.signal_dbm", 1, "above-zero"),
    case(heartbeat, "payload.signal_dbm", -121, "below-minimum"),
    # Floats.
    case(meter_values, "payload.power_w", 400_000.5, "above-maximum"),
    case(meter_values, "payload.voltage_v", -0.5, "negative"),
    case(meter_values, "payload.soc_pct", 100.5, "above-hundred"),
    case(meter_values, "payload.current_a", "32.0", "string"),
    # Enumerations, literals and lengths.
    case(status_notification, "payload.status", "Bogus", "unknown-status"),
    case(status_notification, "payload.error_code", "NoSuchError", "unknown-error-code"),
    case(status_notification, "payload.info", "x" * 51, "too-long"),
    case(status_notification, "payload.info", "", "empty"),
    case(heartbeat, "payload.firmware_version", "", "empty"),
    case(heartbeat, "payload.firmware_version", "x" * 51, "too-long"),
    case(session_started, "payload.tariff_id", "", "empty"),
    case(session_started, "payload.tariff_id", "x" * 37, "too-long"),
    case(payment_receipt, "payload.tariff_id", "", "empty"),
    case(payment_receipt, "payload.tariff_id", "x" * 37, "too-long"),
    case(session_started, "payload.id_tag_type", "NFC", "unknown-tag-type"),
    case(session_ended, "payload.stop_reason", "Boredom", "unknown-reason"),
    case(payment_receipt, "payload.currency", "USD", "other-currency"),
    case(payment_receipt, "payload.payment_method", "CASH", "unknown-method"),
    case(payment_receipt, "payload.status", "PENDING", "unknown-status"),
    # The envelope and the payload are objects.
    case(meter_values, "payload", [], "array-payload"),
    case(meter_values, "payload", None, "null-payload"),
]


@pytest.mark.parametrize(("build", "path", "value"), INVALID_DOCUMENTS)
def test_invalid_wire_documents_are_rejected_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator],
    build: Any,
    path: tuple[str, ...],
    value: object,
) -> None:
    document = wire(build())
    set_path(document, path, value)

    assert not validators[build().event_type].is_valid(document), "the schema accepts it"
    with pytest.raises(ContractError):
        decode_event(dumps(document))


@pytest.mark.parametrize(("event_type", "name", "longest"), BOUNDED_TEXTS)
def test_free_text_length_is_judged_alike_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator],
    event_type: EventType,
    name: str,
    longest: int,
) -> None:
    lengths = [(0, False), (1, True), (longest, True), (longest + 1, False)]
    for length, accepted in lengths:
        document = wire(BUILDERS[event_type]())
        set_path(document, ("payload", name), "x" * length)

        assert validators[event_type].is_valid(document) is accepted, length
        try:
            decode_event(dumps(document))
        except ContractError:
            assert not accepted, length
        else:
            assert accepted, length


#: Decimal texts and whether the contract accepts them; schema and decoder must say the same.
DECIMAL_TEXTS = [
    ("0", True),
    ("31.250", True),
    ("31.25", True),
    ("0.000", True),
    ("007.5", True),
    ("123456789.123", True),
    ("", False),
    ("-1", False),
    ("+1", False),
    ("1e3", False),
    ("1E+3", False),
    ("1.", False),
    (".5", False),
    ("1.2.3", False),
    (" 1", False),
    ("1 ", False),
    ("1,5", False),
    ("1_000", False),
    ("NaN", False),
    ("Infinity", False),
    ("0x1F", False),
    (ARABIC_INDIC_ONE, False),
    (FULLWIDTH_ONE, False),
]


@pytest.mark.parametrize(("text", "accepted"), DECIMAL_TEXTS)
def test_decimal_text_is_judged_alike_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator], text: str, accepted: bool
) -> None:
    document = wire(payment_receipt())
    set_path(document, ("payload", "energy_kwh"), text)

    assert validators[EventType.PaymentReceipt].is_valid(document) is accepted
    try:
        decode_event(dumps(document))
    except ContractError:
        assert not accepted
    else:
        assert accepted


#: Datetime texts and whether the contract accepts them, for the shapes both sides judge alike.
DATETIME_TEXTS = [
    ("2026-11-03T10:15:30Z", True),
    ("2026-11-03T10:15:30.250000Z", True),
    ("2026-11-03T10:15:30.1Z", True),
    ("2026-11-03T10:15:30.123456789Z", True),
    ("2026-11-03T12:15:30+02:00", True),
    ("2026-11-03T05:45:30-04:30", True),
    ("2026-11-03T10:15:30-00:00", True),
    # The offsets go up to 18:00, as in ``java.time`` and Spark (the real ones, -12:00 to +14:00).
    ("2026-11-03T10:15:30+14:00", True),
    ("2026-11-03T10:15:30-12:00", True),
    ("2026-11-03T10:15:30+17:59", True),
    ("2026-11-03T10:15:30-17:59", True),
    ("2026-11-03T10:15:30+18:00", True),
    ("2026-11-03T10:15:30-18:00", True),
    ("2026-11-03T10:15:30", False),
    ("2026-11-03T10:15:30.250", False),
    ("2026-11-03", False),
    ("10:15:30Z", False),
    ("2026-11-03T10:15:30 Z", False),
    (" 2026-11-03T10:15:30Z", False),
    ("2026-11-03T10:15:30Z ", False),
    ("2026-11-03T10:15:30.Z", False),
    ("", False),
    ("now", False),
    # The other spellings of an instant that a parser may read: the wire has one.
    ("1700000000", False),  # seconds since the epoch
    ("2026-11-03 10:15:30Z", False),  # a space instead of the T
    ("2026-11-03t10:15:30Z", False),
    ("2026-11-03T10:15:30z", False),
    ("2026-11-03T10:15Z", False),  # no seconds
    ("2026-11-03T10:15:30+0200", False),  # no colon in the offset
    ("2026-11-03T10:15:30+02", False),  # no minutes in the offset
    ("2026-11-03T10:15:30+02:00:00", False),  # seconds in the offset
    ("2026-11-03T10:15:30,250Z", False),  # a comma for the point
    ("20261103T101530Z", False),  # the basic format of ISO 8601
    (f"202{ARABIC_INDIC_ONE}-11-03T10:15:30Z", False),  # not an ASCII digit
    # An offset beyond 18:00, which Spark reads as NULL, or with 60 minutes or more, which Python
    # reads as a carry into the hours (+02:60 is +03:00).
    ("2026-11-03T10:15:30+18:01", False),
    ("2026-11-03T10:15:30-18:01", False),
    ("2026-11-03T10:15:30+19:00", False),
    ("2026-11-03T10:15:30-23:59", False),
    ("2026-11-03T10:15:30+23:59", False),
    ("2026-11-03T10:15:30+24:00", False),
    ("2026-11-03T10:15:30+02:60", False),
    ("2026-11-03T10:15:30+02:99", False),
    ("2026-11-03T10:15:30+99:99", False),
]


@pytest.mark.parametrize(("text", "accepted"), DATETIME_TEXTS)
def test_datetime_text_is_judged_alike_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator], text: str, accepted: bool
) -> None:
    document = wire(meter_values())
    set_path(document, ("event_time",), text)

    assert validators[EventType.MeterValues].is_valid(document) is accepted
    try:
        decode_event(dumps(document))
    except ContractError:
        assert not accepted
    else:
        assert accepted


def test_the_offset_goes_up_to_18_hours_and_no_further(
    schemas: Mapping[EventType, dict[str, Any]],
) -> None:
    """Of all the offsets ``hh:mm``, the schema and the decoder take the ones that Spark takes.

    Spark (``java.time``) reads a date with an offset beyond 18:00 as ``NULL``, and Python reads
    +02:60 as +03:00. Both must stop at +-18:00 and refuse minutes of 60 or more.
    """
    pattern = re.compile(schemas[EventType.MeterValues]["properties"]["event_time"]["pattern"])
    decoder = TypeAdapter(UtcDatetime)

    for sign in "+-":
        for hours in range(100):
            for minutes in range(100):
                text = f"2026-11-03T10:15:30{sign}{hours:02d}:{minutes:02d}"
                expected = minutes < 60 and (hours, minutes) <= (18, 0)

                assert bool(pattern.search(text)) is expected, f"the schema, {text}"
                try:
                    decoder.validate_python(text)
                except ValidationError:
                    assert not expected, f"the decoder, {text}"
                else:
                    assert expected, f"the decoder, {text}"


@pytest.mark.parametrize(
    ("text", "accepted"),
    [
        ("0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b", True),
        ("0198A1F2-7B3C-7D4E-8A5F-1C2D3E4F5A6B", True),
        ("00000000-0000-0000-0000-000000000000", True),
        ("0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6", False),
        ("0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6bb", False),
        ("0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6g", False),
        ("not-a-uuid", False),
        ("", False),
        # The other spellings that a UUID parser may read: the wire has one.
        ("0198a1f27b3c7d4e8a5f1c2d3e4f5a6b", False),  # no hyphens
        ("0198a1f2-7b3c7d4e-8a5f-1c2d3e4f5a6b", False),  # hyphens in the wrong places
        ("urn:uuid:0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b", False),
        ("{0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b}", False),
        (" 0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b", False),
        ("0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b ", False),
        (f"{ARABIC_INDIC_ONE}198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b", False),  # not an ASCII digit
    ],
)
def test_uuid_text_is_judged_alike_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator], text: str, accepted: bool
) -> None:
    document = wire(meter_values())
    set_path(document, ("event_id",), text)

    assert validators[EventType.MeterValues].is_valid(document) is accepted
    try:
        decode_event(dumps(document))
    except ContractError:
        assert not accepted
    else:
        assert accepted


def _with_extras(document: dict[str, Any]) -> None:
    document["added_in_a_later_minor"] = {"anything": [1, 2, 3]}
    document["payload"]["another_new_field"] = "ignored"


#: Documents both accept: a later minor version, extra fields and offsets other than UTC.
@pytest.mark.parametrize(
    ("build", "edit"),
    [
        pytest.param(meter_values, lambda d: set_path(d, ("schema_version",), "1.7"), id="minor-7"),
        pytest.param(meter_values, _with_extras, id="extra-fields-are-ignored"),
        pytest.param(
            meter_values,
            lambda d: set_path(d, ("event_time",), "2026-11-03T12:15:30.250+02:00"),
            id="offset",
        ),
        pytest.param(
            payment_receipt,
            lambda d: set_path(d, ("payload", "price_total"), "19.4400"),
            id="trailing-zeros",
        ),
        pytest.param(
            payment_receipt,
            lambda d: set_path(d, ("payload", "vat_rate"), "1"),
            id="vat-rate-without-fraction",
        ),
    ],
)
def test_tolerated_documents_are_accepted_by_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator], build: Any, edit: Any
) -> None:
    document = wire(build())
    edit(document)

    assert validators[build().event_type].is_valid(document)
    decode_event(dumps(document))


def test_a_decoded_offset_is_the_same_instant_in_utc() -> None:
    document = wire(meter_values())
    set_path(document, ("event_time",), "2026-11-03T12:15:30.250+02:00")

    event = decode_event(dumps(document))

    assert event.event_time == datetime.fromisoformat("2026-11-03T10:15:30.250+00:00")


#: Documents the schema cannot judge: it accepts them and only the decoder refuses them.
@pytest.mark.parametrize(
    ("build", "path", "value"),
    [
        # A rule between fields.
        case(payment_receipt, "payload.price_total", "20.00", "total-is-not-the-sum"),
        case(session_ended, "payload.started_at", "2026-11-03T10:15:31Z", "started-after-event"),
        # Digit bounds: the pattern only gives the syntax, the description gives the bounds.
        case(payment_receipt, "payload.price_energy", "12345678901.00", "eleven-whole-digits"),
        case(payment_receipt, "payload.energy_kwh", "1.2345", "four-places"),
        case(payment_receipt, "payload.vat_rate", "1.5", "above-one"),
        case(payment_receipt, "payload.vat_rate", "0.00001", "five-places"),
        # ``5.0`` is an integer for JSON Schema, and a float for the decoder.
        case(meter_values, "payload.meter_wh", 5.0, "integer-written-as-float"),
        # ``format`` is not asserted by default: only the decoder checks that the instant exists.
        case(meter_values, "event_time", "2026-13-03T10:15:30Z", "month-13"),
        case(meter_values, "event_time", "2026-11-03T24:00:00Z", "hour-24"),
        case(meter_values, "event_time", "2026-02-30T10:15:30Z", "february-30"),
        case(meter_values, "event_time", "2026-11-03T23:59:60Z", "leap-second"),
        case(meter_values, "event_time", "0001-01-01T00:00:00+02:00", "before-year-1-in-utc"),
        case(meter_values, "event_time", "9999-12-31T23:59:59-02:00", "after-year-9999-in-utc"),
        # Python's ``jsonschema`` reads ``$`` also before a final newline, so every ``pattern`` of
        # the schemas lets one through; the decoder does not.
        case(payment_receipt, "payload.price_total", "19.44\n", "decimal-final-newline"),
        case(meter_values, "event_time", "2026-11-03T10:15:30Z\n", "date-time-final-newline"),
        case(meter_values, "event_id", f"{EVENT_ID}\n", "uuid-final-newline"),
        case(meter_values, "charge_point_id", "CP-ES-MAD-0001\n", "charge-point-final-newline"),
        case(meter_values, "schema_version", "1.0\n", "version-final-newline"),
        case(
            session_started,
            "payload.driver_pseudo_id",
            f"{DRIVER_PSEUDO_ID}\n",
            "pseudonym-final-newline",
        ),
    ],
)
def test_rules_the_schema_cannot_express_are_enforced_by_the_decoder(
    validators: Mapping[EventType, Draft202012Validator],
    build: Any,
    path: tuple[str, ...],
    value: object,
) -> None:
    document = wire(build())
    set_path(document, path, value)

    assert validators[build().event_type].is_valid(document)
    with pytest.raises(ContractError):
        decode_event(dumps(document))


def _formatted_fields() -> list[Any]:
    """Each date-time and UUID field of each event, as the schema describes it.

    Found in the schema rather than listed by hand, so that a field added later without the gate of
    the decoder is tested like the others. Each item is ``(build, path, format, pattern)``.
    """
    fields = []
    for build in BUILDERS.values():
        schema = wire_json_schema(type(build()))
        for prefix, properties in (
            ((), schema["properties"]),
            (("payload",), payload_schema(schema)["properties"]),
        ):
            for name, node in properties.items():
                node = without_null(node) if "anyOf" in node else node
                if node.get("format") in ("date-time", "uuid"):
                    fields.append((build, (*prefix, name), node["format"], node["pattern"]))
    return fields


FORMATTED_FIELDS = [
    pytest.param(build, path, kind, id=f"{build.__name__}.{'.'.join(path)}")
    for build, path, kind, _ in _formatted_fields()
]

#: Spellings that a parser may read as a date or a UUID and that the contract does not allow.
NON_CANONICAL_TEXTS = {
    "date-time": [
        ("1700000000", "epoch-seconds"),
        ("2026-11-03 10:15:30Z", "space-instead-of-T"),
        ("2026-11-03t10:15:30Z", "lowercase-t"),
        ("2026-11-03T10:15:30z", "lowercase-z"),
        ("2026-11-03T10:15Z", "no-seconds"),
        ("2026-11-03T10:15:30+0200", "offset-without-colon"),
        ("2026-11-03T10:15:30,250Z", "comma-fraction"),
        ("2026-11-03T10:15:30", "no-offset"),
        ("20261103T101530Z", "basic-format"),
    ],
    "uuid": [
        ("0198a1f27b3c7d4e8a5f1c2d3e4f5a6b", "no-hyphens"),
        ("urn:uuid:0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b", "urn"),
        ("{0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b}", "braces"),
        ("0198a1f2-7b3c7d4e-8a5f-1c2d3e4f5a6b", "hyphens-in-the-wrong-places"),
    ],
}


def test_the_date_time_and_uuid_fields_are_all_found() -> None:
    kinds = [kind for _, _, kind, _ in _formatted_fields()]

    # event_time and produced_at of the six events and started_at; event_id of the six events,
    # session_id of four, and receipt_id.
    assert kinds.count("date-time") == 2 * len(BUILDERS) + 1
    assert kinds.count("uuid") == len(BUILDERS) + 4 + 1


def test_the_published_patterns_are_the_expressions_that_the_decoder_reads() -> None:
    """One definition, in ``events``: the schema anchors it, so the two cannot drift apart."""
    expected = {"date-time": f"^{WIRE_DATETIME_REGEX}$", "uuid": f"^{WIRE_UUID_REGEX}$"}

    for build, path, kind, pattern in _formatted_fields():
        assert pattern == expected[kind], f"{build.__name__}.{'.'.join(path)}"


@pytest.mark.parametrize(("build", "path", "kind"), FORMATTED_FIELDS)
def test_every_date_time_and_uuid_field_rejects_other_spellings_in_schema_and_decoder(
    validators: Mapping[EventType, Draft202012Validator],
    build: Any,
    path: tuple[str, ...],
    kind: str,
) -> None:
    """The decoder reads the one spelling that the schema allows, in every field that has one."""
    for text, label in NON_CANONICAL_TEXTS[kind]:
        document = wire(build())
        set_path(document, path, text)

        assert not validators[build().event_type].is_valid(document), f"the schema accepts {label}"
        with pytest.raises(ContractError):
            decode_event(dumps(document))


# --- the generator refuses what it cannot describe -------------------------------------------


class _UnboundedDecimal(BaseEvent):
    amount: Decimal


class _NaiveDatetime(BaseEvent):
    at: datetime


def test_a_decimal_without_bounds_cannot_be_exported() -> None:
    with pytest.raises(ValueError, match="max_digits and decimal_places"):
        wire_json_schema(_UnboundedDecimal)


def test_a_naive_datetime_cannot_be_exported() -> None:
    with pytest.raises(ValueError, match="timezone"):
        wire_json_schema(_NaiveDatetime)
