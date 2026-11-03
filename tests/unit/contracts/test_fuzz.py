"""Property-based tests: a valid event survives the wire, and no message can crash the decoder.

The strategies build only valid events, inside the bounds the contract fixes: decimals as canonical
text within their digits, integers within 64 bits, datetimes with an offset and identifiers that
match their patterns. Hypothesis then looks for what the hand-picked cases of the other test files
missed, on three sides. A valid event must round-trip and validate against its JSON Schema. No
message, whether random, corrupted or well-formed with a hostile value, may do anything but decode
or be refused with a ``ContractError``. And a date or a UUID is judged as the contract says: the
decoder reads no spelling that the schema rejects, and a date in the shape of the wire as pydantic
does.
"""

from __future__ import annotations

import json
import re
import string
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from jsonschema import Draft202012Validator
from pydantic import AwareDatetime, TypeAdapter, ValidationError

from streamhouse.contracts import (
    EVENT_MODELS,
    BaseEvent,
    ChargePointErrorCode,
    ChargePointStatus,
    ContractError,
    ContractErrorReason,
    Event,
    EventType,
    Heartbeat,
    HeartbeatPayload,
    IdTagType,
    MeterValues,
    MeterValuesPayload,
    PaymentMethod,
    PaymentReceipt,
    PaymentReceiptPayload,
    PaymentStatus,
    SessionEnded,
    SessionEndedPayload,
    SessionStarted,
    SessionStartedPayload,
    StatusNotification,
    StatusNotificationPayload,
    StopReason,
    decode_event,
    encode_event,
    wire_json_schema,
)
from streamhouse.contracts.events import INT64_MAX, MAX_CONNECTORS, WIRE_DATETIME_REGEX, UtcDatetime
from tests.unit.contracts.factories import meter_values, set_path, wire

#: Enough examples to find what a table of cases misses, few enough to keep ``make ci`` quick. The
#: deadline is off because a loaded CI machine would turn a slow example into a flaky failure.
FUZZ = settings(max_examples=250, deadline=None, print_blob=True)

# --- building blocks -------------------------------------------------------------------------

#: Any whole-minute offset the ``timezone`` class allows, from -23:59 to +23:59.
_OFFSETS = st.integers(min_value=-(24 * 60) + 1, max_value=24 * 60 - 1).map(
    lambda minutes: timezone(timedelta(minutes=minutes))
)
#: Aware datetimes, far enough from the limits for the conversion to UTC to be always possible.
_INSTANTS = st.datetimes(
    min_value=datetime(1970, 1, 1), max_value=datetime(2200, 1, 1), timezones=_OFFSETS
)
# Built from integers rather than ``st.uuids()``, which draws from a true random generator: its
# examples cannot be replayed or shrunk, and the nil UUID is a valid one that must come up too.
_UUIDS = st.integers(min_value=0, max_value=2**128 - 1).map(lambda number: UUID(int=number))
_PSEUDO_IDS = st.binary(min_size=32, max_size=32).map(bytes.hex)  # 64 lowercase hex digits
_CHARGE_POINTS = st.builds(
    "CP-{}-{}-{:04d}".format,
    st.text(string.ascii_uppercase, min_size=2, max_size=2),
    st.text(string.ascii_uppercase, min_size=3, max_size=3),
    st.integers(min_value=0, max_value=9999),
)
_VERSIONS = st.integers(min_value=0, max_value=10**6).map("1.{}".format)
_COUNTERS = st.integers(min_value=0, max_value=INT64_MAX)
_FIRMWARE_VERSIONS = st.text(min_size=1, max_size=50)
_TARIFF_IDS = st.text(min_size=1, max_size=36)
_CONNECTORS = st.integers(min_value=1, max_value=MAX_CONNECTORS)


def _optional[T](strategy: st.SearchStrategy[T]) -> st.SearchStrategy[T | None]:
    return st.none() | strategy


@st.composite
def _decimals(draw: st.DrawFn, max_digits: int, decimal_places: int) -> Decimal:
    """A decimal with at most ``max_digits`` digits, ``decimal_places`` of them after the point."""
    scale = draw(st.integers(min_value=0, max_value=decimal_places))
    whole = draw(st.integers(min_value=0, max_value=10 ** (max_digits - decimal_places) - 1))
    fraction = draw(st.integers(min_value=0, max_value=10**scale - 1))
    return Decimal(f"{whole}.{fraction:0{scale}d}" if scale else str(whole))


@st.composite
def _vat_rates(draw: st.DrawFn) -> Decimal:
    """A fraction from 0 to 1 with up to 4 places."""
    scale = draw(st.integers(min_value=0, max_value=4))
    return Decimal(draw(st.integers(min_value=0, max_value=10**scale))).scaleb(-scale)


@st.composite
def _prices(draw: st.DrawFn) -> tuple[Decimal, Decimal, Decimal]:
    """Energy, time and total price in euros, the total being exactly the sum of the other two.

    Each is written with up to two superfluous trailing zeros, which the contract allows.
    """
    total = draw(st.integers(min_value=0, max_value=10**12 - 1))
    energy = draw(st.integers(min_value=0, max_value=total))
    amounts = []
    for cents in (energy, total - energy, total):
        zeros = "0" * draw(st.integers(min_value=0, max_value=2))
        amounts.append(Decimal(f"{cents // 100}.{cents % 100:02d}{zeros}"))
    return amounts[0], amounts[1], amounts[2]


def _envelope(
    event_type: EventType, connector_ids: st.SearchStrategy[int | None]
) -> dict[str, st.SearchStrategy[Any]]:
    return {
        "event_id": _UUIDS,
        "event_type": st.just(event_type),
        "schema_version": _VERSIONS,
        "event_time": _INSTANTS,
        "produced_at": _INSTANTS,
        "charge_point_id": _CHARGE_POINTS,
        "connector_id": connector_ids,
    }


# --- one strategy per payload, and from it one per event -------------------------------------

_METER_VALUES_PAYLOADS = st.builds(
    MeterValuesPayload,
    session_id=_optional(_UUIDS),
    driver_pseudo_id=_optional(_PSEUDO_IDS),
    meter_wh=_COUNTERS,
    power_w=st.floats(min_value=0, max_value=400_000),
    voltage_v=st.floats(min_value=0, max_value=1_000),
    current_a=st.floats(min_value=0, max_value=600),
    soc_pct=_optional(st.floats(min_value=0, max_value=100)),
    temperature_c=_optional(st.floats(allow_nan=False, allow_infinity=False)),
)
_STATUS_PAYLOADS = st.builds(
    StatusNotificationPayload,
    status=st.sampled_from(ChargePointStatus),
    error_code=st.sampled_from(ChargePointErrorCode),
    info=_optional(st.text(min_size=1, max_size=50)),
)
_HEARTBEAT_PAYLOADS = st.builds(
    HeartbeatPayload,
    firmware_version=_FIRMWARE_VERSIONS,
    uptime_s=_COUNTERS,
    signal_dbm=_optional(st.integers(min_value=-120, max_value=0)),
)
_SESSION_STARTED_PAYLOADS = st.builds(
    SessionStartedPayload,
    session_id=_UUIDS,
    driver_pseudo_id=_PSEUDO_IDS,
    pepper_version=st.integers(min_value=1, max_value=INT64_MAX),
    id_tag_type=st.sampled_from(IdTagType),
    meter_start_wh=_COUNTERS,
    tariff_id=_TARIFF_IDS,
)


@st.composite
def _session_ended_events(draw: st.DrawFn) -> SessionEnded:
    """A session that ended at ``event_time`` after starting at the same moment or before."""
    event_time = draw(_INSTANTS)
    lasted = draw(st.timedeltas(min_value=timedelta(0), max_value=timedelta(days=3650)))
    payload = st.builds(
        SessionEndedPayload,
        session_id=_UUIDS,
        driver_pseudo_id=_PSEUDO_IDS,
        meter_stop_wh=_COUNTERS,
        stop_reason=st.sampled_from(StopReason),
        started_at=st.just(event_time - lasted),
    )
    fields = {**_envelope(EventType.SessionEnded, _CONNECTORS), "event_time": st.just(event_time)}
    return draw(st.builds(SessionEnded, **fields, payload=payload))


@st.composite
def _payment_receipt_events(draw: st.DrawFn) -> PaymentReceipt:
    energy_price, time_price, total_price = draw(_prices())
    payload = st.builds(
        PaymentReceiptPayload,
        receipt_id=_UUIDS,
        session_id=_UUIDS,
        driver_pseudo_id=_PSEUDO_IDS,
        energy_kwh=_decimals(12, 3),
        tariff_id=_TARIFF_IDS,
        price_energy=st.just(energy_price),
        price_time=st.just(time_price),
        price_total=st.just(total_price),
        currency=st.just("EUR"),
        vat_rate=_vat_rates(),
        payment_method=st.sampled_from(PaymentMethod),
        status=st.sampled_from(PaymentStatus),
    )
    return draw(
        st.builds(
            PaymentReceipt, **_envelope(EventType.PaymentReceipt, _CONNECTORS), payload=payload
        )
    )


EVENT_STRATEGIES: Mapping[EventType, st.SearchStrategy[Event]] = {
    EventType.MeterValues: st.builds(
        MeterValues,
        **_envelope(EventType.MeterValues, _CONNECTORS),
        payload=_METER_VALUES_PAYLOADS,
    ),
    EventType.StatusNotification: st.builds(
        StatusNotification,
        **_envelope(EventType.StatusNotification, st.integers(0, MAX_CONNECTORS)),
        payload=_STATUS_PAYLOADS,
    ),
    EventType.Heartbeat: st.builds(
        Heartbeat, **_envelope(EventType.Heartbeat, st.none()), payload=_HEARTBEAT_PAYLOADS
    ),
    EventType.SessionStarted: st.builds(
        SessionStarted,
        **_envelope(EventType.SessionStarted, _CONNECTORS),
        payload=_SESSION_STARTED_PAYLOADS,
    ),
    EventType.SessionEnded: _session_ended_events(),
    EventType.PaymentReceipt: _payment_receipt_events(),
}
ANY_EVENT = st.one_of(*EVENT_STRATEGIES.values())

#: A validator per event type; it ignores ``format``, as most do, so the patterns do the work.
VALIDATORS = {
    event_type: Draft202012Validator(wire_json_schema(model))
    for event_type, model in EVENT_MODELS.items()
}


def test_there_is_a_strategy_for_every_event_type() -> None:
    assert set(EVENT_STRATEGIES) == set(EventType)


def test_a_failure_prints_the_code_that_reproduces_it() -> None:
    """A failure seen only in the log of the CI can be replayed with ``@reproduce_failure``."""
    assert FUZZ.print_blob is True


# --- valid events ----------------------------------------------------------------------------


@pytest.mark.parametrize("event_type", list(EventType))
@FUZZ
@given(data=st.data())
def test_roundtrip_property(event_type: EventType, data: st.DataObject) -> None:
    """A valid event is written as a document its schema accepts, and read back unchanged."""
    event = data.draw(EVENT_STRATEGIES[event_type])

    encoded = encode_event(event)
    VALIDATORS[event_type].validate(json.loads(encoded))
    decoded = decode_event(encoded)

    assert type(decoded) is type(event)
    assert decoded == event
    # The bytes are canonical: writing what was read changes nothing.
    assert encode_event(decoded) == encoded


# --- messages that are not valid events ------------------------------------------------------


def decode_or_refusal(raw: bytes | str) -> Event | ContractError:
    """Decode ``raw``; a ``ContractError`` is returned, anything else propagates and fails."""
    try:
        return decode_event(raw)
    except ContractError as refusal:
        return refusal


def assert_decodes_or_is_a_contract_error(raw: bytes | str) -> None:
    """``decode_event`` returns an event or raises ``ContractError``: nothing else escapes."""
    result = decode_or_refusal(raw)

    if isinstance(result, ContractError):
        assert isinstance(result.reason, ContractErrorReason)
        assert result.detail
        # The pydantic error that holds the rejected message must not hang from the exception.
        assert result.__cause__ is None
        assert result.__context__ is None
    else:
        assert isinstance(result, BaseEvent)
        assert decode_event(encode_event(result)) == result


@FUZZ
@given(raw=st.binary(max_size=2048))
def test_random_bytes_never_raise_other_than_contract_error(raw: bytes) -> None:
    assert_decodes_or_is_a_contract_error(raw)


#: Text from characters that matter to JSON, with lone surrogates among them: a ``str`` that holds
#: one cannot be encoded as UTF-8 at all.
_JSONISH_TEXT = st.text(
    alphabet=st.sampled_from(
        ["{", "}", "[", "]", '"', ":", ",", " ", "0", "1", "e", "-", "t", "\\"]
    )
    | st.sampled_from(["\ud800", "\udfff"]),
    max_size=60,
)


@FUZZ
@given(raw=_JSONISH_TEXT | st.text(alphabet=st.characters(exclude_categories=[]), max_size=100))
def test_random_text_never_raises_other_than_contract_error(raw: str) -> None:
    assert_decodes_or_is_a_contract_error(raw)


_EDITS = st.lists(
    st.tuples(
        st.sampled_from(("replace", "insert", "delete")),
        st.integers(min_value=0, max_value=4096),
        st.integers(min_value=0, max_value=255),
    ),
    min_size=1,
    max_size=6,
)


def corrupt(raw: bytes, edits: Sequence[tuple[str, int, int]]) -> bytes:
    """Apply byte-level edits (replace, insert, delete) at positions taken modulo the length."""
    data = bytearray(raw)
    for kind, position, byte in edits:
        if kind == "insert":
            data.insert(position % (len(data) + 1), byte)
        elif data:  # an empty message has nothing left to replace or delete
            index = position % len(data)
            if kind == "replace":
                data[index] = byte
            else:
                del data[index]
    return bytes(data)


@FUZZ
@given(event=ANY_EVENT, edits=_EDITS)
def test_corrupted_messages_never_raise_other_than_contract_error(
    event: Event, edits: Sequence[tuple[str, int, int]]
) -> None:
    # Random bytes are almost never JSON; a valid message with a few bytes wrong gets further in.
    assert_decodes_or_is_a_contract_error(corrupt(encode_event(event), edits))


_JSON_VALUES = st.recursive(
    st.none()
    | st.booleans()
    | st.integers(min_value=-(2**80), max_value=2**80)
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(max_size=30),
    lambda children: (
        st.lists(children, max_size=3) | st.dictionaries(st.text(max_size=10), children, max_size=3)
    ),
    max_leaves=8,
)


@FUZZ
@given(event=ANY_EVENT, index=st.integers(min_value=0, max_value=64), value=_JSON_VALUES)
def test_a_valid_event_with_one_hostile_value_never_raises_other_than_contract_error(
    event: Event, index: int, value: object
) -> None:
    # Well-formed JSON that reaches the typed validation of every field of the envelope and payload.
    document = json.loads(encode_event(event))
    paths = [(name,) for name in document] + [("payload", name) for name in document["payload"]]
    set_path(document, paths[index % len(paths)], value)

    assert_decodes_or_is_a_contract_error(json.dumps(document))


# --- the text of dates and ids ---------------------------------------------------------------


def _two_digits(low: int, high: int) -> st.SearchStrategy[int]:
    """A field of two digits that is in its range three times in four and anywhere otherwise."""
    in_range = st.integers(min_value=low, max_value=high)
    return in_range | in_range | in_range | st.integers(min_value=0, max_value=99)


@st.composite
def _date_time_texts(draw: st.DrawFn) -> str:
    """Text in or near the shape of the wire, with values that may not exist (month 13...)."""
    year = draw(st.integers(min_value=0, max_value=9999))
    month, day = draw(_two_digits(1, 12)), draw(_two_digits(1, 28))
    hour, minute, second = (
        draw(_two_digits(0, 23)),
        draw(_two_digits(0, 59)),
        draw(_two_digits(0, 59)),
    )
    digits = draw(st.text(string.digits, max_size=12))
    # An offset is mostly inside the limit of the wire (18:00), and often beyond it or with minutes
    # of 60 or more: that is where Python and pydantic read what the wire does not allow.
    hours = _two_digits(0, 17) | st.just(18) | st.integers(min_value=0, max_value=99)
    minutes = st.integers(min_value=0, max_value=59) | st.integers(min_value=60, max_value=99)
    offset = draw(
        st.just("Z")
        | st.builds("{}{:02d}:{:02d}".format, st.sampled_from("+-"), hours, minutes)
        | st.sampled_from(["+18:00", "-18:00", "+18:01", "-18:01", "+17:59", "+19:00", "+23:59"])
    )
    fraction = f".{digits}" if digits else ""
    return (
        f"{year:04d}-{month:02d}-{day:02d}T{hour:02d}:{minute:02d}:{second:02d}{fraction}{offset}"
    )


#: What the model read before the gate: pydantic's own parser, which is lax and handles every
#: shape of the wire. The gate may narrow the shapes but, inside them, it must read the same.
_PYDANTIC_DATETIME = TypeAdapter(AwareDatetime)
_GATED_DATETIME = TypeAdapter(UtcDatetime)


def _utc_as_pydantic_reads_it(text: str) -> datetime | None:
    try:
        return _PYDANTIC_DATETIME.validate_python(text).astimezone(UTC)
    except (ValidationError, OverflowError):  # not an instant, or one that UTC cannot hold
        return None


@FUZZ
@given(text=_date_time_texts())
def test_the_date_gate_reads_in_the_shape_of_the_wire_what_pydantic_reads(text: str) -> None:
    """Inside the shape of the wire the gate reads what pydantic reads, and outside it nothing.

    ``datetime.fromisoformat`` is not pydantic's parser: it reads the offset +02:60 as +03:00, so
    the shape has to exclude it (and the offsets past 18:00, which Spark reads as ``NULL``).
    """
    try:
        read: datetime | None = _GATED_DATETIME.validate_python(text)
    except ValidationError:
        read = None

    if re.fullmatch(WIRE_DATETIME_REGEX, text):
        assert read == _utc_as_pydantic_reads_it(text)
    else:
        assert read is None


_SPELLING_CHARACTERS = list("0123456789abcdefABCDEF-:.,+TtZz _{}")
_RESPELLINGS = st.lists(
    st.tuples(
        st.sampled_from(("replace", "insert", "delete")),
        st.integers(min_value=0, max_value=64),
        st.sampled_from(_SPELLING_CHARACTERS),
    ),
    min_size=1,
    max_size=3,
)


def respell(text: str, edits: Sequence[tuple[str, int, str]]) -> str:
    """Apply character edits (replace, insert, delete) at positions taken modulo the length."""
    characters = list(text)
    for kind, position, character in edits:
        if kind == "insert":
            characters.insert(position % (len(characters) + 1), character)
        elif characters:  # nothing left to replace or delete in an empty text
            index = position % len(characters)
            if kind == "replace":
                characters[index] = character
            else:
                del characters[index]
    return "".join(characters)


@pytest.mark.parametrize(
    ("path", "seed"),
    [
        pytest.param(("event_time",), "2026-11-03T10:15:30.250000Z", id="date-time"),
        pytest.param(("produced_at",), "2026-11-03T12:15:30+02:00", id="date-time-with-offset"),
        pytest.param(("event_id",), "0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b", id="uuid"),
        pytest.param(
            ("payload", "session_id"), "0198A1F2-7B3C-7D4E-8A5F-1C2D3E4F5A6B", id="upper-case-uuid"
        ),
    ],
)
@FUZZ
@given(edits=_RESPELLINGS)
def test_the_decoder_reads_no_spelling_of_a_date_or_uuid_that_the_schema_rejects(
    path: tuple[str, ...], seed: str, edits: Sequence[tuple[str, int, str]]
) -> None:
    """A message that gets by the decoder also validates against the schema that is published."""
    document = wire(meter_values())
    set_path(document, path, respell(seed, edits))

    if isinstance(decode_or_refusal(json.dumps(document)), ContractError):
        return  # refused: the schema may accept it, as it cannot tell that month 13 does not exist

    assert VALIDATORS[EventType.MeterValues].is_valid(document), document
