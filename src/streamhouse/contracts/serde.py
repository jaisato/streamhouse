"""Wire format of the events: compact JSON out, strictly typed and defensive JSON in.

A consumer must survive whatever a device sends, so :func:`decode_event` never raises anything but
:class:`ContractError`, with a typed reason. The messages carry pseudonymised personal data, so a
``ContractError`` never quotes the message it rejects.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from pydantic import TypeAdapter, ValidationError
from pydantic_core import from_json

from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import EVENT_MODELS, SCHEMA_MAJOR, Event

#: Built once and reused: a ``TypeAdapter`` compiles the validator and serializer of the union.
_EVENT_ADAPTER: TypeAdapter[Event] = TypeAdapter(Event)


class ContractErrorReason(StrEnum):
    """Why a message was rejected; kept with the quarantined message and counted in metrics."""

    INVALID_JSON = "INVALID_JSON"
    UNKNOWN_EVENT_TYPE = "UNKNOWN_EVENT_TYPE"
    UNSUPPORTED_SCHEMA_VERSION = "UNSUPPORTED_SCHEMA_VERSION"
    VALIDATION_FAILED = "VALIDATION_FAILED"


class ContractError(Exception):
    """A message does not honour the event contract.

    ``detail`` says what is wrong without quoting the message: it is logged and stored next to the
    rejected message, which carries personal data.
    """

    def __init__(self, reason: ContractErrorReason, detail: str) -> None:
        # Both go to ``args`` so that copying or pickling the exception rebuilds it.
        super().__init__(reason, detail)
        self.reason = reason
        self.detail = detail

    def __str__(self) -> str:
        return f"{self.reason.value}: {self.detail}"


def encode_event(event: Event) -> bytes:
    """Serialise ``event`` as compact UTF-8 JSON, with UTC datetimes and decimals as strings."""
    return _EVENT_ADAPTER.dump_json(event)


def decode_event(raw: bytes | str) -> Event:
    """Parse and validate one message, or raise :class:`ContractError`.

    The checks run in the order a reader needs them, and the first failure decides the reason:

    1. ``INVALID_JSON``: ``raw`` is not a JSON object.
    2. ``UNSUPPORTED_SCHEMA_VERSION``: ``schema_version`` has a major other than the one this code
       reads. It goes before everything else because a newer major may rename fields and add event
       types, so no other finding about such a message would be meaningful.
    3. ``UNKNOWN_EVENT_TYPE``: ``event_type`` is missing or not one of :class:`EventType`.
    4. ``VALIDATION_FAILED``: a field is missing, has the wrong type or breaks a rule. JSON types
       are not coerced: a string is not an integer or a float, a number is not a string, a boolean
       or a date, and ``5.0`` is not an integer (an integer is a valid float). The one string that
       stands for a number is a decimal (energy, prices, VAT), which must be plain text such as
       ``"19.44"``; a JSON number is rejected there because it goes through a float first and would
       lose its scale and digits. A date and a UUID are text in one spelling each, the one that the
       JSON Schema publishes (``2026-11-03T10:15:30Z``, with an offset of 18 hours at most, and
       8-4-4-4-12 with hyphens); the epoch in seconds, a date with a space or without seconds, a
       UUID without hyphens and the like are refused: the schema rejects them, and Spark reads some
       as ``NULL``. ``detail`` lists the path and the problem of every failing field.
    """
    document = _parse_object(raw)
    _check_schema_major(document)
    _check_event_type(document)
    try:
        return _EVENT_ADAPTER.validate_json(raw, strict=True)
    except ValidationError as error:
        detail = _describe(error)
    # Raised outside the handler so that the pydantic error, which holds the input, is not chained.
    raise ContractError(ContractErrorReason.VALIDATION_FAILED, detail)


@dataclass(frozen=True, slots=True)
class DecodeResult:
    """The outcome of :func:`decode_event_result`: the event, or why the message was rejected.

    ``ok`` is true exactly when ``event`` is set; otherwise ``reason`` and ``detail`` are, with the
    same content as the :class:`ContractError` that :func:`decode_event` would have raised.
    """

    ok: bool
    event: Event | None
    reason: ContractErrorReason | None
    detail: str | None


def decode_event_result(raw: bytes | str) -> DecodeResult:
    """Decode one message and report the outcome as a value instead of raising.

    For consumers that process batches and must not stop at a bad message; the rules are those of
    :func:`decode_event`, and only :class:`ContractError` is caught.
    """
    try:
        return DecodeResult(True, decode_event(raw), None, None)
    except ContractError as error:
        return DecodeResult(False, None, error.reason, error.detail)


def _parse_object(raw: bytes | str) -> dict[str, Any]:
    try:
        # NaN and Infinity are not JSON; pydantic's parser also bounds the nesting depth.
        document = from_json(raw, allow_inf_nan=False)
    except (TypeError, ValueError):
        # A ValueError is malformed JSON; a TypeError is a str that cannot be encoded as UTF-8
        # (a lone surrogate) or something that is neither bytes nor str.
        document = None
    if not isinstance(document, dict):
        raise ContractError(ContractErrorReason.INVALID_JSON, "message is not a JSON object")
    return document


def _check_schema_major(document: dict[str, Any]) -> None:
    version = document.get("schema_version")
    if not isinstance(version, str):
        return  # missing or of the wrong type: the typed validation reports it as a field error
    major = version.partition(".")[0]
    if major.isascii() and major.isdigit() and major != str(SCHEMA_MAJOR):
        raise ContractError(
            ContractErrorReason.UNSUPPORTED_SCHEMA_VERSION,
            f"schema_version has an unsupported major; only major {SCHEMA_MAJOR} is understood",
        )


def _check_event_type(document: dict[str, Any]) -> None:
    event_type = document.get("event_type")
    if not isinstance(event_type, str) or event_type not in EVENT_MODELS:
        known = ", ".join(EventType)
        raise ContractError(
            ContractErrorReason.UNKNOWN_EVENT_TYPE,
            f"event_type is missing or unknown; expected one of: {known}",
        )


def _describe(error: ValidationError) -> str:
    """List ``path: problem`` for every failing field, without a single input value."""
    problems = []
    for item in error.errors(include_url=False, include_context=False, include_input=False):
        # The first element of every location is the tag of the union member (the event type),
        # which says nothing the caller does not know; an error of the event itself has no more.
        path = ".".join(str(part) for part in item["loc"][1:]) or "event"
        problems.append(f"{path}: {item['msg']}")
    return "; ".join(problems)
