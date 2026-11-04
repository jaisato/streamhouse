"""Event models: the envelope shared by every event and one typed payload per event type.

These models are the single source of truth of the Kafka wire format. The simulator builds them,
:func:`streamhouse.contracts.serde.decode_event` validates raw messages against them, and the JSON
Schema and the Spark DDL are derived from them.

Every model is immutable and ignores fields it does not know, so a later *minor* schema version
(which only adds optional fields) is still read by this code. Integers are bounded to 64 bits
(the next layer stores them as ``BIGINT``), and energy, prices and VAT are decimals with a fixed
number of digits. Decimals, dates and UUIDs travel as text in one spelling each, such as ``"19.44"``
(see ``WIRE_DECIMAL_REGEX``, ``WIRE_DATETIME_REGEX`` and ``WIRE_UUID_REGEX``).
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal
from types import MappingProxyType
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    model_validator,
)
from pydantic_core import PydanticCustomError
from uuid_utils.compat import uuid7

from streamhouse.contracts.enums import (
    ChargePointErrorCode,
    ChargePointStatus,
    EventType,
    IdTagType,
    PaymentMethod,
    PaymentStatus,
    StopReason,
)

#: Version that producers write. A minor version only adds optional fields, so readers accept 1.x.
SCHEMA_VERSION = "1.0"
#: Major version this code reads; any other major is rejected as unsupported.
SCHEMA_MAJOR = int(SCHEMA_VERSION.partition(".")[0])
#: A charge point has up to this many connectors, numbered from 1.
MAX_CONNECTORS = 8
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
#: Largest signed 64-bit integer, the limit of the Spark ``BIGINT`` columns of the next layer.
INT64_MAX = 2**63 - 1


def _to_utc(value: datetime) -> datetime:
    """Express an aware datetime in UTC, so an instant is written and compared in one way only."""
    try:
        return value.astimezone(UTC)
    except OverflowError:
        # 0001-01-01T00:00:00+02:00 is before the earliest instant UTC can represent.
        raise PydanticCustomError(
            "datetime_utc_range", "Datetime is outside the range representable in UTC"
        ) from None


# A decimal, a UUID and a date-time have one spelling each on the wire. The JSON Schema publishes
# these expressions, between ``^`` and ``$``, as the ``pattern`` of every such field, and the gates
# below read nothing else, so the decoder and the schema cannot disagree about what a producer may
# send. Pydantic's own parsers are laxer (they read a decimal with a sign or an exponent, the epoch
# in seconds, a date with a space, without seconds or with an offset of 23:59, a UUID without
# hyphens...): the schema rejects those spellings and Spark reads some of them as ``NULL``.

#: A decimal: digits with an optional fraction, with no sign, exponent or spaces.
WIRE_DECIMAL_REGEX = r"[0-9]+(\.[0-9]+)?"
#: A UUID: 8-4-4-4-12 hexadecimal digits with hyphens, in lower or upper case.
WIRE_UUID_REGEX = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
#: A date-time of RFC 3339: capital ``T`` and ``Z``, seconds, an optional fraction and an offset
#: (``Z``, or a sign and ``hh:mm`` up to 18:00, the limit of ``java.time`` and so of Spark, which
#: reads a later offset as ``NULL``). That the month exists, or that the hour is below 24, is not in
#: the shape: it is checked when the text is read.
WIRE_DATETIME_REGEX = (
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?"
    # The offset: Z, or a sign and 00:00 to 17:59, or a sign and 18:00 exactly (minutes below 60).
    r"(?:Z|[+-](?:(?:0[0-9]|1[0-7]):[0-5][0-9]|18:00))"
)
_WIRE_DECIMAL = re.compile(WIRE_DECIMAL_REGEX)
_WIRE_UUID = re.compile(WIRE_UUID_REGEX)
_WIRE_DATETIME = re.compile(WIRE_DATETIME_REGEX)


def _wire_uuid(value: object) -> object:
    """Return ``value`` as a ``UUID`` if it is one, or wire text of one; else reject it.

    It runs before pydantic's own validation, which would also read a UUID without hyphens, in
    braces, as ``urn:uuid:...`` or from 16 bytes. It returns the ``UUID`` and not the text because,
    under ``validate_json(strict=True)``, the validator that follows sees Python input, and in
    strict mode that has to be a ``UUID`` already.
    """
    if isinstance(value, UUID):
        return value
    if isinstance(value, str) and _WIRE_UUID.fullmatch(value):
        return UUID(value)
    raise PydanticCustomError(
        "uuid_format", "Input should be a UUID in the hyphenated 8-4-4-4-12 form"
    )


def _wire_datetime(value: object) -> object:
    """Return ``value`` as a ``datetime`` if it is one, or wire text of one; else reject it.

    It runs before pydantic's own validation, which would also read the epoch in seconds, a space
    for the ``T``, no seconds, an offset such as ``+0200`` or a comma for the point. Like
    :func:`_wire_uuid` it returns the ``datetime`` and not the text. Text in the right shape whose
    value does not exist (month 13, hour 24, a leap second) is rejected too. The shape stops the
    offsets that ``fromisoformat`` would read and Spark would not: past 18:00, or +02:60, which it
    takes for +03:00. A fraction longer than six digits is cut to microseconds, as Spark does.
    """
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and _WIRE_DATETIME.fullmatch(value):
        # A value that does not exist (month 13...) raises a ValueError that quotes the text.
        with contextlib.suppress(ValueError):
            return datetime.fromisoformat(value)
    raise PydanticCustomError(
        "datetime_format",
        "Input should be an RFC 3339 date-time with seconds and an offset, "
        "such as '2026-11-03T10:15:30Z'",
    )


# The patterns use ``[0-9]`` rather than ``\d``: pydantic's regex engine (like Python's) lets ``\d``
# match any Unicode digit, but in JSON Schema it is ASCII-only, so the exported schema would reject
# ids that the model accepts.
UtcDatetime = Annotated[AwareDatetime, BeforeValidator(_wire_datetime), AfterValidator(_to_utc)]
WireUuid = Annotated[UUID, BeforeValidator(_wire_uuid)]
SchemaVersion = Annotated[str, Field(pattern=rf"^{SCHEMA_MAJOR}\.[0-9]+$")]
ChargePointId = Annotated[str, Field(pattern=r"^CP-[A-Z]{2}-[A-Z]{3}-[0-9]{4}$")]
#: The HMAC-SHA256 pseudonym of a driver: 64 lowercase hexadecimal digits.
PseudoId = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
# Free text has its bounds from the start: tightening them later would reject messages that were
# valid until then.
#: Free text as long as an OCPP ``CiString50Type``, never empty: an empty text says nothing.
ShortText = Annotated[str, Field(min_length=1, max_length=50)]
#: The key that joins ``dim_tariff``: a code such as ``DC_FAST``, at most as long as a UUID in text.
TariffId = Annotated[str, Field(min_length=1, max_length=36)]
#: A connector of the charge point, 1 to 8.
ConnectorId = Annotated[int, Field(ge=1, le=MAX_CONNECTORS)]
#: Like ``ConnectorId``, plus 0 for the whole charge point.
StatusConnectorId = Annotated[int, Field(ge=0, le=MAX_CONNECTORS)]
NonNegativeInt64 = Annotated[int, Field(ge=0, le=INT64_MAX)]
PositiveInt64 = Annotated[int, Field(ge=1, le=INT64_MAX)]

# A decimal is read from, and written as, plain text such as "19.44". A JSON number would first go
# through a float, which loses the scale and the digits of the text it came from (31.250 becomes
# 31.25, 123456789012345678.123456789 becomes 123456789012345680), so a field takes only a
# ``Decimal`` or canonical text (``WIRE_DECIMAL_REGEX``).


def _canonical_decimal(value: object) -> Decimal:
    """Return ``value`` as a ``Decimal`` if it is one, or canonical decimal text; else reject it.

    It runs before pydantic's own decimal validation, which would also take floats, integers and
    text with a sign, spaces, underscores, an exponent or non-ASCII digits.
    """
    if isinstance(value, Decimal):
        return value
    if isinstance(value, str) and _WIRE_DECIMAL.fullmatch(value):
        return Decimal(value)
    raise PydanticCustomError("decimal_format", "Input should be a decimal string such as '19.44'")


def _plain_text(value: Decimal) -> str:
    """Write ``value`` without an exponent, so the decoder reads again whatever the model accepted.

    The amounts are never negative, so ``copy_abs`` only drops the sign of a negative zero.
    """
    return format(value.copy_abs(), "f")


_DECIMAL_TEXT = (
    BeforeValidator(_canonical_decimal),
    PlainSerializer(_plain_text, return_type=str, when_used="json"),
)
#: Money in euros with cent precision, up to 9 999 999 999.99.
Euros = Annotated[Decimal, Field(ge=0, max_digits=12, decimal_places=2), *_DECIMAL_TEXT]
#: Energy in kWh: a counter in Wh divided by 1000 is exact to 3 places.
EnergyKwh = Annotated[Decimal, Field(ge=0, max_digits=12, decimal_places=3), *_DECIMAL_TEXT]
#: A fraction from 0 to 1 with up to 4 places, such as the 0.21 of the Spanish VAT.
VatRate = Annotated[Decimal, Field(ge=0, le=1, max_digits=5, decimal_places=4), *_DECIMAL_TEXT]

#: Context for adding two amounts. Each has at most 12 digits, not counting trailing zeros, so the
#: sum has at most 13 and 28 hold it: rounding to 28 only drops trailing zeros, which do not change
#: a value, so the sum is exact. Every attribute is spelled out: ``Context()`` fills the omitted
#: ones from the process-wide ``decimal.DefaultContext``, and this check must not depend on what
#: other code did to it.
_SUM_CONTEXT = Context(
    prec=28,
    rounding=ROUND_HALF_EVEN,
    Emin=-999_999,
    Emax=999_999,
    capitals=1,
    clamp=0,
    flags=[],
    traps=[],
)

_MODEL_CONFIG = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)


# --- payloads --------------------------------------------------------------------------------


class BasePayload(BaseModel):
    """Base of every payload."""

    model_config = _MODEL_CONFIG


class MeterValuesPayload(BasePayload):
    """One reading of a connector: cumulative energy, instantaneous power, voltage and current."""

    session_id: WireUuid | None = None
    driver_pseudo_id: PseudoId | None = None
    meter_wh: NonNegativeInt64
    power_w: Annotated[float, Field(ge=0, le=400_000)]
    voltage_v: Annotated[float, Field(ge=0, le=1_000)]
    current_a: Annotated[float, Field(ge=0, le=600)]
    soc_pct: Annotated[float, Field(ge=0, le=100)] | None = None
    temperature_c: Annotated[float, Field(allow_inf_nan=False)] | None = None


class StatusNotificationPayload(BasePayload):
    """Status and error code reported by a connector."""

    status: ChargePointStatus
    error_code: ChargePointErrorCode
    info: ShortText | None = None


class HeartbeatPayload(BasePayload):
    """Liveness data of a charge point."""

    firmware_version: ShortText
    uptime_s: NonNegativeInt64
    signal_dbm: Annotated[int, Field(ge=-120, le=0)] | None = None


class SessionStartedPayload(BasePayload):
    """A driver started charging; ``pepper_version`` tells which secret pseudonymised the driver."""

    session_id: WireUuid
    driver_pseudo_id: PseudoId
    pepper_version: PositiveInt64
    id_tag_type: IdTagType
    meter_start_wh: NonNegativeInt64
    tariff_id: TariffId


class SessionEndedPayload(BasePayload):
    """A charging session ended; ``started_at`` is when it began."""

    session_id: WireUuid
    driver_pseudo_id: PseudoId
    meter_stop_wh: NonNegativeInt64
    stop_reason: StopReason
    started_at: UtcDatetime


class PaymentReceiptPayload(BasePayload):
    """What a session cost, with the VAT rate applied and how it was paid.

    ``price_total`` is exactly ``price_energy`` plus ``price_time``.
    """

    receipt_id: WireUuid
    session_id: WireUuid
    driver_pseudo_id: PseudoId
    energy_kwh: EnergyKwh
    tariff_id: TariffId
    price_energy: Euros
    price_time: Euros
    price_total: Euros
    currency: Literal["EUR"]
    vat_rate: VatRate
    payment_method: PaymentMethod
    status: PaymentStatus

    @model_validator(mode="after")
    def _total_is_energy_plus_time(self) -> Self:
        if self.price_total != _SUM_CONTEXT.add(self.price_energy, self.price_time):
            raise PydanticCustomError(
                "price_total_mismatch", "price_total must equal price_energy + price_time"
            )
        return self


# --- events ----------------------------------------------------------------------------------


class BaseEvent(BaseModel):
    """Envelope shared by every event.

    Each subclass pins ``event_type`` to one member, narrows ``connector_id`` to the values that
    event type allows and adds its typed ``payload``.
    """

    model_config = _MODEL_CONFIG

    event_id: WireUuid
    event_type: EventType
    schema_version: SchemaVersion
    event_time: UtcDatetime
    produced_at: UtcDatetime
    charge_point_id: ChargePointId
    connector_id: int | None


class MeterValues(BaseEvent):
    """Periodic reading of one connector."""

    event_type: Literal[EventType.MeterValues]
    connector_id: ConnectorId
    payload: MeterValuesPayload


class StatusNotification(BaseEvent):
    """Status of a connector, or of the whole charge point when ``connector_id`` is 0."""

    event_type: Literal[EventType.StatusNotification]
    connector_id: StatusConnectorId
    payload: StatusNotificationPayload


class Heartbeat(BaseEvent):
    """Liveness signal of a charge point, which belongs to no connector."""

    event_type: Literal[EventType.Heartbeat]
    connector_id: None = None
    payload: HeartbeatPayload


class SessionStarted(BaseEvent):
    """A charging session began on a connector."""

    event_type: Literal[EventType.SessionStarted]
    connector_id: ConnectorId
    payload: SessionStartedPayload


class SessionEnded(BaseEvent):
    """A charging session ended; it cannot have started after the event itself."""

    event_type: Literal[EventType.SessionEnded]
    connector_id: ConnectorId
    payload: SessionEndedPayload

    @model_validator(mode="after")
    def _started_not_after_event_time(self) -> Self:
        if self.payload.started_at > self.event_time:
            raise PydanticCustomError(
                "started_at_after_event_time",
                "payload.started_at must not be later than event_time",
            )
        return self


class PaymentReceipt(BaseEvent):
    """The receipt of a finished session."""

    event_type: Literal[EventType.PaymentReceipt]
    connector_id: ConnectorId
    payload: PaymentReceiptPayload


Event = Annotated[
    MeterValues | StatusNotification | Heartbeat | SessionStarted | SessionEnded | PaymentReceipt,
    Field(discriminator="event_type"),
]

EVENT_MODELS: Mapping[EventType, type[BaseEvent]] = MappingProxyType(
    {
        EventType.MeterValues: MeterValues,
        EventType.StatusNotification: StatusNotification,
        EventType.Heartbeat: Heartbeat,
        EventType.SessionStarted: SessionStarted,
        EventType.SessionEnded: SessionEnded,
        EventType.PaymentReceipt: PaymentReceipt,
    }
)


def new_event_id(at: datetime | None = None) -> UUID:
    """Return a new time-ordered UUIDv7 (a standard-library ``UUID``) for ``event_id``.

    With ``at`` (an aware datetime) the id carries that instant instead of the current one.
    """
    if at is None:
        return uuid7()
    return uuid7(nanoseconds=(at - _EPOCH) // timedelta(microseconds=1) * 1_000)
