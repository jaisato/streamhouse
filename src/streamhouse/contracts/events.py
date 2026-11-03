"""Event models: the envelope shared by every event and one typed payload per event type.

These models are the single source of truth of the Kafka wire format. The simulator builds them,
:func:`streamhouse.contracts.serde.decode_event` validates raw messages against them, and the JSON
Schema and the Spark DDL are derived from them.

Every model is immutable and ignores fields it does not know, so a later *minor* schema version
(which only adds optional fields) is still read by this code. Integers are bounded to 64 bits
(the next layer stores them as ``BIGINT``), and energy, prices and VAT are decimals with a fixed
number of digits that travel as plain text such as ``"19.44"``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime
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


# The patterns use ``[0-9]`` rather than ``\d``: pydantic's regex engine (like Python's) lets ``\d``
# match any Unicode digit, but in JSON Schema it is ASCII-only, so the exported schema would reject
# ids that the model accepts.
UtcDatetime = Annotated[AwareDatetime, AfterValidator(_to_utc)]
SchemaVersion = Annotated[str, Field(pattern=rf"^{SCHEMA_MAJOR}\.[0-9]+$")]
ChargePointId = Annotated[str, Field(pattern=r"^CP-[A-Z]{2}-[A-Z]{3}-[0-9]{4}$")]
#: The HMAC-SHA256 pseudonym of a driver: 64 lowercase hexadecimal digits.
PseudoId = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
#: A connector of the charge point, 1 to 8.
ConnectorId = Annotated[int, Field(ge=1, le=MAX_CONNECTORS)]
#: Like ``ConnectorId``, plus 0 for the whole charge point.
StatusConnectorId = Annotated[int, Field(ge=0, le=MAX_CONNECTORS)]
NonNegativeInt64 = Annotated[int, Field(ge=0, le=INT64_MAX)]
PositiveInt64 = Annotated[int, Field(ge=1, le=INT64_MAX)]

# A decimal is read from, and written as, plain text such as "19.44". A JSON number would first go
# through a float, which loses the scale and the digits of the text it came from (31.250 becomes
# 31.25, 123456789012345678.123456789 becomes 123456789012345680), so a field takes only a
# ``Decimal`` or canonical text: digits with an optional fraction, no sign, exponent or spaces.
_CANONICAL_DECIMAL = re.compile(r"[0-9]+(?:\.[0-9]+)?")


def _canonical_decimal(value: object) -> Decimal:
    """Return ``value`` as a ``Decimal`` if it is one, or canonical decimal text; else reject it.

    It runs before pydantic's own decimal validation, which would also take floats, integers and
    text with a sign, spaces, underscores, an exponent or non-ASCII digits.
    """
    if isinstance(value, Decimal):
        return value
    if isinstance(value, str) and _CANONICAL_DECIMAL.fullmatch(value):
        return Decimal(value)
    raise PydanticCustomError(
        "decimal_format", "Input should be a Decimal or a decimal string such as '19.44'"
    )


def _plain_text(value: Decimal) -> str:
    """Write ``value`` without an exponent, so the decoder reads again whatever the model accepted.

    The amounts are never negative, so ``copy_abs`` only drops the sign of a negative zero.
    """
    return format(value.copy_abs(), "f")


_DECIMAL_TEXT = (
    BeforeValidator(_canonical_decimal),
    PlainSerializer(_plain_text, return_type=str, when_used="json"),
)
#: Money in euro cents, up to 9 999 999 999.99.
Euros = Annotated[Decimal, Field(ge=0, max_digits=12, decimal_places=2), *_DECIMAL_TEXT]
#: Energy in kWh: a counter in Wh divided by 1000 is exact to 3 places.
EnergyKwh = Annotated[Decimal, Field(ge=0, max_digits=12, decimal_places=3), *_DECIMAL_TEXT]
#: A fraction from 0 to 1 with up to 4 places, such as the 0.21 of the Spanish VAT.
VatRate = Annotated[Decimal, Field(ge=0, le=1, max_digits=5, decimal_places=4), *_DECIMAL_TEXT]

#: Context for adding two amounts. Both have at most 12 digits, so 28 make the sum exact. Every
#: attribute is spelled out: ``Context()`` fills the omitted ones from the process-wide
#: ``decimal.DefaultContext``, and this check must not depend on what other code did to it.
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

    session_id: UUID | None = None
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
    info: Annotated[str, Field(max_length=50)] | None = None


class HeartbeatPayload(BasePayload):
    """Liveness data of a charge point."""

    firmware_version: str
    uptime_s: NonNegativeInt64
    signal_dbm: Annotated[int, Field(ge=-120, le=0)] | None = None


class SessionStartedPayload(BasePayload):
    """A driver started charging; ``pepper_version`` tells which secret pseudonymised the driver."""

    session_id: UUID
    driver_pseudo_id: PseudoId
    pepper_version: PositiveInt64
    id_tag_type: IdTagType
    meter_start_wh: NonNegativeInt64
    tariff_id: str


class SessionEndedPayload(BasePayload):
    """A charging session ended; ``started_at`` is when it began."""

    session_id: UUID
    driver_pseudo_id: PseudoId
    meter_stop_wh: NonNegativeInt64
    stop_reason: StopReason
    started_at: UtcDatetime


class PaymentReceiptPayload(BasePayload):
    """What a session cost, with the VAT rate applied and how it was paid.

    ``price_total`` is exactly ``price_energy`` plus ``price_time``.
    """

    receipt_id: UUID
    session_id: UUID
    driver_pseudo_id: PseudoId
    energy_kwh: EnergyKwh
    tariff_id: str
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

    event_id: UUID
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


def new_event_id() -> UUID:
    """Return a new time-ordered UUIDv7 (a standard-library ``UUID``) for ``event_id``."""
    return uuid7()
