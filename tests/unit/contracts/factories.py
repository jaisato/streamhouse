"""Valid events for the contract tests: one builder per event type, from native Python values."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

import pytest

from streamhouse.contracts import (
    SCHEMA_VERSION,
    BaseEvent,
    ChargePointErrorCode,
    ChargePointStatus,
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
)

EVENT_ID = UUID("0198a1f2-7b3c-7d4e-8a5f-1c2d3e4f5a6b")
SESSION_ID = UUID("0198a1f2-1111-7000-8000-00000000a001")
RECEIPT_ID = UUID("0198a1f2-2222-7000-8000-00000000b001")
CHARGE_POINT_ID = "CP-ES-MAD-0001"
#: A driver pseudonym is the hex digest of a keyed hash; the tests derive one the same way.
DRIVER_PSEUDO_ID = hashlib.sha256(b"driver-0001").hexdigest()

EVENT_TIME = datetime(2026, 11, 3, 10, 15, 30, 250_000, tzinfo=UTC)
PRODUCED_AT = EVENT_TIME + timedelta(milliseconds=180)
STARTED_AT = EVENT_TIME - timedelta(minutes=42)


def _envelope(event_type: EventType, connector_id: int | None) -> dict[str, Any]:
    return {
        "event_id": EVENT_ID,
        "event_type": event_type,
        "schema_version": SCHEMA_VERSION,
        "event_time": EVENT_TIME,
        "produced_at": PRODUCED_AT,
        "charge_point_id": CHARGE_POINT_ID,
        "connector_id": connector_id,
    }


def meter_values() -> MeterValues:
    return MeterValues(
        **_envelope(EventType.MeterValues, 2),
        payload=MeterValuesPayload(
            session_id=SESSION_ID,
            driver_pseudo_id=DRIVER_PSEUDO_ID,
            meter_wh=1_234_567,
            power_w=7_360.5,
            voltage_v=230.4,
            current_a=32.0,
            soc_pct=63.5,
            temperature_c=31.25,
        ),
    )


def status_notification() -> StatusNotification:
    return StatusNotification(
        **_envelope(EventType.StatusNotification, 1),
        payload=StatusNotificationPayload(
            status=ChargePointStatus.Faulted,
            error_code=ChargePointErrorCode.GroundFailure,
            info="RCD tripped",
        ),
    )


def heartbeat() -> Heartbeat:
    return Heartbeat(
        **_envelope(EventType.Heartbeat, None),
        payload=HeartbeatPayload(firmware_version="1.8.3", uptime_s=864_000, signal_dbm=-67),
    )


def session_started() -> SessionStarted:
    return SessionStarted(
        **_envelope(EventType.SessionStarted, 2),
        payload=SessionStartedPayload(
            session_id=SESSION_ID,
            driver_pseudo_id=DRIVER_PSEUDO_ID,
            pepper_version=1,
            id_tag_type=IdTagType.PLUG_AND_CHARGE,
            meter_start_wh=1_200_000,
            tariff_id="DC_FAST",
        ),
    )


def session_ended() -> SessionEnded:
    return SessionEnded(
        **_envelope(EventType.SessionEnded, 2),
        payload=SessionEndedPayload(
            session_id=SESSION_ID,
            driver_pseudo_id=DRIVER_PSEUDO_ID,
            meter_stop_wh=1_231_250,
            stop_reason=StopReason.EVDisconnected,
            started_at=STARTED_AT,
        ),
    )


def payment_receipt() -> PaymentReceipt:
    return PaymentReceipt(
        **_envelope(EventType.PaymentReceipt, 2),
        payload=PaymentReceiptPayload(
            receipt_id=RECEIPT_ID,
            session_id=SESSION_ID,
            driver_pseudo_id=DRIVER_PSEUDO_ID,
            energy_kwh=Decimal("31.250"),
            tariff_id="DC_FAST",
            price_energy=Decimal("18.44"),
            price_time=Decimal("1.00"),
            price_total=Decimal("19.44"),
            currency="EUR",
            vat_rate=Decimal("0.21"),
            payment_method=PaymentMethod.CARD,
            status=PaymentStatus.CAPTURED,
        ),
    )


#: Builders by event type, in the order of ``EventType``.
BUILDERS: Mapping[EventType, Any] = {
    EventType.MeterValues: meter_values,
    EventType.StatusNotification: status_notification,
    EventType.Heartbeat: heartbeat,
    EventType.SessionStarted: session_started,
    EventType.SessionEnded: session_ended,
    EventType.PaymentReceipt: payment_receipt,
}

ALL_EVENTS: tuple[Event, ...] = tuple(build() for build in BUILDERS.values())


def wire(event: BaseEvent) -> dict[str, Any]:
    """Return ``event`` as the plain JSON-compatible dict a producer would send."""
    return event.model_dump(mode="json")


def set_path(document: dict[str, Any], path: Sequence[str], value: object) -> None:
    """Set ``value`` at ``path`` (``("payload", "meter_wh")`` addresses ``payload.meter_wh``)."""
    target = document
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value


def drop_path(document: dict[str, Any], path: Sequence[str]) -> None:
    """Remove the key at ``path``."""
    target = document
    for key in path[:-1]:
        target = target[key]
    del target[path[-1]]


def dumps(document: Mapping[str, Any]) -> bytes:
    """Serialise ``document`` the way a (possibly foreign) producer would."""
    return json.dumps(document).encode()


def case(build: Any, dotted_path: str, value: object, label: str) -> Any:
    """Parametrized case: ``build()`` with the field at ``dotted_path`` set to ``value``."""
    path = tuple(dotted_path.split("."))
    return pytest.param(build, path, value, id=f"{build.__name__}.{path[-1]}-{label}")
