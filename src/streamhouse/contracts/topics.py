"""Kafka topics: where each event type goes, and the key that keeps related events in order.

This registry is the single source of truth of the topic layout. The simulator routes every event
with :func:`topic_for` and :func:`key_for`, and ``topics init`` creates the topics of
:data:`ALL_TOPICS` with the partitions and retention declared here, because the broker does not
create topics on its own.

Kafka orders the records of one partition only, and records with the same key go to the same
partition. Events are keyed by charge point, so everything a charge point reports stays in order
within each topic, and a consumer reads the start of a session before its end because both travel
on one topic with the same key. A payment receipt is keyed by its session instead: the receipts of
one session (a capture and a later refund) must stay in order, and nothing needs them ordered
against the charge point's other events.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import Event, PaymentReceipt

#: One day in milliseconds, the unit of Kafka's ``retention.ms``.
DAY_MS = 24 * 60 * 60 * 1000


@dataclass(frozen=True, slots=True)
class TopicSpec:
    """A Kafka topic and the settings it is created with."""

    name: str
    partitions: int
    retention_ms: int


_METER_VALUES = TopicSpec("ev.telemetry.meter_values", partitions=12, retention_ms=7 * DAY_MS)
_STATUS = TopicSpec("ev.telemetry.status", partitions=6, retention_ms=7 * DAY_MS)
_HEARTBEAT = TopicSpec("ev.telemetry.heartbeat", partitions=3, retention_ms=2 * DAY_MS)
_SESSIONS = TopicSpec("ev.transactions.sessions", partitions=6, retention_ms=30 * DAY_MS)
_PAYMENTS = TopicSpec("ev.transactions.payments", partitions=6, retention_ms=30 * DAY_MS)

#: The topics that carry events, in the order of the design (the dead-letter topic is not one).
TOPICS: tuple[TopicSpec, ...] = (_METER_VALUES, _STATUS, _HEARTBEAT, _SESSIONS, _PAYMENTS)

#: Where the messages that break the event contract are sent.
DLQ_TOPIC = TopicSpec("ev.dlq", partitions=3, retention_ms=14 * DAY_MS)

#: Every topic the platform needs, the dead-letter topic included: what ``topics init`` creates.
ALL_TOPICS: tuple[TopicSpec, ...] = (*TOPICS, DLQ_TOPIC)

_TOPIC_BY_EVENT_TYPE: Mapping[EventType, TopicSpec] = MappingProxyType(
    {
        EventType.MeterValues: _METER_VALUES,
        EventType.StatusNotification: _STATUS,
        EventType.Heartbeat: _HEARTBEAT,
        # The start and the end of a session share a topic and, as both are keyed by the charge
        # point, a partition: a consumer reads them in the order they were produced.
        EventType.SessionStarted: _SESSIONS,
        EventType.SessionEnded: _SESSIONS,
        EventType.PaymentReceipt: _PAYMENTS,
    }
)


def topic_for(event_type: EventType) -> TopicSpec:
    """Return the topic that carries events of ``event_type``.

    A ``ValueError`` names anything that is not a registered event type.
    """
    try:
        return _TOPIC_BY_EVENT_TYPE[event_type]
    except KeyError:
        raise ValueError(f"no topic is registered for event type {event_type!r}") from None


def key_for(event: Event) -> bytes:
    """Return the partition key of ``event``: its charge point, or the session of a receipt.

    The key is the UTF-8 text of the identifier, so a consumer reads it back with ``key.decode()``.
    """
    if isinstance(event, PaymentReceipt):
        return str(event.payload.session_id).encode("utf-8")
    return event.charge_point_id.encode("utf-8")
