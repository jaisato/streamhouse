"""Topic registry, partition keys and message headers: where an event goes and what it carries."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

import streamhouse.contracts as contracts
from streamhouse.contracts import (
    ALL_TOPICS,
    DLQ_TOPIC,
    TOPICS,
    EventType,
    MeterValues,
    PaymentReceipt,
    SessionStarted,
    TopicSpec,
    build_headers,
    key_for,
    topic_for,
)
from tests.unit.contracts.factories import (
    ALL_EVENTS,
    CHARGE_POINT_ID,
    heartbeat,
    meter_values,
    payment_receipt,
    session_ended,
    session_started,
    set_path,
    wire,
)

#: Name, partitions and retention of each event topic, in the order of the design. The retention is
#: written out in milliseconds, so the test does not repeat the arithmetic it checks.
EVENT_TOPICS = [
    ("ev.telemetry.meter_values", 12, 604_800_000),  # 7 d
    ("ev.telemetry.status", 6, 604_800_000),  # 7 d
    ("ev.telemetry.heartbeat", 3, 172_800_000),  # 2 d
    ("ev.transactions.sessions", 6, 2_592_000_000),  # 30 d
    ("ev.transactions.payments", 6, 2_592_000_000),  # 30 d
]
DLQ = ("ev.dlq", 3, 1_209_600_000)  # 14 d
ALL_ROWS = [*EVENT_TOPICS, DLQ]
#: A charge point and a session other than the ones of the factories' events.
OTHER_CHARGE_POINT_ID = "CP-ES-BCN-0002"
OTHER_SESSION_ID = "0198a1f2-1111-7000-8000-00000000a002"

#: The topic that carries each event type; the start and the end of a session share one.
ROUTES = {
    EventType.MeterValues: "ev.telemetry.meter_values",
    EventType.StatusNotification: "ev.telemetry.status",
    EventType.Heartbeat: "ev.telemetry.heartbeat",
    EventType.SessionStarted: "ev.transactions.sessions",
    EventType.SessionEnded: "ev.transactions.sessions",
    EventType.PaymentReceipt: "ev.transactions.payments",
}


def type_name(event: Any) -> str:
    return str(event.event_type.value)


# --- topics ----------------------------------------------------------------------------------


def test_registry_lists_the_event_topics_in_design_order() -> None:
    assert [spec.name for spec in TOPICS] == [name for name, _, _ in EVENT_TOPICS]


@pytest.mark.parametrize(
    ("name", "partitions", "retention_ms"), ALL_ROWS, ids=[name for name, _, _ in ALL_ROWS]
)
def test_partitions_and_retention_ms_are_exact(
    name: str, partitions: int, retention_ms: int
) -> None:
    by_name = {spec.name: spec for spec in ALL_TOPICS}

    assert by_name[name] == TopicSpec(name, partitions, retention_ms)


def test_dead_letter_topic_is_provisioned_but_is_not_an_event_topic() -> None:
    assert DLQ_TOPIC not in TOPICS
    assert (*TOPICS, DLQ_TOPIC) == ALL_TOPICS


def test_topic_names_are_unique() -> None:
    # Kafka reads '.' and '_' as the same character in a topic name and refuses to create a topic
    # that collides with another one, so uniqueness is checked on the normalized names.
    names = [spec.name.replace(".", "_") for spec in ALL_TOPICS]

    assert len(set(names)) == len(names)


def test_topic_spec_is_frozen_and_hashable() -> None:
    spec: Any = TopicSpec("ev.test", 1, 1_000)

    with pytest.raises(dataclasses.FrozenInstanceError):
        spec.partitions = 2

    assert {spec: "usable as a key"}[TopicSpec("ev.test", 1, 1_000)] == "usable as a key"


# --- routing ---------------------------------------------------------------------------------


@pytest.mark.parametrize("event_type", list(EventType), ids=str)
def test_every_event_type_has_a_topic(event_type: EventType) -> None:
    assert topic_for(event_type) in TOPICS


@pytest.mark.parametrize(
    ("event_type", "name"), list(ROUTES.items()), ids=[str(event_type) for event_type in ROUTES]
)
def test_event_types_are_routed_to_their_topics(event_type: EventType, name: str) -> None:
    assert topic_for(event_type).name == name


def test_event_topics_are_exactly_the_routed_ones() -> None:
    # No event type is routed to the dead-letter topic, and no event topic is left without one.
    assert {topic_for(event_type) for event_type in EventType} == set(TOPICS)


def test_session_start_and_end_share_topic_and_key() -> None:
    started, ended = session_started(), session_ended()

    assert topic_for(started.event_type) == topic_for(ended.event_type)
    assert key_for(started) == key_for(ended)


def test_unknown_event_type_is_rejected() -> None:
    unknown: Any = "Bogus"

    with pytest.raises(ValueError, match="Bogus"):
        topic_for(unknown)


# --- keys ------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "event",
    [event for event in ALL_EVENTS if not isinstance(event, PaymentReceipt)],
    ids=type_name,
)
def test_key_is_the_charge_point_id_as_utf8_bytes(event: Any) -> None:
    document = wire(event)
    document["charge_point_id"] = OTHER_CHARGE_POINT_ID
    from_another_charge_point = type(event).model_validate(document)

    assert isinstance(key_for(event), bytes)
    assert key_for(event) == CHARGE_POINT_ID.encode("utf-8")
    assert key_for(from_another_charge_point) == OTHER_CHARGE_POINT_ID.encode("utf-8")


def test_payment_receipt_is_keyed_by_its_session() -> None:
    document = wire(payment_receipt())
    set_path(document, ("payload", "session_id"), OTHER_SESSION_ID)
    of_another_session = PaymentReceipt.model_validate(document)

    assert isinstance(key_for(payment_receipt()), bytes)
    assert key_for(payment_receipt()) == b"0198a1f2-1111-7000-8000-00000000a001"
    assert key_for(of_another_session) == OTHER_SESSION_ID.encode("utf-8")


def test_receipts_of_one_session_share_a_key_whatever_the_charge_point() -> None:
    document = wire(payment_receipt())
    document["charge_point_id"] = OTHER_CHARGE_POINT_ID
    from_another_charge_point = PaymentReceipt.model_validate(document)

    assert key_for(from_another_charge_point) == key_for(payment_receipt())


def test_session_events_are_ordered_per_charge_point_not_per_session() -> None:
    document = wire(session_started())
    set_path(document, ("payload", "session_id"), OTHER_SESSION_ID)
    next_session = SessionStarted.model_validate(document)

    assert key_for(next_session) == key_for(session_started())


# --- headers ---------------------------------------------------------------------------------


def test_headers_follow_the_contract_in_a_fixed_order() -> None:
    headers = build_headers(meter_values(), producer_id="sim-01", trace_id="trace-0001")

    assert headers == [
        ("schema_version", b"1.0"),
        ("event_type", b"MeterValues"),
        ("content_type", b"application/json"),
        ("producer_id", b"sim-01"),
        ("trace_id", b"trace-0001"),
    ]


def test_trace_id_header_is_added_last_and_only_when_given() -> None:
    without = build_headers(heartbeat(), producer_id="sim-01")
    with_trace = build_headers(heartbeat(), producer_id="sim-01", trace_id="trace-0001")

    assert [name for name, _ in without] == [
        "schema_version",
        "event_type",
        "content_type",
        "producer_id",
    ]
    assert with_trace == [*without, ("trace_id", b"trace-0001")]


def test_an_empty_trace_id_is_written_as_an_empty_header() -> None:
    """Only ``None`` leaves the header out; any text, even an empty one, is written as it is."""
    headers = build_headers(heartbeat(), producer_id="sim-01", trace_id="")

    assert headers[-1] == ("trace_id", b"")
    assert [name for name, _ in headers].count("trace_id") == 1


@pytest.mark.parametrize("event", ALL_EVENTS, ids=type_name)
def test_event_type_header_reads_back_as_the_event_type(event: Any) -> None:
    headers = dict(build_headers(event, producer_id="sim-01"))

    assert EventType(headers["event_type"].decode("utf-8")) is event.event_type


def test_schema_version_header_is_the_one_the_event_carries() -> None:
    document = wire(meter_values())
    document["schema_version"] = "1.7"
    newer_minor = MeterValues.model_validate(document)

    headers = dict(build_headers(newer_minor, producer_id="sim-01"))

    assert headers["schema_version"] == b"1.7"


def test_header_values_are_utf8_bytes() -> None:
    producer_id = "simulador-ñ-€"
    trace_id = "traza-日本"

    headers = build_headers(meter_values(), producer_id, trace_id)

    assert all(isinstance(name, str) and isinstance(value, bytes) for name, value in headers)
    values = dict(headers)
    assert values["producer_id"] == b"simulador-\xc3\xb1-\xe2\x82\xac"
    assert values["producer_id"].decode("utf-8") == producer_id
    assert values["trace_id"].decode("utf-8") == trace_id


def test_every_call_returns_a_new_list() -> None:
    first = build_headers(meter_values(), producer_id="sim-01")
    first.append(("added_by_the_caller", b"x"))

    assert build_headers(meter_values(), producer_id="sim-01") == first[:-1]


# --- package ---------------------------------------------------------------------------------


def test_public_names_are_exported_from_the_package() -> None:
    expected = {
        "ALL_TOPICS",
        "DLQ_TOPIC",
        "TOPICS",
        "TopicSpec",
        "build_headers",
        "key_for",
        "topic_for",
    }

    assert expected <= set(contracts.__all__)
