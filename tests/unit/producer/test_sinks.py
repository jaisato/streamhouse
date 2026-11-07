from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from streamhouse.producer.faults import FaultKind, OutgoingRecord
from streamhouse.producer.sinks import (
    EventSink,
    KafkaSink,
    MemorySink,
    epoch_ms,
    kafka_producer_config,
)


def _record(topic: str = "t") -> OutgoingRecord:
    return OutgoingRecord(
        topic=topic,
        key=b"k",
        value=b"v",
        headers=(("h", b"1"),),
        event_id=uuid4(),
        event_type="Heartbeat",
        fault=FaultKind.NONE,
        emit_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


class FakeProducer:
    """Records produce calls and serves delivery callbacks on poll, like confluent's Producer."""

    def __init__(
        self, config: dict[str, Any], *, full_polls: int = 0, error: object = None
    ) -> None:
        self.config = config
        self.produced: list[dict[str, Any]] = []
        self.polls: list[float] = []
        self.flushes: list[float] = []
        self.undelivered = 0
        self._full_polls = full_polls
        self._error = error
        self._pending: list[Callable[[object, object], None]] = []

    def produce(self, **kwargs: Any) -> None:
        if self._full_polls > 0:
            raise BufferError("queue full")
        self.produced.append(kwargs)
        self._pending.append(kwargs["on_delivery"])

    def poll(self, timeout: float) -> int:
        self.polls.append(timeout)
        if self._full_polls > 0 and timeout > 0:
            self._full_polls -= 1
        served = len(self._pending)
        for callback in self._pending:
            callback(self._error, object())
        self._pending.clear()
        return served

    def flush(self, timeout: float) -> int:
        self.flushes.append(timeout)
        return self.undelivered


def test_kafka_producer_config_is_exact() -> None:
    assert kafka_producer_config("broker:9092", "sim-1") == {
        "bootstrap.servers": "broker:9092",
        "client.id": "sim-1",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 20,
        "delivery.timeout.ms": 600000,
    }


def test_kafka_sink_produces_with_headers_as_list_and_reports_success() -> None:
    producer = FakeProducer({})
    reports: list[tuple[OutgoingRecord, bool]] = []
    sink = KafkaSink(
        {"a": 1}, lambda r, ok: reports.append((r, ok)), producer_factory=lambda config: producer
    )
    record = _record()
    sink.send(record)
    assert len(producer.produced) == 1
    call = producer.produced[0]
    assert (call["topic"], call["key"], call["value"]) == ("t", b"k", b"v")
    assert call["headers"] == [("h", b"1")]
    assert isinstance(call["headers"], list)
    assert producer.polls == [0]
    assert reports == [(record, True)]


NOW = datetime(2026, 11, 7, 12, 0, 0, 999_999, tzinfo=UTC)


def test_kafka_sink_stamps_each_record_with_its_emit_at_in_milliseconds() -> None:
    # Silver's watermark mixes event_time and the Kafka timestamp: in a backfill both must be
    # virtual time, so the record carries emit_at instead of the broker's clock.
    producer = FakeProducer({})
    sink = KafkaSink(
        {}, lambda r, ok: None, producer_factory=lambda config: producer, now=lambda: NOW
    )
    record = replace(_record(), emit_at=datetime(2026, 11, 1, 10, 0, 1, 234_567, tzinfo=UTC))

    sink.send(record)

    (call,) = producer.produced
    assert call["timestamp"] == 1_793_527_201_234


def test_kafka_sink_never_stamps_a_record_in_the_future() -> None:
    # A backfill that reaches the present: the broker rejects a CreateTime too far ahead.
    producer = FakeProducer({})
    sink = KafkaSink(
        {}, lambda r, ok: None, producer_factory=lambda config: producer, now=lambda: NOW
    )

    sink.send(replace(_record(), emit_at=NOW + timedelta(hours=2)))

    (call,) = producer.produced
    assert call["timestamp"] == 1_794_052_800_999


def test_epoch_ms_is_exact_integer_arithmetic() -> None:
    assert epoch_ms(datetime(1970, 1, 1, tzinfo=UTC)) == 0
    assert epoch_ms(datetime(2026, 11, 1, 10, 0, 1, 223_999, tzinfo=UTC)) == 1_793_527_201_223
    assert epoch_ms(datetime(1969, 12, 31, 23, 59, 59, 999_500, tzinfo=UTC)) == -1


def test_kafka_sink_reports_delivery_error_as_not_ok() -> None:
    producer = FakeProducer({}, error="boom")
    reports: list[tuple[OutgoingRecord, bool]] = []
    sink = KafkaSink(
        {}, lambda r, ok: reports.append((r, ok)), producer_factory=lambda config: producer
    )
    record = _record()
    sink.send(record)
    assert reports == [(record, False)]


def test_kafka_sink_passes_config_to_the_factory() -> None:
    seen: list[dict[str, Any]] = []

    def factory(config: dict[str, Any]) -> FakeProducer:
        seen.append(config)
        return FakeProducer(config)

    KafkaSink({"x": 1}, lambda r, ok: None, producer_factory=factory)
    assert seen == [{"x": 1}]


def test_kafka_sink_polls_and_retries_when_the_queue_is_full() -> None:
    producer = FakeProducer({}, full_polls=2)
    sink = KafkaSink({}, lambda r, ok: None, producer_factory=lambda config: producer)
    sink.send(_record())
    assert len(producer.produced) == 1
    assert [p for p in producer.polls if p > 0] == [1.0, 1.0]


def test_kafka_sink_gives_up_when_the_queue_never_clears() -> None:
    producer = FakeProducer({}, full_polls=10**6)
    sink = KafkaSink({}, lambda r, ok: None, producer_factory=lambda config: producer)
    with pytest.raises(BufferError):
        sink.send(_record())
    assert len(producer.polls) == 30
    assert not producer.produced


def test_kafka_sink_settles_the_record_as_failed_at_once_when_stopping() -> None:
    producer = FakeProducer({}, full_polls=10**6)
    reports: list[tuple[OutgoingRecord, bool]] = []
    sink = KafkaSink(
        {},
        lambda r, ok: reports.append((r, ok)),
        producer_factory=lambda config: producer,
        should_stop=lambda: True,
    )
    record = _record()
    sink.send(record)  # no exception
    assert reports == [(record, False)]
    assert len(producer.polls) <= 1
    assert not producer.produced


def test_kafka_sink_stops_retrying_once_the_stop_signal_arrives() -> None:
    producer = FakeProducer({}, full_polls=10**6)
    reports: list[tuple[OutgoingRecord, bool]] = []
    stopping = [False]

    def should_stop() -> bool:
        stopping[0] = len(producer.polls) >= 3
        return stopping[0]

    sink = KafkaSink(
        {},
        lambda r, ok: reports.append((r, ok)),
        producer_factory=lambda config: producer,
        should_stop=should_stop,
    )
    record = _record()
    sink.send(record)
    assert reports == [(record, False)]
    assert len(producer.polls) == 3


def test_kafka_sink_keeps_the_bounded_retries_while_not_stopping() -> None:
    producer = FakeProducer({}, full_polls=10**6)
    reports: list[tuple[OutgoingRecord, bool]] = []
    sink = KafkaSink(
        {},
        lambda r, ok: reports.append((r, ok)),
        producer_factory=lambda config: producer,
        should_stop=lambda: False,
    )
    with pytest.raises(BufferError):
        sink.send(_record())
    assert len(producer.polls) == 30
    assert reports == []


def test_kafka_sink_flush_returns_undelivered_and_close_flushes_bounded() -> None:
    producer = FakeProducer({})
    producer.undelivered = 3
    sink = KafkaSink({}, lambda r, ok: None, producer_factory=lambda config: producer)
    assert sink.flush(5.0) == 3
    assert sink.close() is None
    assert producer.flushes == [5.0, 30.0]


def test_memory_sink_keeps_records_and_reports_delivery() -> None:
    reports: list[tuple[OutgoingRecord, bool]] = []
    bad, good = _record("bad"), _record("good")
    sink = MemorySink(lambda r, ok: reports.append((r, ok)), fail_when=lambda r: r.topic == "bad")
    sink.send(bad)
    sink.send(good)
    assert sink.records == [bad, good]
    assert reports == [(bad, False), (good, True)]
    assert sink.flush(1.0) == 0
    assert sink.close() is None


def test_memory_sink_without_callback_never_fails() -> None:
    sink = MemorySink()
    sink.send(_record())
    assert len(sink.records) == 1


def test_sinks_satisfy_the_protocol() -> None:
    sinks: list[EventSink] = [
        MemorySink(),
        KafkaSink({}, lambda r, ok: None, producer_factory=FakeProducer),
    ]
    assert len(sinks) == 2
