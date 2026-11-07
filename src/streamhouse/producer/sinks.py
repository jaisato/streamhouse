"""Where the simulator's records go: an idempotent Kafka producer, or memory for tests.

:class:`EventSink` is the narrow interface the runner depends on. A sink reports the fate of each
record through an ``on_delivery(record, ok)`` callback so the runner can write the manifest of
what was really delivered. Sinks never log or expose the bytes of a record.
"""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from confluent_kafka import KafkaError, Message, Producer

from streamhouse.producer.faults import OutgoingRecord

#: How many times a full local queue is polled before ``send`` gives up (one second each).
_QUEUE_FULL_RETRIES = 30
_QUEUE_FULL_POLL_S = 1.0
#: Bound of the flush done by :meth:`KafkaSink.close`.
_CLOSE_FLUSH_TIMEOUT_S = 30.0

DeliveryCallback = Callable[[OutgoingRecord, bool], None]

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MILLISECOND = timedelta(milliseconds=1)


def epoch_ms(instant: datetime) -> int:
    """Milliseconds since the Unix epoch of the aware ``instant``, truncated, without floats."""
    return (instant - _EPOCH) // _MILLISECOND


def _utc_now() -> datetime:
    return datetime.now(UTC)


class EventSink(Protocol):
    """Destination of :class:`OutgoingRecord`: send one, wait for the rest, release resources."""

    def send(self, record: OutgoingRecord) -> None:
        """Hand ``record`` to the sink; its delivery is reported through the callback later."""

    def flush(self, timeout_s: float) -> int:
        """Wait up to ``timeout_s`` for pending deliveries and return how many are still pending."""

    def close(self) -> None:
        """Flush once with a bounded wait and release the sink; the runner calls only this."""


def kafka_producer_config(bootstrap: str, client_id: str) -> dict[str, str | int | bool]:
    """Return the librdkafka settings of the simulator's producer.

    Idempotence with ``acks=all`` makes broker-side retries safe from duplicates and reordering,
    and the ten-minute delivery timeout lets the producer ride out a broker restart instead of
    dropping records. Nothing else is set: the rest stays at the library defaults.
    """
    return {
        "bootstrap.servers": bootstrap,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 20,
        "delivery.timeout.ms": 600000,
    }


class KafkaSink:
    """Sends records with a ``confluent_kafka`` producer built by an injectable factory.

    ``should_stop`` tells whether the run is being stopped: while it returns true, a record that
    cannot be queued is settled as failed at once instead of waiting for room in the queue.
    """

    def __init__(
        self,
        config: dict[str, Any],
        on_delivery: DeliveryCallback,
        *,
        should_stop: Callable[[], bool] | None = None,
        producer_factory: Callable[[dict[str, Any]], Producer] = Producer,
        now: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._producer = producer_factory(config)
        self._now = now
        self._on_delivery = on_delivery
        self._should_stop = should_stop

    def send(self, record: OutgoingRecord) -> None:
        """Produce ``record`` and serve pending delivery callbacks.

        The Kafka timestamp of the message is ``record.emit_at`` in milliseconds, not the broker's
        clock: in a backfill it stays in the same (virtual) time as ``event_time``, which Silver's
        watermark relies on; in real time ``emit_at`` is now anyway. It is never later than the
        wall clock (``now``): a backfill that reaches the present stamps its tail "now", so the
        broker's ``message.timestamp.after.max.ms`` (1 h by default in Kafka 4) never rejects it.

        When the local queue is full the producer is polled for up to one second and the call is
        retried, at most 30 times (about 30 s); then the ``BufferError`` propagates. It never spins
        without polling. If ``should_stop`` returns true while the queue is full, the record is
        reported as not delivered through the callback and the call returns, so a stop never waits
        for room in the queue (the final flush of :meth:`close` keeps its own bound).
        """

        def delivered(error: KafkaError | None, _message: Message) -> None:
            self._on_delivery(record, error is None)

        retries = 0
        while True:
            try:
                self._producer.produce(
                    topic=record.topic,
                    key=record.key,
                    value=record.value,
                    headers=list(record.headers),
                    timestamp=epoch_ms(min(record.emit_at, self._now())),
                    on_delivery=delivered,
                )
                break
            except BufferError:
                if self._should_stop is not None and self._should_stop():
                    self._on_delivery(record, False)
                    return
                if retries == _QUEUE_FULL_RETRIES:
                    raise
                retries += 1
                self._producer.poll(_QUEUE_FULL_POLL_S)
        self._producer.poll(0)

    def flush(self, timeout_s: float) -> int:
        """Wait up to ``timeout_s`` and return the number of messages still undelivered."""
        return self._producer.flush(timeout_s)

    def close(self) -> None:
        """Flush once, waiting at most 30 s, and release the producer.

        Messages still undelivered after that wait are abandoned: their delivery callbacks never
        fire, and the runner, which counts them as in flight, reports them as failed and writes
        them to the manifest as not delivered.
        """
        self._producer.flush(_CLOSE_FLUSH_TIMEOUT_S)


class MemorySink:
    """Keeps every record in :attr:`records`; the delivery callback fires synchronously.

    ``fail_when`` decides which records are reported as not delivered (none by default).
    """

    def __init__(
        self,
        on_delivery: DeliveryCallback | None = None,
        fail_when: Callable[[OutgoingRecord], bool] | None = None,
    ) -> None:
        self.records: list[OutgoingRecord] = []
        self._on_delivery = on_delivery
        self._fail_when = fail_when

    def send(self, record: OutgoingRecord) -> None:
        """Store ``record`` and report its delivery."""
        self.records.append(record)
        if self._on_delivery is not None:
            failed = self._fail_when is not None and self._fail_when(record)
            self._on_delivery(record, not failed)

    def flush(self, timeout_s: float) -> int:
        """Nothing is ever pending."""
        return 0

    def close(self) -> None:
        """Nothing to release."""
