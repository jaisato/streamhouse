"""``ensure_topics`` against a fake ``AdminClient``: no broker and no waiting."""

from __future__ import annotations

from concurrent.futures import Future
from types import SimpleNamespace
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException

from streamhouse.contracts.topics import TopicSpec
from streamhouse.ops.topics import TopicProvisioningError, ensure_topics

SPECS = (
    TopicSpec("ev.a", partitions=3, retention_ms=1000),
    TopicSpec("ev.b", partitions=6, retention_ms=2000),
)


def _kafka_error(code: int) -> KafkaException:
    return KafkaException(KafkaError(code))


class FakeAdmin:
    """Lists ``existing`` topics; ``create_failures`` maps a topic to the error its future raises.

    ``list_failures`` are raised by the first calls to ``list_topics`` (a broker still starting).
    """

    def __init__(
        self,
        existing: tuple[str, ...] = (),
        create_failures: dict[str, Exception] | None = None,
        list_failures: list[Exception] | None = None,
    ) -> None:
        self.existing = set(existing)
        self.create_failures = create_failures or {}
        self.list_failures = list(list_failures or [])
        self.created: list[Any] = []
        self.list_calls = 0

    def list_topics(self, timeout: float) -> Any:
        self.list_calls += 1
        if self.list_failures:
            raise self.list_failures.pop(0)
        return SimpleNamespace(topics={name: object() for name in self.existing})

    def create_topics(self, new_topics: list[Any], **_options: Any) -> dict[str, Future[None]]:
        futures: dict[str, Future[None]] = {}
        for topic in new_topics:
            self.created.append(topic)
            future: Future[None] = Future()
            failure = self.create_failures.pop(topic.topic, None)
            if failure is None:
                self.existing.add(topic.topic)
                future.set_result(None)
            else:
                future.set_exception(failure)
            futures[topic.topic] = future
        return futures


class FakeTime:
    """A monotonic clock that only moves when ``sleep`` is called."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _ensure(
    admin: FakeAdmin, timeout_s: float = 30, *, fake_time: FakeTime | None = None
) -> list[str]:
    fake_time = fake_time or FakeTime()
    return ensure_topics(
        "kafka:19092",
        SPECS,
        timeout_s,
        admin_factory=lambda _config: admin,  # type: ignore[arg-type,return-value]
        monotonic=fake_time.monotonic,
        sleep=fake_time.sleep,
    )


def test_creates_every_topic_when_none_exists_with_its_partitions_and_retention() -> None:
    admin = FakeAdmin()

    assert _ensure(admin) == ["ev.a", "ev.b"]

    by_name = {topic.topic: topic for topic in admin.created}
    assert by_name["ev.a"].num_partitions == 3
    assert by_name["ev.b"].num_partitions == 6
    assert by_name["ev.a"].replication_factor == 1
    assert by_name["ev.a"].config == {"retention.ms": "1000"}
    assert by_name["ev.b"].config == {"retention.ms": "2000"}


def test_creates_only_the_missing_topics_and_is_idempotent() -> None:
    admin = FakeAdmin(existing=("ev.a",))

    assert _ensure(admin) == ["ev.b"]
    assert [topic.topic for topic in admin.created] == ["ev.b"]

    assert _ensure(admin) == []
    assert [topic.topic for topic in admin.created] == ["ev.b"]


def test_the_replication_factor_is_passed_to_every_topic() -> None:
    admin = FakeAdmin()

    ensure_topics(
        "kafka:19092",
        SPECS,
        replication_factor=3,
        admin_factory=lambda _config: admin,  # type: ignore[arg-type,return-value]
    )

    assert {topic.replication_factor for topic in admin.created} == {3}


def test_a_topic_created_by_someone_else_in_the_meantime_is_not_an_error() -> None:
    admin = FakeAdmin(create_failures={"ev.a": _kafka_error(KafkaError.TOPIC_ALREADY_EXISTS)})

    assert _ensure(admin) == ["ev.b"]


def test_retries_while_kafka_is_starting_and_reports_every_topic_it_created() -> None:
    fake_time = FakeTime()
    admin = FakeAdmin(
        list_failures=[_kafka_error(KafkaError._TRANSPORT)],
        # The first attempt creates ev.a and fails on ev.b; the retry must still report ev.a.
        create_failures={"ev.b": _kafka_error(KafkaError.LEADER_NOT_AVAILABLE)},
    )

    assert _ensure(admin, fake_time=fake_time) == ["ev.a", "ev.b"]
    assert admin.list_calls == 3
    assert fake_time.sleeps  # it waited between attempts instead of spinning


def test_gives_up_after_the_timeout_with_an_error_that_names_kafka_and_the_address() -> None:
    fake_time = FakeTime()
    admin = FakeAdmin(list_failures=[_kafka_error(KafkaError._TRANSPORT)] * 1000)

    with pytest.raises(TopicProvisioningError) as excinfo:
        _ensure(admin, timeout_s=10, fake_time=fake_time)

    message = str(excinfo.value)
    assert "Kafka" in message
    assert "kafka:19092" in message
    assert 10 <= fake_time.now < 10 + 5  # bounded by the timeout, not by the number of retries
    assert all(pause > 0 for pause in fake_time.sleeps)


def test_the_error_gives_the_first_line_of_the_last_failure_without_credentials() -> None:
    failure = TimeoutError("no answer from sasl://ana:s3cr3t@kafka:19092\nsecond line")
    admin = FakeAdmin(list_failures=[failure] * 1000)

    with pytest.raises(TopicProvisioningError) as excinfo:
        _ensure(admin, timeout_s=10)

    assert str(excinfo.value).endswith(": TimeoutError: no answer from sasl://kafka:19092")


def test_a_future_that_never_completes_is_also_bounded() -> None:
    fake_time = FakeTime()

    class StuckFuture(Future[None]):
        """Never completes: a wait uses up its timeout on the fake clock, not the real one."""

        def result(self, timeout: float | None = None) -> None:
            assert timeout is not None  # an unbounded wait would hang the command
            fake_time.now += timeout
            raise TimeoutError

    class StuckAdmin(FakeAdmin):
        def create_topics(self, new_topics: list[Any], **_options: Any) -> dict[str, Future[None]]:
            return {topic.topic: StuckFuture() for topic in new_topics}

    with pytest.raises(TopicProvisioningError, match="kafka:19092"):
        _ensure(StuckAdmin(), timeout_s=2, fake_time=fake_time)
    assert 2 <= fake_time.now < 2 + 5
