"""Smoke checks against test doubles: no Docker and no network.

Each check receives its clients (or client factories) as arguments, so the doubles are passed in
instead of patching library internals.
"""

from __future__ import annotations

import io
import subprocess
import sys
from collections.abc import Callable, Collection
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Self
from urllib.parse import quote

import psycopg
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from confluent_kafka import KafkaError, KafkaException
from psycopg.conninfo import conninfo_to_dict
from pydantic import SecretStr
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import DatabaseSettings, KafkaSettings, S3Settings
from streamhouse.error_text import MAX_ERROR_TEXT
from streamhouse.ops import smoke
from streamhouse.ops.smoke import (
    CheckResult,
    check_kafka,
    check_object_store,
    check_postgres,
    run_smoke,
)

ENDPOINT = "http://localhost:8333"
BUCKETS = ("lakehouse", "exports", "quality")


# --- object store ---------------------------------------------------------------------------


def _client_error(code: str, message: str, operation: str) -> ClientError:
    response: Any = {
        "Error": {"Code": code, "Message": message},
        "ResponseMetadata": {"HTTPStatusCode": int(code) if code.isdigit() else 400},
    }
    return ClientError(response, operation)


class FakeS3:
    """In-memory stand-in for the boto3 S3 client calls ``check_object_store`` makes."""

    def __init__(
        self,
        *,
        missing: Collection[str] = (),
        corrupt_reads: bool = False,
        failing_get: Exception | None = None,
    ) -> None:
        self.meta = SimpleNamespace(endpoint_url=ENDPOINT)
        self.objects: dict[tuple[str, str], bytes] = {}
        self.headed: list[str] = []
        self.deleted: list[tuple[str, str]] = []
        self._missing = set(missing)
        self._corrupt_reads = corrupt_reads
        self._failing_get = failing_get

    def head_bucket(self, *, Bucket: str) -> dict[str, Any]:
        self.headed.append(Bucket)
        if Bucket in self._missing:
            raise _client_error("404", "Not Found", "HeadBucket")
        return {}

    def put_object(self, *, Bucket: str, Key: str, Body: bytes) -> dict[str, Any]:
        self.objects[(Bucket, Key)] = Body
        return {}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        if self._failing_get is not None:
            raise self._failing_get
        body = self.objects[(Bucket, Key)]
        return {"Body": io.BytesIO(b"contenido distinto" if self._corrupt_reads else body)}

    def delete_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        self.deleted.append((Bucket, Key))
        del self.objects[(Bucket, Key)]
        return {}


def test_check_object_store_roundtrip_ok() -> None:
    client = FakeS3()

    result = check_object_store(client, BUCKETS)

    assert isinstance(result, CheckResult)
    assert result.ok is True
    assert result.name == "s3"
    assert ENDPOINT in result.detail
    assert result.duration_ms >= 0
    assert client.headed == list(BUCKETS)
    # The object lives under _smoke/ in the first bucket and is gone afterwards.
    assert len(client.deleted) == 1
    bucket, key = client.deleted[0]
    assert (bucket, key.startswith("_smoke/")) == ("lakehouse", True)
    assert client.objects == {}


def test_check_object_store_uses_a_different_object_each_run() -> None:
    client = FakeS3()

    check_object_store(client, BUCKETS)
    check_object_store(client, BUCKETS)

    assert client.deleted[0] != client.deleted[1]


def test_check_object_store_reports_missing_bucket() -> None:
    client = FakeS3(missing={"quality"})

    result = check_object_store(client, BUCKETS)

    assert result.ok is False
    assert "quality" in result.detail
    assert ENDPOINT in result.detail
    assert "404" in result.detail
    # Nothing is written when the buckets are not all there.
    assert client.objects == {}
    assert client.deleted == []


def test_check_object_store_failure_does_not_check_the_buckets_after_the_missing_one() -> None:
    client = FakeS3(missing={"exports"})

    check_object_store(client, BUCKETS)

    assert client.headed == ["lakehouse", "exports"]


def test_check_object_store_detects_corrupted_read() -> None:
    client = FakeS3(corrupt_reads=True)

    result = check_object_store(client, BUCKETS)

    assert result.ok is False
    assert ENDPOINT in result.detail
    assert "no coincide" in result.detail
    assert client.objects == {}  # the probe object is still cleaned up


def test_check_object_store_cleans_up_when_the_read_fails() -> None:
    failure = EndpointConnectionError(endpoint_url=ENDPOINT)
    client = FakeS3(failing_get=failure)

    result = check_object_store(client, BUCKETS)

    assert result.ok is False
    assert "EndpointConnectionError" in result.detail
    assert len(client.deleted) == 1
    assert client.objects == {}


# --- kafka ----------------------------------------------------------------------------------

BOOTSTRAP = "localhost:9092"
TOPIC = "streamhouse.smoke"
TIMEOUT_S = 7.5


class FakeMessage:
    """What the real client hands to delivery reports and ``poll``."""

    def __init__(
        self, value: bytes | None, offset: int | None = 0, error: KafkaError | None = None
    ) -> None:
        self._value = value
        self._offset = offset
        self._error = error

    def value(self) -> bytes | None:
        return self._value

    def offset(self) -> int | None:
        return self._offset

    def error(self) -> KafkaError | None:
        return self._error


class FakeFuture:
    def __init__(self, error: Exception | None, kafka: FakeKafka) -> None:
        self._error = error
        self._kafka = kafka

    def result(self, timeout: float | None = None) -> None:
        self._kafka.timeouts["create_result"] = timeout
        if self._error is not None:
            raise self._error


class FakeClient:
    """Context-manager behaviour of the real clients; remembers whether it was closed."""

    closed = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.closed = True


class FakeAdmin(FakeClient):
    def __init__(self, kafka: FakeKafka) -> None:
        self._kafka = kafka

    def list_topics(self, timeout: float = -1) -> Any:
        self._kafka.timeouts["list_topics"] = timeout
        if self._kafka.metadata_error is not None:
            raise self._kafka.metadata_error
        return SimpleNamespace(topics=dict.fromkeys(self._kafka.topics), brokers={1: object()})

    def create_topics(self, new_topics: list[Any], **kwargs: Any) -> dict[str, FakeFuture]:
        self._kafka.timeouts["create_operation"] = kwargs.get("operation_timeout")
        self._kafka.timeouts["create_request"] = kwargs.get("request_timeout")
        self._kafka.created.extend(new_topics)
        return {
            topic.topic: FakeFuture(self._kafka.create_error, self._kafka) for topic in new_topics
        }


class FakeProducer(FakeClient):
    def __init__(self, kafka: FakeKafka) -> None:
        self._kafka = kafka
        self._pending: list[tuple[bytes, Callable[[KafkaError | None, FakeMessage], None]]] = []

    def produce(
        self,
        topic: str,
        value: bytes,
        partition: int = -1,
        on_delivery: Callable[[KafkaError | None, FakeMessage], None] | None = None,
    ) -> None:
        assert on_delivery is not None
        self._kafka.produced.append((topic, value, partition))
        self._pending.append((value, on_delivery))

    def flush(self, timeout: float = -1) -> int:
        self._kafka.timeouts["flush"] = timeout
        if self._kafka.unflushed:
            return self._kafka.unflushed
        for value, on_delivery in self._pending:
            if self._kafka.delivery_error is not None:
                on_delivery(self._kafka.delivery_error, FakeMessage(None, None))
                continue
            self._kafka.log.append(value)
            offset = None if self._kafka.hide_offset else len(self._kafka.log) - 1
            on_delivery(None, FakeMessage(value, offset))
        self._pending.clear()
        return 0


class FakeConsumer(FakeClient):
    def __init__(self, kafka: FakeKafka) -> None:
        self._kafka = kafka

    def assign(self, partitions: list[Any]) -> None:
        self._kafka.assigned.extend(partitions)

    def poll(self, timeout: float = -1) -> FakeMessage | None:
        self._kafka.timeouts["poll"] = timeout
        offset = self._kafka.assigned[-1].offset
        if self._kafka.on_poll is not None:
            return self._kafka.on_poll(offset)
        return FakeMessage(self._kafka.log[offset], offset)


class FakeKafka:
    """A one-partition broker in memory plus the client factories ``check_kafka`` accepts.

    The log starts with three older messages so that the offset of the probe message is 3: reading
    from offset 0 (or from the end) would not find it.
    """

    def __init__(self) -> None:
        self.topics: set[str] = set()
        self.log: list[bytes] = [b"anterior-0", b"anterior-1", b"anterior-2"]
        self.metadata_error: Exception | None = None
        self.create_error: Exception | None = None
        self.delivery_error: KafkaError | None = None
        self.hide_offset = False
        self.unflushed = 0
        self.on_poll: Callable[[int], FakeMessage | None] | None = None
        self.configs: dict[str, dict[str, Any]] = {}
        self.clients: dict[str, FakeClient] = {}
        self.created: list[Any] = []
        self.produced: list[tuple[str, bytes, int]] = []
        self.assigned: list[Any] = []
        self.timeouts: dict[str, float | None] = {}

    def admin_factory(self, config: dict[str, Any]) -> Any:
        return self._register("admin", config, FakeAdmin(self))

    def producer_factory(self, config: dict[str, Any]) -> Any:
        return self._register("producer", config, FakeProducer(self))

    def consumer_factory(self, config: dict[str, Any]) -> Any:
        return self._register("consumer", config, FakeConsumer(self))

    def _register(self, role: str, config: dict[str, Any], client: FakeClient) -> FakeClient:
        self.configs[role] = config
        self.clients[role] = client
        return client

    def check(self, timeout_s: float = TIMEOUT_S) -> CheckResult:
        return check_kafka(
            BOOTSTRAP,
            timeout_s,
            admin_factory=self.admin_factory,
            producer_factory=self.producer_factory,
            consumer_factory=self.consumer_factory,
        )


def test_check_kafka_roundtrip_creates_the_topic_and_reads_the_message_back() -> None:
    kafka = FakeKafka()

    result = kafka.check()

    assert result.ok is True, result.detail
    assert result.name == "kafka"
    assert BOOTSTRAP in result.detail
    [topic] = kafka.created
    assert (topic.topic, topic.num_partitions, topic.replication_factor) == (TOPIC, 1, 1)
    # One message to partition 0, read back by assigning that partition at its delivered offset.
    [(produced_topic, value, partition)] = kafka.produced
    assert (produced_topic, partition) == (TOPIC, 0)
    assert kafka.log[3] == value
    [assignment] = kafka.assigned
    assert (assignment.topic, assignment.partition, assignment.offset) == (TOPIC, 0, 3)


def test_check_kafka_closes_every_client() -> None:
    kafka = FakeKafka()

    kafka.check()

    assert set(kafka.clients) == {"admin", "producer", "consumer"}
    assert [name for name, client in kafka.clients.items() if not client.closed] == []
    assert all(config["bootstrap.servers"] == BOOTSTRAP for config in kafka.configs.values())


def test_check_kafka_silences_the_librdkafka_log_spam() -> None:
    kafka = FakeKafka()

    kafka.check()

    # A dead broker makes librdkafka log a connection error every ~50 ms; the result says it once.
    assert [config["log_level"] for config in kafka.configs.values()] == [0, 0, 0]


def test_check_kafka_consumer_does_not_join_or_commit_to_a_group() -> None:
    kafka = FakeKafka()

    kafka.check()

    assert kafka.configs["consumer"]["enable.auto.commit"] is False
    assert kafka.configs["consumer"]["group.id"]


def test_check_kafka_sends_a_unique_value_each_run() -> None:
    kafka = FakeKafka()

    kafka.check()
    kafka.check()

    values = [value for _, value, _ in kafka.produced]
    assert len(values) == 2
    assert values[0] != values[1]


def test_check_kafka_reuses_an_existing_topic() -> None:
    kafka = FakeKafka()
    kafka.topics.add(TOPIC)

    result = kafka.check()

    assert result.ok is True, result.detail
    assert kafka.created == []


def test_check_kafka_ignores_topic_already_exists() -> None:
    kafka = FakeKafka()
    kafka.create_error = KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))

    result = kafka.check()

    assert result.ok is True, result.detail


def test_check_kafka_fails_when_the_topic_cannot_be_created() -> None:
    kafka = FakeKafka()
    kafka.create_error = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))

    result = kafka.check()

    assert result.ok is False
    assert "kafka" in result.detail
    assert BOOTSTRAP in result.detail
    assert TOPIC in result.detail
    assert "TOPIC_AUTHORIZATION_FAILED" in result.detail
    assert set(kafka.clients) == {"admin"}
    assert kafka.clients["admin"].closed


def test_check_kafka_timeout_names_service() -> None:
    kafka = FakeKafka()
    kafka.metadata_error = KafkaException(KafkaError(KafkaError._TIMED_OUT, "Local: Timed out"))

    result = kafka.check()

    assert result.ok is False
    assert result.name == "kafka"
    assert "kafka" in result.detail
    assert BOOTSTRAP in result.detail
    assert "_TIMED_OUT" in result.detail
    # Nothing else is attempted, and the admin client is still released.
    assert set(kafka.clients) == {"admin"}
    assert kafka.clients["admin"].closed
    assert kafka.produced == []


def test_check_kafka_failure_without_message_has_no_dangling_separator() -> None:
    kafka = FakeKafka()
    kafka.create_error = TimeoutError()  # what Future.result(timeout) raises: no message at all

    result = kafka.check()

    assert result.ok is False
    assert result.detail.endswith(f"crear el topic {TOPIC}: TimeoutError")


def test_check_kafka_every_blocking_call_gets_the_timeout() -> None:
    kafka = FakeKafka()

    kafka.check(timeout_s=TIMEOUT_S)

    assert kafka.timeouts == {
        "list_topics": TIMEOUT_S,
        "create_operation": TIMEOUT_S,
        "create_request": TIMEOUT_S,
        "create_result": TIMEOUT_S,
        "flush": TIMEOUT_S,
        "poll": TIMEOUT_S,
    }
    assert kafka.configs["producer"]["message.timeout.ms"] == 7500


def test_check_kafka_reports_messages_left_undelivered() -> None:
    kafka = FakeKafka()
    kafka.unflushed = 1

    result = kafka.check()

    assert result.ok is False
    assert BOOTSTRAP in result.detail
    assert "sin entregar" in result.detail
    assert set(kafka.clients) == {"admin", "producer"}
    assert kafka.clients["producer"].closed


def test_check_kafka_reports_a_failed_delivery() -> None:
    kafka = FakeKafka()
    kafka.delivery_error = KafkaError(KafkaError._MSG_TIMED_OUT)

    result = kafka.check()

    assert result.ok is False
    assert "_MSG_TIMED_OUT" in result.detail
    assert kafka.assigned == []


def test_check_kafka_reports_a_delivery_without_offset() -> None:
    kafka = FakeKafka()
    kafka.hide_offset = True

    result = kafka.check()

    assert result.ok is False
    assert "offset" in result.detail
    assert kafka.assigned == []


def test_check_kafka_reports_nothing_to_read() -> None:
    kafka = FakeKafka()
    kafka.on_poll = lambda offset: None

    result = kafka.check()

    assert result.ok is False
    assert BOOTSTRAP in result.detail
    assert f"{TOPIC}[0]@3" in result.detail
    assert kafka.clients["consumer"].closed


def test_check_kafka_reports_an_error_event_from_the_consumer() -> None:
    kafka = FakeKafka()
    error = KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
    kafka.on_poll = lambda offset: FakeMessage(None, offset, error)

    result = kafka.check()

    assert result.ok is False
    assert "UNKNOWN_TOPIC_OR_PART" in result.detail
    assert kafka.clients["consumer"].closed


def test_check_kafka_detects_another_message_at_the_delivered_offset() -> None:
    kafka = FakeKafka()
    kafka.on_poll = lambda offset: FakeMessage(b"otro mensaje", offset)

    result = kafka.check()

    assert result.ok is False
    assert "no coincide" in result.detail


# --- postgres -------------------------------------------------------------------------------

PASSWORD = "p@ss/w:rd#1?x"


def _dsn(password: str = PASSWORD) -> str:
    return DatabaseSettings(password=SecretStr(password)).dsn()


class FakeConnection:
    """A connection that answers the smoke query and remembers it was closed."""

    def __init__(self, version: str = "17.6") -> None:
        self.version = version
        self.queries: list[str] = []
        self.closed = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.closed = True

    def execute(self, query: str) -> Any:
        self.queries.append(query)
        return SimpleNamespace(fetchall=lambda: [(1, self.version)])


def test_check_postgres_ok_reports_endpoint_and_server_version() -> None:
    connection = FakeConnection(version="17.6")
    calls: list[tuple[str, dict[str, Any]]] = []

    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        calls.append((conninfo, kwargs))
        return connection

    result = check_postgres(_dsn(), connect=connect)

    assert result.ok is True, result.detail
    assert result.name == "postgres"
    assert "localhost:5432/streamhouse" in result.detail
    assert "17.6" in result.detail
    assert PASSWORD not in result.detail
    assert connection.closed
    assert [query.lower().startswith("select 1") for query in connection.queries] == [True]
    assert calls == [
        (_dsn(), {"connect_timeout": 5, "options": "-c statement_timeout=5000"}),
    ]


@pytest.mark.parametrize(
    ("timeout_s", "connect_timeout"),
    [(5, 5), (2.2, 3), (0.2, 1)],
)
def test_check_postgres_never_asks_libpq_for_an_unbounded_wait(
    timeout_s: float, connect_timeout: int
) -> None:
    seen: list[Any] = []

    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        seen.append(kwargs["connect_timeout"])
        return FakeConnection()

    check_postgres(_dsn(), timeout_s, connect=connect)

    # libpq treats 0 as "wait forever", so a sub-second timeout must not round down to it.
    assert seen == [connect_timeout]


@pytest.mark.parametrize(
    ("timeout_s", "statement_timeout_ms"),
    [(5, 5000), (2.2, 2200), (0.2, 200), (0.0004, 1)],
)
def test_check_postgres_also_bounds_the_query_not_only_the_connection(
    timeout_s: float, statement_timeout_ms: int
) -> None:
    # connect_timeout ends with the connection: a server that accepts it and then stalls would
    # hold `select 1` for as long as it likes. statement_timeout makes the server cancel it, and 0
    # would mean "no limit", so a tiny timeout must not round down to it.
    seen: list[Any] = []

    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        seen.append(kwargs["options"])
        return FakeConnection()

    check_postgres(_dsn(), timeout_s, connect=connect)

    assert seen == [f"-c statement_timeout={statement_timeout_ms}"]


def test_check_postgres_failure_names_service_and_endpoint() -> None:
    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        raise psycopg.OperationalError(
            'connection failed: connection to server at "127.0.0.1", port 5432 failed: '
            "Connection refused\n\tIs the server running on that host?"
        )

    result = check_postgres(_dsn(), connect=connect)

    assert result.ok is False
    assert "postgres" in result.detail
    assert "localhost:5432/streamhouse" in result.detail
    assert "OperationalError" in result.detail
    assert "Connection refused" in result.detail
    assert "\n" not in result.detail


def test_check_postgres_failure_hides_password() -> None:
    dsn = _dsn()

    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        raise psycopg.OperationalError(
            f"no se pudo conectar con {conninfo}: la contraseña {PASSWORD} fue rechazada "
            f"(codificada: {quote(PASSWORD, safe='')})"
        )

    result = check_postgres(dsn, connect=connect)

    assert result.ok is False
    assert "localhost:5432/streamhouse" in result.detail
    assert PASSWORD not in result.detail
    assert quote(PASSWORD, safe="") not in result.detail
    assert dsn not in result.detail


def test_check_postgres_failure_hides_a_password_that_the_cut_would_split() -> None:
    # "OperationalError: " and the text: the password starts four characters before the bound.
    prefix = "x" * (MAX_ERROR_TEXT - len("OperationalError: ") - 5)

    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        raise psycopg.OperationalError(f"{prefix} {PASSWORD} rejected")

    result = check_postgres(_dsn(), connect=connect)

    assert result.ok is False
    assert PASSWORD[:4] not in result.detail
    assert f"{prefix} ***" in result.detail


def test_check_postgres_failure_with_an_empty_password_keeps_the_message_readable() -> None:
    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        raise psycopg.OperationalError("Connection refused")

    result = check_postgres(_dsn(password=""), connect=connect)

    # Replacing an empty secret would put "***" between every character of the message.
    assert result.ok is False
    assert result.detail.endswith("OperationalError: Connection refused")


def test_check_postgres_invalid_dsn_is_reported_without_echoing_it() -> None:
    connections: list[str] = []

    def connect(conninfo: str, **kwargs: Any) -> FakeConnection:
        connections.append(conninfo)
        return FakeConnection()

    result = check_postgres("postgresql://usuario:clave-secreta%zz@host/db", connect=connect)

    assert result.ok is False
    assert result.name == "postgres"
    assert "clave-secreta" not in result.detail
    assert "%zz" not in result.detail
    assert connections == []


def test_check_postgres_reports_a_server_that_does_not_answer_the_query() -> None:
    class NoAnswer(FakeConnection):
        def execute(self, query: str) -> Any:
            return SimpleNamespace(fetchall=list)

    result = check_postgres(_dsn(), connect=lambda conninfo, **kwargs: NoAnswer())

    assert result.ok is False
    assert "localhost:5432/streamhouse" in result.detail


def test_dsn_built_from_settings_is_understood_by_psycopg() -> None:
    parsed = conninfo_to_dict(_dsn())

    assert parsed == {
        "user": "streamhouse",
        "password": PASSWORD,
        "host": "localhost",
        "port": "5432",
        "dbname": "streamhouse",
    }


# --- run_smoke ------------------------------------------------------------------------------


def test_run_smoke_runs_each_check_with_its_own_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    kafka = KafkaSettings(bootstrap_servers="kafka:19092")
    s3 = S3Settings(
        access_key=SecretStr("a"), secret_key=SecretStr("b"), endpoint="http://almacen:9000"
    )
    database = DatabaseSettings(password=SecretStr("c"), host="db")
    client = object()
    seen: dict[str, Any] = {}

    def fake_kafka(bootstrap: str) -> CheckResult:
        seen["kafka"] = bootstrap
        return CheckResult("kafka", True, "k", 1.0)

    def fake_make_client(settings: S3Settings) -> object:
        seen["client_settings"] = settings
        return client

    def fake_object_store(received_client: object, buckets: tuple[str, ...]) -> CheckResult:
        seen["s3"] = (received_client, buckets)
        return CheckResult("s3", True, "s", 2.0)

    def fake_postgres(dsn: str) -> CheckResult:
        seen["postgres"] = dsn
        return CheckResult("postgres", True, "p", 3.0)

    monkeypatch.setattr(smoke, "check_kafka", fake_kafka)
    monkeypatch.setattr(smoke, "make_s3_client", fake_make_client)
    monkeypatch.setattr(smoke, "check_object_store", fake_object_store)
    monkeypatch.setattr(smoke, "check_postgres", fake_postgres)

    results = run_smoke(kafka, s3, database)

    assert [result.name for result in results] == ["kafka", "s3", "postgres"]
    assert seen["kafka"] == "kafka:19092"
    assert seen["client_settings"] is s3
    assert seen["s3"] == (client, ("lakehouse", "exports", "quality"))
    assert seen["postgres"] == database.dsn()


def test_run_smoke_reports_a_client_that_cannot_be_built_and_runs_the_other_checks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s3 = S3Settings(
        access_key=SecretStr("a"), secret_key=SecretStr("b"), endpoint="http://almacen_1:9000"
    )
    calls: list[str] = []

    def fake_kafka(bootstrap: str) -> CheckResult:
        calls.append("kafka")
        return CheckResult("kafka", True, "k", 1.0)

    def broken_client(settings: S3Settings) -> object:
        calls.append("make_s3_client")
        raise ValueError("Invalid endpoint: http://almacen_1:9000")

    def fake_object_store(client: object, buckets: tuple[str, ...]) -> CheckResult:
        calls.append("check_object_store")
        return CheckResult("s3", True, "s", 2.0)

    def fake_postgres(dsn: str) -> CheckResult:
        calls.append("postgres")
        return CheckResult("postgres", True, "p", 3.0)

    monkeypatch.setattr(smoke, "check_kafka", fake_kafka)
    monkeypatch.setattr(smoke, "make_s3_client", broken_client)
    monkeypatch.setattr(smoke, "check_object_store", fake_object_store)
    monkeypatch.setattr(smoke, "check_postgres", fake_postgres)

    results = run_smoke(KafkaSettings(), s3, DatabaseSettings(password=SecretStr("c")))

    assert [(result.name, result.ok) for result in results] == [
        ("kafka", True),
        ("s3", False),
        ("postgres", True),
    ]
    assert results[1].detail == (
        "s3 http://almacen_1:9000: crear el cliente: "
        "ValueError: Invalid endpoint: http://almacen_1:9000"
    )
    assert results[1].duration_ms >= 0
    # Nothing is probed with a client that does not exist, and the other services still run.
    assert calls == ["kafka", "make_s3_client", "postgres"]


def test_a_check_reports_the_first_line_of_the_error_without_the_credentials_of_a_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s3 = S3Settings(
        access_key=SecretStr("a"), secret_key=SecretStr("b"), endpoint="http://almacen_1:9000"
    )

    def broken_client(settings: S3Settings) -> object:
        raise ValueError("Invalid endpoint: http://ana:s3cr3t@almacen_1:9000\n\tsecond line")

    monkeypatch.setattr(smoke, "make_s3_client", broken_client)
    monkeypatch.setattr(
        smoke, "check_kafka", lambda bootstrap: CheckResult("kafka", True, "k", 1.0)
    )
    monkeypatch.setattr(
        smoke, "check_postgres", lambda dsn: CheckResult("postgres", True, "p", 3.0)
    )

    results = run_smoke(KafkaSettings(), s3, DatabaseSettings(password=SecretStr("c")))

    assert results[1].detail == (
        "s3 http://almacen_1:9000: crear el cliente: "
        "ValueError: Invalid endpoint: http://almacen_1:9000"
    )


def test_run_smoke_reports_boto3_rejecting_the_client_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # No double for make_s3_client here: botocore itself refuses a malformed region name.
    s3 = S3Settings(access_key=SecretStr("a"), secret_key=SecretStr("b"), region="no es una región")
    monkeypatch.setattr(
        smoke, "check_kafka", lambda bootstrap: CheckResult("kafka", True, "k", 1.0)
    )
    monkeypatch.setattr(
        smoke, "check_postgres", lambda dsn: CheckResult("postgres", True, "p", 3.0)
    )

    results = run_smoke(KafkaSettings(), s3, DatabaseSettings(password=SecretStr("c")))

    assert [(result.name, result.ok) for result in results] == [
        ("kafka", True),
        ("s3", False),
        ("postgres", True),
    ]
    assert results[1].detail.startswith(
        "s3 http://localhost:8333: crear el cliente: InvalidRegionError"
    )


# --- streamhouse ops smoke ------------------------------------------------------------------

runner = CliRunner()

PASSED = [
    CheckResult("kafka", True, "kafka localhost:9092: todo en orden", 184.2),
    CheckResult("s3", True, "s3 http://localhost:8333: todo en orden", 52.0),
    CheckResult("postgres", True, "postgres localhost:5432/streamhouse: PostgreSQL 17.6", 18.9),
]
FAILED = [
    PASSED[0],
    CheckResult("s3", False, "s3 http://localhost:8333: bucket quality: ClientError: 404", 12.0),
    PASSED[2],
]


def _platform_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "clave-de-acceso")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "clave-secreta")
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", "clave-de-la-base")


@pytest.mark.parametrize(
    ("results", "exit_code"),
    [(PASSED, 0), (FAILED, 1)],
    ids=["all_checks_pass", "one_check_fails"],
)
def test_run_smoke_cli_exit_code(
    monkeypatch: pytest.MonkeyPatch, results: list[CheckResult], exit_code: int
) -> None:
    _platform_environment(monkeypatch)
    monkeypatch.setattr(smoke, "run_smoke", lambda kafka, s3, database: results)

    result = runner.invoke(app, ["ops", "smoke"])

    assert result.exit_code == exit_code, result.output
    rows = [line.split(maxsplit=4) for line in result.output.strip().splitlines()]
    assert [(row[0], row[1]) for row in rows] == [
        ("OK" if check.ok else "FALLO", check.name) for check in results
    ]
    assert [row[4] for row in rows] == [check.detail for check in results]
    assert rows[0][2:4] == ["184", "ms"]


def test_ops_smoke_builds_the_settings_from_the_working_directory_dotenv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".env").write_text(
        "STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS=kafka:19092\n"
        "STREAMHOUSE_S3_ACCESS_KEY=clave-de-acceso\n"
        "STREAMHOUSE_S3_SECRET_KEY=clave-secreta\n"
        "STREAMHOUSE_DB_PASSWORD=clave-de-la-base\n"
    )
    received: list[tuple[Any, ...]] = []

    def fake_run(*settings: Any) -> list[CheckResult]:
        received.append(settings)
        return PASSED

    monkeypatch.setattr(smoke, "run_smoke", fake_run)

    result = runner.invoke(app, ["ops", "smoke"])

    assert result.exit_code == 0, result.output
    [(kafka, s3, database)] = received
    assert kafka.bootstrap_servers == "kafka:19092"
    assert s3.secret_key.get_secret_value() == "clave-secreta"
    assert database.password.get_secret_value() == "clave-de-la-base"


def test_ops_smoke_reports_every_missing_variable_and_runs_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runs: list[object] = []
    monkeypatch.setattr(smoke, "run_smoke", lambda *settings: runs.append(settings))

    result = runner.invoke(app, ["ops", "smoke"])

    assert result.exit_code == 1
    for variable in (
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
        "STREAMHOUSE_DB_PASSWORD",
    ):
        assert f"Falta la variable {variable}" in result.output
    assert runs == []


def test_ops_smoke_reports_invalid_values_by_variable_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _platform_environment(monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_DB_PORT", "no-es-un-puerto")
    runs: list[object] = []
    monkeypatch.setattr(smoke, "run_smoke", lambda *settings: runs.append(settings))

    result = runner.invoke(app, ["ops", "smoke"])

    assert result.exit_code == 1
    assert "Valor no válido en STREAMHOUSE_DB_PORT" in result.output
    assert "clave-de-la-base" not in result.output
    assert runs == []


def test_ops_smoke_rejects_a_scheme_less_s3_endpoint_before_running_any_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _platform_environment(monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "localhost:8333")
    runs: list[object] = []

    def fake_run(*settings: Any) -> list[CheckResult]:
        runs.append(settings)
        return PASSED

    monkeypatch.setattr(smoke, "run_smoke", fake_run)

    result = runner.invoke(app, ["ops", "smoke"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # a reported error, not a crash
    assert "Valor no válido en STREAMHOUSE_S3_ENDPOINT" in result.output
    assert "Traceback" not in result.output
    assert runs == []


@pytest.mark.parametrize(
    "endpoint",
    [
        pytest.param("http://ana-admin:t0p-s3cr3t-clave@objectstore_1:8333", id="credentials"),
        pytest.param(
            "http://ana-admin:t0p-s3cr3t-clave@exa\uff03mple.com", id="url_the_parser_rejects"
        ),
    ],
)
def test_ops_smoke_never_prints_credentials_found_in_the_s3_endpoint(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    _platform_environment(monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", endpoint)
    runs: list[object] = []

    def fake_run(*settings: Any) -> list[CheckResult]:
        runs.append(settings)
        return PASSED

    monkeypatch.setattr(smoke, "run_smoke", fake_run)

    result = runner.invoke(app, ["ops", "smoke"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # a reported error, not a crash
    assert "Valor no válido en STREAMHOUSE_S3_ENDPOINT" in result.output
    assert "ana-admin" not in result.output
    assert "t0p-s3cr3t-clave" not in result.output
    assert runs == []  # nothing runs, so no check can print the endpoint either


def test_ops_smoke_reports_an_unbuildable_s3_client_as_a_failed_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _platform_environment(monkeypatch)

    def broken_client(settings: S3Settings) -> object:
        raise ValueError("Invalid endpoint: http://almacen_1:9000")

    monkeypatch.setattr(smoke, "make_s3_client", broken_client)
    monkeypatch.setattr(smoke, "check_kafka", lambda bootstrap: PASSED[0])
    monkeypatch.setattr(smoke, "check_postgres", lambda dsn: PASSED[2])

    result = runner.invoke(app, ["ops", "smoke"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)  # a reported error, not a crash
    assert "Traceback" not in result.output
    rows = [line.split(maxsplit=4) for line in result.output.strip().splitlines()]
    assert [(row[0], row[1]) for row in rows] == [
        ("OK", "kafka"),
        ("FALLO", "s3"),
        ("OK", "postgres"),
    ]
    assert "crear el cliente" in rows[1][4]


def test_ops_help_lists_the_smoke_command() -> None:
    result = runner.invoke(app, ["ops", "--help"])

    assert result.exit_code == 0
    assert "smoke" in result.output


def test_cli_does_not_import_the_optional_client_libraries_until_needed() -> None:
    # `streamhouse --version` and `config show` must work with only the core dependencies installed.
    code = (
        "import sys, streamhouse.cli\n"
        "loaded = {'confluent_kafka', 'boto3', 'psycopg'} & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
