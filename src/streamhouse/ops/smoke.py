"""Smoke checks of the local platform: Kafka, the S3 object store and Postgres.

Every ``check_*`` function catches whatever its client raises and returns a failed
:class:`CheckResult` whose ``detail`` names the service and its endpoint, so a dead service shows
up as one readable line instead of a traceback. Details never contain secrets.
"""

from __future__ import annotations

import math
import time
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import psycopg
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient

# Defined in the C extension; ``confluent_kafka.admin`` only imports it, which strict mypy rejects.
from confluent_kafka.cimpl import NewTopic
from psycopg.conninfo import conninfo_to_dict

from streamhouse.config import REDACTED, DatabaseSettings, KafkaSettings, S3Settings
from streamhouse.storage.s3 import make_s3_client

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client

SMOKE_TOPIC = "streamhouse.smoke"
SMOKE_PREFIX = "_smoke/"


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Outcome of one smoke check. ``detail`` is safe to print: it never holds secrets."""

    name: str
    ok: bool
    detail: str
    duration_ms: float


def _elapsed_ms(start: float) -> float:
    return (time.perf_counter() - start) * 1000


def _describe(error: Exception) -> str:
    """Return ``Type: message`` on a single line (just ``Type`` when there is no message)."""
    message = " ".join(str(error).split())
    return f"{type(error).__name__}: {message}" if message else type(error).__name__


def check_object_store(client: S3Client, buckets: Sequence[str]) -> CheckResult:
    """Check that every bucket exists and that an object can be written, read back and deleted.

    The round trip uses a unique key under ``_smoke/`` in the first bucket and removes it even
    when reading it fails.
    """
    start = time.perf_counter()
    service = f"s3 {client.meta.endpoint_url}"
    key = f"{SMOKE_PREFIX}{uuid.uuid4().hex}"
    payload = uuid.uuid4().hex.encode()
    step = "buckets"
    try:
        for bucket in buckets:
            step = f"bucket {bucket}"
            client.head_bucket(Bucket=bucket)
        first = buckets[0]
        step = f"objeto {key} en el bucket {first}"
        client.put_object(Bucket=first, Key=key, Body=payload)
        try:
            body = client.get_object(Bucket=first, Key=key)["Body"].read()
        finally:
            client.delete_object(Bucket=first, Key=key)
        if body != payload:
            raise ValueError("el contenido leído no coincide con el escrito")
    except Exception as error:
        detail = f"{service}: {step}: {_describe(error)}"
        return CheckResult("s3", False, detail, _elapsed_ms(start))
    detail = f"{service}: buckets {', '.join(buckets)}; put/get/delete de {key}"
    return CheckResult("s3", True, detail, _elapsed_ms(start))


def _kafka_config(bootstrap: str) -> dict[str, Any]:
    """Configuration shared by the admin, producer and consumer clients of the check.

    ``log_level`` 0 silences librdkafka's own logging: against a dead broker it prints a
    "connection refused" line to stderr every ~50 ms, while the check reports the failure once.
    """
    return {"bootstrap.servers": bootstrap, "log_level": 0}


def _create_smoke_topic(admin: AdminClient, timeout_s: float) -> None:
    """Create the smoke topic, accepting that someone else created it in the meantime."""
    futures = admin.create_topics(
        [NewTopic(SMOKE_TOPIC, num_partitions=1, replication_factor=1)],
        operation_timeout=timeout_s,
        request_timeout=timeout_s,
    )
    try:
        futures[SMOKE_TOPIC].result(timeout_s)
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def _produce(
    producer_factory: Callable[[dict[str, Any]], Producer],
    bootstrap: str,
    payload: bytes,
    timeout_s: float,
) -> int:
    """Send ``payload`` to partition 0 of the smoke topic and return the offset it landed at."""
    reports: list[tuple[KafkaError | None, int | None]] = []

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        reports.append((error, message.offset()))

    config = {**_kafka_config(bootstrap), "message.timeout.ms": int(timeout_s * 1000)}
    with producer_factory(config) as producer:
        producer.produce(SMOKE_TOPIC, value=payload, partition=0, on_delivery=on_delivery)
        undelivered = producer.flush(timeout_s)
    if undelivered:
        raise TimeoutError(f"{undelivered} mensaje(s) sin entregar tras {timeout_s:g} s")
    error, offset = reports[0]
    if error is not None:
        raise KafkaException(error)
    if offset is None:
        raise RuntimeError("el informe de entrega no incluye el offset")
    return offset


def _read_back(
    consumer_factory: Callable[[dict[str, Any]], Consumer],
    bootstrap: str,
    offset: int,
    payload: bytes,
    timeout_s: float,
) -> None:
    """Read partition 0 of the smoke topic at ``offset`` and check that it holds ``payload``.

    The partition is assigned directly, so there is no group to join and nothing to commit; the
    ``group.id`` is only there because the consumer requires one.
    """
    config = {
        **_kafka_config(bootstrap),
        "group.id": "streamhouse-smoke",
        "enable.auto.commit": False,
    }
    with consumer_factory(config) as consumer:
        consumer.assign([TopicPartition(SMOKE_TOPIC, 0, offset)])
        message = consumer.poll(timeout_s)
        if message is None:
            raise TimeoutError(f"no llegó ningún mensaje en {timeout_s:g} s")
        error = message.error()
        if error is not None:
            raise KafkaException(error)
        if message.value() != payload:
            raise ValueError("el mensaje leído no coincide con el producido")


def check_kafka(
    bootstrap: str,
    timeout_s: float = 10,
    *,
    admin_factory: Callable[[dict[str, Any]], AdminClient] = AdminClient,
    producer_factory: Callable[[dict[str, Any]], Producer] = Producer,
    consumer_factory: Callable[[dict[str, Any]], Consumer] = Consumer,
) -> CheckResult:
    """Read the cluster metadata and send one unique message through ``streamhouse.smoke``.

    The broker has topic auto-creation disabled, so the topic is created (one partition,
    replication one) when it is missing. The message is produced to partition 0 and read back by
    assigning that partition at the offset it was delivered at. Every blocking call is bounded by
    ``timeout_s`` and every client is closed, so an unreachable broker cannot hang the check.

    The client factories default to the real ``confluent_kafka`` classes; tests pass doubles.
    """
    start = time.perf_counter()
    service = f"kafka {bootstrap}"
    payload = f"streamhouse-smoke-{uuid.uuid4().hex}".encode()
    step = "metadatos del clúster"
    try:
        with admin_factory(_kafka_config(bootstrap)) as admin:
            metadata = admin.list_topics(timeout=timeout_s)
            if SMOKE_TOPIC not in metadata.topics:
                step = f"crear el topic {SMOKE_TOPIC}"
                _create_smoke_topic(admin, timeout_s)
        step = f"producir en {SMOKE_TOPIC}"
        offset = _produce(producer_factory, bootstrap, payload, timeout_s)
        step = f"leer {SMOKE_TOPIC}[0]@{offset}"
        _read_back(consumer_factory, bootstrap, offset, payload, timeout_s)
    except Exception as error:
        detail = f"{service}: {step}: {_describe(error)}"
        return CheckResult("kafka", False, detail, _elapsed_ms(start))
    detail = (
        f"{service}: {len(metadata.brokers)} broker(s); ida y vuelta por {SMOKE_TOPIC}[0]@{offset}"
    )
    return CheckResult("kafka", True, detail, _elapsed_ms(start))


def _redact(text: str, secrets: Iterable[str]) -> str:
    """Replace every non-empty secret found in ``text`` with ``***``."""
    for secret in secrets:
        if secret:
            text = text.replace(secret, REDACTED)
    return text


def check_postgres(
    dsn: str,
    timeout_s: float = 5,
    *,
    connect: Callable[..., psycopg.Connection[Any]] = psycopg.connect,
) -> CheckResult:
    """Connect to Postgres, run ``select 1`` and report the server version.

    ``dsn`` is a ``postgresql://`` URI as built by ``DatabaseSettings.dsn()``. The ``detail`` names
    ``host:port/database`` and, on failure, the driver's message with the DSN and the password
    removed from it: some libpq errors quote the connection string they could not parse.

    ``connect`` defaults to ``psycopg.connect``; tests pass a double.
    """
    start = time.perf_counter()
    try:
        params = conninfo_to_dict(dsn)
    except psycopg.ProgrammingError:
        # The parser's message quotes part of the DSN, password included, so it is not reported.
        return CheckResult("postgres", False, "postgres: el DSN no es válido", _elapsed_ms(start))
    service = f"postgres {params.get('host')}:{params.get('port')}/{params.get('dbname')}"
    password = str(params.get("password") or "")
    # libpq reads connect_timeout=0 as "wait forever", so a sub-second timeout must not become 0.
    connect_timeout = max(1, math.ceil(timeout_s))
    # connect_timeout ends with the connection. A server that accepts it and then stalls would hold
    # the query as long as it likes, so the server is also told to cancel it. statement_timeout=0
    # means "no limit", so again a tiny timeout must not round down to it.
    statement_timeout_ms = max(1, round(timeout_s * 1000))
    options = f"-c statement_timeout={statement_timeout_ms}"
    try:
        with connect(dsn, connect_timeout=connect_timeout, options=options) as connection:
            rows = connection.execute("select 1, current_setting('server_version')").fetchall()
        [(_, version)] = rows
    except Exception as error:
        message = _redact(_describe(error), (dsn, password, quote(password, safe="")))
        return CheckResult("postgres", False, f"{service}: {message}", _elapsed_ms(start))
    return CheckResult("postgres", True, f"{service}: PostgreSQL {version}", _elapsed_ms(start))


def _check_s3(s3: S3Settings) -> CheckResult:
    """Build the S3 client and check the store; a client that cannot be built is a failed check."""
    start = time.perf_counter()
    try:
        client = make_s3_client(s3)
    except Exception as error:
        detail = f"s3 {s3.endpoint}: crear el cliente: {_describe(error)}"
        return CheckResult("s3", False, detail, _elapsed_ms(start))
    return check_object_store(client, s3.buckets)


def run_smoke(kafka: KafkaSettings, s3: S3Settings, db: DatabaseSettings) -> list[CheckResult]:
    """Run the Kafka, S3 and Postgres checks one after another and return their results.

    A failing service does not stop the others, and neither does an S3 client that cannot even be
    built (that is reported as a failed check), so one run shows everything that is wrong.
    """
    return [
        check_kafka(kafka.bootstrap_servers),
        _check_s3(s3),
        check_postgres(db.dsn()),
    ]
