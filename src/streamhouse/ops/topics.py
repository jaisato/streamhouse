"""Create the Kafka topics of the platform (``streamhouse topics init``).

The broker has topic auto-creation disabled, so every topic of
:data:`~streamhouse.contracts.topics.ALL_TOPICS` must exist before anything produces to it.
:func:`ensure_topics` is idempotent and waits for a broker that is still starting, but never
indefinitely.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from typing import Any

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient

# Defined in the C extension; ``confluent_kafka.admin`` only imports it, which strict mypy rejects.
from confluent_kafka.cimpl import NewTopic

from streamhouse.contracts.topics import TopicSpec

#: Bound of every single call to the broker; the overall bound is ``timeout_s``.
_CALL_TIMEOUT_S = 10.0
_FIRST_PAUSE_S = 0.5
_MAX_PAUSE_S = 5.0


class TopicProvisioningError(RuntimeError):
    """The topics were not ensured in time; the message names Kafka and the bootstrap address."""


def _describe(error: Exception) -> str:
    """Return ``Type: message`` on a single line (just ``Type`` when there is no message)."""
    message = " ".join(str(error).split())
    return f"{type(error).__name__}: {message}" if message else type(error).__name__


def _ensure_once(
    admin: AdminClient,
    specs: Sequence[TopicSpec],
    replication_factor: int,
    call_timeout_s: float,
    created: list[str],
) -> None:
    """List the topics and create the missing ones, adding each one it created to ``created``."""
    existing = admin.list_topics(timeout=call_timeout_s).topics
    missing = [spec for spec in specs if spec.name not in existing]
    if not missing:
        return
    futures = admin.create_topics(
        [
            NewTopic(
                spec.name,
                num_partitions=spec.partitions,
                replication_factor=replication_factor,
                config={"retention.ms": str(spec.retention_ms)},
            )
            for spec in missing
        ],
        operation_timeout=call_timeout_s,
        request_timeout=call_timeout_s,
    )
    for name, future in futures.items():
        try:
            future.result(call_timeout_s)
        except KafkaException as error:
            # Someone else created it between the listing and the request: that is the goal.
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        else:
            created.append(name)


def ensure_topics(
    bootstrap: str,
    specs: Sequence[TopicSpec],
    timeout_s: float = 30,
    *,
    replication_factor: int = 1,
    admin_factory: Callable[[dict[str, Any]], AdminClient] = AdminClient,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> list[str]:
    """Create the topics of ``specs`` that do not exist yet and return the names it created.

    Each topic gets its partitions and ``retention.ms`` from its spec and ``replication_factor``
    replicas (1 by default: the local stack has a single broker). Topics that already exist are
    left alone, so a second call returns ``[]``, and a topic created concurrently by someone else
    is not an error.

    While Kafka is unreachable or still starting (transport errors, timeouts, leaders not yet
    elected) the attempt is repeated with a growing pause (0.5 s up to 5 s) until ``timeout_s``
    has elapsed; then :class:`TopicProvisioningError` names Kafka, ``bootstrap`` and the last
    error. Any other broker error is retried the same way, because it is indistinguishable from a
    broker that is not ready. ``admin_factory``, ``monotonic`` and ``sleep`` default to the real
    ones; tests pass doubles.
    """
    deadline = monotonic() + timeout_s
    admin = admin_factory({"bootstrap.servers": bootstrap, "log_level": 0})
    created: list[str] = []
    pause = _FIRST_PAUSE_S
    while True:
        remaining = deadline - monotonic()
        try:
            _ensure_once(
                admin, specs, replication_factor, max(0.1, min(remaining, _CALL_TIMEOUT_S)), created
            )
        except (KafkaException, TimeoutError) as error:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TopicProvisioningError(
                    f"no se pudieron crear los topics en Kafka ({bootstrap}) en {timeout_s:g} s: "
                    f"{_describe(error)}"
                ) from error
            sleep(min(pause, remaining))
            pause = min(pause * 2, _MAX_PAUSE_S)
        else:
            return created
