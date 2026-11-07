"""Helpers shared by the streaming integration tests: a bounded drain and the JVM heap."""

from __future__ import annotations

import logging
import threading
import time

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.streaming.query import StreamingQuery

log = logging.getLogger(__name__)

#: Upper bound of a drain: the first micro-batch also starts the Kafka consumer and the S3 client.
DRAIN_TIMEOUT_S = 240.0


def drain(query: StreamingQuery, label: str, timeout_s: float = DRAIN_TIMEOUT_S) -> None:
    """``processAllAvailable`` with a bound: it blocks forever if the source never catches up."""
    failure: list[BaseException] = []

    def wait() -> None:
        try:
            query.processAllAvailable()
        except BaseException as error:
            failure.append(error)

    name = query.name
    started = time.monotonic()
    waiter = threading.Thread(target=wait, daemon=True)
    waiter.start()
    waiter.join(timeout_s)
    elapsed = time.monotonic() - started
    if waiter.is_alive():
        query.stop()
        pytest.fail(f"{name} ({label}) did not catch up with its source in {timeout_s:g} s")
    if failure:
        pytest.fail(f"{name} ({label}) failed: {failure[0]}")
    log.info("%s %s drained in %.1f s", name, label, elapsed)


def jvm_heap_mb(spark: SparkSession) -> tuple[int, int]:
    """Used and maximum heap of the driver JVM, in MiB."""
    runtime = spark.sparkContext._jvm.java.lang.Runtime.getRuntime()  # type: ignore[union-attr]
    return (runtime.totalMemory() - runtime.freeMemory()) >> 20, runtime.maxMemory() >> 20
