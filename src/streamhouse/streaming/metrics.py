"""Prometheus metric families of the Spark streaming driver and JVM heap reader."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, NamedTuple

from pyspark.sql import SparkSession

from streamhouse.observability.exposition import MetricFamily, Sample

#: The five maintenance operations exposed by the control plane and orchestrated by Airflow.
MAINTENANCE_OPERATIONS: tuple[str, ...] = (
    "optimize",
    "vacuum",
    "retention",
    "backfill",
    "compact",
)


class JvmMemory(NamedTuple):
    """Driver JVM heap usage in bytes, read from ``java.lang.Runtime``."""

    used_bytes: int
    max_bytes: int


def jvm_memory(spark: SparkSession) -> JvmMemory | None:
    """Read ``(used_bytes, max_bytes)`` from the driver JVM runtime, or ``None`` if unavailable."""
    try:
        jvm = spark.sparkContext._jvm
        if jvm is None:
            return None
        runtime = jvm.java.lang.Runtime.getRuntime()
        total = int(runtime.totalMemory())
        free = int(runtime.freeMemory())
        maximum = int(runtime.maxMemory())
        return JvmMemory(used_bytes=max(0, total - free), max_bytes=maximum)
    except Exception:
        return None


def _num(mapping: Mapping[str, Any], key: str) -> int | float | None:
    value = mapping.get(key)
    if isinstance(value, int | float) and not isinstance(value, bool):
        return value
    return None


def driver_families(
    queries: Mapping[str, Mapping[str, Any]],
    *,
    running: str | None,
    last_by_op: Mapping[str, Any] = MappingProxyType({}),
    jvm: JvmMemory | None,
    heartbeats_withheld: int = 0,
    merge_lock_waits: int = 0,
) -> list[MetricFamily]:
    """Build the Prometheus metric families of the streaming driver from a ``/health`` snapshot."""
    up: list[Sample] = []
    healthy: list[Sample] = []
    progress_age: list[Sample] = []
    input_age: list[Sample] = []
    batch_duration: list[Sample] = []
    input_rows: list[Sample] = []
    state_bytes: list[Sample] = []
    state_rows: list[Sample] = []
    state_dropped: list[Sample] = []
    kafka_by_topic: dict[str, float] = {}

    for query_name, entry in queries.items():
        label = {"query": query_name}
        up.append(Sample(1 if entry.get("active") else 0, label))
        healthy.append(Sample(1 if entry.get("healthy") else 0, label))
        progress = entry.get("last_progress")
        if not isinstance(progress, Mapping):
            continue
        age_s = _num(progress, "age_s")
        if age_s is not None:
            progress_age.append(Sample(age_s, label))
        last_input_s = _num(progress, "last_input_age_s")
        if last_input_s is not None:
            input_age.append(Sample(last_input_s, label))
        duration_ms = _num(progress, "batch_duration_ms")
        if duration_ms is not None:
            batch_duration.append(Sample(duration_ms / 1000.0, label))
        rows = _num(progress, "input_rows")
        if rows is not None:
            input_rows.append(Sample(rows, label))
        mem = _num(progress, "state_memory_bytes")
        if mem is not None:
            state_bytes.append(Sample(mem, label))
        s_rows = _num(progress, "state_rows")
        if s_rows is not None:
            state_rows.append(Sample(s_rows, label))
        dropped = _num(progress, "rows_dropped_by_watermark_total")
        if dropped is not None:
            state_dropped.append(Sample(dropped, label))
        by_topic = progress.get("offsets_behind_by_topic")
        if isinstance(by_topic, Mapping):
            for topic, lag in by_topic.items():
                if isinstance(lag, int | float) and not isinstance(lag, bool):
                    kafka_by_topic[str(topic)] = kafka_by_topic.get(str(topic), 0.0) + lag

    kafka_samples = tuple(
        Sample(lag, {"topic": topic}) for topic, lag in sorted(kafka_by_topic.items())
    )
    maint_running = tuple(
        Sample(1 if running == op else 0, {"op": op}) for op in MAINTENANCE_OPERATIONS
    )
    maint_duration: list[Sample] = []
    maint_failed: list[Sample] = []
    for op in MAINTENANCE_OPERATIONS:
        record = last_by_op.get(op)
        if not isinstance(record, Mapping):
            continue
        op_duration_ms = _num(record, "duration_ms")
        if op_duration_ms is not None:
            maint_duration.append(Sample(op_duration_ms / 1000.0, {"op": op}))
        if any(key in record for key in ("duration_ms", "result", "error")):
            maint_failed.append(Sample(1 if record.get("error") is not None else 0, {"op": op}))

    candidates = [
        MetricFamily(
            "streamhouse_query_up",
            "Whether each streaming query handle is active.",
            "gauge",
            tuple(up),
        ),
        MetricFamily(
            "streamhouse_query_healthy",
            "Whether each streaming query progressed within its health window.",
            "gauge",
            tuple(healthy),
        ),
        MetricFamily(
            "streamhouse_query_last_progress_age_seconds",
            "Monotonic seconds since each query last reported progress or idle.",
            "gauge",
            tuple(progress_age),
        ),
        MetricFamily(
            "streamhouse_query_last_input_age_seconds",
            "Monotonic seconds since each query last completed a batch with input rows, "
            "or since it started if none yet.",
            "gauge",
            tuple(input_age),
        ),
        MetricFamily(
            "streamhouse_query_batch_duration_seconds",
            "Duration of the latest reported micro-batch of each query in seconds.",
            "gauge",
            tuple(batch_duration),
        ),
        MetricFamily(
            "streamhouse_query_input_rows",
            "Input rows processed in the latest reported micro-batch of each query.",
            "gauge",
            tuple(input_rows),
        ),
        MetricFamily(
            "streamhouse_query_state_memory_bytes",
            "Memory held by the stateful operators of each query in bytes.",
            "gauge",
            tuple(state_bytes),
        ),
        MetricFamily(
            "streamhouse_query_state_rows",
            "Rows held by the stateful operators of each query.",
            "gauge",
            tuple(state_rows),
        ),
        MetricFamily(
            "streamhouse_query_rows_dropped_by_watermark_total",
            "Rows dropped by the watermark across all batches since query start.",
            "counter",
            tuple(state_dropped),
        ),
        MetricFamily(
            "streamhouse_kafka_offsets_behind",
            "Kafka offsets behind the latest offset summed across partitions per topic.",
            "gauge",
            kafka_samples,
        ),
        MetricFamily(
            "streamhouse_maintenance_running",
            "Whether each maintenance operation is currently running on the driver.",
            "gauge",
            maint_running,
        ),
        MetricFamily(
            "streamhouse_maintenance_last_duration_seconds",
            "Duration of the last finished run of each maintenance operation in seconds.",
            "gauge",
            tuple(maint_duration),
        ),
        MetricFamily(
            "streamhouse_maintenance_last_failed",
            "Whether the last finished run of each maintenance operation failed.",
            "gauge",
            tuple(maint_failed),
        ),
        MetricFamily(
            "streamhouse_driver_heartbeat_withheld_total",
            "Heartbeat ticks withheld because at least one active query was stale.",
            "counter",
            (Sample(heartbeats_withheld),),
        ),
        MetricFamily(
            "streamhouse_sessions_merge_lock_waits_total",
            "Charging session merges that waited at least one second for the compaction lock.",
            "counter",
            (Sample(merge_lock_waits),),
        ),
    ]
    if jvm is not None:
        candidates.extend(
            (
                MetricFamily(
                    "streamhouse_driver_jvm_heap_used_bytes",
                    "Used heap memory of the Spark driver JVM in bytes.",
                    "gauge",
                    (Sample(jvm.used_bytes),),
                ),
                MetricFamily(
                    "streamhouse_driver_jvm_heap_max_bytes",
                    "Maximum heap memory of the Spark driver JVM in bytes.",
                    "gauge",
                    (Sample(jvm.max_bytes),),
                ),
            )
        )
    return [family for family in candidates if family.samples]
