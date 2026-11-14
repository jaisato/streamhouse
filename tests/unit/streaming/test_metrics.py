"""Prometheus metric families of the streaming driver and JVM heap reader."""

from __future__ import annotations

from typing import Any, get_args
from unittest.mock import MagicMock

from pyspark.sql import SparkSession

from streamhouse.observability.exposition import Sample, parse, render
from streamhouse.orchestration import tasks
from streamhouse.streaming.metrics import (
    MAINTENANCE_OPERATIONS,
    JvmMemory,
    driver_families,
    jvm_memory,
)


def test_the_operations_are_those_of_the_orchestration() -> None:
    assert get_args(tasks.Operation) == MAINTENANCE_OPERATIONS


def test_driver_families_of_a_sample_health() -> None:
    queries: dict[str, dict[str, Any]] = {
        "bronze": {
            "active": True,
            "healthy": True,
            "last_progress": {
                "at": "2026-11-14T10:00:00+00:00",
                "age_s": 2.5,
                "last_input_age_s": 4.0,
                "batch_id": 10,
                "input_rows": 250,
                "batch_duration_ms": 180,
                "max_offsets_behind_latest": 100,
                "offsets_behind_by_topic": {
                    "ev.telemetry.meter_values": 150,
                    "ev.telemetry.status": 0,
                },
                "state_memory_bytes": None,
                "state_rows": None,
                "rows_dropped_by_watermark_total": None,
                "healthy": True,
            },
            "status": None,
        },
        "silver": {
            "active": True,
            "healthy": False,
            "last_progress": {
                "at": "2026-11-14T09:59:00+00:00",
                "age_s": 62.0,
                "last_input_age_s": 62.0,
                "batch_id": 8,
                "input_rows": 240,
                "batch_duration_ms": 950,
                "max_offsets_behind_latest": None,
                "offsets_behind_by_topic": None,
                "state_memory_bytes": 104_857_600,
                "state_rows": 12_000,
                "rows_dropped_by_watermark_total": 14,
                "healthy": False,
            },
            "status": None,
        },
        "charging_sessions": {
            "active": False,
            "healthy": False,
            "last_progress": None,  # not started / no progress event yet
            "status": None,
        },
        "cp_metrics_1m": {
            "active": True,
            "healthy": True,
            "last_progress": {
                "age_s": None,
                "last_input_age_s": None,
                "batch_duration_ms": None,
                "input_rows": None,
                "offsets_behind_by_topic": {"ev.bad": "bad"},
            },
            "status": None,
        },
    }
    last_by_op: dict[str, dict[str, Any]] = {
        "optimize": {"op": "optimize", "duration_ms": 2500, "result": {}},
        "backfill": {"op": "backfill", "duration_ms": 400, "error": "OSError: disk full"},
        # A BaseException mid-operation leaves a record without duration_ms, result or error.
        "vacuum": {"op": "vacuum", "started_at": "2026-11-14T03:00:00+00:00"},
        "unknown_op": {"op": "unknown_op", "duration_ms": 10, "result": {}},
    }

    families = driver_families(
        queries,
        running="compact",
        last_by_op=last_by_op,
        jvm=JvmMemory(used_bytes=200_000_000, max_bytes=1_000_000_000),
        heartbeats_withheld=3,
        merge_lock_waits=2,
    )
    by_name = {family.name: family.samples for family in families}

    assert by_name["streamhouse_query_up"] == (
        Sample(1, {"query": "bronze"}),
        Sample(1, {"query": "silver"}),
        Sample(0, {"query": "charging_sessions"}),
        Sample(1, {"query": "cp_metrics_1m"}),
    )
    assert by_name["streamhouse_query_healthy"] == (
        Sample(1, {"query": "bronze"}),
        Sample(0, {"query": "silver"}),
        Sample(0, {"query": "charging_sessions"}),
        Sample(1, {"query": "cp_metrics_1m"}),
    )
    assert by_name["streamhouse_query_last_progress_age_seconds"] == (
        Sample(2.5, {"query": "bronze"}),
        Sample(62.0, {"query": "silver"}),
    )
    assert by_name["streamhouse_query_last_input_age_seconds"] == (
        Sample(4.0, {"query": "bronze"}),
        Sample(62.0, {"query": "silver"}),
    )
    assert by_name["streamhouse_query_batch_duration_seconds"] == (
        Sample(0.18, {"query": "bronze"}),
        Sample(0.95, {"query": "silver"}),
    )
    assert by_name["streamhouse_query_input_rows"] == (
        Sample(250, {"query": "bronze"}),
        Sample(240, {"query": "silver"}),
    )
    assert by_name["streamhouse_query_state_memory_bytes"] == (
        Sample(104_857_600, {"query": "silver"}),
    )
    assert by_name["streamhouse_query_state_rows"] == (Sample(12_000, {"query": "silver"}),)
    assert by_name["streamhouse_query_rows_dropped_by_watermark_total"] == (
        Sample(14, {"query": "silver"}),
    )
    assert by_name["streamhouse_kafka_offsets_behind"] == (
        Sample(150, {"topic": "ev.telemetry.meter_values"}),
        Sample(0, {"topic": "ev.telemetry.status"}),
    )
    assert by_name["streamhouse_maintenance_running"] == (
        Sample(0, {"op": "optimize"}),
        Sample(0, {"op": "vacuum"}),
        Sample(0, {"op": "retention"}),
        Sample(0, {"op": "backfill"}),
        Sample(1, {"op": "compact"}),
    )
    assert by_name["streamhouse_maintenance_last_duration_seconds"] == (
        Sample(2.5, {"op": "optimize"}),
        Sample(0.4, {"op": "backfill"}),
    )
    assert by_name["streamhouse_maintenance_last_failed"] == (
        Sample(0, {"op": "optimize"}),
        Sample(1, {"op": "backfill"}),
    )
    assert by_name["streamhouse_driver_heartbeat_withheld_total"] == (Sample(3),)
    assert by_name["streamhouse_sessions_merge_lock_waits_total"] == (Sample(2),)
    assert by_name["streamhouse_driver_jvm_heap_used_bytes"] == (Sample(200_000_000),)
    assert by_name["streamhouse_driver_jvm_heap_max_bytes"] == (Sample(1_000_000_000),)

    parsed = parse(render(families))
    assert parsed["streamhouse_query_healthy"] == [
        ({"query": "bronze"}, 1.0),
        ({"query": "silver"}, 0.0),
        ({"query": "charging_sessions"}, 0.0),
        ({"query": "cp_metrics_1m"}, 1.0),
    ]

    without_jvm = {
        f.name
        for f in driver_families({}, running=None, last_by_op={"vacuum": "bad"}, jvm=None)  # type: ignore[dict-item]
    }
    assert "streamhouse_driver_jvm_heap_used_bytes" not in without_jvm
    assert "streamhouse_driver_jvm_heap_max_bytes" not in without_jvm
    assert "streamhouse_query_batch_duration_seconds" not in without_jvm


def test_jvm_memory_reads_the_runtime_of_the_session(spark: SparkSession) -> None:
    heap = jvm_memory(spark)

    assert heap is not None
    assert 0 < heap.used_bytes <= heap.max_bytes

    broken = MagicMock()
    broken.sparkContext._jvm.java.lang.Runtime.getRuntime.side_effect = RuntimeError("jvm gone")
    assert jvm_memory(broken) is None

    no_jvm = MagicMock()
    no_jvm.sparkContext._jvm = None
    assert jvm_memory(no_jvm) is None
