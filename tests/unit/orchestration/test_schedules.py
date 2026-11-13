"""The orchestration decisions are values in one module; these tests pin them."""

from __future__ import annotations

from datetime import timedelta

import pytest

from streamhouse.config import (
    DatabaseSettings,
    S3Settings,
    StreamingLocationSettings,
    StreamingSettings,
)
from streamhouse.orchestration import schedules


def test_the_dag_schedules() -> None:
    assert dict(schedules.DAG_SCHEDULES) == {
        "streaming_health": "*/15 * * * *",
        "streaming_backfill": "10 * * * *",
        "lakehouse_compaction_hourly": "40 * * * *",
        "lakehouse_maintenance_daily": "30 2 * * *",
        "lakehouse_vacuum_weekly": "30 3 * * 0",
        "orchestration_smoke": None,
        "lakehouse_reconcile": None,
        "silver_to_gold_dbt": "asset:silver",
        "quality_gx": "0 4 * * *",
        "art10_bias_report": "30 4 * * *",
        "portability_sweep": "15 * * * *",
    }


def test_the_mappings_are_read_only() -> None:
    with pytest.raises(TypeError):
        schedules.DAG_SCHEDULES["x"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        schedules.OPERATION_TIMEOUTS["x"] = timedelta()  # type: ignore[index]
    with pytest.raises(TypeError):
        schedules.OPERATION_HTTP_TIMEOUTS["x"] = 0.0  # type: ignore[index]


def test_the_scalar_decisions() -> None:
    assert schedules.BACKFILL_HOURS == 2
    assert schedules.VACUUM_RETAIN_HOURS == 168
    assert schedules.CONTROL_PLANE_POOL == "control_plane"
    assert schedules.DOCKER_TASKS_POOL == "docker_tasks"
    assert schedules.TASK_USER == "10001"
    assert schedules.TASK_MEMORY_LIMIT == "1536m"
    assert schedules.DOCKER_CLIENT_TIMEOUT_S == 900
    assert schedules.RECONCILE_DEFAULT_PRODUCER_ID == "streamhouse-simulator"


def test_the_operation_timeouts() -> None:
    assert dict(schedules.OPERATION_TIMEOUTS) == {
        "optimize": timedelta(minutes=60),
        "vacuum": timedelta(minutes=60),
        "retention": timedelta(minutes=30),
        "backfill": timedelta(minutes=30),
        "compact": timedelta(minutes=30),
    }


def test_the_http_timeout_is_five_minutes_under_the_task_timeout() -> None:
    assert dict(schedules.OPERATION_HTTP_TIMEOUTS) == {
        "optimize": 55 * 60.0,
        "vacuum": 55 * 60.0,
        "retention": 25 * 60.0,
        "backfill": 25 * 60.0,
        "compact": 25 * 60.0,
    }
    assert schedules.OPERATION_HTTP_TIMEOUTS["compact"] == 1500.0
    for op, limit in schedules.OPERATION_TIMEOUTS.items():
        assert (
            schedules.OPERATION_HTTP_TIMEOUTS[op] == (limit - timedelta(minutes=5)).total_seconds()
        )


def test_forwarded_env_matches_the_settings_the_task_containers_read() -> None:
    # A literal in schedules.py (the Airflow image has no pydantic): this test catches the drift.
    # `lakehouse reconcile` reads its table URIs from StreamingSettings.bucket; `gold build` reads
    # the aggregates from StreamingLocationSettings.bucket and the reference tables under
    # StreamingLocationSettings.reference_prefix.
    prefix = S3Settings.model_config.get("env_prefix")
    assert prefix == "STREAMHOUSE_S3_"
    expected = {f"{prefix}{name}".upper() for name in S3Settings.model_fields}
    expected.add("STREAMHOUSE_LOG_LEVEL")
    streaming_prefix = StreamingSettings.model_config.get("env_prefix")
    assert "bucket" in StreamingSettings.model_fields
    expected.add(f"{streaming_prefix}BUCKET")
    reference_prefix = StreamingLocationSettings.model_config.get("env_prefix")
    assert set(StreamingLocationSettings.model_fields) == {"bucket", "reference_prefix"}
    expected.add(f"{reference_prefix}REFERENCE_PREFIX")

    database_prefix = DatabaseSettings.model_config.get("env_prefix")
    assert database_prefix == "STREAMHOUSE_DB_"
    expected |= {f"{database_prefix}{name}".upper() for name in DatabaseSettings.model_fields}

    assert set(schedules.FORWARDED_ENV) == expected
    assert len(schedules.FORWARDED_ENV) == len(expected)
    assert isinstance(schedules.FORWARDED_ENV, tuple)


def test_forwarded_env_carries_the_database_password() -> None:
    assert "STREAMHOUSE_DB_PASSWORD" in schedules.FORWARDED_ENV
