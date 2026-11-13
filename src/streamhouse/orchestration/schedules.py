"""Orchestration decisions as values: schedules, pools, timeouts and what reaches a task container.

The DAGs and their integrity tests read these; nothing here imports Airflow. Every time is UTC.

``DAG_SCHEDULES`` maps each ``dag_id`` to one of:

- a cron string, e.g. ``"*/15 * * * *"``;
- ``None``: the DAG only runs when triggered by hand;
- ``"asset:<name>"``: the DAG runs when that asset is updated (``silver_to_gold_dbt``).

``FORWARDED_ENV`` is a literal on purpose: the Airflow image has no pydantic, so it cannot be
derived from :class:`streamhouse.config.S3Settings`, ``StreamingSettings.bucket`` and
:class:`streamhouse.config.DatabaseSettings` at run time.
``tests/unit/orchestration/test_schedules.py`` derives it from the settings and fails when the two
drift.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from types import MappingProxyType

#: ``dag_id`` → cron string, ``None`` (manual) or ``"asset:<name>"`` (asset-triggered).
DAG_SCHEDULES: Mapping[str, str | None] = MappingProxyType(
    {
        "streaming_health": "*/15 * * * *",
        "streaming_backfill": "10 * * * *",
        # Half an hour after the backfill, whose appends of today and yesterday it gathers, and
        # away from the portability sweep at :15.
        "lakehouse_compaction_hourly": "40 * * * *",
        "lakehouse_maintenance_daily": "30 2 * * *",
        "lakehouse_vacuum_weekly": "30 3 * * 0",
        "orchestration_smoke": None,
        "lakehouse_reconcile": None,
        # Gold is rebuilt after every backfill run, which updates the silver asset each hour.
        "silver_to_gold_dbt": "asset:silver",
        # Each checks yesterday (UTC); the report starts half an hour after the validation (both
        # share the one slot of the pool docker_tasks, so a long validation delays the report).
        "quality_gx": "0 4 * * *",
        "art10_bias_report": "30 4 * * *",
        # Expires grants and exports, mends abandoned exports, deletes their files and anchors the
        # audit chain once a day: each step is taken again by the next sweep if it fails.
        "portability_sweep": "15 * * * *",
    }
)

#: Hours of Bronze each hourly backfill looks back on: the watermark is one hour, and the overlap
#: between runs is harmless because the backfill is idempotent.
BACKFILL_HOURS = 2
#: Hours of history the weekly VACUUM keeps (Delta refuses less than 168).
VACUUM_RETAIN_HOURS = 168
#: Producer whose run ``lakehouse_reconcile`` checks when its ``producer_id`` param is not given.
RECONCILE_DEFAULT_PRODUCER_ID = "streamhouse-simulator"

#: Pool of one slot for the tasks that call the control plane: Airflow never overlaps two
#: operations, so a 409 only comes from outside (e.g. ``make optimize``).
CONTROL_PLANE_POOL = "control_plane"
#: Pool of one slot for the Docker tasks: one task container at a time (~1.5 GB).
DOCKER_TASKS_POOL = "docker_tasks"

#: User, memory limit and Docker API timeout (seconds) of every task container.
TASK_USER = "10001"
TASK_MEMORY_LIMIT = "1536m"
DOCKER_CLIENT_TIMEOUT_S = 900

#: ``execution_timeout`` of each control-plane operation.
OPERATION_TIMEOUTS: Mapping[str, timedelta] = MappingProxyType(
    {
        "optimize": timedelta(minutes=60),
        "vacuum": timedelta(minutes=60),
        "retention": timedelta(minutes=30),
        "backfill": timedelta(minutes=30),
        "compact": timedelta(minutes=30),
    }
)

#: How long the HTTP client waits for each operation's answer, in seconds: five minutes under its
#: ``execution_timeout``, so the client gives up (and the attempt fails cleanly) before Airflow
#: kills the task.
OPERATION_HTTP_TIMEOUTS: Mapping[str, float] = MappingProxyType(
    {op: (limit - timedelta(minutes=5)).total_seconds() for op, limit in OPERATION_TIMEOUTS.items()}
)

#: Variables copied from the scheduler's environment into each task container: the object store
#: settings (``STREAMHOUSE_S3_*``, one per field of ``S3Settings``), the log level, the bucket of
#: the streaming tables (``StreamingSettings.bucket``), from which ``lakehouse reconcile`` builds
#: its table URIs and ``gold build`` reads the aggregates, and the prefix of the reference tables
#: (``StreamingLocationSettings.reference_prefix``), from which ``gold build`` reads charge points,
#: sites and tariffs, and the connection of the application database (``STREAMHOUSE_DB_*``, one per
#: field of ``DatabaseSettings``), which ``api sweep`` reads. ``gold build`` derives the rest
#: of dbt's environment (``STREAMHOUSE_DBT_*``, ``DBT_ENV_SECRET_*``) from these in its own process.
FORWARDED_ENV: tuple[str, ...] = (
    "STREAMHOUSE_S3_ENDPOINT",
    "STREAMHOUSE_S3_ACCESS_KEY",
    "STREAMHOUSE_S3_SECRET_KEY",
    "STREAMHOUSE_S3_REGION",
    "STREAMHOUSE_S3_LAKEHOUSE_BUCKET",
    "STREAMHOUSE_S3_EXPORTS_BUCKET",
    "STREAMHOUSE_S3_QUALITY_BUCKET",
    "STREAMHOUSE_LOG_LEVEL",
    "STREAMHOUSE_STREAMING_BUCKET",
    "STREAMHOUSE_STREAMING_REFERENCE_PREFIX",
    "STREAMHOUSE_DB_HOST",
    "STREAMHOUSE_DB_PORT",
    "STREAMHOUSE_DB_NAME",
    "STREAMHOUSE_DB_USER",
    "STREAMHOUSE_DB_PASSWORD",
)
