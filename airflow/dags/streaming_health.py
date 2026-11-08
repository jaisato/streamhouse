"""Airflow DAG ``streaming_health``: every 15 minutes, fail loudly if the driver is unhealthy."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from airflow.sdk import task

from streamhouse.orchestration.control_client import ControlClient
from streamhouse.orchestration.tasks import require_healthy
from streamhouse_common.defaults import streamhouse_dag

DOC = """
### Salud del streaming

Cada 15 minutos pregunta `/health` al plano de control del driver. Si alguna consulta no está
sana, la tarea falla nombrándolas (dos reintentos, a dos minutos). Solo lee: no usa el pool
`control_plane`.
"""

with streamhouse_dag("streaming_health", layer="streaming", doc_md=DOC):

    @task(retries=2, retry_delay=timedelta(minutes=2), execution_timeout=timedelta(minutes=1))
    def check_health() -> dict[str, Any]:
        """Return the ``/health`` body; raise naming the unhealthy queries."""
        return require_healthy(ControlClient.from_env())

    check_health()
