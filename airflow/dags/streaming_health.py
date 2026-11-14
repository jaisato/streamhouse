"""Airflow DAG ``streaming_health``: every 15 minutes, check driver & API alerts and notify."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import task

from streamhouse.orchestration.alerts import check_platform, notify
from streamhouse.orchestration.control_client import ControlClient
from streamhouse_common.defaults import streamhouse_dag

DOC = """
### Salud del streaming y de la API

Cada 15 minutos evalúa las reglas de alerta sobre `/health` del plano de control del driver
(consultas no sanas, retraso de Kafka por topic, inactividad de ingesta y fallos de
mantenimiento) y, cuando `STREAMHOUSE_ALERTS_API_URL` está definida, sobre `/ready` y `/metrics`
de la API (disponibilidad, cola de exportaciones y ancla de auditoría). Si alguna alerta salta,
`check_health` falla tras dos reintentos a dos minutos, `health_ok` queda en `upstream_failed`
(conservando en `failed` el estado final del DAG) y `notify_if_unhealthy` vuelve a evaluar,
registra `alerts_evaluated` y entrega al webhook firmado opcional si está configurado. Solo lee:
no usa el pool `control_plane`.
"""

with streamhouse_dag("streaming_health", layer="streaming", doc_md=DOC):

    @task(retries=2, retry_delay=timedelta(minutes=2), execution_timeout=timedelta(minutes=1))
    def check_health() -> dict[str, Any]:
        """Return the ``/health`` body; raise :class:`AlertsRaised` if any alert fires."""
        return check_platform(ControlClient.from_env(), os.environ)

    @task(trigger_rule="one_failed", retries=0, execution_timeout=timedelta(minutes=1))
    def notify_if_unhealthy() -> list[dict[str, Any]]:
        """Re-evaluate alerts after ``check_health`` exhausts its retries and notify if active."""
        return notify(ControlClient.from_env(), os.environ, now=datetime.now(UTC))

    checked = check_health()
    checked >> [notify_if_unhealthy(), EmptyOperator(task_id="health_ok", retries=0)]
