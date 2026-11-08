"""Airflow DAG ``streaming_backfill``: every hour, bring the late Bronze events into Silver."""

from __future__ import annotations

from streamhouse.orchestration.schedules import BACKFILL_HOURS
from streamhouse_common.assets import SILVER
from streamhouse_common.control import operation, wait_for_driver
from streamhouse_common.defaults import streamhouse_dag

DOC = f"""
### Backfill horario

A los 10 minutos de cada hora espera a que el driver esté sano y le pide el backfill de las
últimas {BACKFILL_HOURS} horas de Bronze (`POST /backfill`): los eventos que llegaron tarde a
Silver. Es idempotente, así que el solape entre ejecuciones no duplica nada. Actualiza el asset
`silver`.
"""

with streamhouse_dag("streaming_backfill", layer="silver", doc_md=DOC):
    wait_for_driver() >> operation(
        "backfill", task_id="backfill_late_events", outlets=[SILVER], hours=BACKFILL_HOURS
    )
