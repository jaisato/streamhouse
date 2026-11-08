"""Airflow DAGs of the lakehouse maintenance: daily retention and OPTIMIZE, weekly VACUUM."""

from __future__ import annotations

from streamhouse.orchestration.schedules import VACUUM_RETAIN_HOURS
from streamhouse_common.control import operation, wait_for_driver
from streamhouse_common.defaults import streamhouse_dag

DAILY_DOC = """
### Mantenimiento diario

A las 02:30 UTC espera a que el driver esté sano, aplica la retención (`POST
/maintenance/retention`) y después compacta las tablas (`POST /maintenance/optimize`). Una sola
operación a la vez (pool `control_plane`); un 409 hace fallar el intento, que se reintenta.
"""

WEEKLY_DOC = f"""
### VACUUM semanal

Los domingos a las 03:30 UTC espera a que el driver esté sano y ejecuta VACUUM (`POST
/maintenance/vacuum`) conservando {VACUUM_RETAIN_HOURS} horas de historia.
"""

with streamhouse_dag("lakehouse_maintenance_daily", layer="lakehouse", doc_md=DAILY_DOC):
    (
        wait_for_driver()
        >> operation("retention", task_id="apply_retention")
        >> operation("optimize", task_id="optimize_tables")
    )

with streamhouse_dag("lakehouse_vacuum_weekly", layer="lakehouse", doc_md=WEEKLY_DOC):
    wait_for_driver() >> operation(
        "vacuum", task_id="vacuum_tables", retain_hours=VACUUM_RETAIN_HOURS
    )
