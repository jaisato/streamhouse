"""Airflow DAGs ``quality_gx`` and ``art10_bias_report``: the daily data quality checks.

Both run a one-off ``streamhouse quality`` command in the application image over yesterday's data
(UTC): the day before the logical date or, for a manual run without one (``airflow dags trigger``
and the API create them by default, and then ``ds`` does not exist), before the moment it was
triggered. A failing check fails the task, so it shows red in the UI.
"""

from __future__ import annotations

from datetime import timedelta

from streamhouse_common.defaults import streamhouse_dag
from streamhouse_common.operators import StreamhouseDockerOperator

YESTERDAY = "{{ macros.ds_add((dag_run.logical_date or dag_run.run_after) | ds, -1) }}"

GX_DOC = """
### Validación de las capas con Great Expectations

Cada día a las 04:00 UTC valida el día anterior de las cuatro capas del lakehouse: Bronze, Silver,
agregados y Gold (ocho suites, cada una con su perfil de tabla). Ejecuta
`streamhouse quality validate --layer all --date <ayer>` en un contenedor de la imagen de la
aplicación (pool `docker_tasks`), sobre una muestra determinista de la partición del día; las
invariantes de tabla (duplicados, filas, tasa de cuarentena) se calculan sobre la partición entera.

Los resultados quedan en `s3://quality/gx/results/date=<día>/<suite>.json` y las Data Docs en
`s3://quality/data_docs/`. La tarea falla si falla alguna expectativa `critical`; los avisos
(`warning`) solo se ven en los resultados. Dos reintentos, diez minutos entre ellos; 45 minutos
como máximo por intento.
"""

ART10_DOC = """
### Informe de representatividad y sesgo (Art. 10 del Reglamento de IA)

Cada día a las 04:30 UTC calcula, para el día anterior frente a los siete anteriores, el índice de
estabilidad de la población (PSI) de la energía, la duración, el precio y la potencia media, la
cuota de sesiones por región frente a la de conectores, la ausencia de valores y la tasa de
registros malformados. Ejecuta `streamhouse quality art10-report --date <ayer> --fail-on-breach` en
un contenedor de la imagen de la aplicación (pool `docker_tasks`).

El informe (`report.json` y `report.md`) se escribe siempre en
`s3://quality/art10/date=<día>/`. Si alguna métrica supera su umbral (`breach`) la tarea falla con
el código 3, para que se vea en rojo; con datos insuficientes termina bien. No reintenta: repetirla
daría el mismo informe. 30 minutos como máximo.
"""

with streamhouse_dag("quality_gx", layer="quality", doc_md=GX_DOC):
    StreamhouseDockerOperator(
        task_id="validate_layers",
        command=["quality", "validate", "--layer", "all", "--date", YESTERDAY],
        retries=2,
        retry_delay=timedelta(minutes=10),
        execution_timeout=timedelta(minutes=45),
    )

with streamhouse_dag("art10_bias_report", layer="quality", doc_md=ART10_DOC):
    StreamhouseDockerOperator(
        task_id="art10_report",
        command=["quality", "art10-report", "--date", YESTERDAY, "--fail-on-breach"],
        retries=0,
        execution_timeout=timedelta(minutes=30),
    )
