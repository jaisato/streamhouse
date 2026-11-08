"""Airflow DAG ``orchestration_smoke`` (manual): the scheduler can start the application image."""

from __future__ import annotations

from datetime import timedelta

from streamhouse_common.defaults import streamhouse_dag
from streamhouse_common.operators import StreamhouseDockerOperator

DOC = """
### Humo de la orquestación

Manual. Arranca un contenedor de la imagen de la aplicación con `streamhouse --version` a través
del proxy del socket de Docker. La versión queda como XCom. Sin reintentos: es una comprobación.
"""

with streamhouse_dag("orchestration_smoke", layer="orchestration", doc_md=DOC):
    StreamhouseDockerOperator(
        task_id="app_image_version",
        command=["--version"],
        do_xcom_push=True,
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )
