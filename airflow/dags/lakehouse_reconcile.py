"""Airflow DAG ``lakehouse_reconcile`` (manual): check that Silver holds what a producer run sent.

The command is a string that Airflow renders and docker-py splits with ``shlex``; it reaches the
image's ``streamhouse`` entrypoint with no shell in between. The params' patterns keep every
value one plain word.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import Param

from streamhouse.orchestration.schedules import RECONCILE_DEFAULT_PRODUCER_ID
from streamhouse_common.defaults import streamhouse_dag
from streamhouse_common.operators import StreamhouseDockerOperator

#: One plain word that cannot start with a dash, so it is never taken for an option.
NAME = r"^[A-Za-z0-9][A-Za-z0-9._-]*$"

DOC = """
### Reconciliación de una ejecución

Manual. Compara el manifiesto de una ejecución del productor con Silver y la cuarentena
(`streamhouse lakehouse reconcile --json`) en un contenedor de la imagen de la aplicación. Falla
si falta o sobra un evento; el JSON del resultado queda como XCom. Sin reintentos.

Parámetros: `run_id` (obligatorio), `producer_id` y `manifest` (vacío: el de por defecto,
`s3://<bucket>/manifests`).
"""

COMMAND = (
    "lakehouse reconcile --run-id {{ params.run_id }} --producer-id {{ params.producer_id }}"
    "{% if params.manifest %} --manifest {{ params.manifest }}{% endif %} --json"
)

with streamhouse_dag(
    "lakehouse_reconcile",
    layer="lakehouse",
    doc_md=DOC,
    params={
        "run_id": Param(
            type="string", pattern=NAME, description="Ejecución del productor a comprobar."
        ),
        "producer_id": Param(
            RECONCILE_DEFAULT_PRODUCER_ID,
            type="string",
            pattern=NAME,
            description="Productor cuyas filas de cuarentena cuentan.",
        ),
        "manifest": Param(
            "",
            type="string",
            pattern=r"^$|^(s3://|/)[A-Za-z0-9._/-]+$",
            description="Dónde están los manifiestos (URI s3:// o ruta absoluta); vacío: el de "
            "por defecto.",
        ),
    },
):
    StreamhouseDockerOperator(
        task_id="reconcile_run",
        command=COMMAND,
        do_xcom_push=True,
        retries=0,
        execution_timeout=timedelta(minutes=15),
    )
