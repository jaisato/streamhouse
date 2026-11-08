"""Airflow DAG ``silver_to_gold_dbt``: rebuild Gold with dbt every time Silver is updated.

The ``silver`` asset is updated by ``streaming_backfill`` once an hour, so Gold follows every
backfill. The task runs ``streamhouse gold build --target prod`` in the application image, which
derives dbt's whole environment from the forwarded object store settings.
"""

from __future__ import annotations

from datetime import timedelta

from streamhouse_common.assets import GOLD
from streamhouse_common.defaults import streamhouse_dag
from streamhouse_common.operators import StreamhouseDockerOperator

DOC = """
### Gold con dbt

Se dispara cada vez que se actualiza el asset `silver`, es decir, tras cada `streaming_backfill`
horario. Ejecuta `streamhouse gold build --target prod` en un contenedor de la imagen de la
aplicación (pool `docker_tasks`): `dbt build` del proyecto `dbt/`, que reconstruye entero cada
mart del esquema en estrella (dos hechos y seis dimensiones) como un Parquet en
`s3://lakehouse/gold/<modelo>.parquet` y pasa todos los tests de dbt. Si un test falla, los modelos
que dependen de él no se escriben y queda la versión anterior. Actualiza el asset `gold`.

Dos reintentos, diez minutos entre ellos; 45 minutos como máximo por intento. Ver
`docs/data-model.md`.
"""

with streamhouse_dag("silver_to_gold_dbt", layer="gold", doc_md=DOC):
    StreamhouseDockerOperator(
        task_id="dbt_build",
        command=["gold", "build", "--target", "prod"],
        retries=2,
        retry_delay=timedelta(minutes=10),
        execution_timeout=timedelta(minutes=45),
        outlets=[GOLD],
    )
