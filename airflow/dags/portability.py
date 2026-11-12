"""Airflow DAG ``portability_sweep``: the hourly sweep of the data portability API.

It runs a one-off ``streamhouse api sweep`` in the application image. The command exits with 1 when
any of its steps failed, so the task fails and is retried; every step is taken again by the next
sweep anyway.
"""

from __future__ import annotations

from datetime import timedelta

from streamhouse_common.defaults import streamhouse_dag
from streamhouse_common.operators import StreamhouseDockerOperator

SWEEP_DOC = """
### Barrido de la API de portabilidad

Cada hora, al minuto 15 (UTC), ejecuta `streamhouse api sweep --json` en un contenedor de la
imagen de la aplicación (pool `docker_tasks`): caduca las concesiones y las exportaciones
vencidas, recupera las exportaciones abandonadas por su trabajador, borra los ficheros de las
exportaciones caducadas y fallidas y escribe el ancla diaria de la cadena de auditoría en el
bucket de calidad. Lee la base de la API y los ajustes del almacén que recibe del scheduler (la
contraseña, en privado).

Sale con 1 si algún paso falla (un borrado de ficheros, por ejemplo): la tarea falla y se
reintenta, dos veces, diez minutos entre ellas; 10 minutos como máximo por intento. Un paso que
falla lo repite el barrido siguiente.

Hay un fallo que no pasa solo: si la cadena de auditoría incumple su ancla anterior (un recorte, o
una base restaurada desde una copia) o esa ancla no se puede leer, el paso del ancla falla en cada
pasada y el DAG queda en rojo hora tras hora hasta que un operador actúe. Es un aviso y no una
avería del DAG: no se le añaden reintentos ni se silencia. Qué hacer está en el runbook de
`docs/api.md`.
"""

with streamhouse_dag("portability_sweep", layer="portability", doc_md=SWEEP_DOC):
    StreamhouseDockerOperator(
        task_id="sweep",
        command=["api", "sweep", "--json"],
        retries=2,
        execution_timeout=timedelta(minutes=10),
    )
