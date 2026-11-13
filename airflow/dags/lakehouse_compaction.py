"""Airflow DAG ``lakehouse_compaction_hourly``: every hour, gather the recent small files."""

from __future__ import annotations

from streamhouse_common.control import operation, wait_for_driver
from streamhouse_common.defaults import streamhouse_dag

DOC = """
### Compactación horaria

A los 40 minutos de cada hora (UTC) espera a que el driver esté sano y le pide la compactación de
las particiones recientes (`POST /maintenance/compact`): sin Z-order, junta los ficheros pequeños
de las particiones de ayer y de hoy de las once tablas, y los de la partición `start_date` NULL de
`charging_sessions` (las sesiones de las que aún no se conoce el inicio). Solo reescribe los
ficheros de menos de 32 MiB, en ficheros de hasta 128 MiB: cada pasada junta lo escrito desde la
anterior, y lo que una pasada ya juntó por encima del umbral no se vuelve a reescribir (lo que
queda por debajo, sí, con lo nuevo). El Z-order y el tamaño final siguen siendo del `OPTIMIZE` de
las 02:30.

La compactación de `charging_sessions` toma el mismo candado que cada `MERGE` de la query de
sesiones, así que nunca se solapan: un lote que espera el candado un segundo o más lo registra en
el log del driver (`merge_waited_for_compaction`).

Una sola operación a la vez (pool `control_plane`): si a las 02:40 aún corre el mantenimiento
diario (02:30), o el domingo a las 03:40 el VACUUM (03:30), espera su turno mientras dure ese
intento (60 minutos como mucho). Si el intento agota su plazo HTTP (55 minutos), suelta el turno,
pero el driver sigue con la operación y la compactación recibe 409. Un 409, también el de una
operación lanzada a mano, hace fallar el intento, que se reintenta a los 10 minutos.
"""

with streamhouse_dag("lakehouse_compaction_hourly", layer="lakehouse", doc_md=DOC):
    wait_for_driver() >> operation("compact", task_id="compact_recent_partitions")
