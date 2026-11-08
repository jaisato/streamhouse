# 0009. dbt con DuckDB y marts Parquet reconstruidos enteros

- Estado: aceptado
- Fecha: 2026-11-08

## Contexto

La fase 3 pide una capa Gold: un esquema en estrella sobre las sesiones de carga y las lecturas por minuto, que lean
la API de portabilidad (fase 4), la calidad y el informe del Art. 10 (PR 12) y, en la fase 6, Databricks. Varias
restricciones condicionan cómo:

- **Un solo escritor Delta** ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)). Toda escritura en una tabla
  Delta sale del driver de streaming. Gold no puede ser otra tabla Delta escrita desde fuera del driver.
- **Las fuentes cambian hacia atrás.** El backfill horario mete en Silver eventos tardíos, y el `MERGE` de
  `charging_sessions` reescribe una sesión cuando llegan su final y su recibo
  ([ADR-0007](0007-ventanas-sesiones-y-backfill.md)).
- **Dos dialectos.** El mismo modelo tiene que correr en local con DuckDB y en Databricks en la PR 20.
- **CI sin S3** y sin presupuesto para un stack: el CI tiene que construir y probar Gold de verdad, en segundos.
- **La imagen de las tareas** está pensada para un sistema de ficheros de solo lectura (los servicios de compose ya
  lo tienen; los contenedores de tarea del operador Docker aún no, y la PR 18 los endurece), el usuario 10001 sin
  `$HOME` y sin red de salida garantizada.

## Decisión

**dbt-core 1.12.6 con dbt-duckdb 1.11.1**, en el proceso de `streamhouse gold build` (`dbtRunner`), con el proyecto
en `dbt/` horneado en la imagen de la aplicación (extra `quality`).

- **Sin el plugin `delta` de dbt-duckdb.** Las fuentes son `delta_scan(...)` y `read_parquet(...)` en
  `meta.external_location`, con la extensión `delta` de DuckDB que el proyecto ya usa; el plugin exigiría `deltalake`.
- **Marts `external` en Parquet, reconstruidos enteros en cada ejecución.** dbt-duckdb no admite estrategias
  incrementales en modelos `external`, y la reconstrucción completa refleja por construcción las sesiones que el
  `MERGE` de `charging_sessions` reescribe, también con lo que trae el backfill. Lo que el backfill mete en Silver y
  `cp_metrics_1m` ya no admite (pasada su marca de agua) tampoco llega a `fact_meter_reading_1min`, que lee el
  agregado: recalcular esos minutos desde Silver queda abierto.
- **Staging es una instantánea de la ejecución (tablas), no vistas.** El diseño original decía «staging como
  vistas», pero el driver sigue escribiendo mientras `dbt build` corre: con vistas, cada `ref()` repetiría el
  `delta_scan` y una sesión confirmada después de escribir `fact_charging_session` haría fallar
  `assert_every_session_in_fact` en una construcción correcta. Con `+materialized: table` en `staging`, los marts y
  los tests leen todos la misma copia, tomada al empezar la ejecución en su `.duckdb`. Se prefirió a fijar la versión
  de Delta de cada tabla (`delta_scan` con versión), que necesitaría resolverla antes y pasarla por una variable a
  cada fuente, y no cubriría la referencia en Parquet. Por eso ni los marts ni los tests singulares usan `source()`
  (un test lo comprueba). El coste es copiar los agregados una vez por ejecución, pequeño frente a la reconstrucción
  de los marts.
- **Un fichero por mart**, `s3://lakehouse/gold/<modelo>.parquet`, sin `partition_by`: sustituir un objeto en S3 es
  atómico, así que un lector ve la versión anterior o la nueva, nunca una mezcla.
- **Multi-dialecto en macros** con `adapter.dispatch(..., "streamhouse")` (`duckdb__` y `databricks__`): claves
  suplentes, fechas y horas en UTC, minutos entre instantes, calendario y día ISO.
- **Claves**: suplentes `md5` de la clave natural, miembro desconocido en cada dimensión (`md5('__unknown__')`;
  `date_key = -1`, `time_key = -1`), fechas `yyyymmdd` y horas `hhmm` enteras en UTC.
- **Modelo**: `fact_charging_session` (una fila por `session_id`), `fact_meter_reading_1min` (una por conector y minuto
  cerrado de `cp_metrics_1m`), `dim_charge_point`, `dim_site`, `dim_driver` (solo el seudónimo `driver_pseudo_id`),
  `dim_tariff`, `dim_date` y `dim_time` ([data-model.md](../data-model.md)).
- **Dos targets.** `prod` lee los agregados de `s3://<bucket de streaming>` (`STREAMHOUSE_STREAMING_BUCKET`, donde los escribe el
  driver), la referencia de `s3://<lakehouse>` y escribe en `s3://<lakehouse>/gold`; `ci` lee tablas Delta y
  Parquet pequeñas versionadas en `tests/fixtures/lakehouse` (generadas con el Spark del proyecto, mismo
  `ensure_table` y mismo protocolo) y escribe en `target/gold`. El CI ejecuta `make dbt-test`; `make ci` también.
- **El entorno de dbt lo deriva la CLI**, en su proceso, de `S3Settings` y `StreamingLocationSettings`: las rutas en
  `STREAMHOUSE_DBT_*` y las credenciales en `DBT_ENV_SECRET_STREAMHOUSE_S3_KEY_ID` y `…_SECRET`, que dbt borra de sus
  registros y mensajes de error. Solo existen mientras dbt corre. Al contenedor de tarea le basta
  `schedules.FORWARDED_ENV`, al que esta PR añade `STREAMHOUSE_STREAMING_REFERENCE_PREFIX`: en compose, el productor,
  el driver y el scheduler leen ese mismo mando.
- **`extension_directory` en `config_options`, no en `settings`.** dbt-duckdb aplica `settings` a cada cursor después
  de instalar las extensiones; `config_options` llega a `duckdb.connect`, antes del `INSTALL`. Con él, `httpfs` y
  `delta` se cargan de `/app/duckdb-extensions`, horneadas en la imagen, sin red y sin `$HOME`.
- **Tests**: 83 de datos, tres singulares y cuatro unitarios. **Los unit tests corren sobre los modelos `external`**:
  dbt monta la consulta del modelo con sus entradas como CTE y no necesita ni el Parquet ni una relación temporal, así
  que no hizo falta ninguna vista `int_*` (abierto 3 del plan, resuelto). `indirect_selection: buildable`, para que
  `--select staging` no arrastre un test que también lee un hecho. Un test fallido deja sin construir lo que depende
  de él, y su Parquet anterior se queda.
- **El DAG `silver_to_gold_dbt`**, disparado por el asset `silver` que emite el backfill horario: una tarea Docker
  `dbt_build` (`gold build --target prod`), pool `docker_tasks`, 2 reintentos a 10 minutos, 45 minutos de plazo,
  `outlets=[GOLD]`.

### Lo decidido con medidas (stack local, 08-11-2026)

- **El backfill emite `silver` en cada ejecución horaria, haya insertado algo o no.** La regla era: si la
  reconstrucción entera tarda menos de 2 minutos con el volumen de la demo, Gold se reconstruye cada hora sin lógica
  extra; si no, el backfill emitiría el asset solo con `inserted_by_type` no vacío. Medido: la tarea `dbt_build` tarda
  6,3–8,2 s en Airflow, contenedor incluido, y `dbt build` 1,9–2,5 s, con 227 MiB de pico; el asset disparó el DAG
  1 s después de terminar el backfill. Gold está siempre al día y nada distingue una hora con tardíos de una sin
  ellos.
- **Los marts conservan su `order by`.** Ordenar un hecho con la forma de `fact_meter_reading_1min` cuesta 0,2 s con
  una semana de 96 conectores (968 000 filas) y 1,6 s con 4,1 millones, una semana del simulador a 50 eventos/s.
  Se queda: dos reconstrucciones sin datos nuevos dan el mismo fichero fila a fila, que es lo que comprueba el test de
  idempotencia (`tests/unit/gold/test_marts.py`).
- **La sustitución en SeaweedFS es atómica para un lector** (abierto 4 del plan): un `count(*)` de
  `fact_meter_reading_1min` cada 0,5 s durante dos reconstrucciones dio 100 lecturas sin error, y en bucle sin pausa
  durante otras dos, 21 332 lecturas sin error, siempre el mismo recuento. No hace falta el plan B (nombre por
  ejecución y un puntero).
- **Un SIGTERM interrumpe `gold build`.** En el contenedor de tarea `streamhouse` es el PID 1, que ignora una señal
  sin manejador: al marcar como fallida una reconstrucción larga, `docker stop` esperaba sus 10 s, Airflow mataba el
  proceso de la tarea a los 5 s y el contenedor se quedaba parado (`Exited (137)`) sin borrar. Durante el build,
  SIGTERM lanza `KeyboardInterrupt`, como Ctrl+C: `docker stop` vuelve en 0,6 s y el operador borra el contenedor.

## Alternativas consideradas

- **Marts incrementales (Delta o tablas de DuckDB con `merge`).** Más baratos con mucho volumen, pero obligan a
  rastrear qué cambió hacia atrás (tardíos y sesiones reescritas) y, en Delta, a un segundo escritor. Con segundos por
  reconstrucción no compensa; se revisará si el volumen lo pide.
- **Parquet particionado por día.** Una reconstrucción reescribe muchos objetos y un lector puede ver una mezcla de
  versiones entre particiones. Un fichero por mart es atómico.
- **El plugin `delta` de dbt-duckdb.** Trae `deltalake` y otra lectura de Delta además de la de DuckDB.
- **Escribir Gold desde Spark en el driver.** Respeta el único escritor, pero ata el modelado al driver de streaming y
  a su memoria, y no da el mismo SQL para Databricks que dbt sí da.
- **dbt en su propia imagen.** Separaría el peso de dbt, pero duplicaría la configuración S3 y la lectura del
  lakehouse; la imagen de la aplicación ya la tiene.

## Consecuencias

- La imagen de la aplicación pasa de unos 650 MB a 1,65 GB (dbt, Great Expectations para la PR 12, pandas, pyarrow y
  las dos extensiones de DuckDB, 107 MB). Las tareas Docker de Airflow la usan; no se descarga nunca.
- dbt fuerza tres bajadas en el lock: protobuf 7 → 6.33, pathspec 1.1 → 1.0 y more-itertools 11 → 10.
- El coste de cada reconstrucción crece con la historia de `cp_metrics_1m`. Al ritmo de la demo sigue en segundos
  durante semanas; si un día pasa de un par de minutos, el backfill emitirá `silver` solo cuando inserte
  algo, y después vendrán los marts incrementales.
- Cada mart es atómico, el conjunto no: durante una reconstrucción, una consulta que lee varios marts puede mezclar
  dos ejecuciones. Las dimensiones se escriben antes que los hechos y las claves son deterministas, así que el caso
  normal (dimensiones nuevas con el hecho anterior) es inocuo.
- El target `databricks` de la PR 20 solo tiene que escribir sus macros `databricks__` (ya están, sin probar) y su
  perfil.
