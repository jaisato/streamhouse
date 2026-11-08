# 0010. Great Expectations en contexto efímero y metodología del informe del Art. 10

- Estado: aceptado
- Fecha: 2026-11-08

## Contexto

La fase 3 pide validar cada día las cuatro capas del lakehouse y un informe diario de representatividad y sesgos para
el Art. 10 del Reglamento de IA ([ai-act-art10-audit.md](../ai-act-art10-audit.md)). Varias restricciones condicionan
cómo:

- **Los días pueden ser grandes y la tarea es pequeña.** La validación corre en un contenedor de tarea de 1,5 GiB (el
  pool `docker_tasks` tiene un solo hueco); un día de `silver_meter_values` a 50 ev/s son unos tres millones de filas.
- **Las suites son parte del código.** Una expectativa nueva tiene que pasar por revisión, igual que un modelo de dbt.
- **Dos ubicaciones.** Bronze, Silver y los agregados viven en el bucket de streaming
  (`STREAMHOUSE_STREAMING_BUCKET`); Gold, la referencia y los manifiestos, en el del lakehouse
  (`STREAMHOUSE_S3_LAKEHOUSE_BUCKET`).
- **Las tareas corren como PID 1 con SIGTERM y sin `init`** ([ADR-0008](0008-airflow-por-componentes-y-proxy-del-socket.md)),
  así que un comando de un solo uso tiene que parar por sí mismo.
- **Los umbrales de negocio del Art. 10** (diseño §3.8) son PSI ≤ 0,2 y cuota por región dentro de 10 puntos porcentuales;
  el resto son valores por defecto de esta decisión.

## Decisión

**Great Expectations 1.24.1 en contexto efímero** (`gx.get_context(mode="ephemeral")`, sin proyecto de GX en disco) y
suites como código en `src/streamhouse/quality/suites.py`, con el datasource de pandas (`add_dataframe_asset` y
`add_batch_definition_whole_dataframe`).

- **Volumen: muestra y perfil.** Las expectativas fila a fila corren sobre una muestra determinista de la partición del
  día (`USING SAMPLE reservoir(200000 ROWS) REPEATABLE (42)`, `frames.ROW_SAMPLE_SIZE`). Las invariantes de tabla
  (duplicados de clave, filas totales, tasa de cuarentena) se calculan con DuckDB sobre la partición entera y se validan
  con GX como una tabla «perfil» de una fila, en una suite hermana `<suite>__profile`. Gold, que es pequeño, se valida
  entero. Sesión de DuckDB con `memory_limit='1GB'`, `TimeZone='UTC'` y `temp_directory='/tmp/duckdb'`. La muestra es
  repetible solo para el mismo estado de la tabla: una compactación que reordene ficheros cambia qué filas salen, no
  cuántas.
- **Severidad con el campo `severity` de GX** (`critical` o `warning`), declarada en cada expectativa (el valor por
  defecto de GX sería `critical`). `quality_gx` falla si falla alguna expectativa `critical`; los `warning` quedan en los
  resultados y en las Data Docs y la tarea termina en verde.
- **Artefactos.** Resultados en `s3://quality/gx/results/date=<D>/<suite>.json` (ocho ficheros, cada uno con su suite y su
  perfil), Data Docs construidas en un directorio local (sitio de sistema de ficheros) y subidas a
  `s3://quality/data_docs/` (las servirá Caddy en `/quality/` en la PR 18), con un sitio por capa porque un directorio
  compartido lo sobrescribiría cada capa, e informe en `s3://quality/art10/date=<D>/report.json` y `report.md`. Las Data
  Docs guardan solo la última ejecución; la historia está en los resultados por fecha.
- **Art. 10, valores por defecto.** Día evaluado D = ayer (UTC). Referencia = los 7 días anteriores (D−7 … D−1). PSI con
  10 bins por cuantiles de la referencia (nearest-rank en aritmética entera, ε = 1e-4, umbral 0,2) sobre `energy_kwh`,
  `duration_min` y `price_total` de `fact_charging_session` y `avg_power_w` de `fact_meter_reading_1min`. Cuota de
  sesiones por región frente a la cuota de **conectores** de `reference/charge_points`, tolerancia 10 pp. Ausencias
  (`energy_kwh`, `price_total`, `site_key` desconocido) ≤ 1 %. Tasa de malformados (`silver_quarantine` / `bronze_events`
  por `ingest_date`), alerta si supera el 1 % **y** el doble de la de referencia. Con menos de 100 filas en D o 500 en la
  referencia, `insufficient_data`.
- **Una ventana por fuente.** Cada métrica mira los días observados de su propia fuente (sesiones por `start_date_key`,
  lecturas por `date_key`, Bronze por `ingest_date`): una fuente corta anula solo sus métricas, y una historia generada
  por un backfill, que entra en Bronze el día en que se ingiere, no vacía las PSI de sesiones. Si la fuente de la
  métrica no cubre los 7 días, `insufficient_data` (`incomplete_reference_window`).
- **Bloqueo.** El informe se escribe siempre. `art10-report --fail-on-breach` (el DAG lo pasa) sale con 3 si alguna métrica
  está en `breach`, para que se vea en rojo; la tarea no reintenta. Antes de la primera construcción de Gold no hay marts:
  el informe sale con `insufficient_data` y la tarea en verde.
- **DAG.** `quality_gx` a las 04:00 UTC (`validate_layers`, 45 min, 2 reintentos) y `art10_bias_report` a las 04:30
  (`art10_report`, 30 min, sin reintentos), tareas Docker en `docker_tasks`, sobre el día de la fecha lógica menos uno
  o, si no hay fecha lógica (`airflow dags trigger` y la API las crean sin ella), el día anterior al disparo.

## Alternativas consideradas

- **Contexto de GX con almacenes en disco o S3.** Daría historia de validaciones y de Data Docs, a cambio de un proyecto
  mutable fuera del repositorio y de cambios sin revisar. La historia que necesitamos son los JSON por fecha.
- **Solo pruebas de dbt.** Cubren Gold, no Bronze ni Silver, y no separan `critical` de `warning` con la granularidad
  que hace falta. dbt sigue siendo el contrato de Gold; GX añade la mirada por capas.
- **Validar la partición entera con pandas.** Un día de Silver no cabe en 1,5 GiB. La muestra acota el coste de las
  expectativas fila a fila y el perfil mantiene exactas las invariantes de toda la partición.
- **Referencia de la cuota por región = cuota observada en los 7 días anteriores.** Compara la red consigo misma y
  dejaría de ver una deriva lenta. La brecha medida con el simulador (8 días a 5 ev/s, medias por región entre −0,48 y
  +0,58 pp y 1,77 pp de máximo diario, en
  [ai-act-art10-audit.md](../ai-act-art10-audit.md#el-informe-sobre-datos-simulados)) no la justifica: se mantiene la
  cuota de conectores.
- **Una ventana común (el mínimo de las tres fuentes).** Una fuente corta anularía métricas de otra; con la historia de
  un backfill, todas las PSI quedarían en `insufficient_data` para siempre.
- **Interpolación de cuantiles (la de numpy o pandas).** Nearest-rank usa valores reales de la referencia y aritmética
  entera; un recálculo con pandas dará bordes ligeramente distintos.

## Consecuencias

- Los valores por defecto del Art. 10 son decisiones técnicas documentadas, no asesoramiento legal.
- El código de salida 2 significa fuente ilegible, fallo de subida o error de uso de Click; el mensaje los distingue. Un
  fallo puntual del almacén hace fallar `art10_report`, que no reintenta: se relanza a mano.
- Las Data Docs muestran una sola ejecución por capa. Para mirar otro día, ejecuta `make gx-validate DATE=<día>` y
  recarga, o consulta los JSON de `s3://quality/gx/results/`.
- En un día sin datos, Bronze y Gold fallan (`rows >= 1`), Silver y los agregados no (la marca de agua y el backfill
  pueden dejar días vacíos por diseño). La tarea avisa por el fallo crítico de Bronze o Gold. El primer día de un
  stack nuevo, «ayer» no tiene datos: la tarea queda en rojo, y es esperado.
- Las dos tareas comparten con `silver_to_gold_dbt` el hueco único de `docker_tasks`, así que no corren a la vez que se
  reconstruye Gold, salvo un `make gx-validate` lanzado a mano.
- `art10_inputs` no importa Great Expectations: el informe no paga su importación.
