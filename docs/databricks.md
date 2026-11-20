# Paridad con Databricks Free Edition

El lakehouse de `streamhouse` corre en producción con Apache Spark 4.1.4, Delta Lake 4.4.1 (protocolo legado 1/2),
DuckDB 1.5.6 y dbt-duckdb 1.11.1 en un único servidor. Para demostrar que el diseño es portable a Databricks sin
reescribir transformaciones ni modelos, el repositorio incluye un bundle declarativo (`databricks/databricks.yml`) que
ejecuta **las mismas funciones puras PySpark** (`streamhouse.streaming.batch.aggregate_batch`) y **los mismos modelos
dbt** (`dbt/`) sobre Unity Catalog en Databricks Free Edition (0 €), y compara las once tablas resultantes contra el
oráculo local.

## Qué corre en Databricks y qué no

Databricks Free Edition solo escribe en su propio catálogo de Unity Catalog (`workspace` por defecto, en los schemas
`streamhouse_sample`, `streamhouse_aggregates` y `streamhouse_gold`). Nunca lee ni escribe en `s3://lakehouse` ni
toca el servidor de producción: el driver de streaming sigue siendo el único escritor Delta del lakehouse
([ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md),
[ADR-0019](adr/0019-databricks-free-edition-y-paridad.md)).

```mermaid
flowchart LR
  S["Muestra Parquet + manifest.json + expected.json"] -->|databricks fs cp| V["UC Volume: samples"]
  V --> T1["1. load (streamhouse-dbx, env spark)"]
  T1 -->|Delta compat 1/2| SC["workspace.streamhouse_sample"]
  SC --> T2["2. aggregate (aggregate_batch, env spark)"]
  T2 -->|Delta compat 1/2| AC["workspace.streamhouse_aggregates"]
  AC --> T3["3. gold (dbt build, env dbt + SQL warehouse)"]
  SC --> T3
  T3 -->|tablas UC| GC["workspace.streamhouse_gold"]
  AC --> T4["4. parity (Spark SQL vs expected.json, env spark)"]
  GC --> T4
  V --> T4
  T4 --> R["Volume: results/parity.json"]
```

- **Fuera de Databricks**: la exportación de la muestra (`streamhouse parity sample`, solo lectura con DuckDB), el
  cálculo del oráculo local (`streamhouse parity expected`, Spark local `local[2]` + `dbt build --target ci` + DuckDB)
  y la publicación de la tabla (`streamhouse parity report`).
- **Dentro de Databricks**: cuatro tareas serverless encadenadas (`max_retries: 0`, `timeout_seconds: 1800`) que
  reutilizan el wheel `streamhouse` (`streamhouse-dbx`) en el entorno `spark` (sin `pyspark`, `delta-spark`,
  `databricks-connect` ni `duckdb` en las dependencias) y ejecutan `dbt build` en el entorno `dbt`
  (`dbt-core==1.12.6`, `dbt-databricks==1.13.0`) sobre el SQL warehouse 2X-Small serverless.

## La muestra y su manifiesto

La muestra exportada con `streamhouse parity sample` contiene cuatro tablas de Silver (`silver_meter_values`,
`silver_session_started`, `silver_session_ended`, `silver_payment_receipts`) filtradas a una ventana UTC semiabierta
`[inicio, fin)` y las tres tablas de referencia (`charge_points`, `sites`, `tariffs`), escritas en Parquet con
compresión zstd y orden determinista, junto con `manifest.json`.

- **Identificador determinista**: `sample_id = <origen>-<aaaammdd>-<8 hex>`, donde el sufijo sale del SHA-256 canónico
  del contenido exportado (dos exportaciones de la misma ventana producen el mismo `sample_id` y el mismo
  `manifest.sha256()`).
- **Límite de tamaño**: `MAX_SAMPLE_BYTES = 200 MiB` para mantenerse holgadamente dentro de las cuotas de Free Edition.
- **Protección contra mezclas**: `expected.json` guarda `manifest_sha256`. La tarea `parity` verifica que coincida con
  el `manifest.json` del volume; si difiere, termina con código `3` sin escribir resultados falsos.

## Reproducción

### Sin cuenta de Databricks (verificación local completa)

Toda la cadena de exportación, agregados batch, Gold dbt, puntos de entrada `streamhouse-dbx` sobre `spark_catalog`,
validación estructural del bundle y reglas del workflow se prueba en local con `make ci` o con:

```bash
uv run pytest tests/unit/streaming/test_batch.py tests/unit/parity tests/unit/test_databricks_bundle.py -q
```

Para generar una muestra y calcular el lado esperado en local sobre `tests/fixtures/lakehouse`:

```bash
SAMPLE_ID=$(make dab-sample SOURCE=fixtures)   # ~0,5 s → fixtures-20261101-06d307bf
make dab-expected SAMPLE_ID="$SAMPLE_ID"       # ~26 s → target/parity/<sample_id>/expected.json
```

### Con una cuenta de Databricks Free Edition

1. Crea una cuenta gratuita en Databricks Free Edition (correo u OAuth de Google/Microsoft) e instala el CLI fijado por
   SHA-256 (`databricks/cli.env`):

   ```bash
   make dab-cli
   .tools/bin/databricks auth login --host https://<tu-workspace> --profile streamhouse
   export DATABRICKS_CONFIG_PROFILE=streamhouse
   ```

2. Comprueba el catálogo y el nombre del SQL warehouse (por defecto `workspace` y `Serverless Starter Warehouse`; si
   cambian, sobreescríbelos con `--var catalog=... --var warehouse_name=...`):

   ```bash
   .tools/bin/databricks current-user me
   .tools/bin/databricks catalogs list
   .tools/bin/databricks warehouses list
   ```

3. Genera la muestra y su `expected.json` (desde `fixtures` o desde el lakehouse local con `SOURCE=lakehouse`),
   despliega el bundle, sube la muestra al volume y lanza el job:

   ```bash
   SAMPLE_ID=$(make dab-sample SOURCE=fixtures)
   make dab-expected SAMPLE_ID="$SAMPLE_ID"
   make dab-validate TARGET=free
   make dab-deploy TARGET=free
   make dab-upload TARGET=free SAMPLE_ID="$SAMPLE_ID"
   make dab-run TARGET=free SAMPLE_ID="$SAMPLE_ID"
   make dab-parity TARGET=free SAMPLE_ID="$SAMPLE_ID"
   ```

4. Para lanzarlo desde GitHub Actions (`.github/workflows/databricks.yml`, solo manual `workflow_dispatch`), crea un
   PAT de 90 días en *Settings → Developer → Access tokens* y configúralo en el entorno `databricks` del repositorio:

   ```bash
   gh api -X PUT repos/jaisato/streamhouse/environments/databricks
   gh secret set DATABRICKS_HOST --env databricks --body https://<tu-workspace>
   gh secret set DATABRICKS_TOKEN --env databricks
   gh workflow run databricks.yml -f sample_id="$SAMPLE_ID"
   ```

5. Limpieza opcional en la cuenta de Databricks: `make dab-destroy TARGET=free`.

## Tabla de paridad

La tabla entre marcadores la genera `streamhouse parity report`. El resultado actual corresponde a la verificación
extremo a extremo en local (`spark-4.1.4+duckdb-1.5.6` frente a `streamhouse-dbx` sobre `spark_catalog` con las
fixtures deterministas, medido el 2026-11-20: exportación `0,50 s`, `expected.json` `25,97 s`, `load` `7,45 s`,
`aggregate` `6,25 s`, `parity` `4,32 s`). Al ejecutar `make dab-parity TARGET=free SAMPLE_ID=...` en la cuenta de
Databricks Free Edition del propietario, este bloque se sustituye automáticamente con el resultado del SQL warehouse y
del entorno serverless de Databricks.

<!-- parity:start -->

- **Muestra**: `fixtures-20261101-06d307bf` (`fixtures`, `2026-11-01T00:00:00Z` → `2026-11-04T00:00:00Z`)
- **Manifiesto (SHA-256)**: `9857f6afb7d8e881`
- **Esperado**: `spark-4.1.4+duckdb-1.5.6`
- **Real**: `spark-4.1.4`
- **Resultado**: OK (paridad exacta dentro de tolerancia)

| Tabla | Filas | Métricas comprobadas | Estado |
| --- | ---: | ---: | --- |
| `charging_sessions` | 29 | 18 | `ok` |
| `cp_metrics_1m` | 179 | 12 | `ok` |
| `dim_charge_point` | 50 | 4 | `ok` |
| `dim_date` | 4 | 4 | `ok` |
| `dim_driver` | 27 | 4 | `ok` |
| `dim_site` | 13 | 4 | `ok` |
| `dim_tariff` | 4 | 4 | `ok` |
| `dim_time` | 1441 | 4 | `ok` |
| `fact_charging_session` | 29 | 15 | `ok` |
| `fact_meter_reading_1min` | 179 | 12 | `ok` |
| `site_power_15m` | 95 | 11 | `ok` |

<!-- parity:end -->

## Tolerancias y reglas de comparación

Cada una de las once tablas (los tres agregados Delta y los ocho marts Gold) se define una sola vez en
`streamhouse.parity.metrics.METRIC_SPECS` y se traduce a SQL de DuckDB y de Spark (`render_sql`):

- **Exactas**: recuento de filas (`rows`), recuento por día (`by_day`), claves distintas (`distinct_keys`), `min`/`max`
  de la clave suplente (prueba que el `md5` de `streamhouse.surrogate_key` coincide entre dialectos), sumas de enteros y
  decimales (normalizados a cadena decimal canónica sin ceros finales), recuento de indicadores booleanos
  (`is_complete`) e instantes `min`/`max` en ISO-8601 UTC (`Z`).
- **Coma flotante (`DOUBLE`)**: `math.isclose(..., rel_tol=1e-9, abs_tol=1e-9)` para absorber diferencias de orden de
  suma entre motores (`avg_power_w`, `max_power_w`, `duration_min`).
- **Nulos y ausencias**: `None` frente a `0` es siempre `diff` (nunca se rellenan nulos); una tabla, métrica o día
  ausente en cualquiera de los dos lados es `missing`.
- **Sin columnas no deterministas**: `updated_at` no aparece en `METRIC_SPECS` (comprobado por test).

## Diferencias conocidas entre motores

- **Versión de Spark**: en local corre Spark 4.1.4; el entorno serverless 6 de Databricks usa Spark 4.2 / Databricks
  Connect 19. Las funciones puras de `streaming/aggregations/` no dependen de `delta-spark` ni de APIs internas de JVM.
- **Zona horaria al recolectar `TIMESTAMP`**: tanto `expected.py` como `jobs.py` fijan `spark.sql.session.timeZone=UTC`
  antes de leer; al recolectar `TIMESTAMP` desde PySpark a Python (que los convierte a `datetime` ingenuo en la zona
  local del proceso), `_collect_spark` aplica `.astimezone(UTC)` antes de normalizar a ISO UTC.
- **Precisión de `SUM(DECIMAL(12,3))`**: DuckDB devuelve `DECIMAL(38,3)` y Spark `DECIMAL(22,3)`. La normalización
  canónica a cadena decimal sin notación científica ni ceros sobrantes garantiza comparación exacta.
- **Propiedades Delta en Unity Catalog**: `load` y `aggregate` escriben con `COMPAT_PROPERTIES`
  (`delta.enableDeletionVectors=false`, `delta.columnMapping.mode=none`, `delta.checkpointPolicy=classic`,
  `delta.enableInCommitTimestamps=false`). Los marts de `gold` se materializan como tablas gestionadas de UC con sus
  valores por defecto porque ningún lector DuckDB los lee en Databricks.
- **Dependencias fuera de `uv.lock`**: `dbt-databricks==1.13.0` exige `pydantic<2.13.0` mientras el proyecto usa
  `pydantic>=2.14`, y `databricks-connect` restringe `pyarrow<25`. Por eso `dbt-databricks` vive únicamente en el
  entorno serverless `dbt` de `databricks/databricks.yml`, y el CLI se instala como binario verificado por SHA-256.

## Cuotas y coste

Databricks Free Edition cuesta **0 €/mes**: ofrece cómputo serverless, un SQL warehouse 2X-Small con parada automática
y hasta 5 tareas concurrentes por cuenta, sujetos a una cuota diaria que detiene el cómputo si se agota. El bundle
ejecuta sus cuatro tareas en serie (`load` → `aggregate` → `gold` → `parity`), con muestras acotadas a 200 MiB y
`max_retries: 0`.

## Solución de problemas

- **Cuota diaria agotada en Free Edition**: espera al reinicio diario de la cuota y relanza `make dab-run` (las tablas
  se reemplazan enteras con `createOrReplace`, así que repetir el job es idempotente).
- **PAT caducado (`403` / `401`)**: genera un nuevo token de 90 días en *Settings → Developer → Access tokens* y
  actualiza el secreto `DATABRICKS_TOKEN` del entorno `databricks` (`gh secret set DATABRICKS_TOKEN --env databricks`).
- **SQL warehouse parado o con otro nombre**: en Free Edition el warehouse arranca bajo demanda al llegar `dbt_task`;
  si el nombre en tu cuenta no es `Serverless Starter Warehouse`, pasa `--var warehouse_name="<nombre>"` a `bundle
  validate`/`deploy`.
- **Fallo al instalar el wheel en el entorno `spark`**: comprueba que `uv build --wheel --out-dir databricks/dist`
  genera un único `.whl` limpio y que no quedan ruedas antiguas en `databricks/dist/`.
- **Código de salida `3` en `parity` (`manifest_sha256` distinto)**: el `expected.json` del volume pertenece a otra
  exportación. Vuelve a ejecutar `make dab-expected SAMPLE_ID=<id>` y `make dab-upload SAMPLE_ID=<id>`.
