# Observabilidad: logs, métricas, alertas y página Salud

La plataforma se vigila sin abrir contenedores y sin añadir procesos nuevos (un servidor de Prometheus no cabe en el
presupuesto de memoria de `v0.1.0`):

- **Un formato de log común** (una línea JSON con cinco claves fijas) en todos los procesos propios: CLI, productor,
  trabajos de arranque, driver y demonios JVM de Spark, ejecutores, API, cuadro de mando y contenedores de tarea de
  Airflow.
- **`GET /metrics` en el driver y en la API**, ambos autenticados con sus propios tokens y legibles desde el host sin
  exponer credenciales en la línea de órdenes.
- **Una sola fuente por servicio** para vigilar: el DAG `streaming_health` y la página Salud del cuadro de mando leen
  únicamente `GET /health` del driver (ampliado con edades monótonas, estado de operadores, retraso de Kafka por topic,
  montón de la JVM y `last_by_op`) y `GET /ready` + `GET /metrics` de la API, mediante un analizador del formato de
  texto de Prometheus escrito con la biblioteca estándar (`streamhouse.observability.exposition`).
- **Reglas de alerta puras y compartidas** (`streamhouse.orchestration.alerts`), con los mismos umbrales en Airflow y en
  el cuadro de mando (`x-alert-thresholds` en `compose.yaml`), y entrega opcional por **webhook HTTPS firmado con
  HMAC-SHA256**.

Por qué está montado así y qué alternativas se descartaron: [ADR-0016](adr/0016-observabilidad-y-memoria-del-worker.md).
Qué hacer cuando salta cada alerta: [runbook.md](runbook.md#salud).

## Logs estructurados

Toda línea emitida por un proceso propio en modo JSON (el valor por defecto, `STREAMHOUSE_LOG_JSON=true`) lleva **cinco
claves fijas**:

| Clave | Contenido |
|---|---|
| `timestamp` | Instante UTC en ISO 8601 acabado en `Z` (p. ej. `2026-11-14T21:07:29.123456Z` en Python, `.SSS'Z'` en la JVM) |
| `level` | Nivel en minúsculas con los nombres de Python: `debug`, `info`, `warning`, `error` o `critical` |
| `service` | Nombre del proceso o servicio, impuesto desde `STREAMHOUSE_SERVICE` (`Settings.service`, patrón `^[a-z0-9][a-z0-9-]{0,62}$`) |
| `logger` | Nombre del logger (`streamhouse.streaming.driver`, `org.apache.spark.deploy.worker.Worker`, `streamlit…`) |
| `event` | Nombre corto del evento en `structlog` (`api_request`, `query_progress`) o mensaje formateado en `logging` y en la JVM |

Según el origen y el evento aparecen claves adicionales acotadas:

- `exception`: traza formateada cuando se registra una excepción (`exc_info`).
- `thread`: nombre del hilo en las líneas de la JVM de Spark.
- `request_id`, `method`, `path`, `status`, `duration_ms`, `key_id`: en `api_request` ([api.md](api.md#logs)). En un
  401 de una ruta autenticada con clave de API se añaden `auth` (`missing`, `malformed`, `unknown`, `bad_secret`,
  `revoked` o `expired`) y, cuando el valor recibido tenía la forma `shk_<16 hex>_<secreto>`, `presented_key_id` (solo
  los 16 hexadecimales públicos, nunca el secreto).
- `dependency`: nombre de la dependencia esperada (`Spark`, `Kafka` o `S3`) en `startup_retry` y
  `startup_failure_detail` del driver, para no chocar con `service`.

### Valor de `service` y configuración por proceso

- **Procesos Python del paquete** (`cli.py`): `configure_logging` instala un único manejador sobre `stdout` que une
  `structlog`, el `logging` estándar y los avisos de Python (`logging.captureWarnings(True)`). Un procesador impone
  `service` (incluso a registros emitidos desde hilos sin contexto o bibliotecas terceras) y `scrub_url_credentials`
  elimina cualquier `usuario:contraseña@` de todos los valores de texto, trazas incluidas (`streamhouse.error_text`).
  En el host, sin `STREAMHOUSE_SERVICE`, `service` vale `cli`; en `compose.yaml` cada servicio fija su nombre:
  `topics-init`, `producer`, `streaming`, `api-migrate`, `api` y `dashboard`; y `StreamhouseDockerOperator` fija
  `STREAMHOUSE_SERVICE=airflow-task` en cada contenedor efímero de tarea (`dbt_build`, `validate_layers`,
  `art10_report`, `reconcile_run`, `sweep`, `app_image_version`). Los trabajos puntuales de CLI (`topics-init`,
  `api-migrate` y órdenes a mano en el host) escriben además su línea final de resumen humano (`typer.echo`) al acabar.
- **JVM de Spark** (`spark-master`, `spark-worker`, la JVM del driver en `streaming` y los ejecutores): la imagen
  `streamhouse-spark` hornea `/opt/spark/conf/log4j2.properties` y `/opt/spark/conf/streamhouse-log.json` sobre el
  `JsonTemplateLayout` que ya trae Spark 4.1.4 (`log4j-layout-template-json`), con la raíz en `warn` y
  `"service": "${env:STREAMHOUSE_SERVICE:-spark}"`. No usa la plantilla nativa de Spark (`SparkLayout.json`), porque esa
  escribe `ts`, `msg` y `context` en lugar de las cinco claves del proyecto. Los logs de `spark-master`, `spark-worker`
  y el driver salen en `docker compose logs`; los de los **ejecutores**, en ficheros `/opt/spark/work/app-*/*/stderr`
  dentro del volumen `spark-work` de `spark-worker` (en el mismo JSON; su rotación queda para la PR 18). Fuera de
  Log4j2, solo aparecen tres avisos puntuales de arranque: la línea de OpenJDK 21 al activar `jdk.incubator.vector`,
  las tres líneas `SLF4J: … StaticLoggerBinder` en `stderr` al inicializar Hadoop/S3A en el driver o el ejecutor y la
  cabecera de dos líneas `Spark Executor Command:` que `ExecutorRunner` escribe al abrir el `stderr` de cada ejecutor.
- **Cuadro de mando en Streamlit** (`dashboard`): `streamhouse dashboard serve` valida los ajustes y cede el proceso
  (`os.execv`) a `python -m streamhouse.dashboard.launch run …`. El lanzador llama a `configure_logging`, envuelve
  `streamlit.logger.setup_formatter` para que cada logger interno de Streamlit suelte su `StreamHandler` propio y
  propague al raíz, y sustituye la impresión de bienvenida por un evento `dashboard_listening`, sin tocar el control de
  flujo (`st.stop()`, `st.rerun()`).

### Quién conserva su formato nativo

Los servicios de infraestructura de terceros mantienen su registro original:

- **Kafka** (`kafka`), **SeaweedFS** (`objectstore`), **Postgres** (`postgres`), **`docker-socket-proxy`** y
  **`kafka-ui`**. Ten presente que el propio registro de SeaweedFS escribe las rutas que limpia en el bucket de
  exportaciones, que contienen el seudónimo del titular ([api.md](api.md#logs)).
- **Los componentes de Airflow** (`airflow-init`, `airflow-apiserver`, `airflow-scheduler` y `airflow-dag-processor`):
  escriben con el formato propio de Airflow, y sus tareas Python (`streaming_health`, `streaming_backfill`,
  `lakehouse_compaction_hourly`, `lakehouse_maintenance_daily` y `lakehouse_vacuum_weekly`) registran en el volumen
  `airflow-logs` de cada ejecución. Las tareas que lanzan un contenedor con `StreamhouseDockerOperator` sí emiten el
  JSON de cinco claves con `service="airflow-task"`.

## Higiene de relojes

El reloj de pared de una máquina virtual o de WSL 2 puede dar saltos de varios segundos en cualquier sentido (en el día
simulado saltó hasta −9,1 s hacia atrás y +13,1 s hacia delante; [performance.md](performance.md#el-reloj)). Por eso
cada magnitud usa el reloj que corresponde a su naturaleza:

| Medida | Reloj | Por qué |
|---|---|---|
| `age_s`, `last_input_age_s` y la ventana `healthy` de cada query en el driver | Monótono (`time.monotonic`) | Un salto atrás o adelante del reloj del anfitrión no vuelve negativa la edad ni marca como caída una query sana |
| Duración de las operaciones de mantenimiento (`duration_ms`) y esperas de `SESSIONS_MERGE_LOCK` | Monótono (`time.monotonic`) | Cronometradas dentro del mismo proceso del driver |
| Duración de petición HTTP, de `AuditLog.append` y de espera del cerrojo de auditoría en la API | Monótono (`time.perf_counter`) | Latencias de milisegundos dentro del proceso de `api` |
| Caché de la cola de exportaciones (15 s) y refresco del ancla y del bucket de exportaciones en segundo plano (300 s) en la API | Monótono (`time.monotonic`) | Intervalos internos de refresco inmunes a cambios de hora |
| Edad de la exportación pendiente más antigua y edad del ancla de auditoría | Pared UTC (`Clock.now()`) | Comparan con marcas guardadas fuera del proceso (`created_at` en Postgres y `written_at` en S3), sobre umbrales de 30 min y 2 h |
| `batch_duration_ms` (`streamhouse_query_batch_duration_seconds`) y latencia de extremo a extremo | Pared (de Spark / entre procesos) | Los calcula Spark o restan marcas de dos procesos; en rendimiento se comparan medianas |
| `at` en `/health` y «Último progreso (UTC)» en la página Salud | Pared UTC | Es una marca horaria para leer, no un intervalo |

## Métricas Prometheus (`/metrics`)

Ninguno de los dos endpoints es público ni admite credenciales en la query string; ambos exigen `Authorization: Bearer`
comparado en tiempo constante y devuelven el formato de texto de Prometheus (`version=0.0.4`).

### Cómo leerlas desde el host sin exponer el token

- **Driver de streaming** (`127.0.0.1:8090` en local con `compose.override.yaml`):

  ```bash
  make streaming-metrics   # ejecuta: uv run streamhouse streaming control metrics
  ```

  La CLI lee `STREAMHOUSE_STREAMING_CONTROL_TOKEN` desde `.env` sin pasarlo por `argv`. En `GET /metrics` valen tanto
  el token completo como el de solo lectura (`STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`), y la ruta responde **200**
  con las familias disponibles incluso mientras `/health` responde **503** (durante el arranque o con una query caída).

- **API de portabilidad** (`127.0.0.1:8000` en local):

  ```bash
  TOKEN="$(awk -F= '$1=="STREAMHOUSE_API_METRICS_TOKEN"{print $2}' .env)"
  curl -sS -H @- http://127.0.0.1:8000/metrics <<< "Authorization: Bearer $TOKEN"
  ```

  `curl -H @-` lee la cabecera por su entrada estándar, de modo que el secreto nunca aparece en `ps`
  (`/proc/<pid>/cmdline`).
  `GET /metrics` usa su propio token (`STREAMHOUSE_API_METRICS_TOKEN`, generado por `make env` y compartido solo con
  `api`, `dashboard` y `airflow-scheduler`), no pasa por la tabla de claves de API ni por su limitador de peticiones y
  queda fuera de `/openapi.json`. Si `STREAMHOUSE_API_METRICS_TOKEN` está vacío o sin definir en `api`, `/metrics`
  responde **404** como cualquier ruta inexistente; con el token ausente o incorrecto en la petición, **401**.

### Catálogo de métricas del driver

Servidas por `streamhouse.streaming.metrics.driver_families` con el renderizador de la biblioteca estándar (la imagen de
Spark no añade dependencias). Cuando una cifra es `None` (por ejemplo, una query que aún no ha completado su primer
lote, una query sin operadores de estado o una JVM que no contesta por Py4J), su muestra no se emite, y una familia sin
muestras se omite:

| Familia | Tipo | Etiquetas | Fuente y significado | Reloj |
|---|---|---|---|---|
| `streamhouse_query_up` | `gauge` | `query` | `1` si el handle de la query está activo, `0` si no | — |
| `streamhouse_query_healthy` | `gauge` | `query` | `1` si progresó dentro de su ventana de salud, `0` si no | `monotonic` |
| `streamhouse_query_last_progress_age_seconds` | `gauge` | `query` | Segundos desde el último evento de progreso o de inactividad (`age_s`) | `monotonic` |
| `streamhouse_query_last_input_age_seconds` | `gauge` | `query` | Segundos desde el último lote con `numInputRows > 0`, o desde el arranque de la query hasta el primero (`last_input_age_s`) | `monotonic` |
| `streamhouse_query_batch_duration_seconds` | `gauge` | `query` | `batchDuration` del último micro-lote informado, en segundos | pared (Spark) |
| `streamhouse_query_input_rows` | `gauge` | `query` | `numInputRows` del último micro-lote informado | — |
| `streamhouse_query_state_memory_bytes` | `gauge` | `query` | Suma de `stateOperators[].memoryUsedBytes` (`silver`, `cp_metrics_1m`, `site_power_15m`) | — |
| `streamhouse_query_state_rows` | `gauge` | `query` | Suma de `stateOperators[].numRowsTotal` en las tres queries con estado | — |
| `streamhouse_query_rows_dropped_by_watermark_total` | `counter` | `query` | Suma acumulada de `numRowsDroppedByWatermark` desde el arranque del driver | — |
| `streamhouse_kafka_offsets_behind` | `gauge` | `topic` | Suma por partición de `latestOffset − endOffset` en el último progreso de `bronze` (los cinco topics de entrada) | — |
| `streamhouse_maintenance_running` | `gauge` | `op` | `1` en la operación en curso y `0` en las otras (`optimize`, `vacuum`, `retention`, `backfill`, `compact`) | — |
| `streamhouse_maintenance_last_duration_seconds` | `gauge` | `op` | Duración en segundos de la última ejecución terminada de cada `op` en `maintenance.last_by_op` | `monotonic` |
| `streamhouse_maintenance_last_failed` | `gauge` | `op` | `1` si la última ejecución de `op` en `last_by_op` dejó `error`, `0` si terminó bien | — |
| `streamhouse_driver_heartbeat_withheld_total` | `counter` | — | Pulsos de `/tmp/heartbeat` retenidos desde el arranque por alguna query fuera de ventana | — |
| `streamhouse_sessions_merge_lock_waits_total` | `counter` | — | `MERGE` de `charging_sessions` que esperaron ≥ 1 s al candado `SESSIONS_MERGE_LOCK` | `monotonic` |
| `streamhouse_driver_jvm_heap_used_bytes` | `gauge` | — | `totalMemory() − freeMemory()` de `Runtime.getRuntime()` del driver (también en `/health.driver`) | — |
| `streamhouse_driver_jvm_heap_max_bytes` | `gauge` | — | `maxMemory()` de `Runtime.getRuntime()` del driver | — |

### Catálogo de métricas de la API

Servidas por `streamhouse.api.metrics.ApiMetrics` sobre `prometheus-client` con un `CollectorRegistry` aislado por
instancia de aplicación y sin sufijos `_created`. Todas las etiquetas pertenecen a conjuntos cerrados (nunca entra un
titular, un `key_id`, un `export_id`, una query string ni una ruta literal sin casar):

| Familia | Tipo | Etiquetas | Fuente y significado | Reloj |
|---|---|---|---|---|
| `streamhouse_api_requests_total` | `counter` | `method`, `route`, `status` | Peticiones servidas (`method` ∈ 7 verbos HTTP u `other`; `route` = plantilla FastAPI o `unmatched`) | — |
| `streamhouse_api_request_duration_seconds` | `histogram` | `route` | Duración HTTP por plantilla de ruta (cubos: `0.005` … `10` s) | `perf_counter` |
| `streamhouse_api_errors_total` | `counter` | `code` | Respuestas de error JSON por código estable de `KNOWN_ERROR_CODES` u `other` | — |
| `streamhouse_api_auth_failures_total` | `counter` | `reason` | Rechazos 401 en rutas con clave de API: `missing`, `malformed`, `unknown`, `bad_secret`, `revoked`, `expired` | — |
| `streamhouse_api_audit_append_seconds` | `histogram` | — | Duración total de `AuditLog.append` (cubos: `0.001` … `5` s) | `perf_counter` |
| `streamhouse_api_audit_lock_wait_seconds` | `histogram` | — | Tiempo invertido esperando el bloqueo consultivo de `audit_log` (plazo de 5 s; mismos cubos) | `perf_counter` |
| `streamhouse_api_audit_verifications_total` | `counter` | `result` | Resultado de `POST /admin/audit/verify`: `ok`, `broken`, `anchor_mismatch`, `anchor_unreadable`, `anchor_unconsulted` | — |
| `streamhouse_api_duckdb_slots` | `gauge` | `pool` | Huecos configurados en cada `DuckPool` (`queries` y `exports`) | — |
| `streamhouse_api_duckdb_slots_in_use` | `gauge` | `pool` | Huecos ocupados en el instante de la lectura (`queries` y `exports`) | — |
| `streamhouse_api_duckdb_busy_total` | `counter` | `pool` | Peticiones rechazadas tras agotar la espera de hueco (`PoolBusy`) | — |
| `streamhouse_api_arrow_allocated_bytes` | `gauge` | — | Bytes asignados en `pyarrow.default_memory_pool().bytes_allocated()` | — |
| `streamhouse_api_export_jobs` | `gauge` | `status` | Trabajos en `export_jobs` con estado `pending` o `running` (caché de 15 s) | `monotonic` (caché) |
| `streamhouse_api_export_oldest_pending_age_seconds` | `gauge` | — | Antigüedad de la exportación `pending` más antigua (`0` si no hay ninguna; caché de 15 s) | pared (`created_at`) |
| `streamhouse_api_export_worker_up` | `gauge` | — | `1` si el hilo `ExportWorker` está vivo y `0` si murió (ausente si el trabajador está deshabilitado) | — |
| `streamhouse_api_audit_anchor_readable` | `gauge` | — | `1` si el almacén del ancla contestó con un ancla válida o vacía, `0` si falló o es ilegible (`AnchorWatch`, hilo cada 300 s) | `monotonic` (refresco) |
| `streamhouse_api_audit_anchor_age_seconds` | `gauge` | — | Segundos desde `written_at` del ancla más reciente (ausente hasta que exista un ancla legible) | pared (`written_at`) |
| `streamhouse_api_export_bucket_bytes` | `gauge` | — | Suma de bytes de los objetos en el bucket de exportaciones mediante `ListObjectsV2` paginado (`ExportBucketWatch`, hilo cada 300 s; ausente antes del primer refresco o si el almacén falla) | `monotonic` (refresco) |
| `process_resident_memory_bytes`, `process_virtual_memory_bytes`, `process_cpu_seconds_total`, `process_open_fds`, `process_max_fds`, `process_start_time_seconds` | `gauge` / `counter` | — | `ProcessCollector` de `prometheus-client` sobre el propio proceso uvicorn (sin abrir conexiones a DuckDB) | SO (`/proc/self`) |

Cada colector externo va envuelto en `_SafeCollector`: si Postgres o PyArrow fallan durante un raspado, `api` registra
un aviso `api_metrics_source_failed` con el nombre de la fuente y el tipo de excepción, omite solo las familias de ese
colector y responde **200** con el resto. `AnchorWatch` y `ExportBucketWatch` refrescan sus lecturas de S3 en hilos
demonio como máximo cada 5 minutos para que una petición a `/metrics` nunca espere al almacén.

## Reglas de alerta y webhook firmado

### Reglas de alerta

`streamhouse.orchestration.alerts.evaluate` es una función pura de la biblioteca estándar que recibe una instantánea
(`Observation`) y los umbrales (`AlertThresholds`), y devuelve las alertas activas en orden determinista: primero las
`critical` y después las `warning`, desempatando por nombre de regla y etiquetas. Todos los resúmenes son plantillas
fijas en castellano con cifras o nombres saneados, nunca el texto de una excepción ni una URL:

| Regla | Gravedad | Etiquetas | Cuándo salta | Variable del umbral (por defecto) |
|---|---|---|---|---|
| `driver_unreachable` | `critical` | — | `GET /health` del driver no responde o devuelve algo distinto de 200/503 (inhibe las demás reglas del driver) | — |
| `query_unhealthy` | `critical` | `query`, y `maintenance` si hay una operación en curso | Una por cada query con `healthy: false` (o una sin `query` si un 503 viene vacío); si corre una operación, añade `maintenance=<op>` y «durante `<op>`» | — |
| `kafka_lag_high` | `warning` | `topic` | Un topic de `offsets_behind_by_topic` en `bronze` supera el umbral | `STREAMHOUSE_ALERTS_MAX_OFFSETS_BEHIND` (`100000`) |
| `ingest_idle` | `warning` | — | `last_input_age_s` (monótona) de `bronze` supera el umbral; si aún no llegó ningún lote con filas, cuenta desde el arranque de la query, así que un driver que nunca recibe nada también salta (`0` desactiva la regla) | `STREAMHOUSE_ALERTS_MAX_IDLE_S` (`1800`) |
| `maintenance_failed` | `warning` | `op` | `maintenance.last_by_op[op].error` no es nulo (persiste aunque otra operación corra después, hasta que `op` vuelva a acabar bien) | — |
| `disk_high` | `warning`, o `critical` por encima del 85 % | — | `host.disk.used_percent` de `/health` supera el umbral (`warning`) o el 85 %, el nivel al que `deploy.sh` y `backup.sh` se niegan a correr (`critical` aunque el umbral sea mayor, y el resumen lo dice). La medida es la de `df` sobre el sistema de ficheros de los volúmenes de Docker (en un servidor de un disco, el mismo que el de las copias); en local es el disco del desarrollador (`0` desactiva la regla) | `STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT` (`75`) |
| `backup_stale` | `warning` | — | Solo donde se vigilan copias (`host.backup` no es nulo: producción): la última copia nocturna completada tiene más edad que el umbral, o no se puede leer cuándo fue (`0` desactiva la regla) | `STREAMHOUSE_ALERTS_MAX_BACKUP_AGE_S` (`93600`, 26 h) |
| `api_not_ready` | `critical` | — | `GET /ready` de la API no responde o devuelve un estado distinto de 200 | `STREAMHOUSE_ALERTS_API_URL` (`http://api:8000`; vacía apaga toda la vigilancia de la API) |
| `api_metrics_unreadable` | `warning` | — | Hay `STREAMHOUSE_API_METRICS_TOKEN`, pero `GET /metrics` no devuelve 200 o su cuerpo no se puede analizar | — |
| `export_queue_stalled` | `warning` | `cause` (`wait` o `worker`) | `oldest_pending_age_seconds` supera el umbral (`cause=wait`), o `export_worker_up` vale `0` (`cause=worker`) | `STREAMHOUSE_ALERTS_MAX_EXPORT_WAIT_S` (`1800`) |
| `sweep_stale` | `warning` | — | `audit_anchor_age_seconds` supera el umbral (el barrido escribe el ancla en cada pasada horaria) | `STREAMHOUSE_ALERTS_MAX_ANCHOR_AGE_S` (`7200`) |
| `audit_anchor_unreadable` | `critical` | — | `streamhouse_api_audit_anchor_readable` vale `0` (el almacén del ancla no responde o el objeto es inválido) | — |
| `export_bucket_large` | `warning` | — | `streamhouse_api_export_bucket_bytes` supera el umbral | `STREAMHOUSE_ALERTS_MAX_EXPORT_BUCKET_BYTES` (`10737418240`, 10 GiB) |

`compose.yaml` declara los siete umbrales numéricos una sola vez en el ancla `x-alert-thresholds` y los inyecta tanto
en `airflow-scheduler` como en `dashboard`, para que el DAG y la página enseñen exactamente lo mismo.

### Evaluación en `streaming_health`

El DAG `streaming_health` corre cada 15 minutos fuera del pool `control_plane`, con dos tareas de solo lectura y una
hoja `EmptyOperator` (`health_ok`;
[orchestration.md](orchestration.md#streaming_health-las-reglas-de-alerta-y-el-webhook-firmado)):

1. **`check_health`** (`retries=2`, `retry_delay=2 min`, `execution_timeout=1 min`): recoge las señales y ejecuta
   `evaluate`. Si salta cualquier regla (también `warning`, como retraso o inactividad), falla con `AlertsRaised`. En
   el día simulado una pasada horaria retuvo como mucho 7 latidos seguidos (~60 s), menos que los 2 minutos entre
   reintentos (también a las `02:30` cuando arranca `lakehouse_maintenance_daily`), de modo que un bache pasajero se
   limpia en el reintento sin disparar avisos.
2. **`notify_if_unhealthy`** (`trigger_rule="one_failed"`, `retries=0`, `execution_timeout=1 min`): solo se ejecuta si
   `check_health` agotó sus tres intentos (~4 minutos desde el primer fallo). Vuelve a consultar y evaluar desde cero
   (una tarea fallida no deja XCom y la condición puede haber desaparecido): registra siempre `alerts_evaluated` con la
   lista vigente y, solo si sigue habiendo alertas y `STREAMHOUSE_ALERTS_WEBHOOK_URL` está configurada, entrega al
   webhook. Es sin estado: mientras la alerta dure se envía una vez por ejecución del DAG, sin mensaje de resolución.
3. **`health_ok`** (`EmptyOperator`, `trigger_rule="all_success"`, `retries=0`): hoja paralela a `notify_if_unhealthy`
   que pasa a `upstream_failed` si `check_health` cae, preservando el estado `failed` de la ejecución del DAG aunque la
   notificación tenga éxito.

### Cuerpo del webhook y verificación de la firma

Cuando `STREAMHOUSE_ALERTS_WEBHOOK_URL` está definida, `STREAMHOUSE_ALERTS_WEBHOOK_SECRET` es obligatoria (al menos 32
caracteres sin espacios alrededor). El cliente (`WebhookNotifier`) exige `https://` sin credenciales en la URL, no
sigue redirecciones (`streamhouse.http.send`), corta a los 10 s y nunca escribe la URL ni el secreto en un log ni en
`repr()`. En `v0.1.0` viene vacío por defecto.

Cada entrega es un `POST` con `Content-Type: application/json; charset=utf-8` y cuerpo compacto UTF-8:

```json
{
  "source": "streamhouse",
  "sent_at": "2026-11-14T22:00:00+00:00",
  "alerts": [
    {
      "rule": "driver_unreachable",
      "severity": "critical",
      "summary": "El plano de control del driver de streaming no responde.",
      "labels": {}
    }
  ]
}
```

Lleva dos cabeceras de autenticación:

- `X-Streamhouse-Timestamp`: segundos Unix en ASCII (`"1794693600"`).
- `X-Streamhouse-Signature`: `sha256=<hex>`, donde `<hex>` es el HMAC-SHA256 en hexadecimal minúsculas calculado con
  `STREAMHOUSE_ALERTS_WEBHOOK_SECRET` (UTF-8) sobre los bytes exactos `timestamp + "." + raw_body`.

Cómo verificar la entrega en un receptor en Python (biblioteca estándar, comparando en tiempo constante y acotando la
antigüedad de la marca para evitar reenvíos):

```python
import hashlib
import hmac
import time


def verify_streamhouse_webhook(
    secret: str,
    timestamp_header: str | None,
    signature_header: str | None,
    raw_body: bytes,
    *,
    max_skew_s: int = 300,
) -> bool:
    if not timestamp_header or not signature_header or not signature_header.startswith("sha256="):
        return False
    try:
        sent_ts = int(timestamp_header)
    except ValueError:
        return False
    if abs(int(time.time()) - sent_ts) > max_skew_s:
        return False
    expected = hmac.new(
        secret.encode("utf-8"),
        timestamp_header.encode("ascii") + b"." + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(signature_header.removeprefix("sha256="), expected)
```

## La página Salud (`/salud`)

La página **Salud** del [cuadro de mando](dashboard.md) presenta en vivo las mismas fuentes que vigila Airflow:

- **Plano de control**: estado global, tabla de las cinco queries (`Sana`, `Activa`, `Último progreso (UTC)`, `Edad del
  último progreso (s)` monótona, `Lote`, `Filas del lote`, `Duración del lote (ms)`, `Offsets por leer`, `Estado (MiB)`,
  `Filas de estado` y la frase conocida de `Estado`), operación de mantenimiento en curso, gráfico de barras del retraso
  de Kafka por topic y métrica `Heap del driver` (`usado / máximo GiB`).
- **API**: peticiones totales, porcentaje de respuestas `5xx` y latencia `p95 (ms)` interpolada desde los cubos de
  `streamhouse_api_request_duration_seconds` (acumulados desde el arranque de `api`), exportaciones pendientes, edad de
  la más antigua, edad del ancla de auditoría y tabla de rechazos `401` por causa.
- **Alertas**: resultado de `alerts.evaluate` con las etiquetas saneadas mediante patrones cerrados (`[a-z0-9_]{1,32}`,
  `[a-z_]{1,32}`, `[a-z0-9._-]{1,64}`), mostrando las `critical` en rojo, las `warning` en ámbar o «Sin alertas.».
- **Gold**: antigüedad del último cambio presente en `fact_charging_session` (fuera del fragmento vivo, caché de 5 min).

Los tres primeros bloques corren dentro de `@st.fragment(run_every=10)` con `st.cache_data(ttl=10)` compartida entre
todas las sesiones del navegador, y ningún fallo se guarda en caché: con las fuentes sanas el cuadro de mando hace como
mucho **3 peticiones HTTP cada 10 s** en total (18 por minuto: `GET /health` al driver con el token de solo lectura, y
`GET /ready` + `GET /metrics` a la API), sin tocar DuckDB.

## Lo verificado

Comprobado de extremo a extremo sobre un stack aislado con las tres imágenes (`streamhouse-app`, `streamhouse-spark` y
`streamhouse-airflow`), tras 40 minutos de carga a 500 ev/s y sembrar particiones antiguas
([performance.md](performance.md#esta-pr-frente-al-día-simulado)):

- **`/metrics` del driver y de la API:** `streamhouse streaming control metrics` devolvió las 17 familias válidas para
  `exposition.parse`, con los cinco topics en `streamhouse_kafka_offsets_behind`, `34,0 MiB` y `1 232 016` filas de
  estado en `silver`, `94 740` filas descartadas por marca de agua y el montón JVM (`440,1 MiB / 1 572,9 MiB`). En
  `api`, `GET /metrics` respondió **200** con `STREAMHOUSE_API_METRICS_TOKEN` y **401** sin él, permaneció ausente de
  `/openapi.json` y midió `streamhouse_api_audit_lock_wait_seconds` p95 = **2,2 ms** (`1 600` anexos),
  `duckdb_busy_total` = `0`, `export_worker_up` = `1`, `audit_anchor_readable` = `1` y `416,8 MiB` residentes en
  uvicorn.
- **Token de solo lectura y logs JSON:** desde `dashboard`, `ControlClient.read_only_from_env().metrics()` devolvió la
  exposición completa (200) y `.optimize()` recibió **403**. Todas las líneas de `api` (1 954) y `dashboard` (4) fueron
  JSON de cinco claves con `service="api"` y `service="dashboard"`, y todas las líneas emitidas por Log4j2 en
  `streaming` (2 986), `spark-master`, `spark-worker` y el `stderr` de los ejecutores resolvieron `STREAMHOUSE_SERVICE`
  sin dejar `${env:…}` literal.
- **DAG `streaming_health` y webhook firmado:** con el stack sano, `check_health` acabó en `success` (170 ms) y
  `notify_if_unhealthy` quedó `skipped`. Con `streaming` detenido, `check_health` agotó sus dos reintentos a 2 minutos y
  pasó a `failed`, y `notify_if_unhealthy` terminó en `success` (1,9 s) registrando `alerts_evaluated count=1
  alerts=['driver_unreachable']`, con `airflow-scheduler` en **378,6 MiB / 1 GiB** (37 %). Entregando contra el receptor
  de prueba con secreto montado (`0600`), el receptor validó el HMAC-SHA256 (`{"signature_ok": true, "rules":
  ["driver_unreachable"]}`).
- **Página Salud (`AppTest` contra el stack real):** con el stack sano renderizó sin excepciones las cinco queries con
  `healthy=True`, los cinco topics de Kafka, `Heap del driver` (`0,32 / 1,46 GiB`), el resumen de la API (`1 975`
  peticiones, `0,00 %` 5xx, `97,1 ms` p95) y «Sin alertas.»; con `streaming` parado mostró la alerta crítica
  `driver_unreachable`. El contenedor `dashboard` consumió **61,4–63,5 MiB / 768 MiB** (~8 %) en reposo y 247,9 MiB de
  RSS tras 20 ejecuciones seguidas de `AppTest`.
