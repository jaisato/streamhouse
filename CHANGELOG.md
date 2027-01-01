# Changelog

Los cambios relevantes de este proyecto se documentan aquí. El formato sigue
[Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el proyecto usa
[versionado semántico](https://semver.org/lang/es/).

## [Unreleased]

Fase 6 (Databricks y cierre): portabilidad verificada de los agregados PySpark y los modelos dbt sobre Databricks Free
Edition (Unity Catalog), comprobación automática de documentación y trazabilidad en CI (`make docs-check`), `README.md`
de cartera con cifras trazables, proyección de costes a ×10 y guion de demostración.

### Cambiado

- **FastAPI 0.165.2, alineado con Apache Airflow 3.4.1** (`pyproject.toml`, `uv.lock`, `README.md` y
  [ADR-0011](docs/adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md)): el extra `serving` pasa de FastAPI
  `0.162.0` a `0.165.2`, la versión que resuelven las constraints oficiales de Airflow 3.4.1, para que
  `uv sync --locked --all-extras --group airflow` instale la API y Airflow juntos. Starlette sigue en `1.11.2`,
  Pydantic en `2.14.2` y uvicorn en `0.54.0`.

### Añadido

- **Documentación de cierre, trazabilidad automática y proyección de costes** (`scripts/check_docs.py`,
  `tests/unit/test_check_docs.py`, `README.md`, [docs/costs.md](docs/costs.md),
  [docs/video-script.md](docs/video-script.md), [docs/architecture.md](docs/architecture.md),
  [docs/performance.md](docs/performance.md#tiempos-del-ci) y
  [ADR-0020](docs/adr/0020-demo-publica-y-cifras-trazables.md)): comprobador `make docs-check` en `make repo-checks` y
  en el job `Repositorio` del CI que verifica enlaces relativos, anclas de GitHub, columna `Fuente` en cada fila de
  «Cifras medidas», ausencia de frases caducadas y posibles secretos en `< 1 s`; `README.md` reescrito con trazabilidad
  completa y los 20 ADR; desglose de coste real en `CX53` (`35,89 €/mes` sin IVA) y proyección razonada a `20 000 ev/s`
  (`275,31 €/mes` sin IVA en Hetzner); tiempos medidos del CI (`20 min 39 s` de mediana sobre 15 runs); y guion de vídeo
  de 3 min 30 s.
- **Paridad DuckDB–Databricks y bundle de Databricks Free Edition** (`src/streamhouse/streaming/batch.py`,
  `src/streamhouse/streaming/aggregations/session_rows.py`, `src/streamhouse/parity/`, `databricks/`,
  `scripts/install-databricks-cli.sh`, `.github/workflows/databricks.yml`, [docs/databricks.md](docs/databricks.md) y
  [ADR-0019](docs/adr/0019-databricks-free-edition-y-paridad.md)): extracción de `session_rows` sin imports de Delta y
  composición en batch (`aggregate_batch`) de los tres agregados; exportador determinista de muestras de Silver y
  referencia con manifiesto firmado por SHA-256 (`streamhouse parity sample`), oráculo local con Spark + dbt-duckdb
  (`streamhouse parity expected`), métricas por tabla en dos dialectos (`METRIC_SPECS` sobre las once tablas sin
  columnas no deterministas), comparador con tolerancia `1e-9` en dobles y exactitud en enteros/decimales/instantes UTC,
  punto de entrada serverless `streamhouse-dbx` (`probe`, `load`, `aggregate`, `parity`), soporte multi-target en `dbt/`
  despachando por `target.type`, instalador del Databricks CLI 1.24.0 verificado por SHA-256, objetivos `make dab-*` y
  workflow manual de despliegue del bundle.

## [0.1.0] - 2026-11-16

### Cambiado

- **Despliegue de producción por digest SHA-256, sesión desacoplada de SSH y reintentos del productor ante caídas breves
  del almacén S3** (`compose.prod.yaml`, `deploy/scripts/{lib,deploy,status,sync,remote}.sh`, `deploy/ssh/ssh-gate.sh`,
  `airflow/dags/streamhouse_common/operators.py`, `.github/workflows/{ci,integration}.yml` y
  `src/streamhouse/producer/manifest.py`; [ADR-0018](docs/adr/0018-release-por-etiqueta-y-despliegue-por-digest.md)):
  las doce unidades propias de `compose.prod.yaml` exigen `STREAMHOUSE_{APP,SPARK,AIRFLOW}_DIGEST` y `airflow-scheduler`
  inyecta `STREAMHOUSE_APP_IMAGE` como `repo@sha256:…` sin etiqueta, resolviéndolo `StreamhouseDockerOperator` también
  con `inspect_image` en el almacén `containerd` de Docker 29 sin intentar descargas; `ssh-gate.sh` exige
  `deploy/images.env` en cada `sync` (salida `2` si falta) y `lib.sh` lo valida sin `source` (salida `4` si no casa);
  `deploy.sh` se desacopla de la sesión SSH con `setsid --fork` escribiendo en
  `/opt/streamhouse/logs/deploy-<UTC>-<tag>.log` (conservando los 20 últimos); `ci.yml` e `integration.yml` añaden
  `workflow_call` para ejecutarse desde `release.yml` sin dispararse solos; y `s3_filesystem` sube a 10 intentos
  (`AwsStandardS3RetryStrategy`) mientras `ManifestWriter` reintenta cada parte del manifiesto con esperas
  `(5, 15, 30)` s ante `OSError`.
- **Imágenes fijadas por digest, versión y revisión horneadas, tareas Docker sin capacidades ni swap y rotación de logs
  de ejecutores** (`Dockerfile`, `docker/spark/Dockerfile`, `docker/airflow/Dockerfile`, `docker/versions.env`,
  `compose.yaml`, `.trivyignore.yaml` y `.github/dependabot.yml`;
  [ADR-0017](docs/adr/0017-infraestructura-de-produccion-en-un-servidor.md)): todas las imágenes base
  (`python:3.12-slim-bookworm`, `apache/spark:4.1.4-scala2.13-java21-ubuntu`, `apache/airflow:slim-3.3.2-python3.12` y
  `ghcr.io/astral-sh/uv:0.13.7`) y las de `compose.yaml` (`apache/kafka:4.4.0`, `chrislusf/seaweedfs:4.51`,
  `postgres:17-alpine`, `tecnativa/docker-socket-proxy:v0.5.0`, `ghcr.io/kafbat/kafka-ui:v1.5.0`) van fijadas por digest
  SHA-256, `ADD --checksum` verifica las constraints de Airflow en compilación, las tres imágenes propias graban
  `VERSION` y `REVISION` en etiquetas OCI (`org.opencontainers.image.*`) y la de la aplicación preinstala `delta` y
  `httpfs` de DuckDB en `/app/duckdb-extensions`, los contenedores `DockerOperator` de Airflow corren con
  `cap_drop=["ALL"]`, `security_opt=["no-new-privileges:true"]`, `memswap_limit = mem_limit` y `pids_limit=512`, Spark
  rota los logs de ejecutores (`20 MiB × 5`) y Dependabot agrupa en una sola PR mensual `uv` y `github-actions`.
- **Endurecimiento de la API, derrame y latido de exportaciones, firma con identidad de solo lectura, retención de
  Silver y DuckDB de producción** ([api.md](docs/api.md), [SECURITY.md](SECURITY.md),
  [performance.md](docs/performance.md)): `api` añade cuotas diarias de bytes y de trabajos de exportación por titular,
  un tope de 2 peticiones autenticadas en vuelo por clave, recuento por IP real tras Caddy (`forwarded_allow_ips`) de
  los rechazos `401` (`429 rate_limited`), `statement_timeout`, `lock_timeout` y keepalive TCP en Postgres, Swagger UI
  fijado en `5.34.1` con SRI y CSP propia, revisión Alembic `0003` (`heartbeat_at` en `export_jobs` y rol de servicio
  `streamhouse_app` sin DDL ni `TRUNCATE`), credenciales separadas `STREAMHOUSE_API_SIGNING_*` solo para firmar enlaces
  de `exports/`, derrame de DuckDB en `/var/tmp/streamhouse/export-spill`, `GET /public/quality/{latest,bias,docs}` de
  solo lectura sobre `s3://quality/`, retención configurable `STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS` (90 días por
  defecto), alerta `export_bucket_high` (`MAX_EXPORT_BUCKET_BYTES`) y perfil `prod` de dbt/DuckDB acotado a `768MB`,
  2 hilos y derrame en `/tmp/streamhouse_gold_spill`. El cuadro de mando añade directorio temporal en
  `/var/tmp/streamhouse/dashboard-spill` y `enableCORS=true` / `enableXsrfProtection=true` detrás del proxy.
- **Logs JSON de cinco claves en todos los procesos propios**
  ([observability.md](docs/observability.md#logs-estructurados)):
  los comandos Python (`api`, `streaming`, `producer`, `dashboard`, `topics-init`, `api-migrate` y los contenedores de
  tarea de Airflow, con `service=airflow-task`), la JVM de Spark (`spark-master`, `spark-worker`, el driver y el
  `stderr` de los ejecutores, con `JsonTemplateLayout` de Log4j2) y el proceso de Streamlit
  (`streamhouse.dashboard.launch`) emiten un objeto JSON por línea con `timestamp`, `level`, `service`, `logger` y
  `event`, limpian cualquier `usuario:contraseña@` en textos y trazas y fijan `service` desde `STREAMHOUSE_SERVICE` en
  `compose.yaml`. Kafka, SeaweedFS, Postgres y los procesos propios de Airflow conservan su registro nativo. Hay que
  reconstruir las tres imágenes (`make docker-build docker-build-spark docker-build-airflow`).
- **El `OPTIMIZE` nocturno acota lo que reescribe** ([streaming.md](docs/streaming.md#optimize),
  [ADR-0016](docs/adr/0016-observabilidad-y-memoria-del-worker.md)): en las cuatro tablas tipadas de Silver con
  `driver_pseudo_id` y en `charging_sessions` aplica Z-order solo a la partición de ayer
  (`<columna> >= DATE'<ayer>' AND <columna> < DATE'<hoy>'`) y compacta sin Z-order las anteriores (`< DATE'<ayer>'`)
  con los mismos umbrales de la compactación horaria (32 / 128 MiB), dejando intacta la de hoy (y `start_date` NULL en
  las sesiones) y tomando `SESSIONS_MERGE_LOCK` en `charging_sessions`. Una segunda pasada consecutiva no toca las
  particiones cerradas anteriores a ayer ni la de hoy. Hay que reconstruir la imagen de Spark
  (`make docker-build-spark`).
- **La página Salud del cuadro de mando se refresca sola cada 10 s**
  ([dashboard.md](docs/dashboard.md#las-seis-páginas), [observability.md](docs/observability.md#la-página-salud-salud))
  con `@st.fragment(run_every=10)` mientras la pestaña está abierta, sin recargar el resto de la aplicación, y añade el
  retraso de Kafka por topic, la memoria y las filas de estado de Silver y de los agregados, el montón JVM del driver,
  el resumen de las métricas de la API (`STREAMHOUSE_API_METRICS_TOKEN`, opcional) y las alertas activas evaluadas con
  las mismas reglas que Airflow. Hay que reconstruir la imagen de la aplicación (`make docker-build`).
- **Los textos de error del driver, del mantenimiento, del plano de control y de las comprobaciones salen de un solo
  módulo** (`streamhouse.error_text`): el tipo y la primera línea del error, sin el `usuario:contraseña@` de ninguna
  URL. Los del driver (`startup_retry`, `query_failed`, `query_stop_failed` y el error con el que no arranca) llevan
  ahora el tipo, y los del driver y del mantenimiento (también `query_terminated` y el `error` de una operación fallida
  en su registro, en `/health` y en el 500 del plano de control) llegan hasta 1 000 caracteres (antes, 500). De un
  `Py4JJavaError` se toma la línea del error de la JVM, con su causa: la primera solo nombra la llamada
  (`An error occurred while calling o2297451.count.`) y era todo lo que decía el 500 del backfill en el
  [día simulado](docs/performance.md#el-resultado-salida-1). `streamhouse ops smoke` y `streamhouse topics init` dan,
  del error de la dependencia, el tipo y la primera línea hasta 300 caracteres (antes, su texto entero en una línea), y
  los logs de la API y del cuadro de mando quitan del `message` más formas de lugar: rutas, IPv6 entre corchetes y los
  nombres de los servicios del stack ([api.md](docs/api.md#logs)). Hay que reconstruir las tres imágenes, que llevan
  el módulo: `make docker-build docker-build-spark docker-build-airflow`.
- **`startup_retry` y `startup_failure_detail` nombran la dependencia en `dependency`** (antes, `service`): quien filtre
  el log del driver por ese campo tiene que cambiar el filtro. Hay que reconstruir la imagen de Spark
  (`make docker-build-spark`).
- **`ControlClient` y `DemoApiClient` rechazan una URL que no es ASCII** al construirse, sin repetirla (urllib
  codificaría su host para el DNS), y `DemoApiClient` también una ruta que no lo es. El `ControlClient` tampoco repite
  ya una URL que no es `http://` ni `https://`, y su error de conexión la da sin credenciales. Hay que reconstruir las
  imágenes de la aplicación (el cuadro de mando) y de Airflow (sus tareas usan el `ControlClient`):
  `make docker-build docker-build-airflow`.
- **Silver y los agregados escriben un fichero por partición y commit.** `append_idempotent`, el `append` de cada
  tabla tipada de Silver, de la cuarentena, de `cp_metrics_1m` y de `site_power_15m`, escribe con la opción de escritor
  `optimizeWrite`: Delta reparte las filas por partición de la tabla antes de escribir, y cada commit deja un fichero
  por partición en vez de uno por cada una de las cuatro particiones de Spark (`shuffle_partitions`). Cuesta un barajado
  más por `append`. La opción no se guarda en la tabla, no escribe `metaData` ni cambia el protocolo (1, 2), y un lote
  repetido se sigue saltando (`txnAppId`/`txnVersion`). Bronze, el `MERGE` de sesiones y el backfill escriben como
  antes ([streaming.md](docs/streaming.md#una-sola-rama-de-bronze-a-las-tablas),
  [ADR-0015](docs/adr/0015-compactacion-horaria-de-las-particiones-recientes.md)). El driver va en la imagen de Spark:
  hay que reconstruirla (`make docker-build-spark`).
- **Un token mal formado del plano de control para el arranque.** `STREAMHOUSE_STREAMING_CONTROL_TOKEN` y el nuevo
  `STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN` tienen que ser ASCII imprimible, sin espacios ni saltos de línea
  alrededor, y se validan al cargar los ajustes: un token así (por ejemplo, con el salto de línea final de un fichero)
  ya no deja arrancar el driver ni usar `streamhouse streaming control` ni `streamhouse lakehouse show`, y el error
  nombra la variable sin enseñar el valor. Antes, uno con espacios o saltos de línea alrededor nunca casaba (el
  servidor recorta la cabecera) y el cliente se caía con una traza que lo enseñaba; uno con letras acentuadas (que
  caben en latin-1) sí funcionaba de punta a punta, y ahora tampoco deja arrancar el driver. Los hexadecimales que
  genera `make env` valen ([el token de solo lectura](docs/streaming.md#el-token-de-solo-lectura)). Hay que
  reconstruir también la imagen de Spark (`make docker-build-spark`): su driver es quien entiende el token de lectura.
- **Una URL de servicio con un puerto que no es numérico o está fuera de rango para el arranque**: en
  `STREAMHOUSE_S3_ENDPOINT` (y en las dos URL nuevas del cuadro de mando) da el error de formato de su variable; antes
  pasaba la validación.
- **`make env` genera también el token de solo lectura** del plano de control. Un `.env` anterior no lo lleva: compose
  lo pasa como opcional, y la página Salud del cuadro de mando dice «Plano de control sin configurar.» hasta que se
  añade (`openssl rand -hex 24`, [local-dev.md](docs/local-dev.md#cuadro-de-mando-perfil-serving)).
- **La imagen de la aplicación lleva el extra `dashboard`** (Streamlit) y ocupa 1,85 GB (1,70 sin él).
- **Las conexiones de DuckDB al almacén pasan de la API a `streamhouse.lakehouse.duck`** (`store_connections`,
  `HTTP_TIMEOUT_S`, `HTTP_RETRIES` y el patrón `NOT_FOUND` del «no existe» del almacén): el cuadro de mando monta su
  conexión con la misma función que la API sin cargar FastAPI, SQLAlchemy, Alembic ni boto3. Sin cambio de
  comportamiento en la API.
- **Una página trae como mucho 4 000 filas** (el máximo de `limit` era 10 000), y `STREAMHOUSE_API_MAX_PAGE_SIZE` no
  admite más de 4 999: por encima de 5 000 filas pedidas (la página y una más, para saber si hay otra), DuckDB ya no
  se queda solo con las de la página (Top-N) y ordena todas las del titular, así que la memoria de una consulta crecía
  con el titular y los de unas 250 000 lecturas o más recibían 503 `lakehouse_unavailable`.
- **El límite de memoria de `api` pasa de 1 024 a 1 536 MiB** (`compose.yaml`): el proceso lleva ahora dos
  instancias de DuckDB, la de las consultas y la del trabajador de exportaciones, cada una con su `memory_limit` de
  256MB, y un contenedor que ya había trabajado no cabía en 1 024 MiB con las dos a la vez.
- **El asignador de DuckDB devuelve lo que suelta.** `api` lleva `DUCKDB_JE_MALLOC_CONF=narenas:4` (cuatro arenas en vez
  de una por CPU de la máquina, que retienen menos en el pico), y cada instancia de DuckDB del servicio activa el hilo
  de purga de su jemalloc (`allocator_background_threads`), que la variable no arranca: tras una exportación de 300 000
  filas, el proceso se quedaba con 129 MiB más de memoria anónima, que no bajaron en 3 minutos, y ahora con 52, medidos
  los dos en el stack ([memoria](docs/api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)).
- **La API vuelve atrás sin bajar la base** ([runbook](docs/api.md#volver-a-una-imagen-anterior),
  [ADR-0011](docs/adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md)). Los cambios de esquema solo añaden, y
  las revisiones son cuatro cifras que se comparan como números. Con la base en una revisión posterior a la del
  código, `streamhouse api migrate` avisa, no la toca y termina con 0, y `/ready` la da por buena (`revision X ahead
  of code Y`). Una revisión que no tiene ningún código (no son cuatro cifras, o es `0000`) termina `api migrate` con
  una línea y salida 1, sin traza, y `/ready` la da por no reconocida. Entre revisiones contiguas no cambia lo que la
  cadena de auditoría hashea.
- **`audit verify` cuenta todas las roturas** ([Verificar la cadena](docs/api.md#verificar-la-cadena)). Ya no se
  detiene en la primera fila rota: sigue hasta el final, enlazando con el `row_hash` guardado de cada fila rota, y el
  resultado gana `breaks`, las comprobaciones que fallan: dos por fila e independientes, el enlace con la anterior y
  el hash propio (editar una fila suma 1; editar sus hashes, 2; borrar una fila o una racha seguida, 1).
  `first_broken_id` y `reason` describen la primera comprobación que falla, y `rows` las filas intactas antes de ella.
  La CLI (`… 2 breaks in all: …` y `--json`) y `POST /admin/audit/verify` muestran `breaks`; `docs/openapi.json`
  cambia con el modelo de la respuesta.
- **Mensajes de la CLI de la API**: si el bloqueo de la cadena de auditoría no llega en su plazo (`LockNotAvailable`),
  `keys create|revoke|demo` dicen `the audit chain is busy, try again in a moment: …` en vez de `the API database did
  not answer`; los comandos que no auditan dan `the API database failed: LockNotAvailable: …`. Durante
  `api migrate`, una tabla que no existe ya no recibe el consejo de ejecutar `streamhouse api migrate`.
- **`AuditLog.recent` pagina hacia atrás y filtra**: `before_id` da las filas anteriores a un `id` (la página siguiente,
  con el `id` más antiguo de la anterior), y `actor_key_id`, `holder` y `action` filtran por igualdad, todos a la vez.
  Sin ellos devuelve lo mismo que antes. `GET /admin/audit` los expone como parámetros, con los valores comprobados
  (16 hexadecimales para la clave, 64 para el titular, una acción del registro), y cualquier otro valor es 422.
- **El cursor de paginación queda atado a su vía** ([Paginación](docs/api.md#paginación)): las rutas del titular
  (`/me/…`) y cada concesión son recorridos aparte, y un cursor presentado en otra vía es 400 `invalid_cursor`. El
  formato pasa a la versión 2 (`"g"`: la concesión, o `null`), así que un cursor dado antes ya no vale y un recorrido
  a medias vuelve a empezar.
- **La auditoría de cada página dice qué entregó**: `data.read`, `sessions.read` y `grant.data.read` llevan, además de
  `type`, `format`, `freshness`, `rows` y `as_of`, las cotas efectivas `since` y `until` (en UTC, o nulas) y la clave
  de la primera y la última fila (`first_instant`, `first_id`, `last_instant` y `last_id`: `event_time` y `event_id`,
  o `started_at` y `session_id`; nulas si la página va vacía, y el instante nulo en una sesión sin `started_at`).
- **Lo que ejecuta cada revisión publicada, congelado** ([Migraciones](docs/api.md#migraciones)). El DDL solo de
  Postgres de la `0001` pasa a su propia función (`postgres_ddl_0001`, las mismas sentencias), y un test compara lo
  que cada revisión ejecuta en Postgres, tablas incluidas, con su instantánea en `tests/unit/api/revision_snapshots/`.
- Los workflows ya no se ejecutan al fusionar en `main`: el CI (`ci.yml`) corre solo en cada PR y la integración
  (`integration.yml`), solo a mano, para gastar menos minutos de Actions. La protección de `main` pasa a exigir la
  rama al día (`strict: true`), para que lo que se fusiona sea siempre lo que probó el CI de la PR.
- `api_probe_failed` lleva el tipo del error en `error` y su primera línea en `message`, como
  `api_lakehouse_unavailable`: sin lo que va entre comillas, sin URL, sin `host:puerto` y sin direcciones IPv4. Puede
  quedar una ruta o un nombre de host sin esas formas, y la traza de un error interno (500) lleva el texto completo;
  la salida de la CLI conserva las ubicaciones.
- **`is_complete` exige que haya llegado el evento de inicio**, en la API (`/me/sessions`) y en Gold
  (`fact_charging_session`). Antes bastaba con `started_at`, `ended_at` y `receipt_id`, pero el evento de fin trae una
  copia de la hora de inicio que rellena `started_at`: una sesión con el fin y el recibo y sin el inicio salía completa,
  con `pepper_version`, `id_tag_type` y `meter_start_wh` aún nulos, y un cliente que sincroniza no la volvía a leer.
  Ahora también exige `meter_start_wh`, que solo trae el inicio. Una sesión sin el inicio pasa a `is_complete` falso
  hasta que llegue.
- **`duration_min` de Gold lleva el test `non_negative`**, como las energías y los importes de `fact_charging_session`:
  una sesión que acabe antes de empezar ya no llega sin aviso a Gold, sino que hace fallar `dbt build` (en Airflow, la
  tarea `dbt_build` del DAG `silver_to_gold_dbt`, que dispara cada hora el asset `silver`); el hecho se escribe igual.
  El simulador no produce ninguna.

### Añadido

- **Flujo de publicación por etiqueta, construcción con procedencia SLSA y SBOM SPDX, verificación externa y caos del
  almacén** (`.github/workflows/release.yml`, `scripts/release.py`, `scripts/image.sh`, `scripts/local-release.sh`,
  `scripts/deploy_check.py`, `deploy/scripts/remote.sh`, `scripts/chaos.py --scenario store`,
  [docs/release.md](docs/release.md), [docs/deploy.md](docs/deploy.md), [SECURITY.md](SECURITY.md#release-y-despliegue),
  [CONTRIBUTING.md](CONTRIBUTING.md#versiones-y-releases) y
  [ADR-0018](docs/adr/0018-release-por-etiqueta-y-despliegue-por-digest.md)):
  - `release.yml` con modos `publish` (etiqueta `vMAJOR.MINOR.PATCH` perteneciente a `main`, ejecutando antes `ci.yml` e
    `integration.yml` sobre el commit etiquetado), `redeploy` (`workflow_dispatch` sobre una etiqueta ya publicada,
    resolviendo sus digests en GHCR para redesplegar o volver atrás sin recompilar) y `rehearsal` (`rehearsal=true` para
    validar compilación, arranque y Trivy en el runner calentando `:buildcache`), con un solo secreto (`DEPLOY_SSH_KEY`)
    en el environment `production`.
  - `scripts/release.py` (`make release-check`, `make release-notes`, `make release-prepare`) para validar coherencia de
    versión, extraer notas del `CHANGELOG.md`, preparar versiones sin mover dependencias en `uv.lock` y empaquetar tar
    deterministas con `deploy/images.env`; y `scripts/image.sh` (`make image-smoke`) con `moby/buildkit:v0.34.2` y
    `docker/buildkit-syft-scanner:1.12.1` fijados por digest y comprobación del manifiesto publicado frente a la imagen
    escaneada.
  - `scripts/deploy_check.py` (`make deploy-check` y `make deploy-check-e2e`) para comprobar desde fuera los cuatro
    nombres HTTPS, rutas internas ocultas (`/ready`, `/metrics`), solo lectura en `airflow.`, restricciones de `files.`,
    cabeceras HSTS/`nosniff`, certificados TLS y una exportación completa descargada por enlace firmado; y `make
    chaos-store` (`streamhouse-chaos-store`) para verificar cero pérdidas con una parada de 60 s de `objectstore`.
- **Infraestructura de producción en un servidor Hetzner, proxy Caddy, identidades S3 separadas, despliegue con vuelta
  atrás y copia nocturna verificada** (`compose.prod.yaml`, `deploy/`, `infra/terraform/`, `scripts/e2e_stack.py`,
  `scripts/history_seed.py`, [docs/architecture.md](docs/architecture.md), [docs/deploy.md](docs/deploy.md),
  [docs/runbook.md](docs/runbook.md#producción), [SECURITY.md](SECURITY.md#producción-fase-5) y
  [ADR-0017](docs/adr/0017-infraestructura-de-produccion-en-un-servidor.md)):
  - `compose.prod.yaml` sin puertos de servicios internos en el anfitrión, tres redes (`edge`, `streamhouse` con
    `internal: true` y `docker-api` con `internal: true`), Caddy (`caddy:2.11.9-alpine` fijado por digest) sirviendo los
    cuatro nombres (`streamhouse.`, `api.`, `airflow.`, `files.`) con HSTS, CSP por superficie, corte `403` de WebSocket
    de otro origen y `404` en `/metrics*` y `/ready`, seis identidades S3 de mínimo privilegio generadas al vuelo en
    SeaweedFS, memoria y `memswap_limit` iguales en los 14 servicios permanentes (`22 976 MiB` + `1 536 MiB` de tarea =
    `24 512 MiB <= 29 696 MiB` en `cx53`) y rotación local de logs (`driver: local`, `20m × 5`).
  - `infra/terraform/` para Hetzner Cloud (`cx53` en `nbg1`/`hel1`/`fsn1`, IPv4 e IPv6 primarias con `prevent_destroy`,
    cortafuegos en `22/80/443`, `cloud-init` sin secretos con Docker CE fijado, 2 GB de swap para el anfitrión
    (`vm.swappiness=10`), `fail2ban`,
    `unattended-upgrades` con reinicio a las `05:45 UTC`, temporizador de copia nocturna a las `04:50 UTC`, umbral de
    disco al 85 % y clave SSH de CI restringida al guardián `/usr/local/lib/streamhouse/ssh-gate`).
  - `deploy/scripts/{deploy,backup,restore,bootstrap,disk-check,compose,lib,server-check,status,sync}.sh`,
    `deploy/ssh/ssh-gate.sh` y `scripts/gen-env.sh --production`: despliegue por directorio inmutable
    `/opt/streamhouse/releases/<tag>` con cerrojo compartido (salida `6` ante solape), migración hacia delante
    compatible con vuelta atrás (`.previous-tag`), poda de imágenes por ID y copia nocturna con enlaces duros de
    `lakehouse`, `quality` y `pg_dump`, y restauración con apartado de anclas posteriores
    (`audit/anchors-set-aside/restore-<UTC>/`) y `--fresh-kafka`.
  - Batería de extremo a extremo `make e2e` (`tests/e2e/`), escaneo `make image-scan` con Trivy, medidas locales de
    60 min a 50 ev/s (`docs/perf/perf-prod-local.json`: `0` `max_events`, `0` OOM, `0` swap) e historia sembrada a 30 y
    90 días (`docs/perf/perf-history.json`: `gold build` en `51,1` y `163,2 s` con `1 005,4` y `1 085,6 MiB` de memoria
    anónima).
- **Métricas Prometheus del driver de streaming** (`GET /metrics` en el puerto de control, con el token completo o el de
  solo lectura; `streamhouse streaming control metrics` y `make streaming-metrics`;
  [observability.md](docs/observability.md#catálogo-de-métricas-del-driver)): diecisiete familias `streamhouse_*` sobre
  el estado de las cinco queries, las edades monótonas del último progreso y de la última entrada, las filas y la
  duración del lote, los offsets pendientes de Kafka por topic (`streamhouse_kafka_offsets_behind`), la memoria y las
  filas del estado, las caídas por marca de agua (`streamhouse_query_rows_dropped_by_watermark_total`), las operaciones
  de mantenimiento, las retenciones de latido, las esperas al candado de sesiones y el montón JVM del driver. `/health`
  incorpora `age_s` y `last_input_age_s` monótonas, `offsets_behind_by_topic`, `rows_dropped_by_watermark_total` y
  `driver` (`jvm_heap_used_bytes`, `jvm_heap_max_bytes`). `prometheus-client==0.26.0` entra en las dependencias del
  paquete (`uv.lock` sube un paquete, sin mover ninguna versión). Hay que reconstruir las tres imágenes.
- **Métricas Prometheus de la API de portabilidad** (`GET /metrics` fuera de `/openapi.json`, con `Authorization:
  Bearer` y el nuevo token opcional `STREAMHOUSE_API_METRICS_TOKEN`, generado también por `make env`;
  [observability.md](docs/observability.md#catálogo-de-métricas-de-la-api)): dieciséis familias `streamhouse_api_*` más
  `ProcessCollector` (`process_*`), con peticiones y latencias por plantilla de ruta (o `unmatched` en los 404), errores
  por código estable, rechazos 401 por causa (`missing`, `malformed`, `unknown`, `bad_secret`, `revoked`, `expired`,
  añadidos también como `auth` y `presented_key_id` en `api_request`), duración y espera del cerrojo de `audit_log`,
  verificaciones de la cadena, huecos y rechazos `busy` de DuckDB, bytes de Arrow, cola y trabajador de exportaciones y
  `AnchorWatch` (lectura del ancla diaria en segundo plano cada 5 min). Sin token configurado en `api`, `/metrics`
  responde 404. Hay que reconstruir la imagen de la aplicación (`make docker-build`).
- **Reglas compartidas de alerta y webhook firmado opcional** (`streamhouse.orchestration.alerts`;
  [observability.md](docs/observability.md#reglas-de-alerta-y-webhook-firmado),
  [runbook.md](docs/runbook.md#alertas-y-cómo-silenciar-el-webhook)): diez reglas puras (`critical` y `warning`) sobre
  las instantáneas del driver y de la API, con umbrales únicos en `x-alert-thresholds` de `compose.yaml`. El DAG
  `streaming_health` añade `notify_if_unhealthy` (`trigger_rule="one_failed"`), que vuelve a evaluar si `check_health`
  agota sus reintentos, registra `alerts_evaluated` y, con `STREAMHOUSE_ALERTS_WEBHOOK_URL` configurada, envía un `POST`
  HTTPS firmado con HMAC-SHA256 (`X-Streamhouse-Timestamp` y `X-Streamhouse-Signature`, secreto en
  `STREAMHOUSE_ALERTS_WEBHOOK_SECRET`), junto a una hoja `EmptyOperator` (`health_ok`) que conserva en `failed` el
  estado final del DAG. Hay que reconstruir la imagen de Airflow (`make docker-build-airflow`).
- **Comparación frente a línea base en el día simulado y documentación de observabilidad y memoria**
  (`scripts/perf.py --day --baseline`: `memory_drift` en la ventana común `[10, 39]` min, reloj único del guion y
  `worker_processes` en `spark-worker`; [docs/observability.md](docs/observability.md),
  [ADR-0016](docs/adr/0016-observabilidad-y-memoria-del-worker.md), `docs/perf/perf-verify-observability.json`,
  [Dimensionamiento para producción](docs/performance.md#dimensionamiento-para-producción) y
  [Esta PR frente al día simulado](docs/performance.md#esta-pr-frente-al-día-simulado)): documenta el cruce con el
  presupuesto de 13 GiB en sus dos variantes (`docker stats` y memoria anónima), aísla la subida de `spark-worker` en la
  memoria nativa fuera del heap de `CoarseGrainedExecutorBackend` y mantiene sin cambios los límites de `compose.yaml`
  hasta medir a 50 ev/s en la PR 18.
- **`/health` guarda lo último de cada operación** en `maintenance.last_by_op`, por su nombre (`op`, `started_at`,
  `duration_ms` y `result` o `error`): un backfill fallido a las :10 sigue a la vista aunque la compactación corra a las
  :40, y `maintenance.last` sigue siendo solo la última. En las operaciones sobre tablas (`optimize`, `compact`,
  `vacuum` y `retention`), el resultado de cada tabla lleva su `duration_ms`, medido con el reloj monótono y con el
  reintento y su espera dentro, y la respuesta y el registro, `tables_skipped`: cuántas tablas se saltaron
  ([`/health` y el latido](docs/streaming.md#health-y-el-latido),
  [Plano de control](docs/streaming.md#plano-de-control)). Hay que reconstruir la imagen de Spark
  (`make docker-build-spark`).
- **Compactación horaria de las particiones recientes** ([streaming.md](docs/streaming.md#compactación-horaria),
  [ADR-0015](docs/adr/0015-compactacion-horaria-de-las-particiones-recientes.md)). La operación `compact` del plano de
  control (`POST /maintenance/compact`; con el token de solo lectura, 403) junta sin Z-order los ficheros de menos de
  32 MiB de las particiones de ayer y de hoy de las once tablas, y de la `start_date` NULL de `charging_sessions`, en
  ficheros de hasta 128 MiB, y responde por tabla `files_added`, `files_removed` y `files_considered`. El Z-order y el
  tamaño final siguen siendo del `OPTIMIZE` de las 02:30. La compactación de `charging_sessions` y cada `MERGE` de la
  query de sesiones toman el mismo candado, así que nunca se cruzan; un lote que espera un segundo o más lo registra
  (`merge_waited_for_compaction`). La lanza el DAG `lakehouse_compaction_hourly` a los :40 de cada hora (pool
  `control_plane`, 30 minutos de plazo) y, a mano, `streamhouse streaming control compact` o `make compact`; qué mirar
  si una pasada sale `skipped` o tarda, en el [runbook](docs/runbook.md#mantenimiento). Hay que reconstruir las
  imágenes de Spark (el driver) y de Airflow (el DAG va horneado): `make docker-build-spark docker-build-airflow`.
- **El día simulado** (`scripts/perf.py --day`, `make perf-day`;
  [performance.md](docs/performance.md#la-compactación-horaria-un-día-simulado)): en un proyecto de compose aislado
  (`streamhouse-perf-day`, con la API y sin puertos en el host), el productor a 500 ev/s durante 190 minutos, una
  compactación en los minutos 60, 120 y 180 y, cada 5 minutos, los ficheros vivos de las particiones de ayer y de hoy
  (DuckDB), 100 lecturas de `/me/data` y 100 de `/me/sessions` a 10 por segundo con la clave de un titular (en un
  fichero; nunca en la línea de órdenes, en el log ni en el informe) y los sockets de `api` hacia el almacén. Cada
  minuto, `docker stats` y el cgroup v2 de cada contenedor; cada segundo, el reloj de pared frente al monótono. Al
  final, el backfill, la reconciliación estricta y dos `OPTIMIZE` nocturnos. Mide con el worker a 4,5 GB y sin swap
  (solo en ese proyecto) y juzga la memoria con una regla escrita en el guion que no cambia el código de salida; sale
  con 2 si la ejecución cruzaría las 00:00 UTC. No construye imágenes: usa las de `IMAGE_TAG`. El driver añade a
  `query_progress` el estado de sus operadores (`state_memory_bytes` y `state_rows`). Informe en `perf/perf-day.json`,
  con lo medido en bruto al lado; el de las cifras publicadas, en `docs/perf/`. Medido el 13-11-2026: **salió con 1**,
  porque el backfill de 4 horas murió por memoria del ejecutor y quedaron 6 433 eventos muy tardíos sin restaurar, y el
  worker tuvo cuatro OOM de ejecutores (veredicto de memoria `invalid`); la compactación cumplió: `silver_meter_values`
  bajó de 483, 433 y 394 ficheros a 29, 26 y 6, ninguna de 7 600 lecturas recibió `busy` y la única pasada limpia con
  el streaming en marcha tardó 81 s (otra, que perdió un ejecutor por un OOM, 100 s, y la tercera, sin productor, 65 s).
- **El cuadro de mando** ([docs/dashboard.md](docs/dashboard.md),
  [ADR-0014](docs/adr/0014-cuadro-de-mando-streamlit-sobre-gold.md)): Streamlit 1.67 con seis páginas y rutas en
  castellano (Red en `/`, `/punto-de-carga`, `/sesiones`, `/calidad`, `/salud` y `/portabilidad`). Lee Gold y los
  resultados de calidad con DuckDB, nunca Silver ni Postgres ni una columna del conductor; pregunta al plano de control
  con el token de solo lectura, y enseña lo que la API devuelve a la clave de un titular de demostración
  (`STREAMHOUSE_DASHBOARD_DEMO_API_KEY`), con el `curl` de cada llamada y la clave enmascarada. Caché por fuente (Gold,
  5 minutos; la salud, 10 s; la calidad, una hora) y un texto fijo, sin traza ni ubicaciones, cuando una fuente falla.
  Las lecturas de Gold y de la calidad pasan por una puerta: como mucho `STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES`
  (4) consultas a la vez sobre su única conexión de DuckDB, sean cuantas sean las sesiones; las demás esperan su turno
  hasta 2 s y, si no les llega, la página enseña su texto fijo y el log dice `dashboard_query_wait_timeout`. Sin ella,
  con un mes de Gold, seis sesiones a la vez agotaban el `memory_limit` compartido (`OutOfMemoryException`). Compose
  reenvía ese ajuste y `STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT` (256MB), que van atados, desde `.env`.
  `streamhouse dashboard serve` valida los ajustes (`STREAMHOUSE_DASHBOARD_*` y los del almacén) y la conexión antes de
  ceder el proceso a Streamlit, y no arranca con un puerto fuera de 1–65535 ni con una raíz de Gold o de calidad con
  `*`, `?` o `[` (DuckDB la leería como un patrón); en compose, el servicio `dashboard` del perfil `serving`
  (`127.0.0.1:8501`, de solo lectura), que recibe también `STREAMHOUSE_DASHBOARD_DATA_DOCS_URL` desde `.env`, y `make
  dashboard` desde el host. Sin estadísticas de uso, sin consultar su IP pública al arrancar y sin favicon ni iconos de
  terceros; queda una salida: ante un WebSocket de otro origen, Streamlit consulta una dirección externa
  (`checkip.amazonaws.com`) para conocer su IP, y eso lo cerrará el proxy de producción. El menú de Streamlit es el de
  quien mira (`client.toolbarMode=viewer`), sin «Clear cache». Los histogramas de Sesiones reparten la duración y la
  energía de las filas de su tabla en diez intervalos iguales, nombrados con los decimales que pide su ancho (uno con
  rangos de decenas, hasta cinco con los estrechos): dos intervalos nunca se llaman igual ni se juntan en una barra;
  si los valores son iguales o están demasiado juntos para nombrar diez distintos, sale uno solo.
  Salud enseña del estado de cada query solo la frase con que Spark lo empieza, nunca la ubicación ni el error que pone
  detrás, y los nombres solo si son simples. «Sin resultados de calidad» no se guarda en la caché: los primeros salen al
  recargar la página. Un fallo de lectura de Gold o de calidad deja en el log el tipo del error y su primera línea sin
  ubicaciones. **768 MiB de límite**: con 512 MiB y un mes de Gold, el contenedor ya usado llegaba al 87 % y la carga de
  DuckDB sola tocaba el límite; con 768, la medida de referencia (seis sesiones con el contenedor ya usado) queda en el
  61 % (465 MiB), doce sesiones en el 69 % y la carga de DuckDB sola en el 76 % ([memoria](docs/dashboard.md#memoria)).
  Salud pregunta al plano de control al abrirla o recargarla, con 10 s de caché, y no se refresca sola: repintada cada
  medio segundo, enseñó la parada del driver en 11,2 s como mucho.
- **Token de solo lectura del plano de control** (`STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`, opcional y distinto del
  completo): el driver lo acepta en `GET /health` y `GET /queries`, y con él cualquier ruta de operación responde 403
  sin ejecutar nada. El cuadro de mando solo recibe este; Airflow conserva el completo
  ([streaming.md](docs/streaming.md#el-token-de-solo-lectura)).
- **Extra `dashboard`**: `streamlit==1.67.0`, `duckdb`, `pandas` y `numpy`; el lock añade `pillow`, `pydeck` y
  `watchdog` sin mover ninguna otra versión.
- **La documentación de la PR 16**: [docs/dashboard.md](docs/dashboard.md) (páginas, caché y frescura, ajustes, qué
  enseña cada página cuando su fuente falla, memoria medida, límites, lo verificado en un stack aislado y runbook), el
  ADR-0014, el token de solo lectura en [streaming.md](docs/streaming.md#el-token-de-solo-lectura), la demostración en
  [api.md](docs/api.md#la-demostración-del-cuadro-de-mando), [Gold y el reloj](docs/data-model.md#gold-y-el-reloj) y
  la puesta en marcha en [local-dev.md](docs/local-dev.md#cuadro-de-mando-perfil-serving).
- **La documentación de la PR 15**: el [ADR-0013](docs/adr/0013-concesiones-exportaciones-y-barrido.md) (concesiones,
  exportaciones, barrido, ancla y memoria de la API, con las alternativas medidas); en [docs/api.md](docs/api.md), las
  concesiones, las exportaciones, la tabla de errores y lo que se audita al día, la memoria con sus dos causas y lo
  medido con el contenedor ya usado, lo verificado en un stack aislado y los runbooks de las anclas, las exportaciones
  fallidas, la limpieza y los trabajos abandonados; y el mapa de
  [docs/data-act-compliance.md](docs/data-act-compliance.md) completo (Data Act, Art. 5(1), 6(1) y 6(2); RGPD, Art.
  7(3), 20(1) y 20(2)), cotejado con EUR-Lex, con sus límites. `tests/perf/baseline.json` pasa a la del CI de la PR 14,
  que ya trae los dos benchmarks del millón de filas.
- **DAG `portability_sweep`**, cada hora al minuto 15 (UTC): ejecuta `streamhouse api sweep --json` en un contenedor
  de la imagen de la aplicación, que caduca concesiones y exportaciones, recupera las exportaciones abandonadas,
  borra los ficheros de las caducadas y fallidas y escribe el ancla diaria de la auditoría. Dos reintentos y 10
  minutos por intento; si la cadena incumple su ancla, el DAG queda en rojo hasta que un operador actúe, y no se
  silencia. El scheduler de Airflow recibe ahora `STREAMHOUSE_DB_HOST` y `STREAMHOUSE_DB_PASSWORD` (esta, obligatoria
  en `.env` y copiada solo en privado al contenedor de la tarea); ningún otro servicio de Airflow las recibe.
- **Concesiones a terceros en la API**, sobre la revisión `0002`. El titular concede (`POST /me/grants`), lista sus
  concesiones con su estado (`GET /me/grants`: `active`, `revoked` o `expired`) y revoca al momento (`DELETE
  /me/grants/{grant_id}`). La organización lista las vigentes hechas a ella (`GET /grants`) y lee con cada una los
  registros y las sesiones del titular (`GET /grants/{grant_id}/data?type=…` y `GET /grants/{grant_id}/sessions`),
  con los parámetros, formatos y corte de `/me/*`, solo lo que cubre la concesión y desde su `data_since`. Cada
  petición vuelve a leer la concesión: una revocada o caducada deja de servir en la siguiente, también a mitad de un
  recorrido. Una concesión ajena, revocada, caducada o inexistente es 404, igual en los cuatro casos y sin auditar; un
  tipo fuera de su alcance, 403 `out_of_scope`, auditado como `access.denied` con la concesión y su titular. Cada
  página se audita como `grant.data.read`. Un test recorre la matriz de autorización de toda la API (rol × ruta ×
  método, y sin clave).
- **Exportaciones asíncronas del titular**. El titular pide una copia de sus datos en ficheros (`POST /me/exports`, 202;
  Parquet con zstd o CSV, de algunos tipos o de todos; con 3 abiertas, o las de `STREAMHOUSE_API_MAX_OPEN_EXPORTS`, 409
  `too_many_exports`), lista las suyas con su estado (`GET /me/exports`) y consulta una (`GET /me/exports/{export_id}`):
  terminada y sin caducar, trae su manifiesto y un enlace firmado por fichero, que vale 15 minutos y nunca más allá de
  la caducidad de la exportación; caducada, 410 `export_expired`; ajena o inexistente, 404. La entrega de enlaces se
  audita (`export.url_issued`) antes de responder, y sin auditoría no hay enlaces; los enlaces no se guardan en ningún
  sitio. Un hilo del proceso de la API escribe cada exportación con DuckDB (`COPY … TO` directo a
  `s3://<exports>/holders/<titular>/<trabajo>/<intento>/`) con los mismos datos que las rutas del titular (en CSV, el
  mismo texto) y un `manifest.json` con las filas y el SHA-256 de cada fichero releído del almacén; caduca a los 7 días
  (`STREAMHOUSE_API_EXPORT_RETENTION_DAYS`). El hilo tiene su propio DuckDB de 256MB
  (`STREAMHOUSE_API_EXPORT_DUCKDB_MEMORY_LIMIT`), que no derrama a disco y sube en partes de 5 MiB, cuatro a la vez; una
  exportación que no cabe falla con un texto que dice qué pasa y qué hacer. Busca trabajo cada 5 s
  (`STREAMHOUSE_API_EXPORT_POLL_SECONDS`), y antes de reclamar pregunta a la base si hay pendientes y al almacén si
  responde: con el almacén caído, las exportaciones esperan en la cola en vez de fallar. Un final que la base rechaza
  porque no está disponible (no responde, el cerrojo de la cadena tarda demasiado o el pool no da conexión) se reintenta
  y, si no se anota, el trabajo queda en curso para la devolución de los atascados; cualquier otro error del final falla
  el trabajo con su causa, salvo que la fila pruebe que una llamada anterior ya lo había confirmado. El trabajador borra
  lo que escribió solo con la prueba de que su intento no confirmó nada: tras un rechazo así, la respuesta pudo perderse
  con el final ya confirmado, y decide la fila (terminada con éxito y con su prefijo, es un éxito; si no, los ficheros
  quedan para el barrido). La limpieza de un intento aborta también sus subidas multiparte a medias. Se apaga con
  `STREAMHOUSE_API_EXPORT_WORKER_ENABLED=false`. `streamhouse api exports run` (`make export-run`) vacía la cola a mano.
- **Barrido de lo que vence con el tiempo** ([El barrido](docs/api.md#el-barrido)). `streamhouse api sweep` (`make
  api-sweep`), pensado para correr cada hora, audita `grant.expired` una vez por concesión caducada, devuelve a la cola
  las exportaciones que llevan más de 30 minutos en curso (fallidas en su tercer intento), marca `expired` las que han
  pasado su plazo, borra del bucket el directorio entero de cada exportación caducada, o fallida desde hace más de 30
  minutos (todos sus intentos), y solo después anota el borrado en la fila del trabajo (`files_deleted_at`, que no se
  audita: se auditan la caducidad y el fallo), y escribe el ancla de la auditoría. Un paso que falla no impide los
  siguientes, y un borrado que falla no se anota: el barrido siguiente lo repite. De las terminadas que
  caducan, que guardan su prefijo, tampoco anota el borrado si sus ficheros están fuera del directorio que borra (tras
  cambiar el bucket de exportaciones); las fallidas no guardan dónde escribieron. Lee la base y el almacén, nunca el
  pepper; imprime un resumen en texto o en JSON (`--json`) y sale con 1 si falla un paso o la base no responde.
- **Ancla diaria de la cadena de auditoría** ([El ancla diaria](docs/api.md#el-ancla-diaria)). El barrido guarda en el
  bucket de calidad (`audit/anchors/<AAAA-MM-DD>.json`) las filas de la cadena y su última fila, con su `row_hash`.
  `audit verify` y `POST /admin/audit/verify` comparan la cadena con el ancla más reciente: el resultado gana
  `anchor_date` y `anchor_ok`, `ok` exige que el ancla cuadre, y una cadena entera a la que le falta el final da
  `reason: anchor_mismatch` sin `first_broken_id`; un objeto de ancla que no es un ancla (otra forma, un objeto ajeno,
  otra fecha dentro) da `anchor_ok: false` con `reason: anchor_unreadable`. Una clave con fecha posterior a hoy no
  cuenta. Las anclas solo avanzan: el barrido no escribe una nueva si la cadena no cumple la anterior (o no puede
  leerla), y entonces falla y sale con 1, así que un recorte ya anclado no se da por bueno a la hora siguiente. Sin
  ancla, o con el almacén sin responder, se verifica la cadena sola, como antes, sin cambiar `ok` ni el código de
  salida, y el resultado gana `anchor_consulted` para distinguirlos: verdadero si el almacén respondió, falso si no
  respondió o no hay almacén que mirar (la comprobación del final de la cadena queda entonces apagada). La línea de
  `audit verify` termina en `; anchor of <día> holds` (o `does not hold`), `; no anchor yet` o `; anchor not consulted`,
  y `docs/openapi.json` cambia con el modelo de la respuesta. En compose, `api` recibe `STREAMHOUSE_S3_QUALITY_BUCKET`,
  la misma variable con la que el barrido escribe el ancla. Entre dos anclas queda hasta una hora de cola sin anclar, y
  más mientras el paso del ancla falla o el barrido espera su turno en Airflow.
- **Concesiones y cola de exportaciones en la base de la API** (revisión `0002`; las rutas llegan después). La tabla
  `grants` guarda a qué organización concede el titular qué tipos de registro, para qué (`purpose`, de 10 a 500
  caracteres, sin caracteres de control, sin separadores de línea ni de párrafo y sin controles de incrustación,
  anulación o aislamiento de dirección; las marcas de dirección y los de unión de ancho cero valen) y hasta cuándo: 30
  días si no dice otra cosa y 90 como mucho. La base repite los dos límites con un `CHECK`; el de 90 días cuenta 2 160
  horas, así que no depende de la zona horaria de la sesión ni de un cambio de hora. Revocar una concesión vigente la
  termina en el acto; una concesión termina una sola vez, revocada o caducada, y su caducidad se audita una vez
  (`grant.expired`), aunque coincidan dos barridos, sin tocar la fila. Una concesión siempre se busca con su dueño: el
  titular encuentra las suyas en cualquier estado y la organización solo las vigentes hechas a ella. La tabla
  `export_jobs` es la cola de exportaciones (Parquet o CSV, como mucho 3 pendientes o en curso por titular por defecto,
  `STREAMHOUSE_API_MAX_OPEN_EXPORTS`, también con peticiones simultáneas), que se reclaman con `FOR UPDATE SKIP LOCKED`;
  solo el intento vigente puede terminar o fallar su trabajo, y uno que lleva demasiado tiempo en curso vuelve a la cola
  o, tras su último intento, falla. Una exportación fallida guarda el tipo y la primera línea del error, sin
  ubicaciones. Los ficheros de las caducadas y las fallidas quedan pendientes de borrar hasta que se anota el borrado
  (`files_deleted_at`), así que un borrado que falla se repite. Cada cambio de estado se audita en su misma transacción.
  `audit_log` gana índices por `actor_key_id`, por `holder` y por `grant_id` con `action`; lo que hashea la cadena no
  cambia.
- El detalle de la sonda `postgres` de `/ready` se describe en el OpenAPI sin números de revisión (`revision <base>`,
  `… ahead of code <código>`…), y `docs/api.md` deja de dar la `0001` como la revisión del código.
- Fase 4, acceso del titular a sus datos (PR 14;
  [ADR-0012](docs/adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md),
  [docs/api.md](docs/api.md#los-datos-del-titular), [docs/data-act-compliance.md](docs/data-act-compliance.md)):
  - **Rutas**:
    - `GET /me/data?type=` (`meter_values`, `session_started`, `session_ended` o `payment_receipts`, de Silver);
    - `GET /me/sessions` (`aggregates/charging_sessions` con `is_complete`; la API no lee Gold);
    - `GET /me/data/schema`, el JSON Schema de cada tipo y de las sesiones.

    Solo el rol `holder` lee datos, y siempre los de su clave.
  - **Formatos**: JSON, NDJSON, CSV (RFC 4180, sin neutralizar fórmulas) y Parquet (zstd), por `format=` o por
    `Accept`. Un `format` desconocido es 422 y un `Accept` imposible, 406. Las horas van en UTC con `Z` y seis
    decimales, y los importes como texto exacto.
  - **Paginación** por conjunto de claves con un cursor opaco firmado con una subclave del pepper (400
    `invalid_cursor`).
  - **Frescura**: `settled` (por defecto, corta en «ahora − 2 h») y `live` (hasta ahora, con `partial` y
    `complete_until`), con un corte estricto que un recorrido nunca mueve. En las sesiones el corte acota el inicio y
    cada sesión sale con su estado actual: `is_complete` dice si todavía puede cambiar.
  - **Auditoría**: cada página queda en la cadena antes de enviarse (`data.read`, `sessions.read`), con su número de
    filas. Toda operación con un identificador personal lleva `x-legal-basis` y `x-personal-data` en el OpenAPI y
    `Cache-Control: no-store`, también `/me` (`GDPR Art. 15(1)`) y `GET /admin/audit` (`GDPR Art. 5(2)`).
    `/me/data/schema` declara su base legal sin `no-store`: no lleva datos personales.
  - **DuckDB en la API**: una conexión por proceso y 4 huecos (`busy` con `Retry-After: 2` si no hay hueco en 2 s). La
    página se lee y se escribe dentro del hueco. Hay 16 hilos para las rutas síncronas (nuevo ajuste
    `STREAMHOUSE_API_REQUEST_THREADS`) y conexiones con el almacén reutilizadas.
  - **Un lakehouse que no responde** da 503 `lakehouse_unavailable`, nunca una página vacía: en 2–4 s si el almacén
    ya estaba caído, gracias a una pregunta previa por httpfs con plazos cortos. `/ready` lee con la conexión
    compartida y guarda cada resultado 2 s.
  - **Compose**:
    - `api` pasa de 512 a **1 024 MiB**, con `ARROW_DEFAULT_MEMORY_POOL=jemalloc`;
    - `sysctls` para reutilizar los puertos en `TIME_WAIT` y tener de 1024 a 65535;
    - un intento de 1 s para resolver nombres.
  - **`make api-keys`** (`streamhouse api keys demo`): una clave de cada rol para el conductor con más sesiones.
  - **Benchmark**: «una página de un titular en un millón de filas» (primera e intermedia). Su referencia del runner
    llega en la PR siguiente. `tests/perf/baseline.json` pasa a la del CI de `main`, que ya trae los dos benchmarks
    de la auditoría.
  - **Medido** ([docs/api.md](docs/api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)):
    - picos de 623–684 MiB con 40 clientes × 5 páginas de 10 000 filas (antes, con 512 MiB, el kernel mataba `api`);
    - 200 consultas a 10 por segundo sin ningún `lakehouse_unavailable` (antes se agotaban los puertos), aunque 33
      y 73 de 200, según la tanda, recibieron 503 `busy`;
    - `/ready` a unas 1 570 peticiones por segundo con 50 clientes;
    - `live` con 15–28 s de retraso en una ronda y 1,5–17 s en otra, sin contar el corte de emisión del
      simulador (270 s cada 10 minutos).
    - **El límite**: una consulta cuesta unos 0,7 ms por fichero sin compactar de la partición del día, que crece unos
      12 ficheros por minuto hasta el `OPTIMIZE` de las 02:30.
- Fase 4, base de la API de portabilidad (perfil `serving`;
  [ADR-0011](docs/adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md), [docs/api.md](docs/api.md)):
  - **Variable nueva y obligatoria: `STREAMHOUSE_API_KEY_PEPPER`.** `make env` la genera en los `.env` nuevos. **Un
    `.env` anterior tiene que añadirla a mano (`openssl rand -hex 24`), o `make up` no arranca con ningún perfil**, ni
    siquiera `core`: compose interpola todo `compose.yaml` y se para con `required variable
    STREAMHOUSE_API_KEY_PEPPER is missing a value`. Debe tener al menos 16 caracteres, y cambiarla invalida todas las
    claves emitidas.
  - FastAPI 0.136.3 con rutas síncronas en un único proceso de uvicorn: `GET /health` y `HEAD /health` (asíncrono: no
    ocupa un hilo del pool), `GET /ready` (Postgres en la revisión `0001` y el log de Delta de las sesiones, cada sonda
    en vuelo único y con 3 s de plazo), `GET /me`, `GET /admin/audit` y `POST /admin/audit/verify` (una verificación a
    la vez, en lotes de 1 000). `/health`, `/ready`, `/docs` (el Swagger UI de FastAPI, con sus recursos de un CDN) y
    `/openapi.json` van sin clave y sin límite. Sin redirección de barras finales: `/me/` es un 404.
  - Claves de API `shk_<key_id>_<secreto>` con tres roles (`holder`, `third_party` y `operator`), solo con
    `Authorization: Bearer`, guardadas como HMAC-SHA256 con una subclave del pepper. `streamhouse api keys create`
    escribe la clave una sola vez y sola en stdout; `keys list` nunca muestra un secreto; `keys revoke` pide el
    `key_id`. Un error de la base acaba el comando con una línea y salida 1, sin la sentencia ni sus valores; en una
    base sin migrar, pide `streamhouse api migrate`.
  - Auditoría de solo inserción encadenada con SHA-256 en Postgres (`audit_log`): cada fila en la transacción del cambio
    que audita, tras un bloqueo consultivo que se espera 5 s como mucho, con `prev_hash` único (una bifurcación es un
    error de integridad) y disparadores que rechazan `UPDATE`, `DELETE` y `TRUNCATE`. Un acceso que no se puede auditar
    no se sirve (503).
    `streamhouse api audit verify [--json]` recorre la cadena y da siempre el recuento y la cabeza; lo que no detecta
    (borrar las últimas filas, un dueño de la tabla que quita los disparadores) está documentado.
  - Errores JSON `{"error", "detail"}` con códigos estables (`unauthorized`, `forbidden`, `invalid_request`,
    `not_found`, `method_not_allowed`, `rate_limited`, `audit_unavailable`, `database_unavailable`, `busy`,
    `not_ready` e `internal_error`), `X-Request-ID` en toda respuesta y un límite de 120 peticiones por minuto y clave
    con ráfaga de 30. Una línea JSON de log por petición, sin cabeceras ni query string; las de un 503 de la base dicen
    el tipo del error del driver y su SQLSTATE, nunca su texto.
  - Postgres con SQLAlchemy 2.1 Core y psycopg: sesión en UTC y en `READ COMMITTED`, plazos de 5 s para conectar y para
    esperar el pool, y errores de SQL sin sus parámetros (`hide_parameters`). Migraciones de Alembic dentro del
    paquete, sin `alembic.ini`: revisión `0001` (`api_keys` y `audit_log`).
  - Compose: `api-migrate` (trabajo de un solo uso, solo con la base, 256 MiB) y `api` (`127.0.0.1:8000`, 512 MiB,
    healthcheck sobre `/health`). Objetivos `make openapi`, `make api-serve`, `make api-migrate` y
    `make api-audit-verify`. `docs/openapi.json`, versionado con un test de deriva, documenta las respuestas de error
    de cada ruta y el `X-Request-ID` de toda respuesta, con un `operationId` propio por operación (`get_health`,
    `get_ready`, `get_me`, `list_audit_entries`, `verify_audit_chain`) y descripciones en castellano. El CI de
    integración genera el OpenAPI dentro de la imagen de la aplicación (`api openapi`).
  - Dependencias: el extra `serving` añade FastAPI 0.136.3, uvicorn 0.54.0, SQLAlchemy 2.1, Alembic 1.20.1, DuckDB y
    PyArrow, que ya estaban en el lock por Airflow y los otros extras; el grupo `dev`, `httpx2` para el cliente de
    pruebas de Starlette. `uv.lock` solo añade `httpx2` y tres dependencias suyas, sin cambiar ninguna versión.
  - Medido en un stack nuevo ([docs/api.md](docs/api.md#memoria-y-rendimiento)): `api` sana a los 26,9 s; 76 MiB
    recién arrancada, 124 MiB tras el primer `/ready` y como mucho 239 MiB de pico con 50 clientes a la vez (el 47 % de
    su límite); entre 435 y 520 peticiones por segundo a `/me` con 50 clientes; la petición 31 de una ráfaga recibe 429
    con `Retry-After: 1`. Ninguna clave aparece en los logs. En un stack recién creado, `/ready` responde 503
    (`lakehouse: no Delta table`) hasta que el perfil `streaming` escribe las sesiones.
- Fase 3, calidad de datos y Art. 10 ([ADR-0010](docs/adr/0010-great-expectations-y-metodologia-del-art-10.md),
  [docs/quality.md](docs/quality.md), [docs/ai-act-art10-audit.md](docs/ai-act-art10-audit.md)):
  - Great Expectations 1.24.1 en contexto efímero: ocho suites por capa (Bronze, Silver, agregados y Gold) con sus
    perfiles, como código en `src/streamhouse/quality/suites.py`, con severidad `critical` o `warning` en cada
    expectativa. Muestra determinista de 200 000 filas para las expectativas fila a fila; duplicados, filas y tasa
    de cuarentena se miden sobre la partición entera con DuckDB.
  - `streamhouse quality validate` y `art10-report` (`make gx-validate`, `make art10-report`), resultados en
    `s3://quality/gx/results/date=<D>/`, Data Docs por capa en `s3://quality/data_docs/` e informe del Art. 10 en
    `s3://quality/art10/date=<D>/`, con PSI, cuota por región frente a conectores, ausencias y tasa de malformados.
    Cada métrica mira los días de su propia fuente.
  - DAG `quality_gx` (04:00 UTC) y `art10_bias_report` (04:30 UTC) sobre el día anterior: fallan con una expectativa
    `critical` o, el informe, con una métrica en `breach`. Una ejecución manual sin fecha lógica usa el día
    anterior al disparo.
  - Los comandos de un solo uso sustituyen solo la disposición por defecto de SIGTERM y paran también durante la
    importación de Great Expectations. El informe del Art. 10 no falla antes de la primera construcción de Gold.
  - El informe distingue «Gold no existe» (`no_marts`, aviso por stderr) de un día sin sesiones, deja fuera las
    regiones nulas y muestra tasas en %, brechas en `pp` y la columna `n`.
- Fase 3, Gold con dbt 1.12.6 y DuckDB ([ADR-0009](docs/adr/0009-dbt-duckdb-y-marts-parquet.md),
  [docs/data-model.md](docs/data-model.md)):
  - Proyecto `dbt/` (dbt-duckdb 1.11.1, sin el plugin `delta`): fuentes `delta_scan` sobre `charging_sessions` y
    `cp_metrics_1m` y `read_parquet` sobre la referencia, cinco tablas de staging y un esquema en estrella de ocho
    marts `external`, un Parquet por modelo en `s3://lakehouse/gold/`, reconstruidos enteros en cada ejecución:
    `fact_charging_session`, `fact_meter_reading_1min`, `dim_charge_point`, `dim_site`, `dim_driver` (solo el
    seudónimo), `dim_tariff`, `dim_date` y `dim_time`. Claves suplentes `md5`, miembro desconocido en cada dimensión,
    fechas `yyyymmdd` y horas `hhmm` en UTC, y las diferencias de dialecto en macros `duckdb__`/`databricks__`.
  - `fact_charging_session.region` (la de la sesión) llega a Gold y los puntos sin referencia la toman de sus sesiones.
  - `gold build` lee los agregados del bucket de streaming y staging es una instantánea de la ejecución (tablas).
  - 86 tests de datos (83 genéricos, con el propio `non_negative` y los enumerados del contrato, y tres singulares) y
    cinco unitarios, que corren sobre los modelos `external`.
  - `streamhouse gold build --target prod|ci [--select …]`: dbt en el mismo proceso, con el entorno derivado de los
    ajustes (las credenciales en `DBT_ENV_SECRET_*`, que dbt borra de sus registros) solo mientras corre. `ci` lee
    las tablas pequeñas de `tests/fixtures/lakehouse` (`make lakehouse-fixtures`, con el Spark del proyecto) sin S3;
    `make dbt-test` es un paso del CI y de `make ci`; `make gold-build` construye contra el stack.
  - DAG `silver_to_gold_dbt`, disparado por el asset `silver` de cada `streaming_backfill`: tarea Docker `dbt_build`
    (`gold build --target prod`), 2 reintentos, 45 minutos de plazo, emite el asset `gold`.
  - Extra `quality` (dbt, Great Expectations, pandas, PyArrow) en la imagen de la aplicación, con el proyecto dbt y las
    extensiones `httpfs` y `delta` de DuckDB horneadas: las tareas ya no descargan nada. La imagen pasa de unos 650 MB
    a 1,65 GB. dbt obliga a bajar tres dependencias del lock: protobuf 7.36.2 → 6.33.6, pathspec 1.1.1 → 1.0.4 y
    more-itertools 11.2.1 → 10.8.0.
  - Medido en el stack local: la tarea `dbt_build` tarda 6–8 s con 227 MiB de pico; dos reconstrucciones sin datos
    nuevos dan los mismos marts; un lector concurrente no ve ningún error mientras se reescriben
    ([Medido](docs/data-model.md#medido)).
  - `STREAMHOUSE_STREAMING_REFERENCE_PREFIX` llega a los contenedores de tarea (`schedules.FORWARDED_ENV`), y en
    compose el productor, el driver y el scheduler leen ese mismo mando.
  - `gold build` trata un SIGTERM como Ctrl+C: matar la tarea en Airflow para y borra su contenedor al momento, en vez
    de dejarlo parado tras los 10 s de gracia de Docker.

- Fase 3, orquestación con Airflow 3.3.2 (perfil `orchestration`;
  [ADR-0008](docs/adr/0008-airflow-por-componentes-y-proxy-del-socket.md),
  [docs/orchestration.md](docs/orchestration.md)):
  - Componentes en compose: `airflow-init` (migración, contraseñas de la UI y pools), `airflow-apiserver`
    (`127.0.0.1:8088`), `airflow-scheduler` (`LocalExecutor`) y `airflow-dag-processor`, con metadatos en el Postgres
    existente, y `docker-socket-proxy`, el único que monta el socket de Docker, en una red interna a la que solo llega
    el scheduler. Imagen `streamhouse-airflow:local` (`docker/airflow/Dockerfile`, `make docker-build-airflow`) con los
    DAG horneados. Cinco secretos nuevos en `.env` (`make env` genera la clave Fernet en base64 url-safe); los DAG nacen
    en pausa (`AIRFLOW_DAGS_PAUSED`). `make airflow-logs`.
  - `SimpleAuthManager` con `admin` y `demo` (solo lectura: la API le responde 403 al lanzar o despausar).
  - Seis DAG: `streaming_health` (cada 15 min), `streaming_backfill` (cada hora, `hours=2`, emite el asset `silver`),
    `lakehouse_maintenance_daily` (retención y OPTIMIZE), `lakehouse_vacuum_weekly`, y los manuales
    `orchestration_smoke` y `lakehouse_reconcile` (`run_id`, `producer_id` y `manifest` validados al lanzar; el XCom
    es el informe JSON). Las tareas del plano de control son `@task` con `ControlClient` (biblioteca estándar, token
    en el entorno del scheduler), pasan de una en una por el pool `control_plane` y reintentan un 409 a los 10 min.
  - `StreamhouseDockerOperator`: `DockerOperator` con lista blanca de argumentos, imagen, red, usuario, memoria y
    proxy fijos, sin montajes ni descargas, y los ajustes S3 en `private_environment`.
  - `streamhouse.orchestration` (cliente del plano de control, horarios, pools y plazos como valores; solo biblioteca
    estándar). `streamhouse streaming control` usa el mismo cliente.
  - `make install` y el CI instalan el grupo `airflow`; `make test-dags` (en `make ci` y en el CI) comprueba la
    integridad de los DAG, horarios, pools, plazos, reintentos y la lista blanca del operador.
  - Verificado en el stack local: los tres perfiles sanos en 56 s, el 409 que acaba en verde al reintentar, la
    matriz del proxy y la memoria de cada servicio ([Lo verificado](docs/orchestration.md#lo-verificado)).
  - `lakehouse show` y `lakehouse reconcile` ya no piden `STREAMHOUSE_STREAMING_CONTROL_TOKEN`: solo leen dónde están
    las tablas, y el contenedor de Airflow no recibe ese token.
  - Extra `lakehouse` (DuckDB y PyArrow, sin Spark), instalado en la imagen de la aplicación (unos 84 MB más) para que
    `lakehouse_reconcile` corra en ella.

- Fase 2 (streaming), de Kafka a Bronze, Silver y los agregados
  ([ADR-0005](docs/adr/0005-un-solo-escritor-delta-y-driver-unico.md),
  [ADR-0006](docs/adr/0006-silver-valida-con-el-decodificador-del-contrato.md),
  [ADR-0007](docs/adr/0007-ventanas-sesiones-y-backfill.md), [docs/streaming.md](docs/streaming.md)):
  - Resiliencia y rendimiento: caos, reconciliación, medidas y cierre de la fase
    ([Garantías y límites](docs/streaming.md#garantías-y-límites), [docs/runbook.md](docs/runbook.md),
    [docs/performance.md](docs/performance.md)):
    - Reconciliador manifiesto–Silver (`streamhouse.lakehouse.reconcile`) y `streamhouse lakehouse reconcile --run-id X
      [--manifest URI] [--late-cutoff ISO] [--producer-id ID] [--json]`: con DuckDB, sin Spark, compara el manifiesto de
      una ejecución del productor con las seis tablas de Silver y la cuarentena (ids esperados, perdidos, duplicados y
      malformados en cuarentena) y sale con 1 si falta o sobra algo. Los eventos esperados con hora real posterior al
      corte (`--late-cutoff`, en ISO o en milisegundos de época: el `silver_watermark_ms` del backfill, campo nuevo de
      `BackfillResult`, tal cual) son `pending_late`: aviso, no fallo. Sin `producer_id` avisa por stderr y cuenta toda
      la cuarentena; con él, cuenta solo las filas de ese productor cuyo `kafka_timestamp` (la hora de emisión que
      pone el productor, también en un backfill) cae entre la primera y la última emisión de la ejecución, redondeadas
      hacia fuera al milisegundo, así que varias ejecuciones del simulador sobre el mismo stack se reconcilian cada una
      con lo suyo (solo se mezclan dos del mismo productor cuyas emisiones se solapan). El reconciliador ya no importa
      el paquete del productor (el nombre del fallo `MALFORMED` vive en `streamhouse.contracts.enums`) y
      `streamhouse.producer.faults` importa PyYAML solo al leer el YAML: fallaba en la imagen de Spark, que no trae
      PyYAML. El test de integración de Silver lo usa.
    - Caos reproducible (`scripts/chaos.py`, `make chaos`, `make chaos-plan`; `SEED`, `MINUTES` y `ENV_FILE`): en un
      proyecto de compose aislado (`streamhouse-chaos`, volúmenes nuevos, sin puertos en el host), produce 6 minutos a
      200 eventos/s, mata con `SIGKILL` `spark-worker`, `streaming` y `kafka` en instantes fijados por la semilla, mide
      lo que tarda cada uno en volver a `healthy`, drena, lanza el backfill y hace una reconciliación estricta, sin
      `--late-cutoff`. Escribe `chaos-report.json` con claves fijas y sale con 1 si un servicio no vuelve, si el
      productor no lo entrega todo o si la reconciliación no es `ok` con `pending_late` 0. Vuelve a inspeccionar el
      PID justo antes del `SIGKILL` y no mata nada si el contenedor cambió de PID o se reinició entretanto, y sigue
      muestreando la memoria mientras espera al productor tras la última caída. Medido (semilla 42): de
      vuelta en 6,0, 41,9 y 24,0 s; 0 perdidos, 0 duplicados y 0 `pending_late` de 68 220 eventos, y 311 de 311
      malformados en la cuarentena.
    - `config/faults-steady.yaml` (nuevo): los defectos de `config/faults.yaml` sin ráfagas (`burst: null`, que
      `FaultConfig.from_yaml` ahora acepta), para el caos y el rendimiento: la ráfaga alineada con el reloj deja 270 s
      sin emitir, y una caída o una medida en ese hueco encuentra Kafka quieto. Los guiones aceptan `--faults`.
    - Silver más rápido: hace los commits Delta de los tipos presentes y de la cuarentena a la vez (hasta 4 hilos, en
      el pool `silver` del planificador FAIR y con el grupo de trabajos del micro-lote) y cuenta el lote con un solo
      `groupBy`; la sesión fija `spark.databricks.delta.snapshotPartitions` a `shuffle_partitions` (4; con mucha más
      carga, se sube con `STREAMHOUSE_STREAMING_SHUFFLE_PARTITIONS`). A 1 000 ev/s el lote de Silver pasó de 42,7 a
      7,2 s de mediana y la latencia de Kafka a Silver, de 59 a 17 s de mediana (de 86 a 24 s de p95). Las escrituras
      concurrentes exigen el modo de hilos fijados de PySpark y fallan con un error claro si
      `PYSPARK_PIN_THREAD=false`.
    - Rendimiento (`scripts/perf.py`, `make perf`; `PERF_RATES`, `MINUTES`, `SOAK`): un proyecto de compose aislado
      (`streamhouse-perf`) y nuevo por tasa, 6 minutos a cada tasa (500, 1 000 y 2 000 ev/s) descartando los 2
      primeros, con filas por minuto de Silver, latencias p50/p95/p99 de Kafka a Silver (DuckDB sobre Silver), retraso
      de Kafka a Bronze, duraciones de los lotes de las cinco queries (del log del driver) y memoria y CPU
      (`docker stats` de los contenedores del proyecto); `SOAK=45` añade una prueba de resistencia. Informes JSON en
      `perf/` (fuera de git); los de las cifras publicadas (antes y después a 1 000 ev/s, la matriz, el techo de
      2 450 ev/s y la prueba de resistencia), versionados en `docs/perf/` con un README que dice cómo regenerarlos. Las
      piezas que manejan el stack aislado viven en `scripts/_stack.py`, compartido con `scripts/chaos.py`. El driver
      registra `max_offsets_behind_latest` (el retraso de Kafka en offsets de la fuente de Bronze) en cada línea
      `query_progress` y en `last_progress` de `/queries` y `/health`, y `make perf` lo resume como `kafka_lag_offsets`.
      Medido en local: latencia p50 de 16,5 a 17,9 s y p95 de unos 24 s a las tres tasas, todas sostenidas, y también a
      2 450 ev/s (el techo del simulador; el worker, cerca de saturar sus dos ranuras de tarea con 189 % de CPU media:
      el contenedor no tiene límite de CPU, y sus picos por encima de 200 %, de 229 a 282 % en la matriz y 332 % en la
      prueba de resistencia, son de los procesos de Python y de la JVM). Driver estable en 45 minutos (2,1–2,65 GiB); el
      worker llega a 3,45 de 3,5 GB, todavía subiendo: queda abierto para la PR 10.
    - El drenaje de `make chaos` y `make perf` exige, en tres sondeos seguidos, Bronze y Silver inactivos (sin
      disparador activo ni datos pendientes) en el mismo `batch_id` y Bronze con `max_offsets_behind_latest` 0, no solo
      el `batch_id` quieto, que no distingue un lote largo en curso. `/queries` y `/health` dan por query `status`
      (`is_trigger_active`, `is_data_available`, `message`; `null` si no ha arrancado). Las cifras publicadas usaron
      el criterio antiguo, que pudo cortar el último lote de "antes" (lotes de Silver de 44 s); las optimizadas, no.
    - Micro-benchmarks de Silver (`tests/perf/test_bench_silver.py`: `typed_payload` y `write_silver_batch` sobre
      20 000 filas, junto al del decodificador de `make bench`) y `make bench-save`. El job Calidad del CI los ejecuta
      y `scripts/bench_compare.py` falla si una media pasa de 3 veces la de `tests/perf/baseline.json` (sin
      referencia, o medida en otra arquitectura u otro sistema operativo, solo avisa; otro modelo de CPU, como los
      EPYC y Xeon que alternan los runners de GitHub, se compara igual y solo se anota); el `benchmark.json` queda como
      artefacto 14 días. La referencia nace en el runner: cómo regenerarla, en `CONTRIBUTING.md`.
    - La suite unitaria baja de 714 a 349 s con cobertura 100 %: la fixture `spark` fija `snapshotPartitions` a 2 (en
      las tablas minúsculas de los tests, el shuffle de 50 particiones de Delta era casi todo el tiempo). El backfill
      lee el historial una sola vez para contar `skipped_by_txn` (un commit concurrente ya no desplaza el commit
      etiquetado fuera de la ventana) y su `BackfillPositionError` tras un `VACUUM` nombra la condición.
    - Documentación de cierre de la fase: [Garantías y límites](docs/streaming.md#garantías-y-límites) (qué es
      exactamente una vez y qué al menos una vez, lo que se descarta y cómo se recupera, el hueco acotado de la energía
      de `cp_metrics_1m`, `failOnDataLoss`, los reinicios, lo medido y los criterios de aceptación de la fase con su
      comando, su resultado y su evidencia); el [runbook](docs/runbook.md), punto de entrada del operador (arrancar y
      parar, salud, la caída de cada pieza, también del almacén S3, tardíos y backfill, reinicios, la cadencia del
      mantenimiento hoy y con Airflow, caos, rendimiento y el método de las pruebas); y las cifras medidas,
      provisionales, en la README.
  - Agregados, sesiones y plano de control ([ADR-0007](docs/adr/0007-ventanas-sesiones-y-backfill.md)). Compose
    arranca las cinco queries (`--queries bronze,silver,cp_metrics_1m,site_power_15m,charging_sessions`) y
    `streamhouse lakehouse show` lista las once tablas (Bronze, las seis de Silver, la cuarentena y los tres agregados
    en `aggregates/`). Variables nuevas: `STREAMHOUSE_STREAMING_WINDOW_WATERMARK` (10 minutos),
    `STREAMHOUSE_STREAMING_AGGREGATION_WATERMARK` (1 minuto) y `STREAMHOUSE_STREAMING_REFERENCE_PREFIX` (`reference`);
    `STREAMHOUSE_STREAMING_CONTROL_PORT` (8090) es ahora el puerto del plano de control, y 0 lo apaga. El productor gana
    `--reference` y `--no-reference`.
    - Tablas de referencia de la red (`streamhouse.producer.reference`): al arrancar, y antes de producir,
      `streamhouse produce` escribe `charge_points`, `sites` y `tariffs` como Parquet plano, sin log de Delta
      (`<destino>/<tabla>/part-00000.parquet`, filas ordenadas por id: misma semilla y misma tasa, mismos bytes; cada
      ejecución sobrescribe las partes anteriores), para que las agregaciones unan el sitio y el modelo del punto de
      carga que los eventos no llevan. Nunca se exportan los conductores. `--reference` elige el destino (por defecto
      `s3://<bucket del manifiesto>/reference` o `./reference`) y `--no-reference` desactiva la exportación; compose lo
      pasa explícitamente. `RunConfig` gana `reference_uri` y `reference_filesystem`.
    - Agregaciones (`streamhouse.streaming.aggregations`), queries `cp_metrics_1m`, `site_power_15m` y
      `charging_sessions` de `streamhouse streaming run --queries`:
      - `cp_metrics_1m` (`aggregates/cp_metrics_1m`, particionada por `event_date`): lee `silver_meter_values` como
        fuente Delta y escribe una fila por conector y minuto cerrado con `samples`, `meter_start_wh`, `meter_end_wh`,
        `energy_wh`, `avg_power_w`, `max_power_w` y `last_soc_pct` (el último SOC no nulo). La energía nunca es una suma
        de potencias: cada lectura se asigna a su minuto y, como lectura anterior, al siguiente, y cada cubo resta a su
        última lectura la última del minuto previo (dentro del minuto, de la primera a la última lectura, en el primero
        de una sesión o tras un reinicio del contador; nunca negativa); un minuto sin lecturas propias no tiene fila. Es
        exacta sobre las lecturas recibidas siempre que cada minuto de la serie tenga al menos una (el simulador
        muestrea cada 10 s); arrastrar la lectura previa más de un minuto quedaría para una constante futura. La ventana
        y la marca de agua van sobre el menor de `event_time` y `kafka_timestamp`: un reloj adelantado no cierra
        ventanas antes de tiempo ni se descarta. Marca de agua propia, `STREAMHOUSE_STREAMING_WINDOW_WATERMARK` (10
        minutos): una lectura con ese retraso aún entra en su minuto. Spark mide la tardanza por el final del cubo
        frente a la marca de agua del lote anterior: una lectura que llega con esa marca en [final de su minuto, final +
        1 minuto) (su retraso propio, en cualquier punto de [W, W + 2 minutos)) y que es posterior a todas las de su
        minuto que entraron en el cubo cerrado entra en el siguiente como lectura anterior y se pierde un intervalo de
        muestreo (las dos copias de cada lectura van a cubos que acaban con 60 s de diferencia; Gold recalcula desde
        Silver); fuera de esa banda no se pierde nada. Cada minuto se escribe una vez, cuando la marca de agua pasa su
        final (unos 10 minutos después).
      - `site_power_15m` (`aggregates/site_power_15m`): lee `cp_metrics_1m` como fuente Delta y escribe por sitio
        ventanas de 15 minutos que se deslizan cada 5 con `active_connectors` (cuenta exacta), la potencia media
        ponderada por muestras y la energía sumada; marca de agua `STREAMHOUSE_STREAMING_AGGREGATION_WATERMARK`
        (1 minuto) y lotes de commits enteros de hasta 10 000 ficheros (Delta parte un commit mayor). En dos etapas: el
        stream agrega por punto de carga (sumas y el conjunto de sus conectores) y cada lote que cierra ventanas, en
        `foreachBatch`, vuelve a leer la referencia `charge_points` (`STREAMHOUSE_STREAMING_REFERENCE_PREFIX`,
        `reference`), la une y suma por sitio: una referencia reexportada más grande con el mismo nombre (el productor
        con otra `--rate`) cuenta desde el lote siguiente, sin reiniciar el driver. Un punto de carga que no está en la
        referencia no cuenta; una referencia sin alguna de las columnas del join falla sin reintentos. Si la referencia
        aún no existe, el driver lo reintenta al arrancar como una caída (`Reference data`), hasta que el productor la
        exporta; si desaparece con el driver en marcha, falla el lote y el driver sale y vuelve a esperarla al arrancar.
      - `charging_sessions` (`aggregates/charging_sessions`, particionada por `start_date`, Z-order previsto por
        `driver_pseudo_id`), query `charging_sessions`: une como flujos `silver_session_started`, `silver_session_ended`
        y `silver_payment_receipts`, sin estado ni marca de agua, y cada micro-batch hace un `MERGE` por `session_id`
        con una fila por sesión (`site_id` de la referencia `charge_points`, NULL si no la contiene; `payment_status` es
        el `status` del recibo). La fila aparece con el primer evento y los demás la completan: una actualización solo
        rellena lo que sigue a NULL (gana el primer valor conocido), también `start_date`, que se rellena una vez cuando
        se conoce `started_at`. Un final sin su inicio (llega antes o el inicio es anterior a un arranque en caliente)
        deja una fila parcial con `started_at` del propio final; un recibo que llega primero, una fila con su punto de
        carga, conector, región y sitio en la partición `start_date` NULL hasta que llega el inicio o el final.
        Idempotente con las confs de sesión `spark.databricks.delta.write.txnAppId`/`txnVersion` (las opciones del
        escritor no valen para `MERGE`), fijadas solo durante el merge y limpiadas aunque falle; un conflicto de commit
        de Delta (p. ej. un `OPTIMIZE` concurrente) se reintenta hasta tres veces (esperas de 1 y 2 s) y cualquier otro
        error falla al momento; `ConcurrentTransactionException` (otro escritor con el mismo `txnAppId`: una query
        duplicada o confs heredadas) se registra como error y no se reintenta.
      - Escritura idempotente común (`streamhouse.streaming.writes`: `txnAppId` ligado al checkpoint de cada query y
        `txnVersion`), sin commits vacíos; `cp_metrics_1m`, `site_power_15m` y `charging_sessions` son nombres de
        checkpoint reservados. `streamhouse lakehouse show` lista las once tablas.
    - Plano de control del driver (`streamhouse.streaming.control` y `streamhouse.streaming.maintenance`): un servidor
      HTTP de la biblioteca estándar en un hilo del propio driver (el único escritor Delta), en
      `STREAMHOUSE_STREAMING_CONTROL_PORT` (8090; 0 lo apaga; `compose.override.yaml` lo publica en `127.0.0.1:8090`).
      Toda petición lleva `Authorization: Bearer <STREAMHOUSE_STREAMING_CONTROL_TOKEN>` (comparado en tiempo constante;
      401 sin él; un token vacío ya no se acepta en la configuración) y toda respuesta es JSON. `GET /health` da por
      query `healthy`, `active` y `last_progress` (hora, lote, filas de entrada y duración, de
      `ProgressListener.last_progress`) y el mantenimiento en curso y el último, con 200 si todas las queries pedidas
      han arrancado y progresan dentro de la ventana del latido y 503 si no (también durante el arranque);
      `GET /queries`, el último progreso. `POST /maintenance/optimize` (compactación, o Z-order donde la tabla lo
      declara; `charging_sessions` solo antes de hoy, para no pelear con su `MERGE`),
      `POST /maintenance/vacuum[?retain_hours=168]` (nunca menos de 7 días), `POST /maintenance/retention` (borra las
      particiones `ingest_date` de Bronze y de cuarentena más antiguas que
      `BRONZE_RETENTION_DAYS`/`QUARANTINE_RETENTION_DAYS`, contadas desde la fecha UTC del reloj del driver, la misma
      «hoy» que la restricción del `OPTIMIZE`: borrado de metadatos, sin deletion vectors, y Silver lo ignora) y
      `POST /backfill?hours=24` (solo relee lo que Silver ya consumió: del checkpoint de Silver toma la versión de
      Bronze de su último lote confirmado y la marca de agua de ese lote, lee Bronze en la versión anterior a esa
      (`versionAsOf`) lo ingerido en esas horas, lo valida con el contrato y añade a cada tabla Silver los eventos con
      `event_time` por debajo de esa marca de agua cuyo `event_id` no tiene, y a la cuarentena los rechazos que no
      tiene, con `txnAppId=backfill`, `txnVersion` en milisegundos y `userMetadata=backfill:<txnVersion>`; antes del
      primer lote de Silver no hace nada y lo dice en `note`, una versión de Bronze que ya no existe (fuera del log o
      con sus ficheros borrados por `VACUUM`) es un error claro y cualquier otro error de lectura se propaga tal cual, y
      una escritura que Delta salta por su `txnVersion` (no hay commit con su `userMetadata`, aunque otro commit haya
      movido la versión de la tabla) se registra como error y se cuenta en `skipped_by_txn`; nunca publica en Kafka ni
      escribe en las agregaciones ni en los checkpoints) responden con los recuentos por tabla y la duración, 409 si ya
      hay otra operación en curso y 400 con un parámetro no válido. Cada operación corre en el pool FAIR `maintenance`;
      un conflicto de commit de Delta se reintenta una vez por tabla y, si se repite, esa tabla queda `skipped`. El
      esquema `Bearer` no distingue mayúsculas; HEAD, OPTIONS y las peticiones mal formadas también responden JSON, y la
      CLI no sigue redirecciones. Una línea de log por petición, nunca el token. Si el puerto del plano de control está
      ocupado, `streamhouse streaming run` sale con código 1 y un mensaje que nombra el puerto, sin traza. CLI
      `streamhouse streaming control <optimize|vacuum|retention|backfill|health|queries>` (`--hours`, `--retain-hours`,
      `--url`) y objetivos `make optimize`, `vacuum`, `retention`, `backfill` (`HOURS=24`) y `streaming-health`.
  - Capa Silver (`streamhouse.streaming.silver`), query `silver` de `streamhouse streaming run --queries`:
    - Lee Bronze como fuente Delta (`ignoreDeletes`, como mucho `STREAMHOUSE_STREAMING_SILVER_MAX_FILES_PER_TRIGGER`
      ficheros por lote, 200 por defecto) y valida cada registro con el contrato dentro de los ejecutores:
      `decode_arrow_batches` (con `DataFrame.mapInArrow` y `decoded_schema()`) pasa cada `value` por el nuevo
      `decode_event_result` (como `decode_event`, sin excepción) y añade el sobre tipado, el `payload_json` canónico y,
      en los rechazados, `reason` y `detail`. Unos 60 000 mensajes por segundo y núcleo (`make bench`,
      `pytest-benchmark`).
    - Quita duplicados con `dropDuplicatesWithinWatermark` por `event_id` (en un rechazado, por sus coordenadas de
      Kafka) con la marca de agua sobre el menor de `event_time` y `kafka_timestamp` (en un rechazado, sobre
      `kafka_timestamp`; `STREAMHOUSE_STREAMING_WATERMARK`, 1 hora): un punto de carga con el reloj adelantado no la
      adelanta ni hace descartar nada. Lo que llega más tarde que la marca de agua no entra en Silver: sigue en Bronze
      y lo recupera el backfill del plano de control (`make backfill`).
    - Escribe cada lote en seis tablas tipadas (`silver_meter_values`, `silver_status_notifications`,
      `silver_heartbeats`, `silver_session_started`, `silver_session_ended` y `silver_payment_receipts`, particionadas
      por `event_date`, con `DECIMAL` y `TIMESTAMP` y conversiones `try_*`; `payload_ddl` sale del JSON Schema) y en
      `silver_quarantine` (particionada por `ingest_date`), de forma idempotente (`txnAppId` ligado al checkpoint y
      `txnVersion`). Los rechazados van también a `ev.dlq` con su clave, su valor, sus cabeceras, `x-dlq-reason` y
      `x-dlq-source` (`topic/partición/offset` del original, con la que un consumidor quita las copias del reenvío),
      al menos una vez. `streamhouse lakehouse show` lista sus siete tablas junto a Bronze y los agregados.
    - El extra `streaming` añade `pyarrow>=26,<27` y `pandas>=2.2,<3` (PySpark lo exige para `mapInArrow`), también en
      la imagen de Spark. Memoria: ejecutores de 1 500 MB y trabajadores Python sin `spark.executor.pyspark.memory`
      (PySpark la convierte en un límite de espacio de direcciones que no deja ni importar pyarrow y pydantic_core);
      límites de compose de 3,5 GB para `spark-worker` y 3 GB para `streaming` (con el master, 7,25 GB:
      0,75 + 3,5 + 3; el driver con las cinco queries llegó a 2,36 GiB en compose).
    - `STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME` (`silver`): el checkpoint y el `txnAppId` de Silver llevan ese
      nombre bajo el prefijo, así que Silver se reinicia sola (con sus tablas vacías) sin tocar Bronze; `bronze`, el
      nombre del checkpoint de Bronze, se rechaza al arrancar. Compose pasa
      esta variable y `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX` desde `.env`.
    - `silver_session_started.pepper_version` es `BIGINT` (el contrato acepta hasta 2^63 − 1): una tabla local creada por una
      ejecución anterior de esta rama con `INT` hay que recrearla (la ampliación de tipo de Delta está desactivada por
      compatibilidad con DuckDB), con el procedimiento «Reiniciar solo Silver» de [docs/streaming.md](docs/streaming.md).
  - El latido del driver da a cada query una ventana de tres veces su último lote con filas cuando es más larga que
    tres disparadores, con un tope de 10 minutos: un lote de Silver (hasta siete commits Delta) ha tardado en local
    de 10 a 42 s según la carga y, con la ventana fija de 15 s, el latido se paraba con la query sana.
  - El productor pone a cada mensaje de Kafka la marca de tiempo de su `emit_at` en vez de la del broker, sin pasar
    nunca de la hora actual (Kafka 4 rechaza las que van más de 1 h por delante); en un backfill es tiempo virtual,
    como `event_time`, y lo que sea más antiguo que la retención del topic lo borra el broker.
  - Extra `streaming` (`pyspark==4.1.4`, `delta-spark==4.4.1`, `duckdb>=1.5.6,<2`) y versiones de la pila en un solo
    sitio (`streamhouse.streaming.versions`, repetidas en `docker/versions.env`, ahora también con `SPARK_PACKAGES`, y
    comprobadas por un test). `build_spark_session` configura Delta, S3A contra el almacén (las claves se fijan en
    tiempo de ejecución, nunca en la línea de comandos de la JVM), RocksDB y el planificador `FAIR`.
  - Tabla `bronze_events` (`s3a://lakehouse/bronze/events`): cada registro de Kafka con su topic, partición, offset,
    marca de tiempo, clave, valor sin decodificar y cabeceras, particionada por `ingest_date` y `topic` y con el
    protocolo Delta (1, 2) que DuckDB lee; el driver se niega a escribir en una tabla con un protocolo mayor (lo dice
    al primer intento, nombrando la tabla). Escrituras optimizadas y log de 7 días
    (`delta.autoOptimize.optimizeWrite`, `delta.logRetentionDuration`), y cada lote repartido por
    `(ingest_date, topic)`: un fichero por topic y lote en vez de uno por partición de Kafka. Sin compactación
    automática (reescribía la partición del día tras casi cada lote): compacta el `OPTIMIZE` del plano de control
    (`make optimize`, a diario); sin él, en local, unos 5 ficheros por lote.
  - Driver único: `streamhouse streaming run --queries <lista>` ejecuta todas las queries en una sesión, cada una en su
    pool, con checkpoint en `s3a://lakehouse/_checkpoints/<query>`, latido en `/tmp/heartbeat` mientras todas
    progresan y parada limpia con SIGTERM (código 0; 1 si una query falla), también durante los reintentos del
    arranque. `streamhouse lakehouse show [--json]`
    lista las tablas con sus filas, versión y protocolo leyendo con DuckDB.
  - Imagen de Spark `streamhouse-spark:local` (`docker/spark/Dockerfile`, `make docker-build-spark`): la imagen oficial
    de Spark 4.1.4 con Java 21, Python 3.12, el proyecto sin `pyspark` (sale de la distribución) y los jars de Kafka,
    S3A y Delta horneados sin duplicar los de la distribución; sin Ivy ni red para arrancar Spark, usuario `spark` (uid 185).
  - Compose, perfil `streaming`: `spark-master`, `spark-worker` (ofrece 2 núcleos y 2 GB; su ejecutor toma 1 500 MB) y
    `streaming` (el driver, de solo lectura con un volumen en `/tmp`), con límites de memoria de 768 MB, 3,5 GB y
    3 GB; UIs en `127.0.0.1:8080`, `:8081` y `:4040`. Objetivos nuevos: `make docker-build-spark`,
    `make streaming-logs` y `make lakehouse-show`; `make hadolint` y el CI comprueban los dos Dockerfile, e
    `integration.yml` construye la imagen de Spark y ejecuta dentro `driver --version` y `spark-submit --version`.
  - **Variable nueva y obligatoria para el perfil `streaming`: `STREAMHOUSE_STREAMING_CONTROL_TOKEN`** (`make env` la
    genera en los `.env` nuevos; uno anterior tiene que añadirla a mano con `openssl rand -hex 24`, o `make up` con el
    perfil `streaming` se niega a arrancar). Variables opcionales nuevas, comentadas en `.env.example`:
    `STREAMHOUSE_STREAMING_*` (`MASTER`, `BUCKET`, `CHECKPOINT_PREFIX`, `TRIGGER_SECONDS`, `MAX_OFFSETS_PER_TRIGGER`,
    `SILVER_MAX_FILES_PER_TRIGGER`, `WATERMARK`, `BRONZE_RETENTION_DAYS`, `QUARANTINE_RETENTION_DAYS`,
    `CONTROL_PORT`, `DRIVER_MEMORY`, `SHUFFLE_PARTITIONS`, `UI`, `HEARTBEAT_PATH`, `DRIVER_HOST`, `EXECUTOR_MEMORY`,
    `EXECUTOR_CORES`, `CORES_MAX`, `SILVER_CHECKPOINT_NAME` y `FAIL_ON_DATA_LOSS`, la salida del operador cuando la retención de Kafka borró offsets sin leer). Los contadores y
    duraciones tienen que ser positivos, `CONTROL_PORT`, un puerto TCP, y `WATERMARK`, de la forma
    `<n> <second|minute|hour|day>[s]` (`1 hour`, `30 minutes`; `1h` se rechaza al arrancar nombrando la variable).
  - Los tests de Spark necesitan Java 17 o 21 y descargan los jars la primera vez (`~/.ivy2`); el CI usa Java 21 y
    guarda esa caché.
- Simulador de la red de carga, red, tarifas y seudonimización (`streamhouse.producer`): una red reproducible de
  emplazamientos y puntos de carga (`build_network`, con la misma semilla sale la misma red), las tarifas con su IVA y
  la seudonimización de los conductores, un HMAC-SHA256 con un *pepper* secreto que se lee de
  `STREAMHOUSE_PRODUCER_PEPPER` y nunca sale en logs ni en mensajes. **Variable nueva y obligatoria:
  `STREAMHOUSE_PRODUCER_PEPPER`.** `make env` la genera en los `.env` nuevos; un `.env` anterior tiene que añadirla a
  mano (`openssl rand -hex 24`) o `make up` con el perfil `streaming` se niega a arrancar; debe tener al menos 16
  caracteres (uno vacío o más corto se rechaza nombrando la variable, sin repetir su valor). Cambiarla cambia todos los
  seudónimos: el mismo conductor pasa a ser otro en los datos nuevos.
- El manifiesto del simulador no sobrescribe una ejecución anterior: un `run_id` se usa una sola vez (si su directorio
  ya tiene partes, `streamhouse produce` sale con 1 antes de producir; el `run_id` por defecto lleva ahora seis
  hexadecimales aleatorios), y al parar, los registros que no caben en la cola local de Kafka se dan por fallidos al
  instante en vez de esperar hasta 30 s.
- Simulador determinista con arranque caliente: `FleetSimulator` genera sesiones de carga, telemetría, estados, latidos
  y recibos de pago de la flota a partir de una semilla, y la flota empieza en su régimen estacionario
  (`warm_start=True`): la tasa está en torno a la nominal (±5 %) desde los primeros minutos, sin la rampa de una hora de
  una flota vacía. La duración de las sesiones en curso al arrancar se sortea sesgada por longitud, como la de una
  sesión sorprendida en un instante cualquiera.
  `size_network_for_rate` dimensiona la red para los eventos por segundo pedidos.
- Inyección de defectos configurable (`FaultInjector`, `config/faults.yaml`, [ADR-0004](docs/adr/0004-defectos-por-defecto-del-simulador.md)):
  eventos tardíos y muy tardíos, fuera de orden, duplicados, mal formados (JSON truncado, campo ausente, tipo erróneo,
  `schema_version` 9.0 o `event_type` desconocido, de modo que la DLQ recibe todos los motivos de rechazo), desfase del reloj del dispositivo, picos de potencia y `soc` nulo. Cada evento recibe como
  mucho un defecto, con una precedencia fija, y los valores por defecto son los del ADR; `BurstSchedule` añade las
  tormentas de reconexión periódicas (los dispositivos retienen y luego envían de golpe, sin cambiar la tasa media).
- Productor Kafka idempotente y manifiesto Parquet: `KafkaSink` (`acks=all`, idempotencia, zstd) informa de la suerte
  de cada registro, y `ManifestWriter` escribe en Parquet (`<base>/<run_id>/part-NNNNN.parquet`, en un directorio, un
  URI o `s3://bucket/ruta`) lo que se emitió y si el broker lo confirmó, para que un reconciliador demuestre cero
  pérdidas y cero duplicados contra el lakehouse.
- Ejecución en tiempo real y backfill, `topics init` y `produce`: `run` emite hasta `--duration` (lo que vence en el
  último tramo incluido) o hasta SIGTERM (vacía el productor una sola vez, hasta 30 s, y cierra el manifiesto) o, con `--backfill-from` y `--backfill-to`, un intervalo pasado tan
  deprisa como Kafka lo acepta. `streamhouse topics init` crea los seis topics (el de cartas muertas incluido) y se
  puede repetir; `streamhouse produce` imprime los totales en JSON y sale con 1 si algún registro no se entregó.
  `ProducerSettings` lee `STREAMHOUSE_PRODUCER_PEPPER` y `STREAMHOUSE_PRODUCER_PRODUCER_ID`. El runner registra una
  línea de progreso con los contadores cada 10 s (cada 50 000 registros en un backfill), además de una al arrancar y otra
  al parar, y en tiempo real escribe un latido en `/tmp/heartbeat` cada 10 s solo si desde el anterior se confirmó alguna
  entrega o no se envió nada: sin Kafka, el servicio pasa a `unhealthy` en poco más de un minuto (medido: 70 s). `--run-id` solo admite letras,
  dígitos, `.`, `_` y `-` (de 1 a 64), y una tasa que exija más de 9 999 puntos de carga en una región (unos 2 500 ev/s)
  se rechaza antes de arrancar.
- Imagen de la aplicación y servicios de compose: `Dockerfile` en dos etapas (uv 0.13.7 fijado, dependencias de
  `uv.lock` con `--locked`, sin JVM ni uv en la imagen final, usuario sin shell con uid 10001, etiquetas OCI,
  `ENTRYPOINT ["streamhouse"]`) y un `.dockerignore` que cierra el contexto salvo lo que la imagen usa. `compose.yaml`
  suma `topics-init` (perfil `core`, trabajo de un solo uso) y `producer` (perfil `streaming`, con el manifiesto en el
  bucket `STREAMHOUSE_S3_LAKEHOUSE_BUCKET`), los dos con sistema de ficheros de solo lectura, `tmpfs` en `/tmp` y
  `no-new-privileges`; `producer` tiene además un healthcheck sobre el latido y 45 s de plazo para parar;
  `compose.override.yaml` monta `config/faults.yaml` para que los cambios locales valgan al reiniciar. Objetivos nuevos
  de `make`: `docker-build`, `hadolint`, `topics` y `produce`. hadolint (imagen fijada por digest, `.hadolint.yaml` sin
  reglas silenciadas) corre en `make repo-checks` y en el job «Repositorio» del CI; `integration.yml` construye la
  imagen y ejecuta `--version` al fusionar en `main`, y vigila ahora `Dockerfile`, `.dockerignore` y `config/**`.
  `PRODUCER_RATE` (opcional, 50 por defecto) fija los eventos por segundo del servicio.
- Test de integración del productor (`tests/integration/test_producer_kafka.py`): un backfill de más de 2 000 registros
  contra Kafka real; lo leído de los seis topics coincide con lo que el manifiesto da por entregado (mismos
  `event_id`, copias incluidas), las claves y cabeceras son las del contrato y los mal formados son exactamente los que
  el decodificador rechaza.
- Contratos de eventos (`streamhouse.contracts`), modelos y serde: los enums de OCPP 1.6 y un modelo Pydantic v2
  inmutable por cada uno de los seis eventos (sobre común con `event_id` UUIDv7, `schema_version` de mayor 1, fechas con
  zona horaria normalizadas a UTC y `payload` tipado, con las reglas de conector y de importes), más `encode_event` y
  `decode_event`. Los enteros caben en un `BIGINT`; la energía, los importes y el IVA son decimales de dígitos acotados
  que viajan como texto (`"19.44"`) y no se aceptan como números JSON, que pasarían antes por un `float`; y los textos
  libres (`firmware_version`, `tariff_id` e `info`) tienen longitud mínima y máxima. `decode_event` no convierte tipos
  (`"7"` no vale como entero) y solo admite las fechas (RFC 3339 con zona de hasta ±18:00, el límite de Spark) y los
  UUID (8-4-4-4-12 con guiones) en su forma canónica, la misma que publica el esquema. Ante un mensaje que no cumple el
  contrato lanza `ContractError` con un motivo tipificado y un detalle que nombra los campos sin repetir nunca los
  valores recibidos.
- Contratos de eventos, topics, claves y cabeceras: el registro de topics (`TOPICS`, `DLQ_TOPIC` y `ALL_TOPICS`, con
  particiones y retención), `topic_for`, `key_for` (clave de partición: el punto de carga, o la sesión en
  `PaymentReceipt`) y `build_headers` (`schema_version`, `event_type`, `content_type`, `producer_id` y `trace_id` si se
  da, todas con valores en bytes UTF-8). Kafka solo ordena dentro de una partición de un topic, y la clave decide cuál.
- Contratos de eventos, esquemas, DDL y tests de propiedades: el contrato se publica para quien no use Python.
  `schemas/<Evento>.v1.json` es el esquema JSON (Draft 2020-12) de cada uno de los seis eventos y describe el cable, no
  lo que Pydantic admitiría en Python: los decimales son texto canónico, los enteros llevan sus límites de 64 bits, los
  textos libres sus longitudes y las fechas exigen zona horaria; las fechas y los UUID llevan además un `pattern`, el
  mismo que lee el decodificador, porque la mayoría de los validadores no comprueban `format`. Se generan desde los
  modelos con `make schemas` (`streamhouse contracts export-schemas --out schemas`) y un test los compara byte a byte
  con lo que producen, para que no se desvíen. `wire_ddl` da el DDL de Spark con el que `from_json` lee cada evento
  (UUID, fechas, decimales y enumeraciones como `STRING`, enteros como `BIGINT`, medidas como `DOUBLE` y `payload` como
  `STRUCT`); se comprobó con PySpark 4.1.4. Los tests de propiedades (Hypothesis) exigen que cualquier evento válido
  haga el viaje de ida y vuelta y valide contra su esquema, que ningún mensaje, por aleatorio o corrupto que sea, haga
  saltar algo que no sea `ContractError`, y que el decodificador no lea ninguna grafía de una fecha o un UUID que el
  esquema rechace; `jsonschema` entra como dependencia de desarrollo. Los campos, el versionado (un menor solo añade y
  se tolera; un valor nuevo de una enumeración, un tipo de evento o un rango más ancho exigen otro mayor, y otro mayor,
  también `01.0`, es `UNSUPPORTED_SCHEMA_VERSION`), los topics, la DLQ y el orden, que solo se garantiza dentro de una
  partición, están en [docs/contracts.md](docs/contracts.md).
- Prueba de concepto de compatibilidad S3 (`make s3-compat`, `scripts/poc/s3_compat_check.py`): contra el almacén de
  `.env`, Spark 4.1.4 en modo local crea por S3A (hadoop-aws 3.4.2) una tabla Delta 4.4.1 particionada, sin deletion
  vectors, column mapping ni checkpoints v2, y hace 12 appends, lo que fuerza un checkpoint en la versión 10; DuckDB
  1.5.5 la lee con `delta_scan` y obtiene las mismas cifras; y una URL firmada de boto3 se descarga con `urllib` con
  contenido idéntico. Imprime una línea por comprobación y sale con 1 si alguna falla o si algo queda en el almacén:
  todo se escribe bajo `_poc/<id>/` y se borra, también los prefijos vacíos que SeaweedFS conserva. Si el almacén no
  responde falla en unos segundos, sin arrancar Spark, y las claves S3 no salen en ningún mensaje ni en la línea de
  comandos de la JVM. PySpark, delta-spark y DuckDB se instalan de forma efímera con `uv run --with`, sin entrar en las
  dependencias del proyecto. SeaweedFS 4.51 pasa las tres comprobaciones; una ejecución en régimen estable tarda
  19–25 s.
- ADR-0003, «SeaweedFS como almacén S3»: la retirada de MinIO (repositorio archivado y sin imagen en Docker Hub), las
  alternativas (RustFS, Garage, MinIO compilado, AIStor Free y LocalStack) y las consecuencias medidas: el
  calentamiento y la espera al líder del master, `-s3.externalUrl` detrás de un proxy, los directorios vacíos y el
  almacén de un solo nodo.
- `docs/local-dev.md`: guía de la plataforma local con requisitos, comandos, perfiles, puertos, origen de las
  credenciales, cómo se decide que está lista, `make s3-compat` y los problemas más frecuentes. El README suma la
  plataforma local a la puesta en marcha y marca la fase 0 como hecha y la 1 como en curso, y `CONTRIBUTING.md` recoge
  `make test-integration` y que `integration.yml` solo corre con un push a `main` y a mano.
- Tests de integración (`make test-integration`): las tres comprobaciones del smoke y el comando `ops smoke` contra
  Kafka 4.4, SeaweedFS 4.51 (arrancado con el `entrypoint.sh` real) y Postgres 17 en contenedores de Testcontainers,
  con las mismas imágenes y el mismo bloque KRaft que `compose.yaml`. No forman parte de `pytest` ni de la cobertura.
  El workflow `integration.yml` solo se dispara con un push a `main` que toque `src/`, `tests/integration/`,
  `tests/conftest.py`, `uv.lock`, `compose*.yaml`, `deploy/` o el propio workflow, o a mano; nunca en las PR. Descarga
  antes las imágenes de compose para que el tiempo sea predecible.
- `make smoke` (`streamhouse ops smoke`): comprueba que Kafka (metadatos e ida y vuelta de un mensaje único por el
  topic `streamhouse.smoke`), el almacén S3 (existencia de los buckets y escritura, lectura y borrado de un objeto) y
  Postgres (`select 1` y versión del servidor, con plazo para la conexión y para la consulta) responden. Imprime una
  línea por servicio y sale con código 1 si alguno falla, también si no se puede construir el cliente S3, sin
  interrumpir las demás comprobaciones; los detalles nombran el servicio y su endpoint y nunca incluyen secretos.
- Configuración por componente (`KafkaSettings`, `S3Settings` y `DatabaseSettings`, con los prefijos
  `STREAMHOUSE_KAFKA_`, `STREAMHOUSE_S3_` y `STREAMHOUSE_DB_`): cada proceso solo exige los secretos que usa, y
  `STREAMHOUSE_S3_ENDPOINT` debe ser una URL `http://` o `https://` con host y sin usuario ni contraseña (esas van en
  `STREAMHOUSE_S3_ACCESS_KEY` y `STREAMHOUSE_S3_SECRET_KEY`). Los buckets tienen dos mandos que deben coincidir:
  `STREAMHOUSE_S3_BUCKETS` (los que crea `objectstore-init`) y `STREAMHOUSE_S3_LAKEHOUSE_BUCKET`,
  `STREAMHOUSE_S3_EXPORTS_BUCKET` y `STREAMHOUSE_S3_QUALITY_BUCKET` (los que usan los clientes), documentados en
  `.env.example`. El DSN de Postgres pone entre corchetes un host IPv6. Los clientes de Kafka, S3 y Postgres son extras
  opcionales (`producer` y `serving`) y la CLI sigue funcionando sin ellos.
- Plataforma local con Docker Compose (perfil `core`): Kafka 4.4 en modo KRaft, SeaweedFS como almacén S3 con los
  buckets `lakehouse`, `exports` y `quality`, y Postgres 17 con las bases de datos de la aplicación y de Airflow.
  Inicialización idempotente, puertos solo en `127.0.0.1`, Kafka UI en el perfil `ui` y objetivos
  `make env`, `make up`, `make down`, `make down-volumes`, `make ps` y `make logs`. El almacén solo se da por sano
  cuando el master de SeaweedFS tiene líder, y `objectstore-init` escribe un objeto de calentamiento en cada bucket:
  la primera escritura espera a que el master reserve volúmenes (unos 10 s en un arranque en frío, más de 20 s tras
  un reinicio), y así no la hereda el primer cliente real. Cada bucket crece de un volumen en un volumen
  (`WEED_MASTER_VOLUME_GROWTH_COPY_1=1`) en lugar de siete, para que un disco pequeño, como el de un runner de CI,
  tenga huecos para todos los buckets. `make up` espera a que terminen los trabajos de
  inicialización, no solo a que los servicios estén sanos, y solo mira los servicios de los perfiles activos. Postgres
  se da por sano cuando contesta por TCP, no por el socket del servidor temporal del primer arranque, y cada servicio
  declara su política de reinicio (un test lo exige) porque la espera la usa para reconocer los trabajos de
  inicialización. `make env` exige `openssl` y escribe `.env` de forma atómica y con permisos 600, también con
  `--force`. El job Repositorio del CI y `make repo-checks` pasan además shellcheck a los scripts y validan los ficheros
  de compose.
- Proyecto Python con uv (Python 3.12) y CLI `streamhouse` con `--version` y `config show`.
- Configuración por variables `STREAMHOUSE_*` con secretos enmascarados, errores que nombran la variable de entorno
  sin mostrar valores, y logging JSON estructurado configurado desde la CLI.
- Tooling: ruff, mypy estricto, pytest con cobertura mínima del 85 %, pip-audit, pre-commit con gitleaks y Makefile.
- CI en GitHub Actions con dos jobs, Calidad y Repositorio (actionlint y gitleaks), y Dependabot mensual agrupado
  para uv y github-actions (ADR-0002).
- Documentación base: spec de diseño, ADR-0001 sobre el stack y el alcance, plantilla de PR, `SECURITY.md` y
  `CONTRIBUTING.md`.

### Corregido

- **Las imágenes `app` y `airflow` vuelven a pasar el escaneo de Trivy, con dos excepciones menos y ninguna nueva.**
  Debian publicó en `bookworm-security` los arreglos de linux-pam (CVE-2025-6020), zstd (CVE-2026-124851) y zlib
  (CVE-2026-85091) y, como el escaneo usa `--ignore-unfixed`, seis paquetes de las dos imágenes pasaron a contar como
  HIGH; ningún digest publicado de `python:3.12-slim-bookworm` ni la imagen de Airflow 3.3.2 los trae. `Dockerfile`
  los actualiza con `apt`, solo si ya estaban instalados y a versiones exactas. `docker/airflow/Dockerfile` los
  descarga en una etapa `debs` con el `apt` 2.6.2 de `python:3.12-slim-bookworm` y los instala sin red
  (`RUN --network=none`) en el único paso que corre como root, junto con el propio `apt` 2.6.2: el `apt` 2.6.1 de la
  imagen de Airflow es el vulnerable a CVE-2026-109518 al descargar por HTTP y no llega a tocar la red. En Airflow,
  además, `certifi` sube a 2026.10.23 por encima de las constraints oficiales (su línea se filtra, como las de los
  providers) y `pip` a 26.2.2, que lleva dentro un `certifi` ya corregido: CVE-2026-144304 es el mismo aviso que
  `.trivyignore.yaml` exceptuaba como GHSA-6q48-6c7w-9gw2, y la excepción dejó de coincidir cuando la base de Trivy
  pasó a darle identificador CVE. Las excepciones de `certifi` y de `apt` se borran de `.trivyignore.yaml` (quedan
  51) y los umbrales del escáner no cambian. Si Debian retira una de las versiones fijadas, la construcción falla con
  `Version … was not found`: el [runbook](docs/runbook.md#release-fallido-registros-de-despliegue-y-trivyignoreyaml)
  dice qué hacer.
- **El paquete de una versión se construye desde una etiqueta anotada, `server-check` ya no da por bueno un servidor en
  el que no pudo entrar y el servicio se publica solo por IPv4.** Con una etiqueta anotada (`git tag -a`),
  `git show -s --format=%ct <etiqueta>` imprime primero la cabecera y el mensaje del objeto etiqueta (`tag vX.Y.Z`,
  `Tagger: …`) y después la fecha del commit, así que `release.py package --ref vX.Y.Z` fallaba al convertir esa salida
  en número. Ahora pide la fecha del commit al que apunta la etiqueta (`<ref>^{commit}`), y el paquete sale byte a byte
  igual que con `--ref HEAD`. `server-check.sh` entra primero como `deploy`; si `ssh` no abre la sesión o se le corta
  (con `BatchMode`, una clave con frase que no está en el agente no entra), enseña lo que hubiera llegado, imprime
  `FALLA ssh deploy@<host>: no se pudo entrar o la sesión se cortó (¿clave sin cargar? ssh-add <clave>)` y sale con 1,
  en vez de dar por buena la línea `OK ssh root@<host> denegado`, que sin la clave cargada sale siempre. Caddy publica
  `80` y `443` solo en `0.0.0.0` y la salida `dns_records` de Terraform da solo registros `A`: con el contenedor de
  Caddy solo en IPv4, Docker entregaría las conexiones IPv6 con la dirección del puente como origen y el límite de
  fallos de autenticación por IP vería a todos esos clientes como uno solo. La IPv6 primaria del servidor se conserva,
  sin anunciar.
- **Órdenes de la guía y del runbook que fallaban tal como estaban escritas, y textos de memoria al día con las medidas
  publicadas.** La restauración del runbook ya no lleva `sudo -u deploy`: en el servidor solo entra `deploy`, que no
  tiene `sudo`. La guía de despliegue carga la clave de administración con `ssh-add` antes de `server-check`, dice qué
  imprime si no está cargada y pide solo registros `A`. El ADR-0016 y el resumen de esa carga en `docs/performance.md`
  cuentan que el `backfill` de 4 h de la carga aislada a 500 ev/s empezó con el ejecutor muerto por el cgroup
  (`memory.peak` en 4 608,1 MiB y `oom_kill = 1` a los ~2 s; Spark lo reintentó en un ejecutor nuevo), así que esa
  carga no cumple su propio criterio de parada. Lo que la hora a 50 ev/s del stack de producción no midió (el desglose
  y la meseta de `spark-worker`, la rampa de `api` bajo lectura sostenida y el encarecimiento del `MERGE` de sesiones)
  consta como abierto en los ADR-0016 y ADR-0017, `docs/performance.md` y `docs/streaming.md`, con los límites de
  producción como provisionales: falta una medida de ≥ 4 h a 50 ev/s con lectura sostenida y criterio de pendiente, y
  hasta entonces hay que vigilar la primera semana `memory.events` de `spark-worker` y de `api`.
- **De SeaweedFS solo la pasarela S3 escucha en la red.** El master, el servidor de volúmenes y el filer (y sus puertos
  gRPC) atendían sin credenciales a cualquier contenedor de la red interna: a través del filer se podía leer y escribir
  en cualquier bucket sin pasar por las identidades S3, y su gRPC dejaba crear usuarios y políticas. Ahora escuchan
  solo en el loopback de su contenedor (`-ip=127.0.0.1` y `-ip.bind=127.0.0.1`: con solo la segunda el almacén pasa el
  healthcheck, pero el primer `PUT` falla con 500); la pasarela sigue en el `8333` para toda la red, su gRPC (`18333`)
  rechaza las llamadas de administración que no sean locales y los puertos de Iceberg (`8181`) y Lance (`9101`), que
  abría por defecto, se apagan. Los datos ya escritos se leen igual, sin recrear el volumen. En producción el
  despliegue recrea el contenedor al cambiar su entrypoint; en local hay que recrearlo (`make down` y `make up`).
- **El backfill ya no se queda sin memoria con una ventana de millones de registros.** Cacheaba la lectura decodificada
  de Bronze en el heap del ejecutor (la caché por defecto de `persist()`), y en el día simulado un backfill de 4 horas a
  500 ev/s (5,7 millones de registros) murió por `OutOfMemoryError`. Ahora cachea esa lectura y cada `append` en el
  disco local de los ejecutores (`DISK_ONLY`), en lotes de 1 000 filas mientras corre, sin cambiar su resultado
  (idempotencia, cuarentena, `skipped_by_txn`). Reproducido en local con el mismo Spark y una Bronze sintética de la
  misma forma: con 1 500 MB de heap moría con Bronze compactada o sin compactar y con una ventana de 1 hora; ahora
  termina con 768 MB, y lo que pide ya no crece con la ventana ([El backfill](docs/streaming.md#el-backfill)). Lo que
  crece es el disco: unos 350 bytes por registro de la ventana en el `/tmp` de `spark-worker`, en el disco del
  anfitrión. El driver va en la imagen de Spark: hay que reconstruirla (`make docker-build-spark`).
- **`streamhouse gold build` ya no falla de forma intermitente cuando el reloj del sistema retrocede** mientras dbt
  analiza el proyecto. dbt enlaza los nodos comparando marcas del reloj de pared; si el reloj iba hacia atrás, algunos
  nodos se quedaban sin sus dependencias y sus tests se ejecutaban antes que su modelo («dbt was unable to infer all
  dependencies»). Durante la invocación de dbt el reloj ya no retrocede, y si lo hizo se registra un aviso
  `gold_build_clock_stepped_back` con el mayor retroceso absorbido, en segundos
  ([Gold y el reloj](docs/data-model.md#gold-y-el-reloj)).
- **El cliente del plano de control no enseña su token en una traza**: un token con caracteres que no caben en una
  cabecera (un salto de línea final) se rechaza al construir el cliente con un texto fijo; antes, `http.client` lo
  rechazaba al enviar con un error que citaba la cabecera entera.
- **`repr` del cliente del plano de control sin las credenciales de la URL** (`user:password@`), con la misma
  función que el cliente de la demostración.
- **Un cuerpo JSON anidado de más no rompe el cliente del plano de control**: el `RecursionError` de su lectura sale
  como cualquier otro cuerpo que no es JSON, en vez de atravesar el cliente.
- **El despliegue descarga las imágenes antes de parar el driver y ninguna vuelta atrás depende del registro.**
  `deploy.sh` paraba `streaming` y conmutaba `current` antes de descargar, y la vuelta atrás automática volvía a
  descargar. Comprobado con Docker 29.10 y Compose 5.8: las imágenes propias que ya están en disco no se vuelven a
  pedir al registro (llevan digest y `pull_policy: missing`), pero las cinco de terceros se consultan en Docker Hub en
  cada descarga, así que con Docker Hub inaccesible la vuelta atrás fallaba igual y el despliegue acababa en salida
  `3` con el driver ya parado. Ahora, tras el cerrojo y el disco, comprueba el directorio de estado y descarga la
  versión pedida antes de parar nada; si alguna de las dos cosas falla, sale con `4` sin tocar la versión en marcha
  (como mucho deja creado el directorio de estado). La vuelta atrás automática y `rollback` usan las imágenes que ya
  están en disco; un `rollback` sin una versión verificada (`.deployed-tag`) a la que volver se rechaza con `4` sin
  tocar nada, y uno que no pasa las comprobaciones vuelve a levantar la última versión verificada y sale con `1` (`3`
  si tampoco vuelve). Un despliegue cortado entre mover `current` y escribir `.deployed-tag`, o un primer despliegue
  fallido, ya no deja `compose.sh`, `status.sh` ni `restore.sh` en salida `4`, ni se salta la copia nocturna en
  silencio: todos siguen a `current` y avisan de la diferencia. La copia toma además el cerrojo antes de comprobar el
  despliegue, y `remote.sh` ya no da por sano el servidor con la salida `1` ni promete con la `4` que lo que estaba en
  marcha sigue igual ([Desplegar y volver atrás](docs/runbook.md#desplegar-y-volver-atrás)).
- **Alertas de disco y de copia vieja, e ingesta parada desde el arranque.** Un disco lleno o una copia nocturna que
  dejaba de completarse no avisaban en ningún sitio hasta que `deploy.sh` o `backup.sh` se negaban a correr, y un
  driver que arrancaba sin recibir nunca una fila no disparaba `ingest_idle`, porque `last_input_age_s` seguía en
  `null` hasta el primer lote con filas. Ahora cuenta desde el arranque de la query, `/health` añade `host` con el uso
  del disco de los volúmenes de Docker y, en producción (que monta de solo lectura el estado de la copia del
  anfitrión), la edad de la última copia completada, y dos reglas nuevas lo enseñan en `streaming_health` y en la
  página Salud: `disk_high`, aviso por encima del 75 % y crítica por encima del 85 % al que se niegan los guiones
  (`STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT`; en local mira el disco del desarrollador y `0` la apaga), y
  `backup_stale`, aviso si la última copia tiene más de 26 h o no se puede leer cuándo fue
  (`STREAMHOUSE_ALERTS_MAX_BACKUP_AGE_S`) ([Reglas de alerta](docs/observability.md#reglas-de-alerta)).
- **La copia nocturna deja constancia para la alerta y un fallo queda en el journal.** Nada en el servidor guardaba
  cuándo terminó bien la última copia, y una copia fallida solo dejaba la unidad en `failed`. Ahora `deploy.sh`,
  `backup.sh` y `restore.sh` aseguran `/opt/streamhouse/state/` (del usuario `deploy`, `0755`) antes de parar nada,
  porque el driver lo monta de solo lectura sin crearlo: lo crean si falta y, si no es un directorio, no es de `deploy`
  o no admite escritura, se niegan con salida `4`. `backup.sh`, solo si todo fue bien, deja ahí `backup.json` con el
  mismo resumen que añade a `backup.jsonl`, preparado en el directorio padre y movido de una vez, así que un intento
  fallido no rejuvenece la edad que vigila `backup_stale`; si la copia termina pero no puede dejar esa marca, lo dice y
  sale con `1`. `streamhouse-backup.service` lanza al fallar `streamhouse-backup-failed.service`, que escribe una
  línea fija `daemon.err` con la etiqueta `streamhouse-backup`, y `deploy` entra en el grupo `systemd-journal` para
  poder leer el journal sin `sudo`. Todas las órdenes de compose de producción toman la ruta del directorio de
  `lib.sh`, también en el e2e, donde cae en su raíz temporal ([Si la copia falla](docs/runbook.md#si-la-copia-falla)).
