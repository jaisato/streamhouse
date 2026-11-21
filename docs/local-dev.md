# Plataforma local

Guía de la plataforma de desarrollo: qué levanta, cómo se maneja, cómo sabe que está lista y qué hacer cuando algo
falla. La arquitectura y sus motivos están en la [especificación de diseño](design/2026-11-02-streamhouse-design.md)
(sección 9) y en los [ADR](adr/README.md); el del almacén S3 es el
[ADR-0003](adr/0003-seaweedfs-como-almacen-s3.md).

## Requisitos

| Herramienta | Versión | Para qué |
|---|---|---|
| Docker Engine con Compose | Compose v2 o posterior (probado con Docker 29.9 y Compose 5.6) | `make up`, `make test-integration` |
| [uv](https://docs.astral.sh/uv/) | 0.13 o superior | dependencias y CLI; gestiona Python 3.12 |
| `bash`, `make` y `openssl` | bash 4 o superior (los scripts usan `mapfile`); `make` y `openssl`, los del sistema | `make env` genera los secretos con `openssl rand` |
| Java | 17 o 21 | solo `make s3-compat` (y los tests de PySpark a partir de la fase de streaming) |

El perfil `core` descarga unos 1,9 GB de imágenes (Kafka 705 MB, SeaweedFS 735 MB y Postgres 424 MB) y en reposo
ocupa unos 620 MiB de RAM (Kafka 456, SeaweedFS 136 y Postgres 24 MiB).

## Primer arranque

```bash
make install    # dependencias de uv.lock: todas las extras y los grupos dev y airflow, como el CI
make env        # crea .env con secretos aleatorios
make up         # levanta la plataforma y espera a que esté lista
make smoke      # Kafka, el almacén S3 y Postgres responden
```

La primera vez, `make up` construye además la imagen de la aplicación (`streamhouse-app:local`, unos minutos): el
trabajo `topics-init` del perfil `core` la usa para crear los topics de Kafka. Las siguientes veces la reutiliza;
`make docker-build` la reconstruye tras cambiar el código.

`make smoke` imprime una línea por servicio y sale con 1 si alguno falla:

```text
OK     kafka         84 ms  kafka localhost:9092: 1 broker(s); ida y vuelta por streamhouse.smoke[0]@10
OK     s3            21 ms  s3 http://localhost:8333: buckets lakehouse, exports, quality; put/get/delete de _smoke/5143361d…
OK     postgres       6 ms  postgres localhost:5432/streamhouse: PostgreSQL 17.11
```

## Comandos

| Comando | Qué hace |
|---|---|
| `make env` | Crea `.env` a partir de `.env.example` con secretos aleatorios y permisos 600. Si ya existe no lo toca: `./scripts/gen-env.sh --force` lo regenera. |
| `make up` | Levanta los perfiles de `COMPOSE_PROFILES` (por defecto `core`) y espera a que estén listos. |
| `make smoke` | Comprueba que Kafka, el almacén S3 y Postgres responden (`streamhouse ops smoke`, con la configuración de `.env`). |
| `make test-integration` | Tests de integración contra Kafka, SeaweedFS y Postgres reales, en contenedores propios de Testcontainers. Necesita Docker, pero no `make up` ni `.env`: usan puertos aleatorios y credenciales de prueba, y tardan unos 23 s. El workflow `integration.yml` (solo a mano) ejecuta `uv run pytest -m integration tests/integration`, el mismo comando que este objetivo. |
| `make s3-compat` | Prueba de compatibilidad S3: Spark con Delta por S3A, DuckDB y una URL firmada, contra el almacén de `.env`. Necesita `make up` y Java 17 o 21 (ver [más abajo](#compatibilidad-s3-make-s3-compat)). |
| `make topics` | Crea los topics de Kafka desde el host (`streamhouse topics init` con el `.env`). Necesita `make up`. |
| `make produce` | Ejecuta el simulador desde el host (`streamhouse produce`) hasta Ctrl+C: `RATE=100 make produce` cambia los eventos por segundo (50 por defecto) y el manifiesto queda en `./manifests/` y las tablas de referencia en `./reference/`. Necesita `make up`. |
| `make docker-build` | Construye la imagen de la aplicación, `streamhouse-app:local`. |
| `make docker-build-spark` | Construye la imagen de Spark, `streamhouse-spark:local` (master, worker y driver), con las versiones de `docker/versions.env`. Ver [Streaming](#streaming-perfil-streaming). |
| `make docker-build-airflow` | Construye la imagen de Airflow, `streamhouse-airflow:local`, con los DAG horneados y las versiones de `docker/versions.env`. Ver [Orquestación](#orquestación-perfil-orchestration). |
| `make hadolint` | Comprueba los tres Dockerfile (`Dockerfile`, `docker/spark/Dockerfile` y `docker/airflow/Dockerfile`) con hadolint (imagen fijada por digest). Forma parte de `make repo-checks`. |
| `make streaming-logs` | Sigue los logs del driver de streaming (`docker compose logs -f streaming`). |
| `make airflow-logs` | Sigue los logs de `airflow-init`, `airflow-apiserver`, `airflow-scheduler` y `airflow-dag-processor`, sea cual sea `COMPOSE_PROFILES`. |
| `make test-dags` | Tests de los DAG (`tests/dags`, con el grupo `airflow`): integridad, horarios, pools, plazos y la lista blanca del operador Docker. Unos segundos; forma parte de `make ci`. |
| `make dbt-test` | `streamhouse gold build --target ci`: `dbt build` de Gold sobre las tablas pequeñas de `tests/fixtures/lakehouse`, sin S3 ni stack, con los marts en `target/gold/`. Unos 5 s; forma parte de `make ci` y es un paso del CI. Ver [Gold](#gold-dbt). |
| `make gold-build` | `streamhouse gold build --target prod`: Gold desde el lakehouse de S3 a `s3://lakehouse/gold/`, con el `.env`. Necesita `make up` y el perfil `streaming` (o datos ya escritos). Es lo mismo que hace el DAG `silver_to_gold_dbt`. |
| `make gx-validate DATE=<día>` | Great Expectations sobre las cuatro capas de ese día UTC (`streamhouse quality validate --layer all`), con el `.env`: resultados y Data Docs en `s3://quality/`. Sale con 1 si falla una expectativa `critical` y con 2 si no se puede leer una tabla o subir el resultado ([quality.md](quality.md)). Necesita `make up`. |
| `make art10-report DATE=<día>` | Informe de representatividad y sesgos del Art. 10 de ese día frente a los 7 anteriores (`streamhouse quality art10-report`), en `s3://quality/art10/`. Ver [ai-act-art10-audit.md](ai-act-art10-audit.md). Necesita `make up`. |
| `make api-migrate` | Lleva la base de la API a la última revisión de sus migraciones (`streamhouse api migrate`, con el `.env`). Es lo que hace el trabajo `api-migrate` del perfil `serving`. Necesita `make up`. |
| `make api-serve` | Sirve la API desde el host en `127.0.0.1:8000`, un solo proceso (`streamhouse api serve`, con el `.env`), así que con el perfil `serving` parado. Ver [API](#api-perfil-serving). |
| `make api-audit-verify` | Recorre la cadena de auditoría de la API, la compara con su ancla más reciente del bucket de calidad y sale con 1 si se rompe o no cuadra con el ancla (`streamhouse api audit verify`). Necesita `make up`. |
| `make api-sweep` | Barre una vez (`streamhouse api sweep`, con el `.env`): audita las concesiones caducadas, recupera las exportaciones abandonadas (a la cola, o fallidas si agotaron sus intentos), caduca las que han pasado su plazo, borra del bucket los ficheros de las caducadas y fallidas y escribe el ancla diaria de la auditoría ([El barrido](api.md#el-barrido)). Sale con 1 si falla algún paso. Necesita `make up` y la base de la API migrada. Si no corre el DAG `portability_sweep` (perfil `orchestration`, despausado), nadie más barre: lánzalo a mano o desde un cron cada hora. |
| `make export-run` | Escribe a mano hasta 10 exportaciones pendientes (`streamhouse api exports run`, con el `.env`), sin esperar al trabajador de la API: lo mismo que hace su hilo. Imprime `exports: N claimed, M succeeded, K failed` y sale con 1 si la base o el almacén no responden ([Las exportaciones](api.md#las-exportaciones)). Necesita `make up`. |
| `make api-keys` | Crea una clave de cada rol para probar (`streamhouse api keys demo`, con el `.env`): `holder` para el conductor con más sesiones del lakehouse, `third_party` y `operator`. Las escribe una sola vez en stdout, una línea `<rol> <clave>` por clave. Necesita `make up` y datos en el lakehouse. No es idempotente: cada ejecución crea tres claves más, y las anteriores siguen valiendo hasta que se revocan. |
| `make openapi` | Regenera `docs/openapi.json` desde las rutas de la API, sin base ni ajustes. Un test falla si el fichero versionado no coincide. |
| `make lakehouse-fixtures` | Regenera `tests/fixtures/lakehouse` con Spark local (Java 17 o 21): las tablas Delta y de referencia que lee `--target ci`. Los tests comparan una regeneración con lo versionado. |
| `make lakehouse-show` | Lista las once tablas del lakehouse con sus filas, versión y protocolo (`streamhouse lakehouse show`, con DuckDB y el `.env`). Necesita `make up`. |
| `make streaming-health` | Salud de cada query del driver de streaming y el último mantenimiento (`GET /health` del plano de control); sale con 1 si alguna no está sana. Necesita el perfil `streaming`. |
| `make optimize`, `make compact`, `make vacuum`, `make retention` | Mantenimiento de las tablas en el driver de streaming: compactación (con Z-order donde toca), compactación sin Z-order de los ficheros pequeños de ayer y de hoy, borrado de ficheros de más de 7 días y retención de Bronze y de la cuarentena ([streaming.md](streaming.md#plano-de-control)). Una operación a la vez. |
| `make backfill HOURS=2` | Inserta en Silver los eventos tardíos de las últimas `HOURS` (24 por defecto) de Bronze que Silver descartó, de forma idempotente. |
| `make chaos` | Caos reproducible ([runbook](runbook.md#caos-reproducible)): en un proyecto de compose aislado (`streamhouse-chaos`, volúmenes nuevos y sin puertos en el host) produce 6 minutos a 200 eventos/s, tumba con `SIGKILL` el worker, el driver y el broker, espera a que vuelvan, rellena y reconcilia en modo estricto. Unos 12 minutos; reconstruye antes las dos imágenes. `SEED=` y `MINUTES=` lo cambian; informe en `chaos-report.json`. Usa `.env` (`ENV_FILE=` para otro). |
| `make chaos-plan` | Imprime los instantes de cada caída y los comandos de `make chaos`, sin ejecutar nada. |
| `make perf` | Rendimiento del pipeline ([performance.md](performance.md)): en un proyecto de compose aislado (`streamhouse-perf`, volúmenes nuevos por tasa y sin puertos en el host) produce `MINUTES` (6) minutos a cada tasa de `PERF_RATES` (`500,1000,2000`), descarta los 2 primeros y mide con DuckDB filas por minuto, latencias p50/p95/p99 y retraso de Kafka, más memoria y CPU con `docker stats`. Unos 12 minutos por tasa; reconstruye antes las dos imágenes. `SOAK=45` añade una prueba de resistencia de 45 minutos a 500 ev/s. Informes JSON en `perf/` (fuera de git) y una tabla Markdown en la salida. Usa `.env` (`ENV_FILE=` para otro). |
| `make perf-day` | El día simulado de la compactación horaria ([performance.md](performance.md#la-compactación-horaria-un-día-simulado)): en un proyecto aislado (`streamhouse-perf-day`, con la API), 190 minutos a 500 ev/s, una compactación en los minutos 60, 120 y 180, la API y los ficheros de las particiones recientes cada 5 minutos, la memoria de cada contenedor cada minuto, y al final el backfill, la reconciliación estricta y dos `OPTIMIZE` nocturnos. Unas 3 h 30 min, empezando antes de las 19:50 UTC (si no, sale con 2). La medición del 13-11 salió con 1: el backfill de 4 horas del final murió por falta de memoria en el ejecutor ([performance.md](performance.md#el-resultado-salida-1)); desde la PR 17 el backfill cachea en disco y no en el heap, y la medición está por repetir. No construye imágenes: usa las de `IMAGE_TAG`. Informe en `perf/perf-day.json`, con lo medido en bruto al lado. Usa `.env` (`ENV_FILE=` para otro). |
| `make bench` | Micro-benchmarks con pytest-benchmark (`tests/perf`): el decodificador, `typed_payload` y `write_silver_batch` sobre 20 000 filas en Spark local (unos 2 minutos). El CI los ejecuta y compara con `tests/perf/baseline.json` (falla por encima de 3 veces la media). |
| `make bench-save` | Lo mismo, guardando el resultado en `tests/perf/baseline.json`. La referencia que vale es la del runner del CI: ver [CONTRIBUTING](../CONTRIBUTING.md#micro-benchmarks-y-su-referencia). |
| `make prod-config` | Valida e imprime la configuración fusionada de `compose.yaml` + `compose.prod.yaml` con variables ficticias (sin levantar contenedores). Forma parte de `make repo-checks`. |
| `make caddy-validate` | Valida `deploy/caddy/Caddyfile` tanto con ACME como con `tls internal` usando la imagen fijada de Caddy. Forma parte de `make repo-checks`. |
| `make tf-validate` | Ejecuta `terraform init -backend=false` y `terraform validate` en un contenedor efímero sobre `infra/terraform`. Forma parte de `make repo-checks`. |
| `make cloud-init-check` | Valida el esquema de `infra/terraform/cloud-init.yaml.tftpl` renderizado contra `cloud-init schema` en Ubuntu 24.04. Forma parte de `make repo-checks`. |
| `make docs-check` | Comprueba enlaces relativos, anclas de GitHub, columna `Fuente` de las cifras del `README.md`, frases caducadas y posibles secretos en la documentación (`scripts/check_docs.py`, `< 1 s`). Forma parte de `make repo-checks` y del CI. |
| `make image-scan` | Escanea con Trivy (`--ignore-unfixed`, `.trivyignore.yaml`) las tres imágenes propias (`app` y `airflow` bloquean HIGH/CRITICAL; `spark` bloquea CRITICAL) e informa de las de terceros. |
| `make e2e` | Levanta el stack completo de producción en local en un proyecto aislado (`streamhouse-e2e`, Caddy con `tls internal` en `127.0.0.1:18443`, seis identidades S3 y rol `streamhouse_app`, sin tocar `streamhouse-*:local`), pasa por el guardián `ssh-gate` y ejecuta `tests/e2e` ([más abajo](#verificación-de-producción-en-local-make-e2e)). `KEEP=1` conserva el stack al acabar; `make e2e-down` lo destruye. |
| `make prod-soak` | Con el stack de `make e2e KEEP=1` en marcha, mide 60 minutos a 50 ev/s en los 14 servicios de larga duración (`docker stats` + cgroup v2: `memory.peak`, `anon`, `max`, `oom_kill`, swap) y escribe `docs/perf/perf-prod-local.json`. |
| `make dab-sample`, `make dab-expected` | Exportan una muestra de paridad (`SOURCE=fixtures\|lakehouse`) a `target/parity/<sample_id>/` con DuckDB y calculan `expected.json` en local con Spark + dbt-duckdb ([databricks.md](databricks.md)). |
| `make dab-cli`, `dab-validate`, `dab-deploy`, `dab-upload`, `dab-run`, `dab-parity`, `dab-destroy` | Instalan el Databricks CLI fijado por SHA-256 en `.tools/bin/` y gestionan el ciclo completo del bundle de paridad sobre Databricks Free Edition ([databricks.md](databricks.md)). |
| `make ps` | Estado de todos los servicios, también los parados. |
| `make logs` | Sigue los logs: `make logs SERVICE=objectstore` para un solo servicio. |
| `make down` | Para todos los servicios y conserva los volúmenes. |
| `make down-volumes` | Para todos los servicios y borra sus volúmenes: Kafka, el almacén S3 y Postgres vuelven a empezar vacíos. |

`make help` lista todos los objetivos del proyecto.

## Perfiles

`make up` levanta los perfiles de la variable `COMPOSE_PROFILES`, que `.env` fija en `core`. Una variable del entorno
tiene prioridad sobre `.env`, así que se puede cambiar para una sola orden:

```bash
COMPOSE_PROFILES=core,ui make up    # core y Kafka UI
```

`make down`, `make down-volumes` y `make ps` usan `--profile '*'`: paran y muestran todo, sea cual sea la variable.

| Perfil | Servicios | Estado |
|---|---|---|
| `core` | `kafka`, `objectstore` (SeaweedFS), `objectstore-init` y `topics-init` (trabajos de un solo uso que crean los buckets y los topics) y `postgres` | disponible |
| `ui` | `kafka-ui` | disponible |
| `streaming` | `producer` (simulador de la red de carga), `spark-master`, `spark-worker` y `streaming` (el driver de Spark que escribe Bronze, Silver y los agregados) | disponible; ver [Simulador](#simulador-perfil-streaming) y [Streaming](#streaming-perfil-streaming) |
| `orchestration` | `docker-socket-proxy`, `airflow-init` (trabajo de un solo uso), `airflow-apiserver`, `airflow-scheduler` y `airflow-dag-processor` | disponible; ver [Orquestación](#orquestación-perfil-orchestration) |
| `serving` | `api-migrate` (trabajo de un solo uso que migra la base de la API), `api` (la API de portabilidad) y `dashboard` (el cuadro de mando) | disponible; ver [API](#api-perfil-serving) y [Cuadro de mando](#cuadro-de-mando-perfil-serving) |

## Simulador (perfil `streaming`)

```bash
COMPOSE_PROFILES=core,streaming make up
```

Además del perfil `core`, levanta dos servicios que comparten la imagen de la aplicación (`streamhouse-app:local`, que
compose construye con el `Dockerfile` si no existe; `make docker-build` la reconstruye):

- **`topics-init`** (perfil `core`): trabajo de un solo uso que ejecuta `streamhouse topics init` contra `kafka:19092`.
  Crea los seis topics (los cinco de eventos y `ev.dlq`) con sus particiones y su retención, y termina con código 0;
  repetirlo no cambia nada. Kafka no crea topics por su cuenta.
- **`producer`**: espera a `topics-init` y a `objectstore-init` y ejecuta `streamhouse produce --rate ${PRODUCER_RATE:-50}
  --faults /app/config/faults.yaml --manifest s3://${STREAMHOUSE_S3_LAKEHOUSE_BUCKET:-lakehouse}/manifests`. Simula la
  red de carga en tiempo real y publica en Kafka con un productor idempotente; la marca de tiempo de cada mensaje
  es su `emit_at`, nunca posterior a la hora actual (en un backfill, tiempo virtual como `event_time`; el broker
  borra por retención lo que sea más antiguo que la del topic). La flota arranca en su estado estacionario
  (`warm_start`): la tasa está en torno a la nominal (±5 %) desde los primeros minutos, sin la rampa de una hora de
  una flota vacía. `PRODUCER_RATE` (eventos por segundo, 50 por defecto) se puede fijar en `.env` (está
  comentada en `.env.example`) o en la orden: `PRODUCER_RATE=200 COMPOSE_PROFILES=core,streaming make up`. El máximo
  es de unos 2 500 ev/s con la configuración por defecto: la región más poblada no puede tener más de 9 999 puntos de
  carga, y `produce` rechaza una tasa mayor antes de arrancar.

### El pepper

`STREAMHOUSE_PRODUCER_PEPPER` es obligatoria: compose no arranca sin ella, igual que sin las claves S3. Es el secreto del
HMAC-SHA256 que convierte el identificador de cada conductor en un seudónimo estable, y debe tener al menos 16
caracteres: `produce` rechaza uno vacío o más corto nombrando la variable (sin repetir su valor). Un `.env` anterior a
esta variable tiene que añadirla (`make env` solo rellena un `.env` nuevo, con 48 caracteres hexadecimales; a mano,
`STREAMHOUSE_PRODUCER_PEPPER=$(openssl rand -hex 24)`).
**Cambiarla cambia todos los seudónimos**: el mismo conductor simulado pasa a ser otro, así que los datos nuevos ya no
se pueden cruzar con los emitidos antes. En un entorno de pruebas da igual; en uno con datos que se conservan, no se toca.

### Salud y parada

Cada 10 s el runner escribe una línea de progreso en el log (JSON, solo contadores: `produced`, `delivered`, `failed`,
`in_flight`, `queued` y `by_fault`; nunca cargas, claves ni el pepper), más una al arrancar (tamaño de la flota, tasa,
modo, `run_id` y `producer_id`) y otra al parar con los totales. `make logs SERVICE=producer` las muestra.

En cada uno de esos instantes escribe también `/tmp/heartbeat`, pero solo si desde el latido anterior Kafka confirmó al
menos una entrega o no se envió nada (la retención de una ráfaga, en la que los dispositivos no envían, es sana). Si
envía durante un intervalo entero sin que se confirme ninguna entrega (Kafka caído: los mensajes esperan en la cola del
productor hasta 10 minutos), el latido envejece. El healthcheck exige que el último tenga menos de 30 s (tres latidos),
y lo comprueba cada 15 s, con tres fallos seguidos para darlo por perdido: el servicio pasa a `unhealthy` poco más de
un minuto después de perder Kafka (medido: 70 s, con `docker compose stop kafka`); el `start_period` es de 90 s porque la
primera vez construye una flota grande antes del primero. `make up` espera a que `producer` esté `healthy`. El latido y
el healthcheck valen solo para el servicio en tiempo real: un backfill no escribe latido y no es un servicio (registra
el progreso cada 50 000 registros).

Al parar (SIGTERM o Ctrl+C), los registros que no caben en la cola local del productor (Kafka caído y la cola llena) se
dan por fallidos al instante, en vez de esperar sitio hasta 30 s; así el vaciado final queda dentro de los 30 s de
`close()` y del plazo de 45 s del servicio, y esos registros constan en el manifiesto como no entregados.

El contenedor tiene el sistema de ficheros de solo lectura (con un `tmpfs` en `/tmp` para el latido), no puede ganar
privilegios y corre como el usuario `streamhouse` (uid 10001, sin shell). `docker compose stop producer` envía SIGTERM:
el runner vacía el productor una sola vez (hasta 30 s; lo que no se entregue en ese plazo se abandona y el manifiesto
lo da por no entregado) y escribe el manifiesto, y compose espera hasta 45 s antes de matarlo.

El simulador no guarda estado entre arranques: cada arranque (un `restart`, un `make down && make up`) vuelve a sembrar
la flota y los contadores, las sesiones que estaban abiertas al parar nunca reciben su `SessionEnded`, y la flota
caliente del arranque siguiente emite el `SessionEnded` de sesiones cuyo `SessionStarted` nunca se vio. Silver tiene que
tolerar ambas cosas.

`compose.override.yaml` monta `config/faults.yaml` en el contenedor: edítalo y ejecuta `docker compose restart producer`
para probar otras tasas de defectos (ver el [ADR-0004](adr/0004-defectos-por-defecto-del-simulador.md)).

### Mirar lo que publica

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 \
  --topic ev.telemetry.meter_values --from-beginning --max-messages 3 --property print.headers=true
```

### El manifiesto

Al parar el servicio, `producer` escribe en Parquet lo que emitió y si Kafka lo confirmó (una fila por registro: `run_id`,
`event_id`, `event_type`, `topic`, `fault`, `delivered`, `emitted_at`) en
`s3://lakehouse/manifests/<run_id>/part-NNNNN.parquet` (el bucket es `STREAMHOUSE_S3_LAKEHOUSE_BUCKET`), donde
`run_id` es la hora UTC de arranque más seis hexadecimales aleatorios (`20261104T093000Z-3fa91c`, para que dos
productores arrancados en el mismo segundo no coincidan); `--run-id` solo admite letras, dígitos, `.`, `_` y `-` (de 1 a
64), porque nombra un directorio. Un `run_id` se usa una sola vez: si su directorio ya tiene algún `part-*.parquet`, el
simulador se niega a arrancar (salida 1, antes de producir nada) y nunca borra ni renumera lo que hay. Es lo que un
reconciliador compara con el lakehouse para demostrar cero pérdidas y cero duplicados. Desde el host, con `make produce`,
va a `./manifests/` (ignorado por git).

### Las tablas de referencia

Al arrancar, y antes de producir, el simulador escribe las tablas de referencia de la red que simula, porque los eventos
no llevan el sitio ni el modelo del punto de carga y las agregaciones las necesitan: `charge_points`, `sites` y
`tariffs`, un Parquet por tabla en `s3://lakehouse/reference/<tabla>/part-00000.parquet` (desde el host, en
`./reference/`, ignorado por git). Son Parquet plano, sin log de Delta, porque el driver de streaming es el único
escritor de Delta ([ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md)); Spark y DuckDB las leen como tablas
estáticas. Con la misma semilla y la misma tasa salen los mismos bytes, y cada ejecución las sobrescribe sin dejar la
tabla sin fichero (escribe el nuevo y después borra los antiguos). Reiniciar el productor con otra `--rate` cambia la
red, y con ella la referencia, con el driver en marcha: no hace falta reiniciarlo, porque las queries que la usan la
vuelven a leer en cada micro-lote que escriben, y un punto de carga nuevo cuenta desde el siguiente
([streaming.md](streaming.md#las-tablas-de-referencia)). Nunca se exportan los conductores. Cambia el destino con
`--reference` o desactiva la exportación con `--no-reference`.

### Backfill

Un backfill emite un intervalo pasado tan deprisa como Kafka lo acepta, sin esperar. Es una ejecución puntual, no un
servicio: desde el host,

```bash
uv run streamhouse produce --rate 100 --faults config/faults.yaml --manifest manifests \
  --backfill-from 2026-11-01T00:00:00Z --backfill-to 2026-11-01T06:00:00Z
```

o en la red de compose, con `docker compose run --rm --no-deps producer produce --backfill-from ... --backfill-to ...
--manifest s3://lakehouse/manifests` (el `command` del servicio se sustituye entero, así que hay que repetir lo que
haga falta). Imprime los totales (`produced`, `delivered`, `failed`) en JSON y sale con 1 si algún registro no se
entregó.

Si generas varios días de historia para probar el informe del Art. 10 ([quality.md](quality.md),
[ai-act-art10-audit.md](ai-act-art10-audit.md)), hay dos cosas que tener en cuenta. La **retención**: el broker borra por retención los mensajes
más antiguos que la de su topic (`ev.telemetry.heartbeat`, 2 días; los demás, de 7 a 30), y el tiempo de un backfill es
virtual; sube `retention.ms` del topic en ese proyecto antes de producir, con
`kafka-configs.sh --alter --entity-type topics --entity-name <topic> --add-config retention.ms=<ms>`. Y el **orden**:
el driver debe consumir cada backfill hasta el final antes de que empiece el siguiente, porque las marcas de agua
descartan como tardío lo que llegue con un tiempo de evento menor que el ya visto (produce primero la historia más
antigua y comprueba con `make lakehouse-show` que Bronze y Silver dejaron de crecer). Si mezclas dos backfills en el
topic, Spark los lee a la vez por particiones y la marca de agua tira gran parte del más antiguo. Y el **tamaño de la
ventana** del backfill horario: una ventana de 2 horas que contenga millones de registros (toda una historia ingerida de
golpe, 7,87 M filas) mató al ejecutor de Spark por memoria (código de salida 52); a 50 ev/s una hora son unos 180 000
registros y cabe sin problema. Eso fue antes de la PR 17: desde entonces el backfill cachea en el disco local y el heap
que pide ya no crece con la ventana; lo que crece es el disco del worker, unos 350 bytes por registro
([El backfill](streaming.md#el-backfill)).

### La imagen

`make docker-build` construye `streamhouse-app:local` (`Dockerfile` en dos etapas: uv resuelve `uv.lock` con `--locked`
y la imagen final solo lleva el entorno virtual, sin uv, sin compiladores y sin JVM). Lleva los extras `producer` (el
simulador), `serving` (`ops smoke` y la API: FastAPI, uvicorn, SQLAlchemy, Alembic y psycopg) y `lakehouse` (DuckDB y
PyArrow, sin Spark: `lakehouse show` y `reconcile`, que la tarea `lakehouse_reconcile` de Airflow ejecuta en esta
imagen), `quality` (dbt, Great Expectations, pandas y PyArrow) y `dashboard` (Streamlit, para el cuadro de mando), más
el proyecto dbt (`/app/dbt`) y las extensiones `httpfs` y `delta` de DuckDB horneadas en `/app/duckdb-extensions`,
para que las tareas de Airflow no necesiten red ni `$HOME`. Ocupa 1,85 GB: el extra `quality` añade cerca de 1 GB (las
extensiones, 107 MB) y el extra `dashboard`, unos 150 MB (la imagen ocupaba 1,70 GB sin él). El contexto de construcción
lo cierra `.dockerignore`: ni `.env` ni `.git` entran en una capa. `make hadolint` comprueba el `Dockerfile`, y el CI lo
hace en cada PR; la imagen solo se construye en `integration.yml`, que se lanza a mano.

## Calidad de datos y Art. 10

Con datos en el lakehouse (`make up` y el perfil `streaming`), `make gx-validate DATE=<día>` valida las cuatro capas
de ese día y deja resultados y Data Docs en `s3://quality/`; `make art10-report DATE=<día>` escribe el informe del
Art. 10. `--source ci` (`uv run streamhouse quality validate --date 2026-11-02 --source ci`, después de `make dbt-test`)
valida las tablas de `tests/fixtures/lakehouse` sin S3 y deja la salida en `target/quality/`. Las suites, las severidades,
los códigos de salida y cómo leer un fallo están en [quality.md](quality.md); la metodología del Art. 10, en
[ai-act-art10-audit.md](ai-act-art10-audit.md). Los DAG `quality_gx` y `art10_bias_report` lo hacen cada día a las
04:00 y 04:30 UTC sobre el día anterior, en contenedores de la imagen de la aplicación.

## Streaming (perfil `streaming`)

El perfil `streaming` levanta también Spark: un clúster standalone de una máquina (`spark-master` y `spark-worker`, que
ofrece 2 núcleos y 2 GB, `SPARK_WORKER_MEMORY: 2g`, de los que su ejecutor toma 1 500 MB) y el driver `streaming`, que
ejecuta
`streamhouse streaming run --queries bronze,silver,cp_metrics_1m,site_power_15m,charging_sessions`, cinco queries en
una JVM. Escribe los registros de Kafka en la tabla Delta `bronze_events` del bucket `lakehouse`; desde ella, los
eventos validados en las seis tablas de Silver, y los rechazados en `silver_quarantine` y en el topic `ev.dlq`; y desde
Silver, los agregados `cp_metrics_1m` (por conector y minuto), `site_power_15m` (por sitio, ventanas de 15 minutos) y
`charging_sessions` (una fila por sesión). Los dos últimos necesitan las [tablas de
referencia](#las-tablas-de-referencia) que el productor exporta a `s3://lakehouse/reference/` al arrancar. La
arquitectura, las tablas, el latido, el plano de control y cómo inspeccionarlas están en [streaming.md](streaming.md);
las decisiones, en el [ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md), el
[ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md) y el
[ADR-0007](adr/0007-ventanas-sesiones-y-backfill.md).

```bash
COMPOSE_PROFILES=core,streaming make up
make ps                 # spark-master, spark-worker, producer y streaming en healthy
make streaming-logs     # una línea query_progress por micro-lote con datos de cada una de las cinco queries
make streaming-health   # 200 y "status": "ok" cuando las cinco han arrancado y progresan
make lakehouse-show     # filas y versión de las once tablas: Bronze, las seis de Silver, la cuarentena y los tres agregados
```

Los cubos de 1 minuto tardan unos 10 minutos en aparecer (su marca de agua) y las ventanas de sitio, uno o dos minutos
más; las sesiones, segundos (medido en un stack vacío: los primeros cubos, a los 15,5 minutos de arrancar el productor;
las primeras ventanas de sitio, a los 18; las primeras sesiones, en el primer minuto).

El driver sirve su plano de control en `127.0.0.1:8090` (`compose.override.yaml`), con el token
`STREAMHOUSE_STREAMING_CONTROL_TOKEN` de `.env`. `make optimize`, `make compact`, `make vacuum`, `make retention` y
`make backfill HOURS=2` lanzan el mantenimiento y el backfill dentro del driver, el único escritor Delta, y esperan su
resultado en JSON; una segunda operación mientras corre otra responde 409. Con el perfil `orchestration`, los DAG de
Airflow los programan ([orchestration.md](orchestration.md)); qué hace cada uno y con qué frecuencia lanzarlo, en
[streaming.md](streaming.md#plano-de-control). Qué hacer cuando cae una pieza, los tardíos, los reinicios y la cadencia
del mantenimiento, en el [runbook](runbook.md).

Los defectos que el productor inyecta (`config/faults.yaml`) llegan a la cuarentena y a la DLQ. Para ver los primeros
registros de `ev.dlq` con sus cabeceras (la última es `x-dlq-reason`):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic ev.dlq --from-beginning --max-messages 5 --property print.headers=true --property print.key=true
```

Con el perfil `ui`, Kafka UI (`127.0.0.1:8089`) enseña lo mismo. Para comprobar que un reinicio no duplica nada,
reinicia el driver con el productor en marcha (`docker compose restart streaming`), espera a que `make streaming-health`
vuelva a dar 200 y compara `count(*)` con el recuento distinto de la clave de cada tabla: `event_id` en Silver,
`session_id` en `charging_sessions`, `(charge_point_id, connector_id, window_start)` en `cp_metrics_1m` y
`(site_id, window_start)` en `site_power_15m` (las consultas, en
[streaming.md](streaming.md#inspeccionar-el-lakehouse)).

- **La imagen.** Los tres servicios usan `streamhouse-spark:local` (`docker/spark/Dockerfile`: la imagen oficial de
  Spark 4.1.4 con Java 21, Python 3.12, el proyecto y los jars de Kafka, S3A y Delta horneados). El primer `make up`
  con el perfil la construye (unos 2 minutos, con red: Ivy descarga los jars); después se reutiliza, y
  `make docker-build-spark` la reconstruye tras cambiar el código o `docker/versions.env`. Ocupa unos 3,3 GB en disco;
  con las imágenes de `core` y la de la aplicación, el perfil necesita unos 6 GB de imágenes.
- **Ejecución desde el host.** `uv run streamhouse streaming run` no usa la imagen: PySpark de pip no trae los jars de
  Kafka, S3A y Delta, así que el driver los resuelve con Ivy la primera vez (con red, en `~/.ivy2`, la misma caché que
  usan los tests). Dentro de la imagen `STREAMHOUSE_STREAMING_JARS_BAKED=true` lo evita.
- **Memoria.** Límites de 768 MB (master), 3,5 GB (worker) y 3 GB (driver); en marcha con las cinco queries, a 50
  eventos por segundo, unos 250–280 MiB, 1,5–2,6 GiB (2,9–3,0 GiB durante el `OPTIMIZE` y el `VACUUM`) y 1,3–2,4 GiB:
  el driver llegó a 2,36 GiB a los 24 minutos, un 79 % de su límite ([streaming.md](streaming.md#memoria)). En la
  prueba de resistencia de `make perf` (45 minutos a 500 eventos por segundo) el driver se queda en 2,1–2,65 GiB y el
  worker llega a 3,45 GiB, cerca de su límite
  ([performance.md](performance.md#prueba-de-resistencia-45-minutos-a-500-evs)).
- **Las UIs.** Master en `127.0.0.1:8080`, worker en `127.0.0.1:8081` y driver en `127.0.0.1:4040`. La del driver va
  apagada; `STREAMHOUSE_STREAMING_UI=true COMPOSE_PROFILES=core,streaming docker compose up -d streaming` la enciende.
- **Variables.** `STREAMHOUSE_STREAMING_CONTROL_TOKEN` es obligatoria (compose no arranca sin ella; `make env` la genera
  y un `.env` anterior tiene que añadirla). Compose fija el master (`spark://spark-master:7077`), el nombre del driver
  (`STREAMHOUSE_STREAMING_DRIVER_HOST=streaming`), Kafka (`kafka:19092`) y el almacén (`http://objectstore:8333`) de la
  red interna; el resto de `STREAMHOUSE_STREAMING_*` está comentado en `.env.example` con su valor por defecto.
- **Parada.** `docker compose stop streaming` termina en unos segundos (plazo de 60 s); al arrancar de nuevo, cada
  query sigue desde su checkpoint en `s3a://lakehouse/_checkpoints/` sin duplicar filas (la DLQ, al menos una vez,
  puede repetir los rechazados de un lote interrumpido). El driver es de solo lectura
  salvo `/tmp` (volumen `streaming-tmp`); el worker escribe en el volumen `spark-work`.

## Orquestación (perfil `orchestration`)

Airflow 3.3.2 por componentes, que programa el backfill y el mantenimiento contra el plano de control del driver y
lanza tareas de un solo uso con la imagen de la aplicación. Todo el detalle (DAG, pools, seguridad del socket, memoria
y runbook) está en [orchestration.md](orchestration.md).

```bash
make docker-build docker-build-spark docker-build-airflow
COMPOSE_PROFILES=core,streaming,orchestration WAIT_TIMEOUT=600 make up
make airflow-logs
```

- **La UI**, en <http://localhost:8088> (`127.0.0.1:8088`, `compose.override.yaml`): `admin` con
  `AIRFLOW_ADMIN_PASSWORD` y `demo` (solo lectura) con `AIRFLOW_DEMO_PASSWORD`, las dos de `.env`.
- **Los DAG nacen en pausa** (`AIRFLOW_DAGS_PAUSED=true`): despáusalos en la UI o con
  `docker compose exec airflow-scheduler airflow dags unpause <dag_id>`. Una ejecución lanzada a mano de un DAG en
  pausa se queda en `queued`, y despausar un DAG programado lanza al momento su último intervalo vencido.
- **Variables.** Cinco secretos nuevos en `.env`: `AIRFLOW_FERNET_KEY`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET_KEY`,
  `AIRFLOW_ADMIN_PASSWORD` y `AIRFLOW_DEMO_PASSWORD`. `make env` los genera en un `.env` nuevo; a uno anterior hay que
  añadirlos (`openssl rand -hex 24`, y la clave Fernet con `openssl rand -base64 32 | tr '+/' '-_'`), o compose no
  arranca ningún perfil, porque lee `compose.yaml` entero.
- **`make install` instala el grupo `airflow`** (Airflow y el provider de Docker en el entorno de uv), que necesitan
  `make test-dags` y `make ci`.
- **El arranque.** Con las imágenes ya construidas, los tres perfiles quedan sanos en menos de un minuto (56 s
  medidos, con un Postgres nuevo); `WAIT_TIMEOUT=600` deja margen para un portátil más lento o una migración de la
  base. Construir la imagen de Airflow lleva unos segundos con la imagen base ya descargada (13,6 s medidos); la base,
  `apache/airflow:slim-3.3.2-python3.12`, son unos 270 MB comprimidos (1,1 GB en disco).
- **Sin puertos más que la UI.** El scheduler, el dag-processor y el proxy del socket de Docker no publican nada.

## Gold (dbt)

Gold es el esquema en estrella que dbt construye con DuckDB sobre el lakehouse ([data-model.md](data-model.md),
[ADR-0009](adr/0009-dbt-duckdb-y-marts-parquet.md)). Una sola orden, dos destinos:

| Orden | Lee | Escribe | Para qué |
|---|---|---|---|
| `streamhouse gold build --target ci` (`make dbt-test`) | `tests/fixtures/lakehouse` del clon (o `--fixtures`) | `target/gold/` del directorio de trabajo | El CI y tus cambios a los modelos, sin stack |
| `streamhouse gold build --target prod` (`make gold-build`) | `s3://<lakehouse>`, con la referencia en `STREAMHOUSE_STREAMING_REFERENCE_PREFIX` | `s3://<lakehouse>/gold/` | El stack: lo lanza `silver_to_gold_dbt` tras cada backfill, o tú a mano |

- **`--select`** pasa una selección a dbt (`--select staging`, `--select marts`); sin ella se construye todo.
- **La CLI pone el entorno de dbt** (`STREAMHOUSE_DBT_*` y las credenciales en `DBT_ENV_SECRET_*`) solo mientras dbt
  corre, a partir de los ajustes S3 de `.env`; no hay que exportar nada. dbt escribe `target/` y `logs/` dentro de
  `dbt/` (en la imagen, en `/tmp/dbt`). Sale con 1 si falla un modelo o un test; el detalle de cada nodo está en
  `dbt/target/run_results.json`.
- **Cambiar un modelo**: edita `dbt/models/`, ejecuta `make dbt-test`, y `uv run pytest tests/unit/gold` para los
  tests que comprueban los marts (recuentos, idempotencia, una fixture rota). Si cambias un esquema de Silver o de
  los agregados, regenera las fixtures con `make lakehouse-fixtures`.

## API (perfil `serving`)

La API de portabilidad: la base (claves con roles, auditoría encadenada, `/health`, `/ready`, `/me` y `/admin/audit`),
el acceso del titular a sus datos (`/me/data`, `/me/sessions` y `/me/data/schema`), las concesiones a terceros
(`/me/grants`, `/grants`), las exportaciones (`/me/exports`), el barrido y el ancla diaria de la auditoría. Rutas,
claves, errores, límites, auditoría, memoria medida y runbook: [api.md](api.md); las decisiones, en el
[ADR-0011](adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md), el
[ADR-0012](adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md) y el
[ADR-0013](adr/0013-concesiones-exportaciones-y-barrido.md).

```bash
make docker-build
COMPOSE_PROFILES=core,serving make up      # api-migrate termina con 0 y api queda healthy (27 s en un stack nuevo)
KEY=$(docker compose exec -T api streamhouse api keys create --role operator --label "yo, en local")
curl -s -H "Authorization: Bearer $KEY" http://127.0.0.1:8000/me
curl -s http://127.0.0.1:8000/ready        # 503 hasta que el perfil streaming escriba las sesiones

# Con datos (perfil streaming): una clave por rol y una página de las lecturas del titular
HOLDER=$(docker compose exec -T api streamhouse api keys demo | awk '$1 == "holder" {print $2}')
curl -s -H "Authorization: Bearer $HOLDER" "http://127.0.0.1:8000/me/data?type=meter_values&freshness=live&limit=10"
```

- **La clave se muestra una vez.** `keys create` la escribe sola en stdout y el aviso (`key <key_id>: …`) en stderr; el
  `-T` evita que `docker compose exec` mezcle las dos. Se guarda solo su HMAC: si la pierdes, revócala
  (`keys revoke <key_id>`) y crea otra. `keys list` muestra todas, sin secretos.
- **`/ready` responde 503 en un stack nuevo**: Postgres está bien, pero el lakehouse sale `no Delta table` hasta que el
  driver de streaming escribe `aggregates/charging_sessions`. El healthcheck de `api` usa `/health`, que no depende de
  nada: no pregunta a la base ni al almacén y no ocupa un hilo del pool, así que responde aunque `/ready` esté
  esperando a sus sondas.
- **Swagger UI**, en <http://localhost:8000/docs> (carga sus recursos de un CDN); el documento, en `/openapi.json` y
  versionado en [openapi.json](openapi.json).
- **Variable obligatoria nueva: `STREAMHOUSE_API_KEY_PEPPER`.** `make env` la genera en un `.env` nuevo. **Un `.env`
  anterior a esta PR tiene que añadirla, o no arranca ningún perfil**, porque compose interpola todo `compose.yaml`:
  `printf '\nSTREAMHOUSE_API_KEY_PEPPER=%s\n' "$(openssl rand -hex 24)" >> .env`. Cambiarla después invalida todas
  las claves.
- **Memoria.** Límites de 256 MiB (`api-migrate`) y 1 536 MiB (`api`, desde la PR 15; antes, 1 024). `api` ocupa unos 89
  MiB recién arrancada y unos 180 MiB en reposo tras la primera página. En el peor caso medido, un contenedor ya usado
  con 40 clientes pidiendo páginas de 4 000 filas y exportaciones a la vez, llega a 1 174–1 203 MiB
  ([medido](api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)). Las cifras de la PR 14 (623–684 MiB
  con páginas de 10 000) eran de un contenedor recién creado. Un `docker compose exec api streamhouse …` cuenta en ese
  límite mientras corre.
- **El barrido va en Airflow.** Con `COMPOSE_PROFILES=core,serving`, sin `orchestration` (o con el DAG
  `portability_sweep` en pausa, como nacen los DAG), nadie barre: los ficheros de las exportaciones caducadas se quedan
  en el bucket, un trabajo que un reinicio dejó en curso cuenta para el tope de 3 abiertas de su titular, y no hay
  `grant.expired` ni ancla. Suple el DAG con `make api-sweep` a mano o desde un cron cada hora
  ([El barrido](api.md#el-barrido)). Al revés, el DAG necesita la base de la API migrada (`api-migrate`, del perfil
  `serving`, o `make api-migrate`).
- **Una consulta lee los ficheros sin compactar de la partición del día.** El 11-11-2026, sin la compactación horaria
  y con cuatro ficheros por commit, eran unos 0,7 ms por fichero
  ([api.md](api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)); en el día simulado del 13-11-2026, con hasta
  483, la mediana ya no siguió a los ficheros (50 ms con 483 y 52 con 29;
  [performance.md](performance.md#los-ficheros-y-la-api-muestra-a-muestra)). Silver escribe uno por commit (unos 3 por
  minuto con el tráfico del simulador), y los junta la [compactación horaria](streaming.md#compactación-horaria) o, con
  los DAG en pausa como en local, un `make compact`.

## Cuadro de mando (perfil `serving`)

El cuadro de mando en Streamlit: la red, un punto de carga, las sesiones, la calidad, la salud del streaming y una
demostración de la API de portabilidad. Páginas, caché, ajustes, memoria medida y runbook:
[dashboard.md](dashboard.md); las decisiones, en el [ADR-0014](adr/0014-cuadro-de-mando-streamlit-sobre-gold.md).

```bash
make docker-build docker-build-spark   # con una imagen de Spark anterior al token de lectura, Salud recibe un 401
COMPOSE_PROFILES=core,streaming,serving make up   # dashboard queda healthy tras api
# http://localhost:8501
```

- **Lo que necesita para enseñar algo**: Gold construido (`make gold-build`, o el DAG `silver_to_gold_dbt`) para Red,
  Punto de carga y Sesiones; los resultados de calidad (`make gx-validate DATE=<día>` y `make art10-report
  DATE=<día>`) para Calidad; el perfil `streaming` y el token de solo lectura para Salud; la clave de demostración
  para Portabilidad. Sin cada cosa, su página lo dice y las demás funcionan.
- **El token de solo lectura del plano de control** (`STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`): `make env` lo genera
  en un `.env` nuevo. A uno anterior hay que añadirlo y recrear los dos servicios que lo leen, con imágenes de esta PR
  o posteriores (el driver vive en la imagen de Spark):

  ```bash
  printf '\nSTREAMHOUSE_STREAMING_CONTROL_READ_TOKEN=%s\n' "$(openssl rand -hex 24)" >> .env
  make docker-build docker-build-spark   # si las imágenes son de antes de esta PR
  docker compose up -d streaming dashboard
  ```

  Sin él, la página Salud dice «Plano de control sin configurar.». Es distinto del token completo, que el cuadro de
  mando nunca recibe ([streaming.md](streaming.md#el-token-de-solo-lectura)).
- **La clave de demostración** (`STREAMHOUSE_DASHBOARD_DEMO_API_KEY`): con el perfil `serving` levantado y datos en el
  lakehouse, `make api-keys` crea una clave de cada rol; la línea `holder` es la del conductor con más sesiones. Se
  enseña una sola vez: cópiala a `.env` sin que pase por la pantalla y recrea el servicio:

  ```bash
  make api-keys | awk '$1 == "holder" {print "STREAMHOUSE_DASHBOARD_DEMO_API_KEY=" $2}' >> .env
  docker compose up -d dashboard
  ```

  Las claves `third_party` y `operator` de esa misma ejecución se pierden así; si las quieres, guarda la salida entera
  en un fichero con permisos 600. Cada `make api-keys` crea tres claves más, que siguen valiendo hasta que se revocan.
- **Desde el host**, `make dashboard` sirve el mismo cuadro de mando en `127.0.0.1:8501` con el `.env` (con el perfil
  `serving` levantado, el puerto ya lo ocupa el contenedor). Para la API hace falta
  `STREAMHOUSE_DASHBOARD_API_URL=http://localhost:8000`, y para Salud, `STREAMHOUSE_ORCHESTRATION_CONTROL_URL` y el
  token de lectura **exportados en el shell**, porque la página los lee del entorno del proceso, no de `.env`.
- **Memoria.** Límite de 768 MiB, que deja sitio a un mes de Gold; lo medido y por qué, en
  [dashboard.md](dashboard.md#memoria). `STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES` (4) y
  `STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT` (256MB) se fijan desde `.env` (están comentadas en `.env.example`) y van
  atadas: más consultas a la vez piden más memoria para su DuckDB, y esta, más límite para el contenedor
  ([la puerta](dashboard.md#la-puerta-de-consultas)).

## Puertos

| Servicio | En el host | Perfil | Para qué |
|---|---|---|---|
| Kafka | `127.0.0.1:9092` | `core` | Clientes del host (CLI, tests, `make produce`). Entre contenedores se usa `kafka:19092`. |
| SeaweedFS (API S3) | `127.0.0.1:8333` | `core` | `STREAMHOUSE_S3_ENDPOINT=http://localhost:8333`, con acceso por ruta. |
| Postgres | `127.0.0.1:5432` | `core` | Bases de datos `streamhouse` y `airflow`. |
| Kafka UI | `127.0.0.1:8089` | `ui` | Consola web de Kafka (el contenedor escucha en el 8080). |
| Spark master | `127.0.0.1:8080` | `streaming` | UI del master: el worker y la aplicación de streaming. |
| Spark worker | `127.0.0.1:8081` | `streaming` | UI del worker: el ejecutor y sus logs. |
| Driver de streaming | `127.0.0.1:4040` | `streaming` | UI de Spark del driver, solo con `STREAMHOUSE_STREAMING_UI=true`. |
| Plano de control del driver | `127.0.0.1:8090` | `streaming` | API JSON con token: salud, mantenimiento y backfill (`make streaming-health`, `make optimize`…). Entre contenedores, `streaming:8090`. |
| Airflow (UI y API) | `127.0.0.1:8088` | `orchestration` | UI web y API REST de Airflow, usuarios `admin` y `demo`. El proxy del socket de Docker y el scheduler no publican nada. |
| API de portabilidad | `127.0.0.1:8000` | `serving` | `/health`, `/ready`, `/docs`, `/openapi.json` y las rutas con clave ([api.md](api.md)). Entre contenedores, `api:8000`. |
| Cuadro de mando | `127.0.0.1:8501` | `serving` | Streamlit, sin autenticación propia ([dashboard.md](dashboard.md)). Entre contenedores, `dashboard:8501`. |

Todos se publican solo en `127.0.0.1` (`compose.override.yaml`): no se alcanzan desde otras máquinas. Los demás
puertos de los contenedores (el master, el servidor de volúmenes y el filer de SeaweedFS, y los listeners internos de
Kafka) no se publican. Los de SeaweedFS, además, escuchan solo en el loopback de su contenedor, así que tampoco se
alcanzan desde los otros: entre contenedores, del almacén solo responde la pasarela S3, en `objectstore:8333`, y su
gRPC, en `objectstore:18333`, que rechaza las llamadas de administración que no sean locales.

## Credenciales y buckets

Los secretos salen de `.env`, que `make env` genera a partir de `.env.example` con valores de `openssl rand -hex 24` y
deja con permisos 600. `.env` está en `.gitignore` y gitleaks vigila los commits y el historial del CI: no se sube
nunca. Compose lo lee para sustituir variables, y la aplicación (`make smoke`, `make s3-compat`) lo lee desde la raíz
del proyecto; una variable del entorno tiene prioridad sobre el fichero.

| Variable | Quién la usa |
|---|---|
| `STREAMHOUSE_S3_ACCESS_KEY` y `STREAMHOUSE_S3_SECRET_KEY` | La identidad S3 que SeaweedFS crea al arrancar (`deploy/seaweedfs/entrypoint.sh`) y todos los clientes S3. |
| `POSTGRES_PASSWORD` | El superusuario `postgres`. |
| `STREAMHOUSE_DB_PASSWORD` y `AIRFLOW_DB_PASSWORD` | Los roles `streamhouse` y `airflow`, que crea `deploy/postgres/init/01-databases.sh`. |
| `STREAMHOUSE_PRODUCER_PEPPER` | El secreto del HMAC que seudonimiza a los conductores en el simulador; `make env` lo genera. Ver [Simulador](#simulador-perfil-streaming). |
| `STREAMHOUSE_API_KEY_PEPPER` | El secreto de los HMAC con que la API guarda sus claves; solo lo recibe el servicio `api`, y `make env` lo genera. Cambiarlo invalida todas las claves emitidas. Ver [API](#api-perfil-serving). |
| `STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN` | El token de solo lectura del plano de control, opcional: lo reciben `streaming` y `dashboard`, nunca Airflow; `make env` lo genera. Ver [Cuadro de mando](#cuadro-de-mando-perfil-serving). |
| `STREAMHOUSE_DASHBOARD_DEMO_API_KEY` (opcional) | La clave de API del titular de la demostración de portabilidad del cuadro de mando; la crea `make api-keys`. |
| `STREAMHOUSE_S3_BUCKETS` (opcional) | Los buckets que crea `objectstore-init`, separados por espacios. Por defecto, `lakehouse exports quality`. |
| `STREAMHOUSE_S3_LAKEHOUSE_BUCKET`, `STREAMHOUSE_S3_EXPORTS_BUCKET` y `STREAMHOUSE_S3_QUALITY_BUCKET` (opcionales) | Los buckets que usan los clientes (`make smoke`, `make s3-compat` y, más adelante, Spark y la API). Por defecto, `lakehouse`, `exports` y `quality`. |

Los buckets tienen dos mandos para lo mismo: `STREAMHOUSE_S3_BUCKETS` fija los que se crean y las tres
`STREAMHOUSE_S3_*_BUCKET` los que se usan. Los valores por defecto coinciden y los dos están, comentados, en
`.env.example`; si cambias uno, cambia el otro, o los clientes buscarán buckets que no existen.

Los secretos solo admiten letras y números: el entrypoint de SeaweedFS rechaza otros caracteres. Cambiar las claves
S3 solo pide `make down && make up`, porque la identidad se regenera en cada arranque. Las contraseñas de Postgres se
aplican al crear el volumen, así que si cambian hay que empezar de cero con `make down-volumes`.

## Cómo sabe `make up` que la plataforma está lista

`make up` no vuelve hasta que `scripts/wait-for-stack.sh` imprime `Stack listo`, y para eso no basta con que los
contenedores existan:

- **Healthchecks.** Kafka: `kafka-broker-api-versions.sh` contra el listener interno, cada 10 s. SeaweedFS: el
  `/cluster/status` del master debe contener `"IsLeader":true` y la pasarela S3 debe contestar en `/healthz`, cada
  5 s. Postgres: `pg_isready` por TCP (`-h 127.0.0.1`), cada 5 s; por el socket Unix también contestaría el servidor
  temporal que el entrypoint de la imagen levanta en el primer arranque, y daría `healthy` antes de tiempo.
- **Trabajo de inicialización.** `objectstore-init` espera a que `objectstore` esté sano, crea los buckets
  `lakehouse`, `exports` y `quality` (200 si los crea, 409 si ya existían, así que se puede repetir) y escribe y borra
  un objeto de calentamiento (`_init/warmup`) en cada uno. Cada petición tiene un plazo de 60 s, para que un almacén que
  acepta la conexión y no contesta no cuelgue `make up`, y las claves llegan a `curl` por la entrada estándar, no por su
  línea de comandos.
- **Espera.** `wait-for-stack.sh` consulta `docker compose ps -a` cada 2 s, solo por los servicios de los perfiles
  activos (`docker compose config --services`): un contenedor parado de otro perfil, como un `kafka-ui` que se mató en
  otra sesión, no cuenta como error. Los servicios de larga duración tienen que estar `healthy` (o `running` si no
  tienen healthcheck) y los trabajos de un solo uso, con política de reinicio `no`, tienen que haber terminado con
  código 0. Si uno termina con otro código, muestra sus últimos logs y sale con 1. A los 180 s sale con 1 y nombra lo
  que falta; `WAIT_TIMEOUT=600 make up` amplía el plazo (con los tres perfiles y las imágenes ya construidas, un
  arranque en frío tardó 56 s; la construcción de una imagen que falta va antes y no cuenta en el plazo). Como
  distingue unos de otros por la política de reinicio, todo servicio de `compose.yaml` la declara (un test lo exige):
  uno que la olvidara pasaría por un trabajo de inicialización y `make up` agotaría el plazo sin explicar por qué.

`docker compose up --wait` no sirve para esto: da por fallido cualquier contenedor que termina, incluso los trabajos
de inicialización que terminan bien.

El calentamiento existe porque SeaweedFS no acepta la primera escritura hasta que su master es líder y ha repartido
ids de volumen, y eso tarda: unos 10 s en un arranque en frío y más de 20 s tras un reinicio. Si esa espera la
heredara el primer cliente real (un job de Spark, `make smoke`), podría agotar su tiempo. Con el calentamiento la paga
`make up`, de forma previsible. Las medidas están en el [ADR-0003](adr/0003-seaweedfs-como-almacen-s3.md).

## Compatibilidad S3 (`make s3-compat`)

`make s3-compat` ejecuta `scripts/poc/s3_compat_check.py` contra el almacén de `.env` y comprueba lo que el proyecto
va a pedirle:

1. **delta-spark.** Spark 4.1.4 en modo local crea por S3A (hadoop-aws 3.4.2) una tabla Delta 4.4.1 particionada, sin
   deletion vectors, column mapping ni checkpoints v2, hace 12 appends, lo que fuerza un checkpoint en la versión 10, y
   la relee.
2. **duckdb.** DuckDB 1.5.5 lee esa tabla con `delta_scan` (extensiones `delta` y `httpfs`, secreto S3 de acceso por
   ruta) y obtiene las mismas cifras que Spark.
3. **url-firmada.** boto3 firma un `GetObject` del bucket `exports` y `urllib` lo descarga: contenido idéntico.

Todo se escribe bajo `_poc/<id de la ejecución>/` en `lakehouse` y `exports` y se borra al terminar, también si algo
falla. El informe va a la salida estándar y el progreso (`[1/3] delta-spark...`) a la de errores. El script sale con 0
si las tres comprobaciones pasan y la limpieza deja el almacén como estaba, y con 1 si falla una comprobación o la
limpieza no lo consigue (`make` lo muestra como `Error 1`):

```text
Compatibilidad S3 de http://localhost:8333 (ejecución fe239b3f9b9e)
OK     delta-spark     19154 ms  Spark 4.1.4 + Delta 4.4.1 por S3A: 13 versiones, 3000 filas en 24 ficheros, checkpoint en la versión 10; protocolo lector 1 / escritor 2
OK     duckdb            111 ms  DuckDB 1.5.5 (delta_scan sobre el checkpoint y el log): 3000 filas, suma de energy_wh 1498500 y 3 días, como Spark
OK     url-firmada        23 ms  GetObject firmado con boto3 sobre el bucket exports (60 s de validez): 67 bytes idénticos
OK     limpieza           93 ms  borrados 53 objeto(s) en lakehouse y 1 en exports (prefijo _poc/fe239b3f9b9e/); no queda nada
3/3 OK
```

- PySpark, delta-spark y DuckDB son el extra `streaming` del proyecto (DuckDB sin Spark es el extra `lakehouse`);
  `make s3-compat` los fija además con `uv run --with` a las versiones con las que se midió esta prueba (DuckDB 1.5.5;
  el extra pide 1.5.6 o posterior).
- La primera ejecución necesita red y tarda algo más de 3 minutos: uv construye antes PySpark a partir de su sdist
  (1 min 30 s, una sola vez y fuera del tiempo del script) y el script tarda unos 110 s más, porque Spark resuelve y
  descarga 37 jars de Maven (70 s; unos 700 MB de descarga que ocupan 1,4 GB en disco, en `~/.ivy2.5.2`) y DuckDB baja
  sus extensiones (en `~/.duckdb`). Las siguientes, con las cachés llenas, tardan 19–25 s.
- Java: basta con `java` en el `PATH` o con `JAVA_HOME`; con Java 21 funciona tal cual.
- Si el almacén no está levantado o las claves no valen, lo dice en unos segundos y no arranca Spark. Para probar otro
  almacén (RustFS, la reserva del ADR-0003) arráncalo con los buckets `lakehouse` y `exports` y apunta
  `STREAMHOUSE_S3_ENDPOINT` y las claves hacia él en el entorno o en `.env`.

## Mirar dentro

```bash
# buckets del almacén, con el cliente del proyecto
uv run python -c "from streamhouse.config import S3Settings; from streamhouse.storage.s3 import make_s3_client; print([b['Name'] for b in make_s3_client(S3Settings()).list_buckets()['Buckets']])"

# consola SQL de la base de la aplicación
docker compose exec postgres psql -U streamhouse -d streamhouse
```

## Verificación de producción en local (`make e2e`)

`make e2e` prueba el stack completo de producción (`compose.yaml` + `compose.prod.yaml` + `compose.e2e.yaml`) en la
propia máquina, sin credenciales externas ni tocar el proyecto `streamhouse`, sus volúmenes ni las imágenes
`streamhouse-*:local`:

1. Construye `streamhouse-e2e-{app,spark,airflow}:v0.0.2` (`E2E_IMAGE_PREFIX`), genera un `.env` de producción en
   `/tmp/streamhouse-e2e/deploy-root/.env` (`--domain streamhouse.localhost --tls-mode internal`) y sincroniza y
   despliega la versión pasando por `deploy/ssh/ssh-gate.sh`, con `STREAMHOUSE_PRUNE_DANGLING=false`.
2. Levanta los catorce servicios de larga duración y los trabajos de inicialización en la red `streamhouse-e2e`
   (`internal: true`, subred `10.231.19.0/24`), publicando únicamente Caddy en `127.0.0.1:18080` y `127.0.0.1:18443` y
   exportando su CA raíz interna a `/tmp/streamhouse-e2e/caddy-root.crt`.
3. Ejecuta `uv run pytest -m e2e tests/e2e` conectando siempre a `127.0.0.1:18443` con `Host` y SNI explícitos (no
   depende de cómo resuelva `*.localhost` el sistema): extremo a extremo de ingesta, reconciliación, backfill, dbt,
   Great Expectations, Art. 10, barrido, descarga real de una exportación firmada por `files.streamhouse.localhost`,
   aislamiento de los cuatro nombres y cabeceras en Caddy, ausencia de salida a Internet desde `api`, y límites
   operativos (2 peticiones en vuelo por clave, cuota de 10 exportaciones/día y bloqueo por IP ante 401 repetidos).
4. Al terminar destruye el proyecto `streamhouse-e2e` y su directorio temporal, salvo que se pase `KEEP=1` (útil para
   encadenar después `make prod-soak` o inspeccionar logs; `make e2e-down` limpia al acabar).

Necesita al menos ~14 GiB de RAM libre (`free -g`) y tarda unos 9–10 minutos con la caché de capas caliente.

## Problemas frecuentes

- **Docker no está en marcha.** `make up` falla al momento con `failed to connect to the docker API` (las versiones
  antiguas de Compose dicen `Cannot connect to the Docker daemon`), y `make test-integration` con
  `Error while fetching server API version`. Arranca Docker (Docker Desktop o `sudo systemctl start docker`; en WSL2,
  activa la integración de Docker Desktop con tu distribución) y comprueba `docker info`.
- **`make up` tarda.** Es lo esperado: un arranque en frío (volúmenes nuevos) tarda unos 20 s, y un reinicio con los
  datos de antes (`make down && make up`), entre 32 y 46 s, porque tras un reinicio el master de SeaweedFS tarda
  15-23 s en ganar su elección y `objectstore-init` espera a que la gane. Si pasa de 180 s, mira `make ps` y
  `make logs SERVICE=objectstore`, o amplía el plazo con `WAIT_TIMEOUT=300 make up`.
- **`make smoke` va lento o falla tras reiniciar solo el almacén.** Si se reinicia únicamente `objectstore` (una caída,
  o el reinicio del demonio de Docker), `objectstore-init` no se vuelve a ejecutar y las primeras escrituras pueden
  bloquearse 20 s o más, cerca de los 30 s de tiempo de lectura del cliente. Espera a que `make ps` lo muestre
  `healthy` y repite; `make down && make up` lo evita.
- **`InternalError` al escribir en un bucket y `No writable volumes and no free volumes left` en
  `make logs SERVICE=objectstore`.** SeaweedFS reparte el disco en huecos de 1 GB (disco libre entre el tamaño de
  volumen) y cada bucket necesita al menos uno. `compose.yaml` fija `WEED_MASTER_VOLUME_GROWTH_COPY_1=1` para que cada
  bucket crezca de uno en uno; con el valor por defecto (siete volúmenes por bucket) un runner de CI, con pocos GB
  libres, se quedaba sin huecos en el tercer bucket. Si aparece con este ajuste, el disco está casi lleno: libera
  espacio o mueve los datos de Docker.
- **`Falta la variable STREAMHOUSE_S3_ACCESS_KEY`** (u otra): no hay `.env`. Ejecuta `make env`.
- **`address already in use`** (o `port is already allocated`). Otro proceso tiene el 9092, el 8333, el 5432, el 8089,
  con el perfil `streaming`, el 8080, el 8081, el 4040 o el 8090, o con el perfil `serving`, el 8000 o el 8501 (por
  ejemplo, un `make api-serve` o un `make dashboard` en marcha; `ss -ltnp | grep 5432` dice cuál). Páralo, o
  cambia el puerto del host en `compose.override.yaml` y la variable del cliente que corresponda
  (`STREAMHOUSE_DB_PORT`, `STREAMHOUSE_S3_ENDPOINT`...). Para el 8090, la variable es
  `STREAMHOUSE_STREAMING_CONTROL_PORT` (por ejemplo, `127.0.0.1:18090:8090` en el override y
  `STREAMHOUSE_STREAMING_CONTROL_PORT=18090` en el shell o en `.env`): la CLI y los objetivos de `make` la usan para la
  URL, y compose no se la pasa al contenedor, que sigue escuchando en el 8090. Dos copias del repositorio tampoco
  pueden levantar la plataforma a la vez: comparten el nombre de proyecto de compose (`streamhouse`), los volúmenes y
  los puertos.
- **`localhost:9092` o `kafka:19092`.** Kafka anuncia dos direcciones. Un cliente que corre en el host usa
  `localhost:9092` (`STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS`, y `KAFKA_HOST_ADVERTISED` en `.env` es lo que anuncia el
  broker); uno que corre en un contenedor de la red de compose usa `kafka:19092`. Al revés no funciona: `kafka` no se
  resuelve en el host y `localhost` dentro de un contenedor es el propio contenedor. Los topics no se crean solos
  (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`).
- **`make up` con el perfil `streaming` dice `define STREAMHOUSE_PRODUCER_PEPPER`.** Tu `.env` es anterior a la variable: añádela (ver [El pepper](#el-pepper)).
- **`make up` con el perfil `streaming` dice `define STREAMHOUSE_STREAMING_CONTROL_TOKEN`.** Lo mismo: añádela con
  `STREAMHOUSE_STREAMING_CONTROL_TOKEN=$(openssl rand -hex 24)`.
- **`make up` con cualquier perfil dice `required variable STREAMHOUSE_API_KEY_PEPPER is missing a value`.** Tu `.env`
  es anterior a la API; falla también sin el perfil `serving`, porque compose lee todo `compose.yaml`. Añádela con
  `printf '\nSTREAMHOUSE_API_KEY_PEPPER=%s\n' "$(openssl rand -hex 24)" >> .env`.
- **`/ready` de la API da 503.** En un stack nuevo es lo esperado (`lakehouse: no Delta table`); el resto de causas,
  en el [runbook de la API](api.md#la-api-no-arranca-o-no-está-lista).
- **`streaming` no llega a `healthy`.** `make streaming-logs` dice por qué: sin topics o sin buckets el driver reintenta
  y sale con 1 (compose lo reinicia); sin la referencia del productor, lo mismo con `dependency="Reference data"`
  ([streaming.md](streaming.md#las-tablas-de-referencia)); `heartbeat_withheld` repetido es una query que no progresa.
  `make streaming-health` dice cuál, y el [runbook](runbook.md#recuperación) qué hacer. En la UI del master
  (`127.0.0.1:8080`) la aplicación `streamhouse-streaming` tiene que figurar como `RUNNING` con 2 núcleos; si se queda
  en `WAITING`, el worker no tiene núcleos o memoria libres (otra aplicación los ocupa).
- **Empezar de cero.** `make down-volumes && make up` borra Kafka, el almacén y Postgres (los volúmenes
  `streamhouse_kafka-data`, `streamhouse_objectstore-data` y `streamhouse_postgres-data`). Es la salida cuando algo
  quedó a medias y es obligatorio tras `./scripts/gen-env.sh --force`, porque Postgres conserva las contraseñas
  anteriores. **No borres solo la base**: si recreas Postgres (su volumen) y conservas el almacén, el bucket de calidad
  guarda las anclas de la auditoría de la base anterior, la cadena nueva no puede cumplirlas y el barrido fallará cada
  hora con `AnchorNotHeld`. Si te pasa, aparta esas anclas como dice el runbook
  ([Apartar anclas](api.md#apartar-anclas)).
- **`make s3-compat` falla.** Sin Java: `no hay Java: instala un JDK 17 o 21, o define JAVA_HOME`. Sin red en la
  primera ejecución falla la descarga de PySpark, de los jars de Maven o de las extensiones de DuckDB. Si el almacén
  no responde o las claves no valen: `No se puede usar el almacén S3 de ...`; `make smoke` dice qué le pasa.
