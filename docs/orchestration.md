# Orquestación: Airflow y el plano de control

Airflow programa el mantenimiento del lakehouse y el backfill, que corren dentro del driver de streaming, y lanza
tareas de un solo uso con la imagen de la aplicación: la reconciliación y la reconstrucción de Gold con dbt tras cada
backfill. Por qué está montado así, con sus alternativas y el riesgo que
queda: [ADR-0008](adr/0008-airflow-por-componentes-y-proxy-del-socket.md). Qué hace cada operación del driver:
[Plano de control](streaming.md#plano-de-control).

## Componentes

Todo está en el perfil de compose `orchestration`:

```bash
make docker-build docker-build-spark docker-build-airflow   # las tres imágenes, antes del primer arranque
COMPOSE_PROFILES=core,streaming,orchestration WAIT_TIMEOUT=600 make up
make airflow-logs                                            # init, api-server, scheduler y dag-processor
```

| Servicio | Qué hace | Redes | Límite de memoria |
|---|---|---|---|
| `airflow-init` | Trabajo de un solo uso: `airflow db migrate`, el fichero de contraseñas de la UI (permisos 600, volumen `airflow-auth`) y los pools `control_plane` y `docker_tasks`. Se repite en cada `make up` sin efecto: migrar es idempotente y reescribe el fichero y los pools. | `streamhouse` | 512 MiB |
| `airflow-apiserver` | UI y API REST (`/api/v2`) y la API de ejecución que usan las tareas. En local, `127.0.0.1:8088`. | `streamhouse` | 1 GiB |
| `airflow-scheduler` | Planifica y ejecuta las tareas (`LocalExecutor`, `PARALLELISM=4`). Es el único con el token del plano de control, los ajustes S3, la conexión a la base de la API (`STREAMHOUSE_DB_*`) y la red `docker-api`. Sin puertos publicados. | `streamhouse`, `docker-api` | 1 GiB |
| `airflow-dag-processor` | Analiza los DAG horneados en la imagen (`/opt/airflow/dags`). No necesita ningún secreto de streamhouse. | `streamhouse` | 768 MiB |
| `docker-socket-proxy` | El único que monta el socket de Docker, de solo lectura; deja pasar las familias de la API que usa el operador Docker (contenedores e imágenes, con escritura), lo que incluye más de lo que el operador pide: descargar imágenes y parar, borrar o leer los logs de cualquier contenedor (ver [Seguridad](#seguridad-del-socket-y-del-proxy)). | `docker-api` (interna) | 64 MiB |

Los metadatos van al Postgres del perfil `core`, base y rol `airflow` (los crea `deploy/postgres/init` al crear el
volumen, con `AIRFLOW_DB_PASSWORD`). No hay triggerer: ninguna tarea es diferible y los sensores usan
`mode="reschedule"`. Los DAG se hornean en `streamhouse-airflow:local`: cambiar uno pide `make docker-build-airflow`
y recrear los componentes (`make up` lo hace).

## Variables

Obligatorias, en la sección de secretos de `.env` (`make env` las genera en un `.env` nuevo; uno anterior tiene que
añadirlas, o compose no arranca ningún perfil):

| Variable | Quién la usa | Para qué |
|---|---|---|
| `AIRFLOW_FERNET_KEY` | los cuatro componentes | Cifra conexiones y variables en la base. 32 bytes en base64 url-safe (`openssl rand -base64 32 \| tr '+/' '-_'`); cambiarla deja ilegible lo cifrado. |
| `AIRFLOW_JWT_SECRET` | los cuatro | Firma los JWT de la UI, de la API y de la API de ejecución de las tareas. |
| `AIRFLOW_API_SECRET_KEY` | los cuatro | Firma las sesiones del api-server. |
| `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_DEMO_PASSWORD` | `airflow-init` | Contraseñas de `admin` y `demo`; `airflow-init` las escribe en el volumen `airflow-auth`. |
| `AIRFLOW_DB_PASSWORD` | Postgres y los cuatro | El rol `airflow` (ya existía para Postgres). |
| `STREAMHOUSE_STREAMING_CONTROL_TOKEN` | el driver y el scheduler | El token del plano de control (ya existía). |
| `STREAMHOUSE_S3_ACCESS_KEY`, `STREAMHOUSE_S3_SECRET_KEY` | el scheduler | Se copian en privado a cada contenedor de tarea. |
| `STREAMHOUSE_DB_PASSWORD` | la API y el scheduler | La contraseña de la base de la API; el scheduler la copia en privado al contenedor de `portability_sweep`. |

Opcional: `AIRFLOW_DAGS_PAUSED` (`true` por defecto; los DAG nacen en pausa). El scheduler recibe además de compose,
con valores fijos o los de `.env`:

| Variable | Valor en compose | Para qué |
|---|---|---|
| `STREAMHOUSE_ORCHESTRATION_CONTROL_URL` | `http://streaming:8090` | El plano de control dentro de la red de compose. |
| `STREAMHOUSE_ALERTS_API_URL` | `${STREAMHOUSE_ALERTS_API_URL-http://api:8000}` | La URL base de la API para `/ready` y `/metrics` en `streaming_health`; fijada explícitamente vacía (`STREAMHOUSE_ALERTS_API_URL=`), apaga la vigilancia de la API. |
| `STREAMHOUSE_API_METRICS_TOKEN` | `${STREAMHOUSE_API_METRICS_TOKEN:-}` | El token propio de `GET /metrics` de la API (compartido con `api` y `dashboard`). Sin él, `streaming_health` solo comprueba `/ready`. |
| `STREAMHOUSE_ALERTS_MAX_*` | ancla `x-alert-thresholds` (`100000` offsets, `1800` s de inactividad, `1800` s en cola de exportación, `7200` s de edad del ancla, `10737418240` bytes del bucket `exports`, `75` % de disco, `93600` s de edad de la copia nocturna) | Umbrales comunes fusionados en `airflow-scheduler` y `dashboard` para que ambos evalúen las mismas reglas (`MAX_IDLE_S=0` desactiva `ingest_idle`; `MAX_DISK_USED_PCT=0`, `disk_high`, que en local mira el disco del desarrollador; `MAX_BACKUP_AGE_S=0`, `backup_stale`). Con `MAX_DISK_USED_PCT` por encima de 85, `disk_high` es crítica por encima del 85 % y su resumen cita ese nivel. |
| `STREAMHOUSE_ALERTS_WEBHOOK_URL`, `STREAMHOUSE_ALERTS_WEBHOOK_SECRET` | `${…:-}` (solo en `airflow-scheduler`) | Destino HTTPS opcional y secreto HMAC-SHA256 (mínimo 32 caracteres) de `notify_if_unhealthy`. |
| `STREAMHOUSE_APP_IMAGE` | `${STREAMHOUSE_IMAGE:-streamhouse-app}:${IMAGE_TAG:-local}` | La imagen de las tareas Docker; nunca se descarga: si falta, la tarea falla y pide `make docker-build`. |
| `STREAMHOUSE_DOCKER_URL` | `tcp://docker-socket-proxy:2375` | El proxy del socket. |
| `STREAMHOUSE_DOCKER_NETWORK` | `streamhouse` | La red de los contenedores de tarea (la red por defecto de compose tiene ese nombre fijo). Un proyecto que renombre esa red (como hacen `make chaos` y `make perf`) y active `orchestration` tiene que cambiar también este valor, o las tareas Docker arrancarán en una red equivocada. |
| `STREAMHOUSE_DB_HOST`, `STREAMHOUSE_DB_PASSWORD` | `postgres` y la de `.env` (obligatoria, como en el servicio `api`) | La base de la API para `api sweep`. El puerto, el nombre y el usuario (`STREAMHOUSE_DB_PORT`, `_NAME` y `_USER`) no se fijan en compose: salen de los valores por defecto de `DatabaseSettings`, como en el servicio `api`: quien use otro puerto, usuario o nombre de base debe fijarlos también en el scheduler, o el barrido no conectará. Solo el scheduler las recibe; ningún otro servicio de Airflow. |
| `STREAMHOUSE_S3_*`, `STREAMHOUSE_STREAMING_BUCKET`, `STREAMHOUSE_STREAMING_REFERENCE_PREFIX`, `STREAMHOUSE_LOG_LEVEL` | los de `.env` o los valores por defecto de `S3Settings`, `StreamingSettings` y `StreamingLocationSettings` | Se copian en privado a cada contenedor de tarea (`schedules.FORWARDED_ENV`); el token del plano de control no se copia nunca. El prefijo de la referencia es el mismo mando que leen el productor (dónde la escribe) y el driver; `gold build` lee la referencia ahí; el bucket de streaming es también donde lee los agregados. |

El token y la URL del plano de control viven en el entorno del scheduler, no en Variables ni Connections de Airflow:
`demo` no los ve, y el dag-processor tampoco los necesita, porque el cliente se construye dentro de la tarea.

Airflow usa el token **completo**, porque lanza el mantenimiento y el backfill. Ningún servicio de Airflow recibe el
[token de solo lectura](streaming.md#el-token-de-solo-lectura) (`STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`): es el del
[cuadro de mando](dashboard.md), que construye su cliente con `ControlClient.read_only_from_env` sobre la misma
variable de la URL (`STREAMHOUSE_ORCHESTRATION_CONTROL_URL`) y nunca recibe el completo.

## Los DAG

Todos en UTC, con `catchup=False`, `max_active_runs=1`, `start_date` 2026-11-01 y `default_args` `retries=4`,
`retry_delay=10 min`. Los horarios están en `src/streamhouse/orchestration/schedules.py`.

| DAG | Horario | Tareas | Pool | Plazo | Reintentos | Qué llama |
|---|---|---|---|---|---|---|
| `streaming_health` | `*/15 * * * *` | `check_health` → `[notify_if_unhealthy, health_ok]` | `default_pool` | 1 min | 2 (a 2 min) y 0 | Evalúa las reglas de alerta sobre `/health` del driver y `/ready` + `/metrics` de la API; si `check_health` agota sus reintentos, `health_ok` queda en `upstream_failed` (el DAG termina en `failed`) y `notify_if_unhealthy` (`trigger_rule="one_failed"`) vuelve a evaluar, registra `alerts_evaluated` y entrega al webhook firmado si está configurado |
| `streaming_backfill` | `10 * * * *` | `wait_for_driver` → `backfill_late_events` | `control_plane` (la segunda) | 30 min | 4, a 10 min | `POST /backfill?hours=2`; emite el asset `silver` |
| `lakehouse_compaction_hourly` | `40 * * * *` | `wait_for_driver` → `compact_recent_partitions` | `control_plane` (la segunda) | 30 min | 4, a 10 min | `POST /maintenance/compact`: junta sin Z-order los ficheros pequeños de las particiones de ayer y de hoy de las once tablas ([streaming.md](streaming.md#compactación-horaria)) |
| `lakehouse_maintenance_daily` | `30 2 * * *` | `wait_for_driver` → `apply_retention` → `optimize_tables` | `control_plane` | 30 y 60 min | 4, a 10 min | `POST /maintenance/retention` y después `POST /maintenance/optimize` |
| `lakehouse_vacuum_weekly` | `30 3 * * 0` | `wait_for_driver` → `vacuum_tables` | `control_plane` | 60 min | 4, a 10 min | `POST /maintenance/vacuum?retain_hours=168` |
| `orchestration_smoke` | manual | `app_image_version` | `docker_tasks` | 5 min | 0 | contenedor de la imagen de la aplicación con `--version`; el XCom es `streamhouse <versión>` |
| `streaming_backfill` sobre una historia entera | Falló: una ventana de 2 horas con millones de registros (los 7,87 M de la historia de 8 días, ingerida de golpe) mató al ejecutor de Spark de 1,5 GB (`POST /backfill` 500 a los 126 s, código de salida 52). Con el volumen horario normal (unos 180 000 registros por hora a 50 ev/s) no ocurre ([local-dev.md](local-dev.md#backfill)). Fue antes de la PR 17: desde entonces el backfill cachea en el disco local y el heap que pide ya no crece con la ventana ([El backfill](streaming.md#el-backfill)). |
| `lakehouse_reconcile` | manual | `reconcile_run` | `docker_tasks` | 15 min | 0 | contenedor con `lakehouse reconcile --run-id … --producer-id … [--manifest …] --json` (DuckDB, del extra `lakehouse` de la imagen); el XCom es el informe JSON |
| `silver_to_gold_dbt` | asset `silver` (tras cada `streaming_backfill`) | `dbt_build` | `docker_tasks` | 45 min | 2, a 10 min | contenedor con `gold build --target prod`: `dbt build` de los ocho marts de Gold y sus 91 tests (86 de datos y 5 unitarios); actualiza el asset `gold` |
| `quality_gx` | `0 4 * * *` | `validate_layers` | `docker_tasks` | 45 min | 2, a 10 min | contenedor con `quality validate --layer all --date <ayer>`: las ocho suites de Great Expectations sobre las cuatro capas, resultados y Data Docs en `s3://quality/`; falla si falla una expectativa `critical` ([quality.md](quality.md)) |
| `art10_bias_report` | `30 4 * * *` | `art10_report` | `docker_tasks` | 30 min | 0 | contenedor con `quality art10-report --date <ayer> --fail-on-breach`: el informe del Art. 10 en `s3://quality/art10/`; falla con 3 si alguna métrica está en `breach`, no reintenta ([ai-act-art10-audit.md](ai-act-art10-audit.md)) |
| `portability_sweep` | `15 * * * *` | `sweep` | `docker_tasks` | 10 min | 2, a 10 min | contenedor con `api sweep --json`: caduca concesiones y exportaciones, recupera las exportaciones abandonadas, borra los ficheros de las caducadas y fallidas y escribe el ancla diaria de la cadena de auditoría ([api.md](api.md#el-barrido)) |

- **`wait_for_driver`**, el sensor antes de cada operación: `GET /health` cada 60 s, en modo `reschedule` (libera el
  hueco entre comprobaciones), hasta 15 minutos. Un 503 o un driver que no contesta es «todavía no»; un 401 (token
  incorrecto) o un 500 es un fallo inmediato, para no esperar 15 minutos en silencio.
- **Plazo HTTP 5 minutos por debajo del de Airflow** (25 min para backfill, compactación y retención, 55 para OPTIMIZE y
  VACUUM): si el driver tarda demasiado, la tarea falla con el error del cliente y no con un corte de Airflow a medias.
- **El backfill pide 2 horas** aunque corra cada hora: la marca de agua de Silver es 1 hora y el backfill es
  idempotente, así que el solape no duplica nada.
- **Primero la retención y después el OPTIMIZE**, para no compactar particiones que se van a borrar.
- **Gold tras cada backfill.** `streaming_backfill` actualiza el asset `silver` en cada ejecución, aunque no inserte
  nada, y eso dispara `silver_to_gold_dbt` (medido: 1 s después). La reconstrucción entera tarda segundos (6–8 s la
  tarea, 227 MiB de pico), así que Gold se rehace cada hora sin más lógica ([data-model.md](data-model.md#medido),
  [ADR-0009](adr/0009-dbt-duckdb-y-marts-parquet.md)). Un DAG con horario por asset no corre al despausarlo: espera al
  siguiente evento de `silver`, o lánzalo a mano.

### `streaming_health`, las reglas de alerta y el webhook firmado

`streaming_health` corre cada 15 minutos fuera del pool `control_plane`, con dos tareas de solo lectura y una hoja
`EmptyOperator` (`health_ok`):

1. **`check_health`** (`retries=2`, `retry_delay=2 min`, `execution_timeout=1 min`) recoge `/health` del driver y, si
   `STREAMHOUSE_ALERTS_API_URL` no está vacía, `/ready` y `/metrics` de la API, y evalúa la función pura
   `streamhouse.orchestration.alerts.evaluate` con los umbrales de `x-alert-thresholds`. Si alguna alerta está activa,
   lanza `AlertsRaised` nombrando únicamente `regla{etiquetas}` (nunca el texto crudo de una excepción ni credenciales).
2. **`notify_if_unhealthy`** (`trigger_rule="one_failed"`, `retries=0`, `execution_timeout=1 min`) solo corre cuando
   `check_health` ha agotado sus dos reintentos (~4 minutos tras el primer fallo). Vuelve a consultar y evaluar:
   registra siempre `alerts_evaluated` con las reglas y etiquetas vigentes y, si la condición sigue presente y hay
   `STREAMHOUSE_ALERTS_WEBHOOK_URL`, envía un `POST` HTTPS sin seguir redirecciones con JSON
   `{"source": "streamhouse", "sent_at", "alerts": [...]}` firmado en `X-Streamhouse-Timestamp` y
   `X-Streamhouse-Signature: sha256=<HMAC-SHA256(secreto, timestamp + "." + cuerpo)>`. Si la condición ya desapareció,
   no envía ninguna petición.
3. **`health_ok`** (`EmptyOperator`, `trigger_rule="all_success"`, `retries=0`) cuelga también de `check_health` en
   paralelo con `notify_if_unhealthy`: se resuelve en proceso en el scheduler (sin trabajador) y, si `check_health`
   falla, queda en `upstream_failed` para que la ejecución del DAG conserve el estado `failed` aunque
   `notify_if_unhealthy` termine en `success`.

Las reglas evaluadas (ordenadas siempre con `critical` primero, luego nombre de regla y etiquetas) son:
`driver_unreachable` (critical, oculta las demás del driver), `query_unhealthy` (critical, una por consulta no sana, con
`maintenance=<op>` y «durante `<op>`» cuando hay una pasada en curso), `kafka_lag_high` (warning, por topic de `bronze`
sobre `MAX_OFFSETS_BEHIND`), `ingest_idle` (warning, `last_input_age_s` monótona de `bronze` sobre `MAX_IDLE_S`,
contada desde el arranque de la query mientras no llega ningún lote con filas),
`maintenance_failed` (warning, etiqueta `op` desde `last_by_op` cuando la última ejecución dejó error), `disk_high`
(warning sobre `MAX_DISK_USED_PCT`, critical por encima del 85 % al que se niegan `deploy.sh` y `backup.sh`, con el uso
del disco de los volúmenes de Docker en `host.disk` de `/health`), `backup_stale` (warning, solo donde `host.backup`
no es nulo: edad de la última copia nocturna completada sobre `MAX_BACKUP_AGE_S`, o ilegible), `api_not_ready`
(critical, `/ready` distinto de 200 o sin respuesta), `api_metrics_unreadable` (warning, hay token de métricas pero
`/metrics` falla), `export_queue_stalled` (warning, `cause=wait` o `cause=worker`), `sweep_stale` (warning, edad del
ancla sobre `MAX_ANCHOR_AGE_S`) y `audit_anchor_unreadable` (critical, `streamhouse_api_audit_anchor_readable = 0`).

Durante una pasada de compactación o de mantenimiento en el día simulado se observaron como mucho 7 latidos retenidos
seguidos (~60 s), menos que los 2 minutos entre reintentos de `check_health` (incluso cuando la ejecución de las
`02:30` coincide con el arranque de `lakehouse_maintenance_daily`), de modo que una contención pasajera se resuelve en
el reintento sin disparar `notify_if_unhealthy`.

### `silver_to_gold_dbt` y el entorno de Gold

La tarea ejecuta `streamhouse gold build --target prod` en la imagen de la aplicación, que lleva el proyecto dbt
(`/app/dbt`) y las extensiones `httpfs` y `delta` de DuckDB horneadas (`/app/duckdb-extensions`): no necesita salida a
Internet. Del scheduler solo recibe `schedules.FORWARDED_ENV`; la CLI deriva de ahí, en su proceso, todo lo que leen
los perfiles y las fuentes de dbt (`STREAMHOUSE_DBT_*` y las credenciales en `DBT_ENV_SECRET_STREAMHOUSE_S3_*`, que dbt
borra de sus registros). dbt escribe su `target/` y sus logs en `/tmp/dbt` del contenedor, que se borra al terminar:
el resumen (`Done. PASS=… ERROR=…`) y el nombre de cada test fallido quedan en el log de la tarea. Si un test falla,
la tarea falla y los marts que dependen de él conservan su versión anterior; los reintentos (2, a 10 minutos) cubren
un fallo pasajero del almacén. Qué protege cada test: [data-model.md](data-model.md#tests).

### `portability_sweep` y un DAG en rojo que no se arregla solo

La tarea ejecuta `streamhouse api sweep --json` en la imagen de la aplicación. Lee la base de la API
(`STREAMHOUSE_DB_*`, con la contraseña en privado, como las claves S3) y los ajustes del almacén: el bucket de
exportaciones, de donde borra los ficheros, y el de calidad, donde escribe el ancla. Sale con 1 si algún paso falla (un
borrado de ficheros, por ejemplo): la tarea falla y reintenta dos veces, y lo que no se hizo lo repite el barrido de la
hora siguiente.

**Sin este DAG no se barre.** El trabajador de exportaciones corre en `api` (perfil `serving`), pero recuperar los
trabajos abandonados, caducar, borrar ficheros, auditar `grant.expired` y escribir el ancla solo lo hace este DAG, y
los DAG nacen en pausa (`AIRFLOW_DAGS_PAUSED`). Con `serving` sin `orchestration`, o con el DAG en pausa, los ficheros
de una exportación caducada no se borran, un trabajo que un reinicio dejó en curso no vuelve a la cola y cuenta para
el tope de 3 abiertas de su titular, y no hay `grant.expired` ni ancla. Para suplirlo, `make api-sweep` a mano o desde
un cron cada hora ([api.md](api.md#el-barrido)). Y al revés: el DAG necesita la base de la API migrada. Con
`orchestration` y sin haber migrado nunca esa base (`api-migrate`, del perfil `serving`, o `make api-migrate`), la
tarea falla cada hora con ``the API database has no tables yet: run `streamhouse api migrate` first``.

**Puede llegar tarde.** El pool `docker_tasks` tiene un solo hueco, así que el barrido de las `:15` puede esperar detrás
de `silver_to_gold_dbt` (hasta 45 minutos), de `quality_gx` o del informe del Art. 10. No es un fallo: la espera no
gasta su plazo de ejecución y el DAG no se solapa consigo mismo. Pero el borrado de los ficheros caducados y el ancla de
la auditoría llegan con ese retraso, y la cola sin anclar ([El ancla diaria](api.md#el-ancla-diaria)) puede pasar de una
hora.

Hay un fallo que no es pasajero: si la cadena de auditoría incumple su ancla anterior (un recorte, o una base restaurada
desde una copia) o esa ancla no se puede leer, el paso del ancla falla en cada pasada y el DAG queda en rojo hora tras
hora hasta que un operador actúe. Es un aviso y no una avería del DAG: no se le añaden reintentos ni se silencia. Qué
hacer está en el runbook de [api.md](api.md#el-barrido-no-escribe-el-ancla).

### `lakehouse_reconcile` y sus parámetros

Comprueba una ejecución del simulador contra Silver y la cuarentena ([reconciliador](runbook.md#caos-reproducible)).
Se lanza a mano con `params`, que Airflow valida al lanzar (un valor que no encaja no llega a crear la ejecución):

| Parámetro | Obligatorio | Por defecto | Formato |
|---|---|---|---|
| `run_id` | sí | — | `^[A-Za-z0-9][A-Za-z0-9._-]*$` (el `run_id` del manifiesto del productor) |
| `producer_id` | no | `streamhouse-simulator` | el mismo patrón |
| `manifest` | no | vacío: `s3://<lakehouse>/manifests` | `s3://…` o una ruta absoluta (dentro del contenedor), solo con letras, números, `.`, `_`, `-` y `/` |

```bash
docker compose exec airflow-scheduler airflow dags trigger lakehouse_reconcile --conf '{"run_id": "<run>"}'
```

Sale con 1, y la tarea falla, si falta o sobra algún evento o si un malformado no llegó a la cuarentena. No pasa
`--late-cutoff`: es estricta, así que conviene lanzarla después de un backfill y con el productor de esa ejecución ya
parado. El `run_id` es el que imprime el productor al arrancar (o el que se le pasa con `--run-id`) y el nombre del
directorio del manifiesto en `s3://lakehouse/manifests/`.

- **Las extensiones `delta` y `httpfs` de DuckDB vienen horneadas en la imagen** (`/app/duckdb-extensions`,
  `STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY`): la tarea no necesita salida a Internet.

## Pools, reintentos y el 409

- **`control_plane`, 1 hueco.** Las cinco tareas que llaman al plano de control (backfill, compactación, retención,
  OPTIMIZE, VACUUM) pasan de una en una, aunque varios DAG coincidan: Airflow nunca solapa dos operaciones, y una tarea
  que espera hueco queda `scheduled` sin gastar intentos. Medido: al despausar a la vez el backfill y el mantenimiento,
  el backfill terminó (5,3 s) antes de que empezara la retención.
- **La compactación de las 02:40 y la del domingo a las 03:40 pueden esperar.** Coinciden con el mantenimiento diario
  (02:30: retención y `OPTIMIZE`) y con el `VACUUM` del domingo (03:30). Si siguen en marcha, el sensor de la
  compactación pasa igual (no usa el pool), pero `compact_recent_partitions` queda `scheduled` mientras dure el intento
  del `OPTIMIZE` o del `VACUUM` (60 minutos como mucho, su `execution_timeout`), sin gastar intentos; su propio plazo
  de 30 minutos solo cuenta desde que arranca. Si ese intento agota su plazo HTTP (55 minutos), falla y suelta el
  hueco, pero el driver sigue con la operación ([Un DAG atascado](#un-dag-atascado)): la compactación recibe entonces
  409 y reintenta a los 10 minutos.
- **`docker_tasks`, 1 hueco.** Un contenedor de tarea a la vez.
- **Un 409 llega de fuera**, por ejemplo un `make optimize` lanzado a mano mientras el DAG corre, o de una operación
  que el driver sigue ejecutando cuando su tarea ya agotó el plazo HTTP (arriba). La tarea falla
  con `ControlPlaneBusy` («another operation (optimize) is running»), queda `up_for_retry` y lo intenta otra vez a los
  10 minutos; el plano de control responde el 409 al momento, sin esperar. Medido en el stack local: ver
  [Lo verificado](#lo-verificado).
- **Los sensores no reintentan un plazo agotado**: en modo `reschedule`, `AirflowSensorTimeout` es definitivo. Un 401
  sí se reintenta 4 veces, a 10 minutos.

## Seguridad del socket y del proxy

- **El socket solo lo monta `docker-socket-proxy`** (`tecnativa/docker-socket-proxy:v0.5.0`), de solo lectura, con el
  sistema de ficheros de solo lectura y `no-new-privileges`. Está solo en la red `docker-api` (`internal: true`, sin
  salida), a la que solo llega el scheduler: desde el api-server o el dag-processor el nombre `docker-socket-proxy` ni
  siquiera resuelve.
- **Lo que deja pasar**: `CONTAINERS=1`, `IMAGES=1`, `POST=1`, `ALLOW_START=1`, `ALLOW_STOP=1`; `EVENTS=0`. Son
  familias enteras de la API: con `POST`, `IMAGES` también permite descargar imágenes y `CONTAINERS` parar, borrar o
  leer los logs de cualquier contenedor del host, no solo los de las tareas. El resto de la API queda denegado (403).
  Medido desde el scheduler:

  | Petición | Respuesta |
  |---|---|
  | `GET /containers/json`, `GET /images/json`, `GET /version` | 200 |
  | `GET /info`, `GET /volumes`, `GET /networks`, `GET /events` | 403 |
  | `POST /containers/<id>/exec` (crear un exec en un contenedor que ya existe) | **201** |
  | `POST /exec/<id>/start`, `GET /exec/<id>/json` (arrancarlo o mirarlo) | 403 |

  Crear un exec cae bajo `/containers/…`, que `CONTAINERS=1` permite; arrancarlo es `/exec/…`, que va con `EXEC`, en
  su valor por defecto (denegado). El exec queda creado y sin ejecutar: no corre nada dentro de otro contenedor.
- **`StreamhouseDockerOperator`** fija todo lo peligroso: imagen, red, `user=10001`, `mem_limit=1536m`, sin montajes,
  sin privilegios ni capacidades, `auto_remove="force"`, sin descargas. Rechaza cualquier otro argumento de
  `DockerOperator` y cualquier clave de `environment` que parezca un secreto. Los ajustes S3 pasan en
  `private_environment`, que no se guarda en la base ni se enseña en la UI.
- **El riesgo que queda.** El proxy filtra rutas, no el cuerpo de las peticiones: con `POST=1` y `CONTAINERS=1` deja
  crear y arrancar un contenedor privilegiado o con el disco del host montado, y eso es root en el host. La frontera
  real es la lista blanca del operador, la red interna y un scheduler sin puertos publicados con los DAG horneados en
  la imagen: **quien controle el scheduler controla el host**. Docker rootless, gVisor o un daemon dedicado lo
  cerrarían y quedan fuera de la fase 3
  ([ADR-0008](adr/0008-airflow-por-componentes-y-proxy-del-socket.md#riesgo-residual)).

## Usuarios

`SimpleAuthManager` con dos usuarios fijos (`AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin,demo:viewer`):

| Usuario | Rol | Puede |
|---|---|---|
| `admin` | admin | Todo: lanzar, despausar, borrar ejecuciones, pools, variables y conexiones. |
| `demo` | viewer | Ver los DAG, sus ejecuciones, sus logs y sus XCom. La API le responde 403 al despausar un DAG, lanzar una ejecución, cambiar un pool y listar variables o conexiones. |

Entra en <http://localhost:8088> con la contraseña de `.env` (`AIRFLOW_ADMIN_PASSWORD` o `AIRFLOW_DEMO_PASSWORD`). Para
la API, pide un token:

```bash
curl -s -X POST http://localhost:8088/auth/token -H 'Content-Type: application/json' \
  -d '{"username": "demo", "password": "<AIRFLOW_DEMO_PASSWORD>"}'
# {"access_token": "…"}; después, -H "Authorization: Bearer <token>" en cada petición a /api/v2/…
```

## Memoria y arranque

Medido el 08-11-2026 en el portátil de referencia (WSL 2, 12 núcleos lógicos), con los perfiles `core`, `streaming`
y `orchestration` en marcha, `docker stats` cada 2–3 s durante 28 minutos y el pico del cgroup (`memory.peak`, que
cuenta también la caché de ficheros) al final. «En reposo» es una ventana de 6 minutos sin nada que lanzar salvo los
healthchecks; «control» es la retención y el OPTIMIZE de `lakehouse_maintenance_daily`; «Docker», dos
`lakehouse_reconcile` y un `orchestration_smoke` seguidos.

| Servicio | Límite | En reposo | Control | Docker | Pico (`memory.peak`) |
|---|---|---|---|---|---|
| `airflow-apiserver` | 1 GiB | 266 MiB | 266 MiB | 267 MiB | 300 MiB |
| `airflow-scheduler` | 1 GiB | 377–485 MiB | 379–407 MiB | 380–414 MiB | 593 MiB |
| `airflow-dag-processor` | 768 MiB | 211–317 MiB | 211–238 MiB | 211–222 MiB | 384 MiB |
| `docker-socket-proxy` | 64 MiB | 24–29 MiB | 24 MiB | 24–29 MiB | 30 MiB |
| contenedor de tarea (`lakehouse_reconcile`) | 1 536 MiB | — | — | 162–166 MiB | 261 MiB (con caché) |
| contenedor de tarea (`silver_to_gold_dbt`, PR 11) | 1 536 MiB | — | — | 207–214 MiB | 227 MiB (con caché) |
| contenedor de tarea (`quality_gx`, un día a 50 ev/s, PR 12) | 1 536 MiB | — | — | 1 273 MiB (máx. muestreado) | 1 461 MiB (con caché) |

- **Los picos del scheduler y del dag-processor eran sus healthchecks** (`airflow jobs check` arranca un proceso de
  Python cada 30 s, unos 100 MiB durante un par de segundos), y en el scheduler también los `airflow …` lanzados con
  `docker compose exec` durante la prueba, que cuentan en su cgroup: los 593 MiB del scheduler están inflados por
  los dos. Ninguno pasa del 60 % de su límite, así que los límites no cambian.
- **El scheduler ya no usa la CLI para su healthcheck**: `curl` a su servidor de salud (`localhost:8974/health`, que
  enciende `AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK`), casi gratis. Medido después del cambio, con `core` y
  `orchestration` y los DAG en pausa: 233–290 MiB durante un minuto, 298 MiB de pico del cgroup. El dag-processor
  sigue con `airflow jobs check`, porque no tiene servidor de salud.
- **Con Gold (PR 11)**, comprobado otra vez en un proyecto aparte durante media hora con una docena de ejecuciones de `dbt_build`: el
  api-server 216–271 MiB, el scheduler hasta 422 MiB, el dag-processor 186–296 MiB y el proxy 23–30 MiB, dentro de lo
  medido arriba. La reconstrucción no mueve la memoria de Airflow: el trabajo va en el contenedor de tarea.
- **La validación de un día grande tiene poco margen en sus 1,5 GiB** (PR 12): un día a 50 ev/s, 3,2 millones de filas de
  `silver_meter_values`, dio un pico del cgroup de 1 461 MiB, con caché ([quality.md](quality.md#memoria-y-volumen)).
- **`airflow-init`** termina en unos 10 s (migración de una base vacía incluida); su límite de 512 MiB no se midió
  con `docker stats` por lo poco que vive.
- **El driver de streaming no cambia con Airflow**: 1,76–2,46 GiB durante toda la prueba, con el pico (2,46 GiB) antes
  de la primera operación de Airflow; Airflow pide al driver las mismas operaciones que los objetivos de `make`, y las
  cifras caen en lo ya medido sin orquestación ([streaming.md](streaming.md#memoria)). El worker, 1,9–2,5 GiB.

**Arranque en frío** (imágenes ya construidas, volúmenes nuevos), con `WAIT_TIMEOUT=600 make up` y los tres perfiles:
**56 s** hasta `Stack listo`. Por perfil, desde `docker compose up`: `core` sano a los 21 s (`objectstore-init`
termina), `orchestration` a los 32 s (`airflow-init` termina a los 16 s, el dag-processor está sano a los 26, el
api-server a los 30 y el scheduler a los 32) y `streaming` a los 56 s (el driver es el último). Añadir solo el perfil
`orchestration` a un `core` y `streaming` ya sanos tardó 26 s.

## Lo verificado

En el stack local del 08-11-2026, como un proyecto de compose aparte y con la imagen de la aplicación de esta PR:

| Comprobación | Resultado |
|---|---|
| Todos los servicios sanos | Los diez servicios `healthy` y los tres trabajos (`topics-init`, `objectstore-init`, `airflow-init`) con código 0, en 56 s; 0 reinicios en 28 minutos. |
| `admin` | Entra (`POST /auth/token` 201) y ve los seis DAG, en pausa. |
| `demo` | Entra (201) y ve los seis DAG (200); despausar 403, lanzar una ejecución 403, cambiar un pool 403, listar variables y conexiones 403. Una contraseña errónea, 401. |
| DAG en pausa | Una ejecución manual de `orchestration_smoke` en pausa siguió en `queued` 45 s y arrancó al despausarlo. Al despausar `streaming_backfill`, `lakehouse_maintenance_daily`, `streaming_health` y `lakehouse_vacuum_weekly`, cada uno lanzó al momento su último intervalo vencido. |
| `orchestration_smoke` | Verde en 3,5 s; XCom `streamhouse 0.1.0`; `docker ps -a` sin contenedores de tarea después. |
| `streaming_backfill` | Verde; el driver registra `control_request` `POST /backfill` 200 (1,7 s) y el asset `silver` recibe un evento por ejecución. |
| `lakehouse_reconcile` | Sobre una ejecución del simulador de 2 minutos a 50 ev/s (6 089 eventos, tras parar el productor y lanzar el backfill), con `streamhouse-app:local` tal cual: verde en 4 s, `ok: true`, 5 993 esperados y encontrados en las seis tablas, `missing` y `duplicated` vacíos, 31 de 31 malformados en la cuarentena, `pending_late` 0. |
| 409 | Un `POST /maintenance/optimize` externo en bucle (desde el scheduler, con el token del entorno) mientras se lanzaba `lakehouse_maintenance_daily`: `apply_retention` recibió 409 (`ControlPlaneBusy: … another operation (optimize) is running`), quedó `up_for_retry`, repitió a los 10 minutos exactos y la ejecución terminó verde (retención y OPTIMIZE). |
| `lakehouse_vacuum_weekly` | Verde; `POST /maintenance/vacuum` 200 en 146 s. |
| Proxy desde el scheduler | La matriz de [Seguridad](#seguridad-del-socket-y-del-proxy); desde el api-server y el dag-processor, `docker-socket-proxy` no resuelve. |
| Pools | Al despausar a la vez, el backfill (5,3 s) terminó antes de que empezara la retención: `control_plane` no solapa operaciones. |
| `silver_to_gold_dbt` (PR 11) | Al terminar `streaming_backfill`, el asset `silver` lanzó `silver_to_gold_dbt` 1 s después; `dbt_build` verde (`Done. PASS=100 WARN=0 ERROR=0`), ocho Parquet en `s3://lakehouse/gold/`, ninguna credencial en el log de la tarea. Recuentos, idempotencia y lector concurrente: [data-model.md](data-model.md#medido). |
| Matar una tarea Docker (PR 11) | `dbt_build` marcada como fallida a media reconstrucción (con una imagen de prueba que alarga el build): el operador para el contenedor (`docker stop` 0,7 s, dbt sale con `KeyboardInterrupt`) y lo borra; `docker ps -a --filter label=org.streamhouse.task` vacío 4 s después. Con la imagen anterior a la PR, el contenedor ignoraba el SIGTERM, Docker lo mataba a los 10 s y se quedaba `Exited (137)` sin borrar. |
| `silver_to_gold_dbt` (PR 12) | En un stack nuevo, disparado por el asset de `streaming_backfill` y otra vez a mano sobre 8 días de historia: `Done. PASS=102 WARN=0 ERROR=0`, con staging como tablas (5 *table models*) y los agregados leídos del bucket de streaming; 2,4 s de dbt con 19 minutos de datos y 5,9 s con 7,9 millones de eventos en el lakehouse. |
| `quality_gx` (PR 12) | `make gx-validate DATE=<hoy>` sale con 0 (`quality validate ok`, 8 suites) en 15 s con un aviso real en `gold_fact_charging_session`; la tarea `validate_layers` en verde ejecutada con `airflow tasks test` sobre el día de hoy (una ejecución programada no puede validar hoy, ver el runbook). Un día sin Bronze (el `scheduled__` de un stack recién creado, y el de un día de historia sin ingesta ese día) falla por `bronze_events__profile` y `up_for_retry`: la tarea queda en rojo. Una copia de Gold con `session_key` nulos en un bucket aparte da `FAIL gold_fact_charging_session critical=1` y `Docker container failed: {'StatusCode': 1}`, sin tocar las tablas reales. |
| `art10_bias_report` (PR 12) | En un stack sin marts: verde, las nueve métricas `insufficient_data`, informe en `s3://quality/art10/date=<ayer>/`. Con 8 días de historia generada (`--backfill-from/--backfill-to`): PSI y cuotas reales, y en rojo por `breach` cuando procede ([ai-act-art10-audit.md](ai-act-art10-audit.md#el-informe-sobre-datos-simulados)). |
| Matar `validate_layers` (PR 12) | Marcada como fallida con el contenedor en marcha: `Server indicated the task shouldn't be running anymore`, `Stopping docker container`, y el contenedor desaparece 3 s después; `docker ps -a --filter label=org.streamhouse.task` vacío. |
| `portability_sweep` (PR 15) | En el stack de verificación de la PR 15 (12-11-2026), con el contenedor de tarea apuntado a la red de ese proyecto: al despausarlo, Airflow lanzó al momento la ejecución del último intervalo, y una manual después; las dos verdes (5,0 y 2,1 s). La primera auditó `grant.expired` de una concesión vencida a propósito y la segunda escribió el ancla del día; el log de la tarea trae la línea JSON del barrido. |
| `lakehouse_compaction_hourly` | En un stack de verificación aislado (13-11-2026), con cinco minutos de datos y los `MERGE` de sesiones en marcha, y solo este DAG despausado: Airflow lanzó al momento la ejecución del último intervalo, y una manual después; las dos verdes. El driver registró `control_request` `POST /maintenance/compact` 200 en 10,6 y 10,8 s, y ningún `merge_conflict_retry`. |
| La UI desde el host | Con `core`, `orchestration` y `compose.override.yaml`: `GET http://127.0.0.1:8088/auth/login` 200, `POST /auth/token` de `admin` 201, `GET /api/v2/dags` 200 (entonces seis DAG, los de la PR 10) con el token en la cabecera y también en la cookie `_token` que usa la UI, `GET /` y `GET /dags` 200; sin token 401 y con una contraseña errónea 401. |

## Runbook

### Un DAG no arranca o se queda en `queued`

- **Está en pausa.** Los DAG nacen en pausa en local (`AIRFLOW_DAGS_PAUSED=true`), y **una ejecución lanzada a mano
  de un DAG en pausa se queda en `queued`** hasta que lo despausas (comprobado: 45 s en `queued`; arrancó al
  despausarlo). Despáusalo en la UI (interruptor del DAG, con `admin`) o con
  `docker compose exec airflow-scheduler airflow dags unpause <dag_id>`.
- **Al despausar un DAG programado, corre al momento el último intervalo vencido** (`catchup=False` no salta ese):
  despausar `lakehouse_maintenance_daily` a media mañana lanza la retención y el OPTIMIZE en ese instante. Si no lo
  quieres, despáusalo justo después de su hora.
- **Espera hueco.** Una tarea `scheduled` que no avanza puede estar esperando el hueco de `control_plane` o de
  `docker_tasks`: mira en la UI (Admin → Pools) qué ocupa el hueco.
- **Una fecha lógica futura nunca arranca.** `airflow dags trigger <dag> --logical-date <mañana>` crea la ejecución, pero
  el scheduler de Airflow 3.3 la deja en `running` sin tareas y registra `Logical date is in future` cada segundo.
  Bórrala en la UI (Browse → Dag Runs) o márcala como fallida. Las ejecuciones manuales sin fecha lógica (lo que
  `airflow dags trigger` crea por defecto) no tienen `ds`: los DAG de calidad usan la fecha lógica o, si no la hay, el
  instante del disparo. Una fecha lógica anterior al `start_date` de los DAG (2026-11-01) acaba en `success` sin lanzar
  ninguna tarea (comprobado: la ejecución quedó en verde y sin log de tarea); para validar un día antiguo usa
  `make gx-validate DATE=<día>` o `airflow tasks test`.
- **El scheduler no está sano.** `make ps`; su healthcheck es `curl` a `localhost:8974/health`, su propio servidor de
  salud. Sus logs: `make airflow-logs`.

### Un DAG atascado

Una tarea `running` que no termina: mira su log en la UI. Si es una operación del plano de control, el driver la sigue
ejecutando aunque Airflow la mate (las operaciones son síncronas y no se cancelan): espera a que el driver registre
`maintenance_finished` (`make streaming-logs`) antes de lanzar otra, o recibirá 409; si no llega nunca, mira
[Un backfill que no termina](runbook.md#un-backfill-que-no-termina). Para marcarla como fallida:
UI → la tarea → *Mark as failed*, o `airflow tasks clear` para repetirla. El `execution_timeout` la corta sola (30 o
60 minutos).

Marcar como fallida una tarea Docker (o que la corte su `execution_timeout`) para y borra su contenedor: el operador
llama a `docker stop` y `gold build` sale al recibir el SIGTERM. Un comando que ignore el SIGTERM tarda los 10 s de
gracia de Docker, más que los 5 s que Airflow da a la tarea para terminar, y su contenedor se queda parado. Si el
proceso que ejecuta una tarea Docker muere de golpe (un `SIGKILL`, un scheduler que se reinicia), su contenedor
también puede quedarse: Docker no lo borra solo, porque `auto_remove` lo aplica el operador al terminar. Búscalos y bórralos:

```bash
docker ps -a --filter label=org.streamhouse.task
docker rm -f <id>
```

### El plano de control no contesta

`wait_for_driver` espera hasta 15 minutos a que `GET /health` responda 200 y después la ejecución falla; el siguiente
horario lo vuelve a intentar. Comprueba el driver con `make streaming-health` y `make streaming-logs`
([runbook](runbook.md)). Si el sensor falla al momento con un 401, el token del scheduler y el del driver no coinciden:
los dos salen de `STREAMHOUSE_STREAMING_CONTROL_TOKEN` de `.env`, así que tras cambiarlo recrea los dos
(`COMPOSE_PROFILES=core,streaming,orchestration make up`).

### Una contraseña olvidada o que quieres cambiar

Las contraseñas están en `.env` (`AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_DEMO_PASSWORD`). Para cambiarlas, pon un valor nuevo
(`openssl rand -hex 24`) y vuelve a lanzar el trabajo de inicialización, que reescribe el fichero:

```bash
docker compose up -d airflow-init     # o COMPOSE_PROFILES=core,streaming,orchestration make up
```

El api-server lee el fichero en cada inicio de sesión: la contraseña nueva vale al momento, sin reiniciarlo
(comprobado). Las sesiones abiertas siguen hasta que caduca su token.

### Ver el informe de una reconciliación

UI → `lakehouse_reconcile` → la ejecución → `reconcile_run` → pestaña XCom, `return_value`: el JSON de
`lakehouse reconcile --json` (`ok`, `expected_by_type`, `found_by_type`, `missing`, `duplicated`,
`quarantined_expected`, `quarantined_found`, `pending_late`). Por la API, con un token de `admin` o `demo`:

```bash
curl -s -H "Authorization: Bearer <token>" \
  http://localhost:8088/api/v2/dags/lakehouse_reconcile/dagRuns/<run_id>/taskInstances/reconcile_run/xcomEntries/return_value
```

El log de la tarea tiene la misma línea y, si falló, el error del contenedor.

### Avisos que no son un error

- `SimpleAuthManager is active but the deployment shape looks like production` en cada arranque del api-server: lo
  avisa porque la base es Postgres. Es esperado en local; el gestor se revisa antes de publicar la UI
  ([ADR-0008](adr/0008-airflow-por-componentes-y-proxy-del-socket.md)).
- `Could not import graphviz` al usar la CLI `airflow dags …`: la imagen no trae graphviz; solo hace falta para
  `airflow dags show`.
- `determine_kwargs … is deprecated` en el log de las tareas `@task`: viene del provider `standard` de Airflow 3.3.2.
- `gold_build_clock_stepped_back` (con `target` y `seconds`) en el log de `dbt_build`: el reloj del sistema retrocedió
  mientras dbt corría y la compilación lo absorbió ([Gold y el reloj](data-model.md#gold-y-el-reloj)). La tarea
  termina bien; si sale a menudo, revisa la sincronización del reloj de la máquina.
