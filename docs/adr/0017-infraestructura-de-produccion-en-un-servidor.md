# 0017. Infraestructura de producción en un servidor

- Estado: aceptado
- Fecha: 2026-11-15

## Contexto

Con el pipeline en tiempo real, Airflow, dbt, Great Expectations, la API de portabilidad, el cuadro de mando y la
observabilidad terminados ([ADR-0016](0016-observabilidad-y-memoria-del-worker.md)), quedaba llevar la plataforma
completa a producción en un único servidor Linux en Hetzner Cloud ([ADR-0001](0001-stack-y-alcance.md)) manteniendo el
desarrollo local intacto (`compose.yaml` + `compose.override.yaml`). Exponer el sistema a Internet y operarlo sin
intervención manual exigía resolver seis problemas a la vez:

1. **Superficie de red y credenciales compartidas.** En desarrollo todos los servicios comparten una sola red con
   salida a Internet, una única credencial administrativa de SeaweedFS y el rol propietario `streamhouse` de
   PostgreSQL (capaz de borrar disparadores en `audit_log`), además de publicar puertos en el host.
2. **Abuso y costes acotados en las superficies públicas.** Una clave válida (o de demostración) podía mantener
   muchas lecturas lentas en paralelo, crear exportaciones o concesiones sin tope diario o reencolar una exportación
   larga mientras su trabajador seguía vivo; `/docs` cargaba Swagger UI flotante sin SRI; las Data Docs de calidad no
   tenían vía de lectura pública sin abrir el bucket `quality`; y un WebSocket de otro origen contra Streamlit hacía
   que Tornado intentara consultar su IP externa.
3. **Crecimiento ilimitado de la historia y memoria de `gold build`.** `silver_to_gold_dbt` reconstruye cada hora los
   marts Parquet desde `cp_metrics_1m` y `charging_sessions` en un contenedor efímero de `1 536 MiB` sin swap. Sin
   retención en Silver ni cotas explícitas en el perfil `prod` de DuckDB (incluidos los búferes multiparte S3 de
   `httpfs`, que por defecto reservan `~80 MB × 4` dentro del pool), la tarea superaba su memoria al crecer la tabla.
4. **Presupuesto real de memoria sin swap.** La suma de límites del día simulado (`22 976 MiB` en los catorce servicios
   de larga duración más `1 536 MiB` de una tarea efímera = `24 512 MiB`, `23,94 GiB`) supera los `13 GiB` útiles de un
   servidor de `16 GB` (`cx43`), incluso aplicando recortes conservadores sobre Airflow, el montón de Kafka y el cuadro
   de mando (`15,44 GiB`).
5. **Suministro reproducible y endurecimiento de ejecución.** Las imágenes base y de terceros seguían referenciadas por
   etiqueta mutable, las constraints de Airflow se descargaban sin suma SHA-256 y `DockerOperator` 4.6.1 no propagaba
   `cap_drop`, `no-new-privileges`, `memswap_limit` ni `pids_limit` a las tareas efímeras.
6. **Operación segura de despliegue, vuelta atrás y copia nocturna.** Actualizar versiones por SSH sin entregar una
   shell libre a la clave de automatización, volver atrás cuando la base de datos ya está una migración por delante y
   ejecutar copias consistentes sin solaparse con despliegues ni violar el escritor único de Delta
   ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)).

## Decisión

**1. Red interna cerrada y Caddy como único borde con cuatro nombres públicos.**

- `compose.prod.yaml` convierte la red por defecto `streamhouse` en `internal: true` con subred fija
  (`10.231.18.0/24`), elimina todos los puertos publicados de los servicios internos (incluido `127.0.0.1:8000` de la
  API; la salud y preparación se consultan por `docker compose exec`) y aísla `docker-socket-proxy` en una red interna
  propia (`docker-api`) compartida solo con `airflow-scheduler`.
- Solo `caddy` (`caddy:2.11.9-alpine` fijado por digest) pertenece además a la red exterior `edge` y publica `80/tcp` y
  `443/tcp` (`h1 h2`, sin HTTP/3 porque el cortafuegos solo abre TCP). Emite certificados con Let's Encrypt (o
  `tls internal` en la verificación local), añade HSTS, `nosniff`, `DENY`, `COOP`, `Permissions-Policy`, límite de
  cuerpo de `1 MB`, plazos de cabecera/lectura/inactividad (`10s`/`30s`/`2m`, sin plazo global `write` para no cortar
  descargas grandes ni el WebSocket de Streamlit) y registra en JSON redactando toda query string como `?REDACTED`.
- Los cuatro nombres separan cada plano: `<dominio>` sirve `dashboard:8501` (rechazando con `403` los WebSocket de otro
  `Origin` y con `404` `/metrics*`) y encamina `/quality/*` a `api:8000`; `api.<dominio>` sirve la API y responde `404`
  en `/ready` y `/metrics*`; `airflow.<dominio>` solo admite `GET`/`HEAD` y el `POST` de login (bloquea `/execution/*`
  con `404` y toda escritura con `405`); y `files.<dominio>` solo acepta `GET`/`HEAD` bajo `/exports/*`, conservando
  `Host` + `X-Forwarded-Host` para que SeaweedFS valide firmas SigV4 de 15 min sin exponer otros buckets (`404`) ni
  escrituras (`405`).

**2. Mínimo privilegio en SeaweedFS y PostgreSQL.**

- En producción SeaweedFS genera seis identidades S3 distintas: `admin` (arranque y copias), `lakehouse` (productor y
  streaming), `api` (lectura de `lakehouse` y `quality`, lectura/escritura de `exports`), `signer` (solo
  `Read:exports`, dedicada exclusivamente a firmar enlaces de descarga), `dashboard` (solo lectura de `lakehouse` y
  `quality`) y `tasks` (tareas de Airflow). Master, volúmenes y filer (y sus gRPC) escuchan solo en el loopback del
  contenedor: desde la red interna solo responde la pasarela S3 (`8333`), y su gRPC (`18333`) rechaza la
  administración que no sea local.
- `deploy/postgres/init/02-app-role.sh` crea el rol `streamhouse_app` cuando recibe `STREAMHOUSE_DB_APP_PASSWORD`, y la
  migración `0003` revoca sobre él `UPDATE, DELETE, TRUNCATE` en `audit_log` e `INSERT, UPDATE, DELETE` en
  `alembic_version`. `api` y el barrido corren como `streamhouse_app` (que tampoco es propietario y no puede borrar los
  disparadores); `api-migrate` conserva el rol propietario `streamhouse`.

**3. Endurecimiento de la API, derrame y latido de exportaciones, calidad pública y cuadro de mando.**

- **API**: cuotas por ventana móvil de 24 h por titular bajo bloqueo consultivo (`10` exportaciones/día y `20`
  concesiones/día, evaluadas después del tope de 3 exportaciones abiertas), máximo de `2` peticiones en vuelo por clave
  (`429 too_many_in_flight`, liberadas al terminar de enviar el cuerpo), `limit_concurrency=48` y `forwarded_allow_ips`
  restringido a la subred de Caddy, cubo por IP de cliente para fallos 401 (`20/min`, ráfaga `10`, evaluado antes de
  tocar el almacén de claves cuando se agota), `statement_timeout=15s`, `idle_in_transaction_session_timeout=60s` y
  keepalives TCP en `make_engine` (anulando `statement_timeout` localmente en `audit verify`), y `/docs` fijado a
  `swagger-ui-dist@5.34.1` con SRI SHA-384, icono `data:` y CSP propia.
- **Exportaciones**: el trabajador DuckDB vuelca ordenaciones grandes al volumen `api-spill`
  (`/var/lib/streamhouse/spill/exports`, tope `8GB`, limpiado al arrancar), actualiza `export_jobs.heartbeat_at`
  (revisión `0003`, nula y aditiva) cada `60 s` para que `requeue_stale` mire `coalesce(heartbeat_at, started_at)`,
  firma enlaces con la identidad `signer` y expone `streamhouse_api_export_bucket_bytes` con la alerta
  `export_bucket_large` (`10 GiB`). En local, 450 000 lecturas de un titular exportaron limpias en `1,06 s` (Parquet,
  `35,31 MiB`, derrame pico `39,41 MiB`, `memory.peak` `576,8 MiB`) y `1,52 s` (CSV, `135,81 MiB`, derrame pico
  `29,97 MiB`, `memory.peak` `590,5 MiB`), sin swap.
- **Calidad pública y cuadro de mando**: `GET /quality/{path}` sirve objetos estáticos de `data_docs/` y `art10/` por
  lista blanca de extensiones (`≤ 10 MiB`, semáforo propio de 4 huecos, sin listado y con CSP medida sobre GX 1.15);
  el cuadro de mando monta `dashboard-spill` (`2GB`) para DuckDB, enseña `https://api.<dominio>` en los ejemplos y
  opera bajo una CSP medida en navegador real sobre las seis páginas sin `'unsafe-eval'` ni `blob:` en scripts ni
  workers (`0` violaciones de CSP).

**4. Historia acotada a 90 días y perfil de memoria de `gold build`.**

- `STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS` (`0` en local, **`90` en producción**, siempre `> 30` días de Bronze
  cuando es distinto de cero) borra particiones enteras antiguas de las tablas de Silver, `cp_metrics_1m`,
  `site_power_15m` y `charging_sessions` (bajo `SESSIONS_MERGE_LOCK`) dentro de la operación diaria `retention`.
- En `dbt/profiles.yml` (`prod`), dbt ejecuta un modelo cada vez (`threads: 1`) y DuckDB fija `memory_limit: 768MB`,
  `threads: 2`, `temp_directory: /tmp/streamhouse_gold_spill`, `allocator_background_threads: true`,
  `preserve_insertion_order: false`, `s3_uploader_max_filesize: 20GB` y `s3_uploader_thread_limit: 2` (reduciendo los
  búferes multiparte de `httpfs` a partes de `5 MiB`), junto con `ARROW_DEFAULT_MEMORY_POOL=jemalloc` y
  `DUCKDB_JE_MALLOC_CONF=narenas:4` en la imagen de la aplicación.

**5. Presupuesto de memoria sin swap y servidor `cx53` por defecto.**

- Todo servicio de larga duración en `compose.prod.yaml` y todo contenedor lanzado por `StreamhouseDockerOperator`
  declara `memswap_limit` igual a su límite de memoria: el swap de `2 GiB` del host queda reservado al kernel.
- Los límites provisionales del streaming y del almacén adoptan los techos medidos (`spark-worker: 5760M` con volumen
  `spark-worker-tmp:/tmp`, `streaming: 3712M`, `objectstore: 4736M`, `kafka: 1728M`, `api: 1536M`,
  `airflow-apiserver: 1024M`, `airflow-scheduler: 1024M`, `airflow-dag-processor: 768M`, `spark-master: 768M`,
  `dashboard: 768M`, `postgres: 512M`, `producer: 384M`, `docker-socket-proxy: 128M`, `caddy: 128M`): `22 976 MiB` en
  larga duración más `1 536 MiB` de tarea = **`24 512 MiB`**, dentro del presupuesto de **`29 696 MiB`** (`32 GiB −
  3 GiB`) del tipo por defecto **`cx53`** en Hetzner (`35,89 €/mes` sin IVA con copias).

**6. Imágenes fijadas por digest, tareas endurecidas, Trivy y Dependabot.**

- Todas las bases e imágenes de terceros se fijan por digest SHA-256 desde `docker/versions.env` (validado contra
  `versions.py` y los workflows), las constraints de Airflow llevan `ADD --checksum=sha256:…` y las tres imágenes
  propias graban `org.opencontainers.image.{version,revision,licenses}`.
- `StreamhouseDockerOperator` envuelve `create_host_config` para imponer `cap_drop=["ALL"]`,
  `security_opt=["no-new-privileges:true"]`, `memswap_limit=mem_limit` y `pids_limit=512`; Spark rota los logs de sus
  ejecutores (`20 MiB × 5`) y limpia aplicaciones antiguas del worker.
- `make image-scan` ejecuta Trivy (`--ignore-unfixed`, `.trivyignore.yaml` con caducidad ≤ 90 días) bloqueando
  HIGH/CRITICAL en `app` y `airflow` y CRITICAL en `spark`; Dependabot agrupa `uv` y `github-actions` en una única PR
  mensual (`multi-ecosystem-groups`). No se añaden `HEALTHCHECK` en Dockerfile ni un subcomando `ops healthcheck`:
  Compose ya gobierna los healthchecks y abrir Python cada 15 s en cuatro contenedores desperdiciaría CPU y memoria.

**7. Terraform, guardián SSH, despliegue con vuelta atrás y copia nocturna.**

- `infra/terraform/` aprovisiona en Hetzner Cloud (`hcloud 1.70.2`, Terraform `1.17.1`) IPv4 e IPv6 primarias fijas,
  cortafuegos (`22/80/443` TCP), servidor Ubuntu 24.04 con copias habilitadas y `cloud-init` sin secretos (Docker
  `29.9.3`, `fail2ban`, reinicio automático de parches a las `05:45 UTC`, temporizador `streamhouse-backup.timer`
  a las `04:50 UTC`, clave del dueño con `from=` y clave de CI restringida a `/usr/local/lib/streamhouse/ssh-gate`,
  propiedad de `root:root` fuera de `/opt/streamhouse`). No se define una variable `backup_offsite` vacía.
- `v0.1.0` se sirve solo por IPv4: Caddy publica `80` y `443` en `0.0.0.0` y `dns_records` da solo registros `A` (la
  IPv6 primaria se queda reservada, sin anunciar). Con el contenedor de Caddy solo en IPv4, Docker entregaría las
  conexiones IPv6 con la dirección del puente y el límite de fallos de autenticación por IP las vería como un único
  cliente.
- El guardián acepta `sync vX.Y.Z` (idempotente si el contenido coincide; código `2` si difiere en la versión activa),
  `deploy vX.Y.Z`, `rollback` y `status` tanto por `SSH_ORIGINAL_COMMAND` como por argumentos. `deploy.sh`, `backup.sh`
  y `restore.sh` comparten un cerrojo `flock` (`deploy` y `restore` fallan al instante con código `6`; `backup` espera
  hasta `600 s`). `backup.sh` y `restore.sh` trabajan con la versión a la que apunta `current`, y `deploy.sh` para el
  driver de `current` antes de cambiarla; `.deployed-tag` solo guarda la última versión verificada, a la que vuelve
  `deploy.sh` sin migrar la base hacia abajo si fallan `/health` o `/ready`. `deploy.sh` preserva `.previous-tag` al
  redesplegar la misma versión y limpia imágenes antiguas conservando por ID la actual y la anterior. `restore.sh`
  aparta en `audit/anchors-set-aside/restore-<UTC>/` cualquier ancla posterior a la copia, soporta `--fresh-kafka` con
  `FAIL_ON_DATA_LOSS=false` solo hasta el primer progreso y cierra ejecutando `api audit verify`.

## Alternativas consideradas

- **Recortar montones y cachés para caber a la fuerza en `cx43` (16 GB).** Incluso bajando Airflow, el heap de Kafka y
  el cuadro de mando a sus suelos seguros, la suma quedaba en `15,44 GiB` frente al tope de `13 GiB`: habría exigido
  encoger los montones de Spark y repetir todo el dimensionamiento con mucho menor margen frente a picos nativos del
  ejecutor. Adoptar `cx53` para `v0.1.0` conserva márgenes amplios sin swap y deja el perfil reducido para una iteración
  futura si prima el coste.
- **Exponer `api` o `objectstore` directamente o usar una única identidad S3.** Publicar la API sin proxy o firmar
  descargas con una clave capaz de leer `lakehouse` o escribir `exports` ampliaría el radio de impacto de una URL
  filtrada o de un contenedor comprometido. Separar `files.<dominio>` bajo `/exports/*` y firmar con `signer` limita
  cualquier enlace a un objeto de `exports` durante 15 minutos.
- **Añadir `HEALTHCHECK` en cada `Dockerfile` llamando a la CLI de Python.** Arrancar el intérprete y las dependencias
  cada 15 s en cuatro servicios multiplicaría el uso basal de CPU en un único servidor cuando `compose.yaml` ya
  comprueba el latido con `stat` o una petición local ligera.
- **Permitir que Dependabot actualice `docker` o `terraform` automáticamente.** Todos los digests de imágenes están
  atados por tests a `docker/versions.env`, y el ecosistema `terraform` de Dependabot no cubre la CLI `1.17.x`: cada PR
  automática fallaría en CI hasta regenerar los digests a mano con `make image-digests`.

## Consecuencias

- **Aislamiento verificado de extremo a extremo (`make e2e`):** las 10 pruebas de `tests/e2e` validan en local la
  ingesta, reconciliación, dbt, GX, Art. 10, barrido, descarga firmada por `files.`, bloqueo de `/ready`, `/metrics*`,
  `/execution/*`, métodos de escritura en `airflow.` y `files.`, redacción de `X-Amz-Signature`, ausencia de salida a
  Internet desde `api`, rechazo `403` de WebSocket externo y límites de concurrencia, cuotas y fallos 401 por IP.
- **Estabilidad medida durante 60 minutos a 50 ev/s (`docs/perf/perf-prod-local.json`):** los catorce servicios de larga
  duración corrieron una hora completa con **0 eventos `max`, 0 `oom_kill` y 0 MiB de swap** (`spark-worker` pico de
  `3 412,0 MiB` sobre `5 760 MiB`, `streaming` `2 669,6 MiB` sobre `3 712 MiB`, `api` `180,9 MiB` sobre `1 536 MiB`).
- **Memoria aún abierta:** en esa hora la anónima de `spark-worker` subió de 2 004 a 2 997 MiB sin meseta, `api` no tuvo
  lecturas (169 → 181 MiB en `docker stats`) y no se midió el `MERGE` de sesiones. Falta medir ≥ 4 h a 50 ev/s con
  lectura sostenida y criterio de pendiente; hasta entonces, vigilar la primera semana `memory.events` de los dos.
- **Historia de 90 días dentro del presupuesto (`docs/perf/perf-history.json`):** con `46 656 000` lecturas de un minuto
  y `1 892 160` sesiones sembradas, `gold build --target prod` completó los 104 nodos en **`163,2 s`** con pico anónimo
  de **`1 085,6 MiB`** (`70,7 %` de `1 536 MiB`, `0` `oom_kill`, `0` swap), las seis páginas del cuadro de mando
  respondieron sin errores en **`3,15 s`** (`637,5 MiB` en el cgroup sobre `768 MiB`) y `GET /me/sessions` sin `since`
  dio **`p50 = 402,8 ms`** y **`p95 = 473,2 ms`**, confirmando `STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS=90`.
- **Escaneo de imágenes limpio:** `0` vulnerabilidades HIGH/CRITICAL sin corregir en `streamhouse-app` y
  `streamhouse-airflow`, y `0` CRITICAL en `streamhouse-spark`.
- **Operación repetible sin credenciales en el repositorio:** la provisión del servidor, el DNS, el login en GHCR y la
  subida inicial del `.env` quedan documentados paso a paso en [deploy.md](../deploy.md), listos para enlazar con el
  flujo automatizado de publicación por etiqueta y despliegue por digest.
