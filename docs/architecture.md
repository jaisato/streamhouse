# Arquitectura de producción

Vista completa del despliegue de StreamHouse en un único servidor Linux (`compose.yaml` + `compose.prod.yaml`), sus
redes aisladas, los cuatro nombres públicos servidos por Caddy, la separación de identidades en SeaweedFS y PostgreSQL,
el único escritor de Delta Lake y la ubicación de cada secreto. Las razones de diseño y las alternativas descartadas
están en el [ADR-0017](adr/0017-infraestructura-de-produccion-en-un-servidor.md); los pasos del propietario, en
[deploy.md](deploy.md); y la operación, en el [runbook de producción](runbook.md#producción).

## Componentes y redes

En producción ningún contenedor de aplicación, base de datos, broker ni clúster de Spark tiene salida directa a
Internet ni publica puertos en el host. Solo `caddy` toca a la vez la red exterior (`edge`, para publicar `80/tcp` y
`443/tcp`, renovar certificados ACME y reenviar únicamente al origen HTTPS de `STREAMHOUSE_ALERTS_WEBHOOK_URL` las
entregas firmadas `POST` que recibe de `airflow-scheduler` por su puerto interno `:8099`) y la red interna
(`streamhouse`, `internal: true`, subred fija `10.231.18.0/24`). El proxy del socket de Docker vive en una tercera red
interna dedicada (`docker-api`, `internal: true`), compartida únicamente con `airflow-scheduler`.

```mermaid
flowchart TB
    Internet["Internet (HTTPS 443 / HTTP 80 TCP)"]

    subgraph Host["Servidor Hetzner CX53 (Ubuntu 24.04, cortafuegos Hetzner 22/80/443 TCP)"]
        subgraph EdgeNet["Red edge (salida ACME)"]
            Caddy["caddy (80, 443)<br/>TLS Let's Encrypt + cabeceras"]
        end

        subgraph InternalNet["Red streamhouse (internal: true, 10.231.18.0/24)"]
            Dashboard["dashboard :8501<br/>Streamlit (Gold + Salud + Demo)"]
            API["api :8000<br/>FastAPI + trabajador de exportaciones"]
            AirflowWeb["airflow-apiserver :8080<br/>UI y API REST (solo lectura ext.)"]
            AirflowDag["airflow-dag-processor"]
            AirflowSched["airflow-scheduler"]
            Producer["producer<br/>Simulador OCPP 50 ev/s"]
            Kafka["kafka :19092<br/>KRaft 1 broker"]
            SparkMaster["spark-master :7077"]
            SparkWorker["spark-worker<br/>CoarseGrainedExecutor"]
            Streaming["streaming :8090<br/>Driver único Delta + plano de control"]
            Tasks["Tareas Docker efímeras<br/>(dbt, GX, Art. 10, reconcile, sweep)"]
            Postgres["postgres :5432<br/>streamhouse + airflow"]
            ObjectStore["objectstore :8333<br/>SeaweedFS (lakehouse, quality, exports)"]
        end

        subgraph DockerApiNet["Red docker-api (internal: true)"]
            SocketProxy["docker-socket-proxy :2375"]
        end
    end

    Internet --> Caddy
    Caddy -->|"streamhouse.<dom>"| Dashboard
    Caddy -->|"streamhouse.<dom>/quality/*"| API
    Caddy -->|"api.<dom>"| API
    Caddy -->|"airflow.<dom> (GET/HEAD + login)"| AirflowWeb
    Caddy -->|"files.<dom>/exports/* (GET/HEAD)"| ObjectStore

    Producer -->|"eventos + DLQ"| Kafka
    Producer -->|"manifiestos + referencia"| ObjectStore
    Kafka --> Streaming
    Streaming <--> SparkMaster
    Streaming <--> SparkWorker
    Streaming -->|"único escritor Delta"| ObjectStore
    Dashboard -->|"Gold + calidad (lectura)"| ObjectStore
    Dashboard -->|"GET /health (token lectura)"| Streaming
    Dashboard -->|"demostración titular"| API
    API -->|"rol streamhouse_app"| Postgres
    API -->|"lectura Silver/sesiones/calidad<br/>+ escritura exports"| ObjectStore
    AirflowWeb --> Postgres
    AirflowDag --> Postgres
    AirflowSched --> Postgres
    AirflowSched -->|"POST mantenimiento/backfill"| Streaming
    AirflowSched --> SocketProxy
    SocketProxy -.->|"lanza contenedores sin swap ni caps"| Tasks
    Tasks -->|"lectura/escritura S3"| ObjectStore
    Tasks -->|"rol streamhouse_app (sweep)"| Postgres
```

## Los cuatro nombres públicos

Caddy (`deploy/caddy/Caddyfile`) sirve HTTP/1.1 y HTTP/2 (sin HTTP/3 porque el cortafuegos solo abre TCP), aplica HSTS
(`max-age=31536000`), `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`,
`Cross-Origin-Opener-Policy: same-origin`, `Permissions-Policy` mínima, límite de cuerpo de `1 MB` y registro JSON en
stdout con la query string sustituida por `?REDACTED` (ni cursores ni `X-Amz-Signature` llegan nunca al log):

| Nombre público | Destino interno | Qué permite | Qué bloquea en Caddy |
|---|---|---|---|
| `<dominio>` | `dashboard:8501` y `/quality/*` → `api:8000` | `GET`/`HEAD` y WebSocket `/_stcore/stream` del mismo `Origin`; Data Docs e informes Art. 10 por lista blanca en `/quality/*` | `/metrics*` → `404`; WebSocket con `Origin` ajeno → `403` |
| `api.<dominio>` | `api:8000` | Rutas autenticadas de portabilidad, `/health`, `/docs` (Swagger 5.34.1 con SRI) y `/openapi.json` | `/metrics*` y `/ready` → `404` |
| `airflow.<dominio>` | `airflow-apiserver:8080` | `GET`/`HEAD` y el `POST` de inicio de sesión (`/auth/token`, `/auth/login*`) para inspección con el usuario `demo` | `/execution/*` → `404`; cualquier `POST`/`PUT`/`PATCH`/`DELETE` fuera del login → `405` |
| `files.<dominio>` | `objectstore:8333` (`Host` conservado + `X-Forwarded-Host`) | Solo `GET` y `HEAD` bajo `/exports/*` con URL prefirmada SigV4 vigente (15 min) | Cualquier ruta fuera de `/exports/*` (otros buckets o raíz) → `404`; otros métodos HTTP → `405`; sin firma válida → `403` de SeaweedFS |

La API confía en `X-Forwarded-For` y `X-Forwarded-Proto` exclusivamente desde la subred interna fija
(`STREAMHOUSE_API_FORWARDED_ALLOW_IPS=10.231.18.0/24`), de modo que el limitador de fallos de autenticación por IP ve la
dirección real del cliente que conectó a Caddy. Por eso `v0.1.0` se sirve solo por IPv4: Caddy publica `80` y `443` en
`0.0.0.0` y no hay registros `AAAA`. Su contenedor solo tiene IPv4, así que Docker entregaría las conexiones IPv6 con la
dirección del puente como origen, y el límite por IP vería a todos esos clientes como uno solo.

## Quién escribe dónde

El diseño mantiene la invariante del [ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md) también en
producción, durante los despliegues y durante las copias nocturnas:

- **Tablas Delta (`s3://lakehouse/{bronze,silver,quarantine,aggregates}/`)**: **únicamente el driver `streaming`**
  escribe commits Delta (tanto las cinco queries continuas como el backfill, la compactación horaria, el `OPTIMIZE`
  nocturno, el `VACUUM` y la retención de Bronze y Silver invocados por su plano de control). Durante `backup.sh`,
  `restore.sh` y `deploy.sh`, un cerrojo `flock` común (`/opt/streamhouse/.lock`) garantiza que nunca coexistan dos
  instancias de `streaming` ni una copia con el driver escribiendo.
- **Parquet estático en `s3://lakehouse/`**: `producer` escribe `reference/` y `manifests/`; la tarea efímera
  `silver_to_gold_dbt` reconstruye los marts Parquet en `gold/`. Ninguno toca `_delta_log`.
- **Bucket `s3://quality/`**: las tareas de Airflow escriben validaciones y Data Docs (`gx/`, `data_docs/`), informes
  (`art10/`) y el ancla horaria/diaria de la auditoría (`audit/anchors/`). Ni `api` ni `dashboard` tienen permiso de
  escritura sobre `quality`.
- **Bucket `s3://exports/`**: el hilo trabajador de `api` escribe los ficheros de cada exportación bajo
  `holders/<driver_pseudo_id>/<export_id>/` (volcando ordenaciones grandes al volumen local `api-spill`) y la tarea
  `portability_sweep` borra los directorios caducados o fallidos. Los titulares descargan sus ficheros directamente de
  `files.<dominio>` con enlaces firmados por la identidad de solo lectura `signer`.
- **PostgreSQL (`postgres`)**: dos bases independientes (`streamhouse` y `airflow`). En `streamhouse`, las migraciones
  (`api-migrate`) corren con el rol propietario `streamhouse`, mientras que `api` y el barrido corren en producción con
  el rol de servicio `streamhouse_app`, que no es propietario de las tablas, no puede eliminar los disparadores de
  `audit_log` y carece de permisos `UPDATE`/`DELETE`/`TRUNCATE` sobre `audit_log` y de escritura sobre
  `alembic_version`.
- **Databricks Free Edition (Unity Catalog, aislado)**: el bundle declarativo (`databricks/databricks.yml`) escribe
  únicamente en sus propios schemas de Unity Catalog (`streamhouse_sample`, `streamhouse_aggregates` y
  `streamhouse_gold`) y en su volume `samples` a partir de muestras Parquet exportadas en solo lectura
  ([databricks.md](databricks.md), [ADR-0019](adr/0019-databricks-free-edition-y-paridad.md)). Nunca accede a
  `s3://lakehouse` ni al servidor de producción.

## Identidades del almacén S3 y de PostgreSQL

En desarrollo local todos los contenedores comparten una única credencial S3 y el rol propietario para simplificar el
arranque. En `compose.prod.yaml`, `deploy/seaweedfs/entrypoint.sh` genera seis identidades S3 de mínimo privilegio y
`deploy/postgres/init/02-app-role.sh` + la migración `0003` separan el rol de servicio de la base:

| Identidad | Permisos efectivos | Servicios que la reciben |
|---|---|---|
| S3 `admin` (`STREAMHOUSE_S3_ACCESS_KEY`) | `Admin`, `Read`, `Write`, `List`, `Tagging` en todos los buckets | `objectstore-init`, `backup.sh`, `restore.sh` |
| S3 `lakehouse` (`STREAMHOUSE_S3_LAKEHOUSE_*`) | `Read:lakehouse`, `Write:lakehouse`, `List:lakehouse` | `producer` y `streaming` (que propaga la configuración S3A a los ejecutores de `spark-worker`) |
| S3 `api` (`STREAMHOUSE_S3_API_*`) | Lectura/listado en `lakehouse` y `quality`; lectura/escritura/listado en `exports` | `api` (consultas, trabajador de exportaciones, lector de anclas, `/quality/*`) |
| S3 `signer` (`STREAMHOUSE_S3_SIGNER_*`) | Solo `Read:exports` | `api` (únicamente en el firmador de URLs prefirmadas de `/me/exports/{id}`) |
| S3 `dashboard` (`STREAMHOUSE_S3_DASHBOARD_*`) | Lectura/listado en `lakehouse` y `quality` | `dashboard` |
| S3 `tasks` (`STREAMHOUSE_S3_TASKS_*`) | Lectura/escritura/listado en `lakehouse`, `quality` y `exports` | `airflow-scheduler` y contenedores de tarea lanzados por `DockerOperator` |
| PG `postgres` (`POSTGRES_PASSWORD`) | Superusuario de la instancia PostgreSQL (`streamhouse` y `airflow`) | Inicialización del contenedor `postgres`, `backup.sh` (`pg_dump`) y `restore.sh` (`pg_restore`) |
| PG `streamhouse` (`STREAMHOUSE_DB_PASSWORD`) | Propietario del esquema y de los disparadores de `audit_log` | `api-migrate` |
| PG `streamhouse_app` (`STREAMHOUSE_DB_APP_PASSWORD`) | `SELECT`/`INSERT`/`UPDATE`/`DELETE` en tablas operativas; solo `SELECT`/`INSERT` en `audit_log`; solo `SELECT` en `alembic_version` | `api` y tarea `portability_sweep` |

## Dónde viven los secretos y el estado en el servidor

| Elemento | Ruta o almacenamiento | Propietario y protección |
|---|---|---|
| Secretos de ejecución (`.env`) | `/opt/streamhouse/.env` (copia maestra en `~/.config/streamhouse/prod.env` del dueño) | `deploy:deploy`, modo `0600`; sube por stdin de SSH (`bootstrap.sh`), nunca entra en git ni en imágenes |
| Token de lectura de GHCR | `/home/deploy/.docker/config.json` | `deploy:deploy`, modo `0600`; alcance clásico único `read:packages`, caducidad de 90 días |
| Guardián SSH de despliegue | `/usr/local/lib/streamhouse/ssh-gate` | `root:root`, modo `0755`, fuera de `/opt/streamhouse`; restringe la clave de CI a `sync`, `deploy`, `rollback` y `status` |
| Versiones sincronizadas | `/opt/streamhouse/releases/<tag>/`, puntero `current` y marcas `.deployed-tag` / `.previous-tag` | `deploy:deploy`; cada versión contiene solo `compose.yaml`, `compose.prod.yaml`, `deploy/` y `scripts/wait-for-stack.sh` |
| Estado del anfitrión para las alertas | `/opt/streamhouse/state/` (`backup.json`, la marca de la última copia nocturna completada) | `deploy:deploy`, modo `0755` (la marca, `0644`); lo crean `deploy.sh` y `backup.sh` si falta, y `streaming` lo monta de solo lectura en `/host-state` para la alerta `backup_stale` |
| Certificados TLS y cuenta ACME | Volumen Docker `caddy-data` | Gestionado automáticamente por Caddy; persistente entre despliegues |
| Datos vivos y derrames a disco | Volúmenes Docker `kafka-data`, `objectstore-data`, `postgres-data`, `spark-work`, `spark-worker-tmp`, `streaming-tmp`, `api-spill`, `dashboard-spill` | En `/var/lib/docker/volumes/`; los contenedores de larga duración tienen `memswap_limit = memory` (cero swap) |
| Copias nocturnas locales | `/var/backups/streamhouse/{current,snapshots,postgres,logs}/` | `deploy:deploy`, modo `0750`; instantáneas de 7 días con enlaces duros a las 04:50 UTC + Hetzner Backups del disco |

## Camino de un evento de Kafka al dashboard y a la API

1. **Emisión y contrato.** El simulador (`producer`) modela una flota de puntos de carga en seis regiones de España,
   seudonimiza a cada conductor con HMAC-SHA256 (`STREAMHOUSE_PRODUCER_PEPPER`), inyecta defectos configurables
   (`config/faults.yaml`) y publica mensajes conformes a `schemas/*.v1.json` en los cinco topics `ev.*` de Kafka con
   productor idempotente (`acks=all`).
2. **Ingesta Bronze.** La query `bronze` del driver único `streaming` lee Kafka cada 5 s y escribe `bronze_events`
   (Delta Lake protocolo 1/2 en SeaweedFS) conservando carga útil cruda, coordenadas de Kafka y cabeceras.
3. **Validación, deduplicación y cuarentena en Silver.** La query `silver` lee Bronze como flujo, decodifica cada
   mensaje con el mismo validador Pydantic v2 del contrato (`mapInArrow`), deduplica por `event_id` con marca de agua de
   1 h en RocksDB y escribe de forma idempotente (`txnAppId`/`txnVersion`) en las seis tablas tipadas de Silver; los
   mensajes malformados van a `silver_quarantine` y al topic `ev.dlq`. Los eventos más tardíos que la marca de agua los
   recupera cada hora el backfill idempotente de Airflow (`streaming_backfill`).
4. **Agregados y Gold.** Otras tres queries del mismo driver mantienen `cp_metrics_1m`, `site_power_15m` y
   `charging_sessions` (`MERGE` bajo candado compartido con la compactación). Cada hora, al completar el backfill, el
   DAG `silver_to_gold_dbt` ejecuta `dbt build` sobre DuckDB para reconstruir los ocho marts Parquet del esquema en
   estrella (`s3://lakehouse/gold/`), y cada noche los DAG de Great Expectations y del Art. 10 validan las cuatro capas
   y publican resultados, Data Docs e informe de sesgos en `s3://quality/`.
5. **Consumo en vivo.** El cuadro de mando (`dashboard`, tras Caddy en `<dominio>`) lee Gold y `quality/` con DuckDB,
   consulta `/health` del driver (con token de solo lectura) y `/ready` y `/metrics` de la API (con
   `STREAMHOUSE_API_METRICS_TOKEN`) y muestra la demostración de portabilidad; la API
   (`api`, tras Caddy en `api.<dominio>`) sirve al titular y a terceros autorizados directamente desde Silver y
   `charging_sessions` en JSON, NDJSON, CSV, Parquet o exportaciones firmadas (`files.<dominio>/exports/*`), dejando cada
   acceso encadenado en `audit_log` con ancla horaria en `s3://quality/audit/anchors/`.
