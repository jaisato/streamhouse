# streamhouse

![Licencia: MIT](https://img.shields.io/badge/licencia-MIT-blue)
![Python: 3.12](https://img.shields.io/badge/python-3.12-blue)

Plataforma de streaming en tiempo real (Kafka + Spark Structured Streaming) con lakehouse Delta Lake, esquema en
estrella con dbt y DuckDB, calidad de datos con Great Expectations e informe de sesgos (AI Act Art. 10), API de
portabilidad alineada con el EU Data Act y el RGPD, cuadro de mando en Streamlit, paridad verificada en local con bundle
listo para Databricks Free Edition y despliegue reproducible en un único servidor Linux.

## 🎯 El problema

Un operador de puntos de carga de vehículos eléctricos (CPO) procesa telemetría OCPP continua de cientos o miles de
cargadores con fallos reales de campo: paquetes duplicados, relojes desfasados, mensajes tardíos o corruptos y cortes de
conectividad con tormentas de reconexión. Al mismo tiempo necesita responder a tres frentes distintos sobre los mismos
datos sin duplicar plataformas ni disparar la factura:

- **Operación e ingeniería de datos**: ingesta en tiempo real sin pérdidas ni duplicados, recuperación automática ante
  caídas de broker, worker o almacén, retención acotada y mantenimiento sin detener la escritura.
- **Analítica y gobierno**: modelo dimensional fiable, validación diaria por capa y seguimiento de representatividad y
  sesgos sobre la flota y las regiones.
- **Portabilidad y transparencia**: entregar a cada conductor (o a un tercero autorizado por él) sus lecturas y sesiones
  en formatos abiertos con metadatos, revocación inmediata y auditoría criptográfica verificable.

## 💡 Hipótesis de valor

`streamhouse` demuestra que una arquitectura de lakehouse completa —con garantías medidas de extremo a extremo,
observabilidad, calidad automatizada y portabilidad regulada— puede diseñarse con estándares abiertos, verificarse con
paridad real frente a Databricks y operarse en un único servidor por **35,89 €/mes sin IVA**, sin renunciar a:

1. **Integridad demostrable**: reconciliación estricta `0` perdidos / `0` duplicados tras caídas con `SIGKILL`, y cadena
   de auditoría SHA-256 con ancla externa fuera de PostgreSQL.
2. **Portabilidad real del código**: las mismas funciones puras PySpark y los mismos modelos dbt corren tanto en local /
   producción (Spark + DuckDB) como en Databricks Free Edition sobre Unity Catalog.
3. **Trazabilidad total**: ninguna afirmación de rendimiento, memoria o coste sin fuente en el propio repositorio; un
   comprobador automático (`make docs-check`) bloquea en CI cualquier enlace roto o cifra sin origen.

## 🌐 En vivo

El despliegue de producción publica cuatro superficies HTTPS tras Caddy (TLS automático, HSTS, CSP por superficie, sin
puertos internos expuestos) más la prueba de paridad en Databricks Free Edition. Las cuatro URL públicas quedan activas
al completar el aprovisionamiento del servidor Hetzner, DNS y primera etiqueta `v0.1.0` ([docs/deploy.md](docs/deploy.md)):

| Superficie | URL | Acceso y contenido |
|---|---|---|
| Cuadro de mando | `https://streamhouse.jasato.com` | Público (solo lectura): Red, Punto de carga, Sesiones, Calidad, Salud viva cada 10 s y Portabilidad (con clave de demo revocable y `curl` listos) |
| API de portabilidad (Swagger) | `https://api.streamhouse.jasato.com/docs` | Swagger UI fijado con SRI y contrato versionado en [docs/openapi.json](docs/openapi.json); nunca hay claves de API en el repositorio |
| Orquestación (Airflow) | `https://airflow.streamhouse.jasato.com` | Solo lectura externa (`GET`/`HEAD` + login) con el usuario `demo` (credenciales en la página de información del cuadro de mando, nunca en git) |
| Data Docs y calidad | `https://streamhouse.jasato.com/quality/data_docs/index.html` | Informes estáticos de Great Expectations y auditoría del Art. 10 servidos por lista blanca |
| Paridad Databricks Free Edition | [docs/databricks.md](docs/databricks.md#tabla-de-paridad) | Bundle declarativo y tabla de paridad de las 11 tablas entre DuckDB/Spark local y Unity Catalog |

Si el entorno público no responde, el despliegue vive en un único VPS sin alta disponibilidad activo-activo: comprueba
`https://api.streamhouse.jasato.com/health` y consulta el [runbook de producción](docs/runbook.md#producción).

## 🏗️ Arquitectura

Topología completa de producción (redes internas `streamhouse` y `docker-api` sin salida a Internet, Caddy como único
borde y el driver `streaming` como único escritor Delta; detalle completo en [docs/architecture.md](docs/architecture.md)):

```mermaid
flowchart LR
    Prod["Simulador OCPP<br/>(50 ev/s, defectos)"] --> Kafka["Kafka 4.4<br/>(KRaft)"]
    Kafka --> Stream["Spark 4.1.4 + Delta 4.4.1<br/>(driver único)"]
    Stream -->|"Bronze · Silver · Agregados"| S3["SeaweedFS 4.51<br/>(S3)"]
    Airflow["Airflow 3.4.1<br/>(11 DAG + Docker tasks)"] -->|"backfill · compact · optimize"| Stream
    Airflow -->|"dbt 1.12 + GX 1.24 + Art. 10"| S3
    S3 -->|"Gold Parquet + Quality"| Dash["Streamlit 1.67<br/>(6 páginas)"]
    S3 -->|"Silver + Sesiones + Exports"| API["FastAPI 0.165<br/>(Portabilidad)"]
    API <--> PG["PostgreSQL 17<br/>(audit_log SHA-256)"]
    Caddy["Caddy 2.11<br/>(TLS + HSTS + CSP)"] --> Dash
    Caddy --> API
    Caddy --> Airflow
    Caddy -->|"files./exports/* (SigV4)"| S3
    S3 -.->|"muestra Parquet (solo lectura)"| DBX["Databricks Free Edition<br/>(Unity Catalog, aislado)"]
```

| Pieza | Tecnología y versión | Papel en la plataforma | ADR |
|---|---|---|---|
| Mensajería | Apache Kafka `4.4.0` (KRaft) | Seis topics (`ev.*` y `ev.dlq`), retención por tipo, productor idempotente `acks=all` | [ADR-0001](docs/adr/0001-stack-y-alcance.md), [ADR-0004](docs/adr/0004-defectos-por-defecto-del-simulador.md) |
| Almacén de objetos | SeaweedFS `4.51` | Buckets `lakehouse`, `quality` y `exports` con seis identidades S3 de mínimo privilegio en producción | [ADR-0003](docs/adr/0003-seaweedfs-como-almacen-s3.md), [ADR-0017](docs/adr/0017-infraestructura-de-produccion-en-un-servidor.md) |
| Streaming y lakehouse | Apache Spark `4.1.4` + Delta Lake `4.4.1` | Driver único con cinco queries (Bronze, Silver + cuarentena/DLQ y tres agregados) y plano de control HTTP | [ADR-0005](docs/adr/0005-un-solo-escritor-delta-y-driver-unico.md), [ADR-0006](docs/adr/0006-silver-valida-con-el-decodificador-del-contrato.md), [ADR-0007](docs/adr/0007-ventanas-sesiones-y-backfill.md) |
| Orquestación | Apache Airflow `3.4.1` + `docker-socket-proxy` | Once DAG por horario y assets (backfill, compactación horaria, mantenimiento nocturno, Gold, calidad, barrido y alertas) | [ADR-0008](docs/adr/0008-airflow-por-componentes-y-proxy-del-socket.md), [ADR-0015](docs/adr/0015-compactacion-horaria-de-las-particiones-recientes.md) |
| Modelado Gold | dbt Core `1.12.6` + `dbt-duckdb 1.11.1` + DuckDB `1.5.6` | Esquema en estrella (2 hechos, 6 dimensiones), 86 tests de datos y 5 unitarios, marts Parquet deterministas | [ADR-0009](docs/adr/0009-dbt-duckdb-y-marts-parquet.md) |
| Calidad y AI Act | Great Expectations `1.24.1` | Suites diarias en las cuatro capas, Data Docs estáticos e informe de representatividad y sesgos (Art. 10) | [ADR-0010](docs/adr/0010-great-expectations-y-metodologia-del-art-10.md) |
| API de portabilidad | FastAPI `0.165.2` + PostgreSQL `17` + Alembic `1.20.1` | Acceso del titular en 4 formatos, concesiones a terceros, exportaciones con firma SigV4 y `audit_log` SHA-256 con ancla | [ADR-0011](docs/adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md), [ADR-0012](docs/adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md), [ADR-0013](docs/adr/0013-concesiones-exportaciones-y-barrido.md) |
| Cuadro de mando | Streamlit `1.67.0` | Seis páginas sobre Gold, calidad, salud viva cada 10 s y demostración de la API con puerta de 4 consultas DuckDB | [ADR-0014](docs/adr/0014-cuadro-de-mando-streamlit-sobre-gold.md) |
| Borde, provisión y release | Caddy `2.11.9` + Terraform `1.17.1` + BuildKit `0.34.2` | TLS automático, servidor Hetzner `CX53`, copias verificadas, imágenes por digest con SBOM SPDX y procedencia SLSA | [ADR-0017](docs/adr/0017-infraestructura-de-produccion-en-un-servidor.md), [ADR-0018](docs/adr/0018-release-por-etiqueta-y-despliegue-por-digest.md) |
| Paridad Databricks | Databricks CLI `1.24.0` + `dbt-databricks 1.13.0` | Bundle declarativo serverless sobre Unity Catalog con las mismas funciones PySpark y modelos dbt (0 €) | [ADR-0019](docs/adr/0019-databricks-free-edition-y-paridad.md) |

## ⚖️ Decisiones y trade-offs

Todas las decisiones con alternativas reales viven en [docs/adr/](docs/adr/README.md):

| ADR | Decisión | Coste o límite aceptado |
|---|---|---|
| [0001](docs/adr/0001-stack-y-alcance.md) | Un solo servidor Linux con Docker Compose y pila abierta | Sin alta disponibilidad activo-activo ni escalado automático |
| [0002](docs/adr/0002-ci-en-un-solo-job-con-uv.md) | CI en un único job `Calidad` con `uv` solo en PR (nunca en `push` a `main`) | Obliga a rama al día (`strict: true`) y a lanzar integración a mano |
| [0003](docs/adr/0003-seaweedfs-como-almacen-s3.md) | SeaweedFS como almacén S3 en lugar de MinIO archivado | Un único nodo S3; calentamiento inicial de volúmenes y limpieza de directorios vacíos |
| [0004](docs/adr/0004-defectos-por-defecto-del-simulador.md) | Simulador con defectos realistas y tormentas de reconexión activos por defecto | Las ráfagas retienen emisión 270 s cada 10 min; caos y rendimiento usan `faults-steady.yaml` |
| [0005](docs/adr/0005-un-solo-escritor-delta-y-driver-unico.md) | Un único driver Spark como exclusivo escritor Delta (protocolo 1/2) | No aprovecha deletion vectors ni liquid clustering en local; el mantenimiento serializa en su plano de control |
| [0006](docs/adr/0006-silver-valida-con-el-decodificador-del-contrato.md) | Silver valida con el mismo decodificador Pydantic v2 vía `mapInArrow` | Coste de serialización Arrow/Python en el worker (~51 000 msg/s por núcleo) |
| [0007](docs/adr/0007-ventanas-sesiones-y-backfill.md) | Ventanas, `MERGE` de sesiones y backfill idempotente dentro del driver único | Los eventos más viejos que la marca de agua de 10 min no entran retroactivamente en `cp_metrics_1m` |
| [0008](docs/adr/0008-airflow-por-componentes-y-proxy-del-socket.md) | Airflow 3.4 por componentes + `docker-socket-proxy` aislado | Mayor consumo base de RAM que un cron simple a cambio de reintentos, pools y linaje por assets |
| [0009](docs/adr/0009-dbt-duckdb-y-marts-parquet.md) | Gold con dbt-duckdb reconstruido entero como un Parquet por mart | No es incremental; exige acotar historia a 90 días y memoria de DuckDB con derrame en disco |
| [0010](docs/adr/0010-great-expectations-y-metodologia-del-art-10.md) | Great Expectations en contexto efímero + informe estadístico del Art. 10 | Validación diaria en lote (no en línea por evento) y sin valor de certificación legal |
| [0011](docs/adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md) | FastAPI en un proceso, claves HMAC y `audit_log` SHA-256 en PostgreSQL | Bloqueo consultivo secuencial en escritura de auditoría (medido: p95 `2,2 ms`) |
| [0012](docs/adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md) | API lee Silver y `charging_sessions` con `settled` (−2 h) y `live` en 4 formatos | No lee Gold; las sesiones en curso pueden actualizarse hasta completar los tres eventos |
| [0013](docs/adr/0013-concesiones-exportaciones-y-barrido.md) | Concesiones revocables, exportaciones asíncronas, barrido horario y ancla S3 | Tope de 4 000 filas por página y 1 536 MiB de contenedor; ventana de hasta 1 h entre anclas |
| [0014](docs/adr/0014-cuadro-de-mando-streamlit-sobre-gold.md) | Cuadro de mando Streamlit sobre Gold con puerta de 4 consultas DuckDB | No lee Silver ni Postgres; orientado a demo y consulta moderada (6–12 sesiones concurrentes) |
| [0015](docs/adr/0015-compactacion-horaria-de-las-particiones-recientes.md) | Compactación horaria sin Z-order de hoy y ayer + `optimizeWrite` | Un barajado adicional por lote y ~50–80 s de compactación cada hora en el clúster |
| [0016](docs/adr/0016-observabilidad-y-memoria-del-worker.md) | Logs JSON de 5 claves, `/metrics` Prometheus, 10 reglas de alerta y `OPTIMIZE` acotado a ayer | La memoria nativa fuera de heap del ejecutor Spark a 50 ev/s en ≥ 4 h sigue pendiente de confirmar meseta |
| [0017](docs/adr/0017-infraestructura-de-produccion-en-un-servidor.md) | Producción en Hetzner `CX53`, Caddy, 6 identidades S3, rol `streamhouse_app` y retención 90 d | Sube de `CX43` (16 GB) a `CX53` (32 GB) para cumplir el presupuesto sin swap (`24 512 MiB`) |
| [0018](docs/adr/0018-release-por-etiqueta-y-despliegue-por-digest.md) | Release por etiqueta `v*`, digests SHA-256, SBOM/SLSA, `ssh-gate` y vuelta atrás sin registro | Sin firma `cosign` sin claves (evita exponer repo privado en Rekor); depende de la huella SSH fijada |
| [0019](docs/adr/0019-databricks-free-edition-y-paridad.md) | Databricks Free Edition aislado con bundle declarativo y 0 dependencias de Databricks en `uv.lock` | Sin cuenta de pago ni OIDC (PAT de 90 días en Actions); cuotas diarias sin SLA en Free Edition |
| [0020](docs/adr/0020-demo-publica-y-cifras-trazables.md) | Cifras del README trazables por CI (`make docs-check`), demo sin secretos en git y coste ×10 verificado | Exige actualizar antes el doc/JSON fuente de cada medición y no publica insignias de CI en repo privado |

## 📏 Cifras medidas

Todas las cifras provienen de ejecuciones reales registradas en el repositorio. Ninguna estimación aparece sin marcarla
como proyección:

| Qué | Medido | Condiciones | Fuente |
|---|---|---|---|
| Latencia Kafka → Silver (matriz) | p50 **16,5–17,9 s**, p95 **23,5–24,4 s** (plana) | 500, 1 000, 2 000 y 2 450 ev/s (techo del simulador), 6 min, worker 2 núcleos, SeaweedFS | [performance.md](docs/performance.md#la-matriz-500-1-000-y-2-000-evs-y-2-450-el-techo-del-simulador), [perf-2000.json](docs/perf/perf-2000.json) |
| Lote de Silver (antes / después) | **42,7 s → 7,2 s** de mediana (latencia p95 **85,9 s → 24,1 s**) | 1 000 ev/s, 6 min, misma semilla (`42`), commits paralelos y `snapshotPartitions=4` | [performance.md](docs/performance.md#las-optimizaciones-de-silver-antes-y-después), [perf-1000-despues.json](docs/perf/perf-1000-despues.json) |
| Caos (`make chaos` y `make chaos-store`) | **0 perdidos / 0 duplicados** (`68 220` y `69 232` ev; `92 502` ev en corte S3 de 60 s) | `SIGKILL` a worker (`6,0–8,3 s`), driver (`30,7–41,9 s`) y broker (`23,4–24,0 s`); parada S3 (`46,5 s`) | [runbook.md](docs/runbook.md#caos-reproducible) |
| Resistencia (45 min) y día simulado (190 min) | 45 min: latencia plana, driver `2,65 GiB`, worker `3,45 GiB`; 190 min: compactación `483 → 29` ficheros (`0` `busy` en `7 600` lecturas), pero 4 OOM de ejecutor → subió a `CX53` | 500 ev/s; verificación posterior de 40 min con backfill en disco cerró `ok: true` (`0/0` reconciliación, `OPTIMIZE` 2.ª pasada `1,8 s`, con 1 `oom_kill` de ejecutor al iniciar el backfill reintentado por Spark) | [performance.md](docs/performance.md#prueba-de-resistencia-45-minutos-a-500-evs), [perf-day.json](docs/perf/perf-day.json), [perf-verify-observability.json](docs/perf/perf-verify-observability.json) |
| Stack de producción en local (60 min, 14 servicios) | **`0` `max_events`, `0` OOM, `0,0 MiB` swap** (`spark-worker` `3 412 MiB`, `streaming` `2 670 MiB`, suma picos `9 171 MiB` sobre `24 512 MiB`) | `compose.prod.yaml` sin swap (`memswap_limit = memory`), 50 ev/s, 11 DAG despausados | [performance.md](docs/performance.md#producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria), [perf-prod-local.json](docs/perf/perf-prod-local.json) |
| Historia a 90 días (`dbt build`, dashboard, API) | `gold build --target prod`: **163,2 s** (`1 085,6 MiB` anón., `104/104` PASS); dashboard 6 págs: **3,15 s** (`637,5 / 768 MiB`); `/me/sessions` sin `since`: **402,8 ms** p50 / **473,2 ms** p95 | 90 días sembrados (`46,7 M` filas `cp_metrics_1m`, `1,89 M` sesiones, `2,84 GiB` Gold), contenedor de tarea `1 536 MiB` sin swap | [performance.md](docs/performance.md#historia-sembrada-30-y-90-días-y-proyección-de-disco-a-90-días), [perf-history.json](docs/perf/perf-history.json) |
| Micro-benchmarks (`make bench`, runner CI) | Decodificador **264 ms** (`37 900 msg/s`), Silver 20k **7,8 s**, hash auditoría **9,5 µs**, página 1k sobre 1 M filas **18,9–19,1 ms** | Runner `ubuntu-24.04` AMD EPYC 9V74 (`tests/perf/baseline.json`, umbral CI `3×`) | [performance.md](docs/performance.md#micro-benchmarks-make-bench) |
| `dbt build` en CI y en stack local | En local: tarea Airflow **6,3–8,2 s** (`1,9–2,5 s` dbt, `227 MiB` pico, `0` errores en `21 332` lecturas concurrentes) | 8 marts Parquet, `104` nodos (86 tests de datos + 5 unitarios), DuckDB | [data-model.md](docs/data-model.md#medido) |
| API `/me`, carga concurrente y exportaciones | `/me`: **435–521 req/s** (`p95 136–155 ms`); 450 000 filas exportadas en **1,06 s** (Parquet, `35,3 MiB`) / **1,52 s** (CSV, `135,8 MiB`); cerrojo `audit_log` **p95 2,2 ms** | 50 clientes `/me`; trabajador DuckDB con derrame en `api-spill` (`576,8–590,5 MiB` pico, sin swap) | [api.md](docs/api.md#memoria-y-rendimiento), [performance.md](docs/performance.md#esta-pr-frente-al-día-simulado) |
| Cuadro de mando bajo concurrencia | **0 páginas fallidas**, pico **465 MiB / 768 MiB** (`p50 0,30 s`, `p95 0,47 s`), parada del driver visible en **≤ 11,2 s** | 6 sesiones WebSocket simultáneas durante 4 min sobre 30 días de Gold (4 740 páginas) | [dashboard.md](docs/dashboard.md#lo-medido-con-un-mes-de-gold) |
| Paridad DuckDB–Spark / Databricks | **11 / 11 tablas `ok`** (`92` métricas exactas o dentro de `1e-9`) | Muestra determinista `fixtures-20261101-06d307bf` (`sample 0,50 s`, `expected 25,97 s`, `load 7,45 s`, `aggregate 6,25 s`, `parity 4,32 s`) | [databricks.md](docs/databricks.md#tabla-de-paridad) |
| Tiempos del CI y baterías de tests | Mediana **20 min 39 s** (15 runs, `14m05s–32m59s`); **6 210** unitarios (`≥ 85 %` cobertura) + **241** DAG + **104** dbt + **76** integración + **12** e2e | `ubuntu-24.04` (`Calidad` + `Repositorio`, `docs-check < 1 s`); medido el 20-11-2026 | [performance.md](docs/performance.md#tiempos-del-ci) |

Qué cubre exactamente-una-vez y qué queda fuera: [Garantías y límites](docs/streaming.md#garantías-y-límites).

## 💶 Coste

- **Producción actual (50 ev/s, 90 días de historia, 1 servidor)**: Hetzner `CX53` (`29,99 €`) + Hetzner Backups
  (`5,90 €`) = **35,89 €/mes sin IVA** (**43,43 €/mes** con 21 % IVA). Dominio existente (`0 €`) y Databricks Free
  Edition (`0 €`).
- **GitHub Actions y GHCR**: CI de PR `≈ 0,14 $` por ejecución (mediana `20 min 39 s`, solo en PR) y publicación de una
  versión `≈ 0,30–0,37 $` ([release.md](docs/release.md#coste-estimado-en-github-actions)).
- **Proyección a ×10 (20 000 ev/s, 9 servidores + 1,5 TB Cloud Volumes Kafka 24 h + 10 TB Object Storage en Hetzner)**:
  **275,31 €/mes sin IVA** (**333,13 €/mes** con 21 % IVA). Desglose pieza a pieza, fechas de consulta de tarifas y
  exclusiones en [docs/costs.md](docs/costs.md).

## 🚀 Ejecutarlo en local

Requisitos: [uv](https://docs.astral.sh/uv/) `≥ 0.13`, Docker Engine con Compose v2 y Java 17 o 21 (para los tests de
PySpark). Cinco órdenes ponen en marcha toda la plataforma en local:

```bash
make install                                                      # dependencias fijadas en uv.lock (Python 3.12)
make env                                                          # genera .env local con secretos aleatorios (0600)
COMPOSE_PROFILES=core,streaming,orchestration,serving make up     # Kafka, SeaweedFS, Postgres, Spark, Airflow, API y Dashboard
make produce                                                      # simulador OCPP desde el host (RATE=50 por defecto)
# Abrir http://127.0.0.1:8501 (Dashboard), http://127.0.0.1:8000/docs (Swagger) y http://127.0.0.1:8088 (Airflow)
```

Guía completa de perfiles, puertos, credenciales y `make e2e`: [docs/local-dev.md](docs/local-dev.md).

## 🗂️ Mapa del repositorio

```text
.
├── src/streamhouse/       # Paquete Python: contracts, producer, streaming, lakehouse, gold, quality, orchestration, api, dashboard, parity
├── airflow/dags/          # 11 DAG de Airflow 3.3 + streamhouse_common (horneados en la imagen de Airflow)
├── dbt/                   # Proyecto dbt multi-target (duckdb y databricks): staging, 8 marts Gold y 91 tests
├── databricks/            # Bundle declarativo (databricks.yml) y versión fijada del CLI (cli.env)
├── deploy/                # Caddyfile, SeaweedFS multi-identidad, Postgres rol app, systemd, ssh-gate y guiones de despliegue/copia
├── infra/terraform/       # Provisión declarativa del servidor CX53, IP primaria, cortafuegos y cloud-init en Hetzner
├── schemas/               # JSON Schema Draft 2020-12 de los 6 eventos OCPP (verificados contra deriva en CI)
├── scripts/               # Herramientas operativas y verificación: chaos, perf, prod_soak, release, deploy_check, check_docs
├── tests/                 # 6 210 unitarios, 241 DAG, 76 integración, 12 e2e, micro-benchmarks y fixtures deterministas
└── docs/                  # Arquitectura, rendimiento (+ JSON en docs/perf/), costes, cumplimiento, runbook, guion de demo, 20 ADR y OpenAPI
```

## 🧭 Límites y hoja de ruta

Lo que queda abiertamente acotado o fuera del alcance actual:

- **Confirmar meseta de memoria de `spark-worker` a 50 ev/s en ≥ 4 h**: la prueba local de 60 min cerró con `0` OOM y
  `0` `max_events`, pero la memoria nativa del ejecutor seguía subiendo despacio (`2 004 → 2 997 MiB`); falta confirmar
  meseta en producción o en una corrida de ≥ 4 h con lectura sostenida de API
  ([performance.md](docs/performance.md#dimensionamiento-para-producción),
  [ADR-0016](docs/adr/0016-observabilidad-y-memoria-del-worker.md)).
- **Despliegue real en la cuenta de Hetzner y ejecución viva en Databricks Free Edition**: todo el código, Terraform,
  `release.yml`, `deploy_check.py`, el bundle y los tests están verificados en local; falta ejecutar los pasos del
  propietario (provisión Hetzner + DNS + etiqueta `v0.1.0` en [docs/deploy.md](docs/deploy.md), y cuenta Free Edition
  en [docs/databricks.md](docs/databricks.md#con-una-cuenta-de-databricks-free-edition)).
- **Servidor único sin HA activo-activo ni copias fuera del proveedor activadas por defecto**: el despliegue soporta
  `backup_offsite` opcional con `rclone`, pero parte de copia local + Hetzner Backups
  ([ADR-0017](docs/adr/0017-infraestructura-de-produccion-en-un-servidor.md)).
- **Airflow `3.4.1` y FastAPI `0.165.2`**: FastAPI queda alineado con las constraints oficiales de Airflow 3.4.1.
- **Exportaciones asíncronas solo para el titular (`holder`)**: los terceros acceden por paginación con concesión
  revocable; las exportaciones firmadas para terceros no están implementadas
  ([ADR-0013](docs/adr/0013-concesiones-exportaciones-y-barrido.md)).
- **Databricks Free Edition sin SLA ni OIDC**: sujeto a cuotas diarias de cómputo serverless y PAT rotado cada 90 días
  ([ADR-0019](docs/adr/0019-databricks-free-edition-y-paridad.md)).

## ⚖️ Cumplimiento

> **Sin valor de asesoramiento legal.** La documentación y la API son una implementación técnica sobre datos sintéticos;
> no certifican cumplimiento normativo ni sustituyen una evaluación jurídica.

- **EU Data Act (Reglamento (UE) 2023/2854) y RGPD (Reglamento (UE) 2016/679)**: el Data Act es aplicable desde el
  **12-09-2025** (Art. 50), incluidos el acceso del usuario (Art. 4) y el reparto con terceros (Art. 5); la obligación
  de diseño por defecto del Art. 3(1) alcanza a productos y servicios puestos en el mercado después del **12-09-2026**.
  Cada ruta de la API declara su base legal (`x-legal-basis`) en [docs/openapi.json](docs/openapi.json) y se mapea
  artículo por artículo en [docs/data-act-compliance.md](docs/data-act-compliance.md).
- **EU AI Act (Art. 10 — gobernanza de datos)**: el DAG diario `art10_bias_report` evalúa representatividad por región,
  tarifa, potencia y tipo de identificación, tasas de nulos, deriva frente a los 7 días anteriores y distribución de
  rechazos en cuarentena ([docs/ai-act-art10-audit.md](docs/ai-act-art10-audit.md)).

## 📚 Documentación

- **Arquitectura y costes**: [architecture.md](docs/architecture.md), [costs.md](docs/costs.md),
  [especificación de diseño](docs/design/2026-11-02-streamhouse-design.md) y [registro de ADR](docs/adr/README.md).
- **Operación y despliegue**: [deploy.md](docs/deploy.md), [release.md](docs/release.md),
  [runbook.md](docs/runbook.md), [observability.md](docs/observability.md) y [local-dev.md](docs/local-dev.md).
- **Datos y lakehouse**: [contracts.md](docs/contracts.md), [streaming.md](docs/streaming.md),
  [data-model.md](docs/data-model.md), [orchestration.md](docs/orchestration.md), [quality.md](docs/quality.md) y
  [databricks.md](docs/databricks.md).
- **Servicio y cumplimiento**: [api.md](docs/api.md), [openapi.json](docs/openapi.json),
  [dashboard.md](docs/dashboard.md), [data-act-compliance.md](docs/data-act-compliance.md) y
  [ai-act-art10-audit.md](docs/ai-act-art10-audit.md).
- **Rendimiento y calidad del repo**: [performance.md](docs/performance.md), [docs/perf/](docs/perf/README.md),
  [guion del vídeo de demo](docs/video-script.md), [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md) y
  [CHANGELOG.md](CHANGELOG.md).

## 📄 Licencia

Distribuido bajo licencia [MIT](LICENSE).
