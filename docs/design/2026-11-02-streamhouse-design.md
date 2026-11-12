# streamhouse: especificación de diseño

- Fecha: 2026-11-02
- Estado: aprobada; se implementa por fases (sección 12)

## 1. Problema y objetivo

Los operadores de infraestructura conectada (energía, movilidad eléctrica, industria) necesitan procesar telemetría y
transacciones en tiempo real tolerando caídas de nodos sin perder ni duplicar registros. Desde septiembre de 2026 el
EU Data Act les obliga además a dar a cada usuario acceso inmediato, estructurado y auditable a los datos brutos que
genera su producto conectado, y a compartirlos con terceros cuando él lo pida.

streamhouse resuelve ambas cosas para una red simulada de puntos de carga de vehículos eléctricos:

- ingesta de eventos OCPP en Kafka y procesado con Spark Structured Streaming con garantías exactly-once;
- lakehouse Delta en capas Bronze, Silver y Gold, con un modelo en estrella construido con dbt;
- calidad de datos con Great Expectations y un informe de representatividad y sesgos (AI Act, Art. 10);
- una API de portabilidad (Data Act y GDPR Art. 20) y un cuadro de mando analítico;
- despliegue reproducible en local y en un servidor de producción, con CI/CD y documentación completa.

Es un proyecto de portfolio: cada decisión deja rastro en un ADR, cada garantía se demuestra con tests y las métricas
del README salen de mediciones reales.

## 2. Requisitos y cómo se cubren

| Requisito | Implementación |
|---|---|
| Productores de alta frecuencia hacia Kafka | Simulador de la red de carga, productor idempotente, 5 topics + DLQ |
| Spark Structured Streaming con ventanas, particionado y recuperación sin duplicar ni perder | Bronze y Silver con checkpoints, watermark, dedup por `event_id` y escrituras Delta idempotentes; pruebas de caos con reconciliación |
| Lakehouse compatible con Databricks | Delta Lake 4.4 y un bundle que ejecuta parte del pipeline en Databricks Free Edition |
| Orquestación | Airflow 3 con DockerOperator |
| Modelo en estrella con dbt | dbt-duckdb sobre Silver, marts en Parquet, modelos multi-dialecto (DuckDB y Databricks) |
| Calidad de datos y Art. 10 del AI Act | Suites de Great Expectations por capa e informe diario de representatividad con umbrales |
| Cuadro de mando y API de portabilidad | Streamlit y FastAPI: acceso del titular casi en tiempo real, exportaciones, concesiones a terceros y auditoría encadenada |
| CI/CD | Tests unitarios y micro-benchmarks en cada PR, integración en `main`, release por tag a GHCR y al servidor |
| Documentación | README orientado a negocio, ADR, runbook, cumplimiento y rendimiento medido |

## 3. Decisiones de diseño

Cada decisión técnica queda en un ADR en `docs/adr/` al implementarse.

1. **SeaweedFS como almacén S3.** El repositorio de MinIO está archivado (su último commit en `master` es del
   12-02-2026) y su imagen ya no se puede descargar de Docker Hub. SeaweedFS (Apache-2.0) es el servicio `objectstore`;
   RustFS queda de reserva tras la misma variable `STREAMHOUSE_S3_ENDPOINT`.
2. **Un único escritor Delta.** Para S3, Delta 4.4 ofrece `S3SingleDriverLogStore`, que no protege a dos drivers
   escribiendo en la misma tabla, y `S3DynamoDBLogStore`, que exige DynamoDB. Este despliegue no tiene DynamoDB y
   Delta no usa las escrituras condicionales de S3. El driver de streaming es el único proceso que escribe en Delta; OPTIMIZE, VACUUM y
   los backfills corren dentro de él a través de un plano de control HTTP que Airflow invoca.
3. **La API lee con DuckDB sobre Silver.** Sin espejo en Postgres: una sola fuente de verdad. Postgres guarda lo
   operativo (claves, concesiones, exportaciones, auditoría y metadatos de Airflow).
4. **Compatibilidad DuckDB–Delta.** Las tablas se crean sin deletion vectors, column mapping, liquid clustering, type
   widening ni checkpoints v2, y un test comprueba el protocolo tras cada escritura.
5. **Tres imágenes.** App sin JVM (simulador, API, cuadro de mando, dbt y Great Expectations); Spark derivada para
   master, worker y driver con Python 3.12 y los jars horneados; y Airflow con los DAG horneados.
6. **CI en un único job con uv.** Instalar PySpark en cuatro jobs paralelos triplicaría los minutos; un job mantiene la
   misma higiene (acciones fijadas por SHA, permisos mínimos, concurrencia y timeouts).
7. **Airflow por componentes** (api-server, scheduler y dag-processor), con DockerOperator a través de
   `docker-socket-proxy` y nunca con el socket montado directamente.
8. **Valores de negocio por defecto**, todos configurables y documentados:
   - defectos del simulador: tardíos 2 %, desordenados 5 %, duplicados 1 %, malformados 0,5 % y ráfagas ×10;
   - watermark de deduplicación de 1 h; lo más tardío entra por un backfill horario desde Bronze;
   - concesiones a terceros con alcance, finalidad, caducidad máxima de 90 días y revocación inmediata;
   - umbrales del Art. 10: PSI ≤ 0,2 y cuota por región dentro de 10 puntos porcentuales.

## 4. Arquitectura

```
Simulador OCPP ──► Kafka 4.4 (KRaft) ──► Spark 4.1 Structured Streaming  (único escritor Delta)
                     └─ ev.dlq              ├─► Bronze: crudo, append, 30 días
                                            ├─► Silver: tipado, dedup, cuarentena + agregados 1 min / 15 min + sesiones
                                            └─ plano de control: OPTIMIZE · VACUUM · backfill de tardíos
Airflow 3 ──► plano de control · dbt build (Gold en estrella, Parquet) · Great Expectations + informe Art. 10 · exportaciones
FastAPI ──► DuckDB sobre Silver/Bronze · Postgres (claves, concesiones, auditoría)
Streamlit ──► DuckDB sobre Gold          Caddy (TLS) delante del cuadro de mando, la API, Airflow y las Data Docs
SeaweedFS (S3): lakehouse/ · exports/ · quality/
```

> **Nota (12-11-2026).** Las exportaciones no corren en Airflow, como dice el esquema: las escribe un hilo del proceso
> de la API, y Airflow lanza cada hora el barrido de lo que vence (`portability_sweep`). El porqué, en el
> [ADR-0013](../adr/0013-concesiones-exportaciones-y-barrido.md).

**Garantías.** Los offsets de Kafka viven en el checkpoint de cada query. Bronze usa el sink Delta idempotente
(`txnAppId` y `txnVersion` por batch); Silver escribe en `foreachBatch` con las mismas opciones, así que un batch
repetido tras una caída se descarta. Los eventos duplicados se eliminan con `dropDuplicatesWithinWatermark` sobre
`event_id`. Un reconciliador compara el manifiesto del simulador con Silver y exige cero pérdidas y cero duplicados.

## 5. Modelo de eventos

Sobre común: `event_id` (UUIDv7), `event_type`, `schema_version` (mayor 1), `event_time` (UTC), `produced_at`,
`charge_point_id` (`CP-ES-MAD-0001`), `connector_id` y `payload` tipado. Seis tipos:

| Evento | Contenido principal | Topic (particiones, retención) | Clave |
|---|---|---|---|
| `MeterValues` | energía acumulada, potencia, tensión, corriente, SoC | `ev.telemetry.meter_values` (12, 7 d) | punto de carga |
| `StatusNotification` | estado y código de error OCPP 1.6 | `ev.telemetry.status` (6, 7 d) | punto de carga |
| `Heartbeat` | firmware, uptime, señal | `ev.telemetry.heartbeat` (3, 2 d) | punto de carga |
| `SessionStarted` / `SessionEnded` | sesión, conductor seudonimizado, contador, motivo de fin | `ev.transactions.sessions` (6, 30 d) | punto de carga |
| `PaymentReceipt` | energía, tarifa, importes con IVA, método y estado | `ev.transactions.payments` (6, 30 d) | sesión |

Los mensajes que no cumplen el contrato van a `ev.dlq` (3, 14 d) y a una tabla de cuarentena. El identificador del
conductor es un HMAC-SHA256 con un *pepper* secreto y versionado.

Los campos de cada payload, las reglas de versionado, los esquemas JSON (`schemas/`) y el DDL de Spark están en
[docs/contracts.md](../contracts.md).

## 6. Capas del lakehouse

- **Bronze** `bronze.events`: valor crudo y metadatos de Kafka, solo inserción, particionado por fecha de ingesta y
  topic, 30 días de retención como búfer de reproceso.
- **Silver**: una tabla tipada por evento, cuarentena, `charging_sessions`, `cp_metrics_1m` (ventanas de 1 minuto por
  conector) y `site_power_15m` (ventanas deslizantes de 15 minutos por sitio). Particionado por `event_date` y
  ordenación Z por `driver_pseudo_id` para que las consultas de portabilidad lean pocos ficheros.
- **Gold** (dbt): `fact_charging_session`, `fact_meter_reading_1min`, `dim_charge_point`, `dim_driver` (seudonimizada),
  `dim_tariff`, `dim_date` y `dim_time`, como Parquet externo en `s3://lakehouse/gold`.

## 7. Servicio

**API de portabilidad (FastAPI).** Acceso del titular a sus datos brutos (`/me/data` en JSON, NDJSON, CSV y Parquet,
con cursor y modo `freshness=live` casi en tiempo real), sus sesiones y el esquema; exportaciones asíncronas con URL
firmada; concesiones a terceros con alcance, finalidad, caducidad y revocación; acceso del tercero con su concesión;
registro de auditoría de solo inserción encadenado con hashes y verificable. Claves de API con roles (titular,
tercero, administrador), límites de peticiones y OpenAPI con la base legal de cada operación.

**Cuadro de mando (Streamlit).** Visión de la red, detalle de punto de carga, sesiones, calidad de datos, salud de la
plataforma y una demo de portabilidad.

## 8. Stack y versiones

Verificadas el 2026-11-02; se fijan en `uv.lock` y en un único `docker/versions.env`.

| Pieza | Versión |
|---|---|
| Python | 3.12 con uv 0.13 |
| Spark / PySpark | 4.1.4 (Hadoop 3.4.2, Java 21) |
| Delta Lake | `delta-spark` 4.4.1, artefacto `delta-spark_4.1_2.13` |
| Kafka | `apache/kafka:4.4.0` y confluent-kafka 2.16 |
| Airflow | `apache/airflow:slim-3.3.2-python3.12` + providers-docker 4.6.1 |
| dbt | dbt-core 1.12.6 + dbt-duckdb 1.11.1 (DuckDB 1.5.5) |
| Calidad | great-expectations 1.24.1 |
| Servicio | FastAPI, Streamlit, PostgreSQL 17 |
| Almacén y proxy | SeaweedFS 4.51, Caddy 2.11 |
| Infraestructura | Terraform ≥ 1.9 con el provider hcloud 1.70 |

## 9. Infraestructura

**Local.** `compose.yaml` con perfiles `core` (Kafka, SeaweedFS, Postgres), `streaming` (Spark y simulador),
`orchestration` (Airflow), `serving` (API y cuadro de mando) y `ui` (Kafka UI). Puertos solo en `127.0.0.1`.

**Producción.** Un Hetzner CX43 aprovisionado con Terraform y cloud-init (usuario sin root solo con clave ed25519,
fail2ban, actualizaciones desatendidas, Docker). `compose.prod.yaml` con imágenes de GHCR, límites de memoria y
reinicio automático. Solo Caddy publica 80 y 443, con certificados de Let's Encrypt para `streamhouse.jasato.com`,
`api.streamhouse.jasato.com` y `airflow.streamhouse.jasato.com`. Backups de Hetzner y volcado nocturno de Postgres y
del lakehouse. Coste previsto: 19,69 €/mes sin IVA.

## 10. CI/CD

| Workflow | Disparo | Contenido |
|---|---|---|
| `ci.yml` | PR y push a `main` | lint, tipos, tests unitarios con cobertura ≥ 85 %, micro-benchmarks, auditoría y validación de compose, Dockerfiles y Terraform |
| `integration.yml` | push a `main` con filtro de rutas, manual | Kafka, SeaweedFS y Postgres reales con Testcontainers |
| `release.yml` | tag `v*.*.*`, manual | imágenes a GHCR, Trivy, SBOM, despliegue con rollback y GitHub Release |
| `databricks.yml` | manual | validación y despliegue del bundle |

Política de coste: sin ejecuciones programadas, imágenes solo con tag y `make ci` en local antes de cada push.

## 11. Estrategia de tests

| Nivel | Qué cubre | Cuándo |
|---|---|---|
| Unitarios | contratos con fuzzing, simulador con semilla, transformaciones Spark en local, compatibilidad DuckDB–Delta, cadena de auditoría, API, dbt y DAGs | cada PR |
| Micro-benchmarks | serialización, auditoría y consultas por titular | cada PR |
| Integración | servicios reales en contenedores | push a `main` |
| E2E | stack completo de compose | antes de cada release |
| Rendimiento | 500, 1000 y 2000 eventos/s con latencia p50/p95 | antes de cada release |
| Caos | caída de worker, driver y broker a mitad de carga | puerta de release |

## 12. Fases

| Fase | PR |
|---|---|
| 0 Fundaciones | 1 tooling, 2 CI |
| 1 Plataforma y origen | 3 plataforma local, 4 contratos de eventos, 5 simulador |
| 2 Streaming | 6 Bronze, 7 Silver, 8 agregaciones y sesiones, 9 resiliencia y rendimiento |
| 3 Orquestación, modelado y calidad | 10 Airflow, 11 dbt Gold, 12 calidad y Art. 10 |
| 4 Servicio | 13 base de la API, 14 acceso a datos, 15 exportaciones y concesiones, 16 cuadro de mando |
| 5 Producción | 17 observabilidad, 18 infraestructura, 19 release y despliegue |
| 6 Databricks y cierre | 20 bundle de Databricks, 21 README final |

## 13. Riesgos

| Riesgo | Mitigación |
|---|---|
| SeaweedFS falla con S3A, Delta o DuckDB | prueba de concepto antes de construir encima; RustFS de reserva |
| Escrituras concurrentes corrompen el log de Delta | único escritor con plano de control y candado para el modo sin stream |
| DuckDB no lee alguna característica de Delta | propiedades fijadas al crear las tablas y test de protocolo |
| Memoria justa en 16 GB | límites por servicio, tareas de Airflow de una en una y rendimiento medido antes del release |
| CX43 agotado | tipo de servidor como variable: CX53 o CAX31 con imágenes multi-arquitectura |
| Versiones de Spark, Delta, Hadoop y jars desalineadas | un único fichero de versiones y un test de paridad |
| Cuotas de Databricks Free Edition | prueba de concepto al inicio de esa fase |
| Socket de Docker al alcance de Airflow | proxy con permisos mínimos, DAG horneados, tareas sin root y con límite de memoria |
| Coste de GitHub Actions | un solo job, integración solo en `main` y nada de imágenes en las PR |

## 14. Criterios de aceptación

- `make up && make smoke` levanta la plataforma local y la valida.
- `make e2e` recorre eventos, Bronze, Silver, Gold, API y cuadro de mando.
- `make chaos` termina con cero pérdidas y cero duplicados.
- `make perf` publica p50 y p95 a 500, 1000 y 2000 eventos/s.
- `make dbt-test` y `make gx-validate` en verde.
- Producción responde en `https://api.streamhouse.jasato.com/health` y el rollback a la versión anterior está probado.
- El bundle de Databricks ejecuta las mismas agregaciones con paridad documentada.

## Dependencias externas

Cuenta y token de Hetzner Cloud, registros DNS de `jasato.com`, token `read:packages` para descargar de GHCR en el
servidor y cuenta de Databricks Free Edition.
