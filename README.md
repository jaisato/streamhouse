# streamhouse

Plataforma de streaming en tiempo real (Kafka + Spark Structured Streaming) con lakehouse Delta, modelo en estrella
con dbt, calidad de datos con Great Expectations y una API de portabilidad de datos alineada con el EU Data Act, sobre
una red simulada de puntos de carga de vehículos eléctricos.

> 🚧 **En construcción.** El proyecto se implementa por fases, una PR por feature. Esta README crece con cada fase y
> la versión final incluirá métricas medidas, coste y demo en vivo.

## ✨ Qué hará

- Ingesta de eventos OCPP en Kafka y procesado con Spark Structured Streaming con garantías exactly-once.
- Lakehouse Delta en capas Bronze, Silver y Gold, con el modelo en estrella construido con dbt.
- Calidad de datos con Great Expectations y un informe de representatividad y sesgos (AI Act, Art. 10).
- API de portabilidad (EU Data Act y GDPR Art. 20) y cuadro de mando analítico.
- Despliegue en local y en producción con Docker, CI/CD y documentación completa.

## 🚀 Puesta en marcha

Requisitos: [uv](https://docs.astral.sh/uv/) 0.13 o superior y, para la plataforma local, Docker Engine con Compose.

```bash
make install    # dependencias con uv (Python 3.12)
make ci         # lint, tipos, tests con cobertura, auditoría y comprobaciones del repo
uv run streamhouse --version

make env        # crea .env con secretos aleatorios (no se versiona)
make up         # Kafka, SeaweedFS (almacén S3) y Postgres en local, y espera a que estén listos
make smoke      # comprueba que los tres responden
make down       # los para y conserva los datos

COMPOSE_PROFILES=core,streaming make up   # además, el simulador en Kafka y Spark escribiendo Bronze, Silver y los agregados en Delta
make docker-build                         # construye la imagen de la aplicación (streamhouse-app:local)
make docker-build-spark                   # construye la imagen de Spark (streamhouse-spark:local)
make produce                              # el simulador desde el host (RATE=<eventos/s>), manifiesto en ./manifests
make streaming-logs                       # sigue el driver de streaming (progreso de cada micro-lote)
make lakehouse-show                       # las once tablas del lakehouse con sus filas y su versión (DuckDB)
make streaming-health                     # salud de las cinco queries del driver (plano de control, 127.0.0.1:8090)
make streaming-metrics                    # métricas Prometheus del driver (127.0.0.1:8090/metrics)
make optimize                             # mantenimiento dentro del driver; también make compact, vacuum, retention y backfill HOURS=2

make docker-build-airflow   # imagen de Airflow con los DAG horneados (streamhouse-airflow:local)
COMPOSE_PROFILES=core,streaming,orchestration WAIT_TIMEOUT=600 make up   # además, Airflow en 127.0.0.1:8088

COMPOSE_PROFILES=core,serving make up     # la API de portabilidad en 127.0.0.1:8000 y el cuadro de mando en 127.0.0.1:8501
docker compose exec api streamhouse api keys create --role operator      # una clave, que se muestra una sola vez
docker compose exec -T api streamhouse api keys demo                     # con datos: una clave de cada rol
```

Puertos, perfiles, credenciales y solución de problemas de la plataforma local: [docs/local-dev.md](docs/local-dev.md).
Qué hacer cuando algo del streaming falla: [docs/runbook.md](docs/runbook.md). Airflow programa el backfill y el
mantenimiento del lakehouse contra el plano de control del driver: [docs/orchestration.md](docs/orchestration.md).

## 📏 Cifras medidas (provisionales, en local)

En un portátil con WSL 2 (12 núcleos lógicos), un worker de Spark de 2 núcleos y SeaweedFS como almacén S3; la versión
final de esta README las pondrá al día. Método y condiciones: [docs/performance.md](docs/performance.md).

| Qué | Medido |
|---|---|
| Latencia de Kafka a Silver (`make perf`) | p50 ≈ 17 s y p95 ≈ 24 s, plana entre 500 y unos 2 400 ev/s (el techo del simulador) |
| Lote de Silver a 1 000 ev/s | 7,2 s de mediana (42,7 s antes de las optimizaciones de la fase 2) |
| Caos (`make chaos`, 200 ev/s) | Worker, driver y broker tumbados con `SIGKILL`: 68 220 eventos, 0 perdidos y 0 duplicados; de vuelta en 6,0, 41,9 y 24,0 s |
| Resistencia (45 minutos a 500 ev/s) | Latencia plana; el driver se queda en 2,1–2,65 GiB y el worker llega a 3,45 de 3,5 GB. En el día simulado (190 minutos a 500 ev/s, con 4,5 GB solo para medir) el worker pasó de 3,5 GB y tuvo cuatro OOM de ejecutores; el dimensionamiento queda cerrado en `compose.prod.yaml` ([detalle](docs/performance.md#dimensionamiento-para-producción)) |
| Stack de producción en local (60 min a 50 ev/s e historia a 90 días) | Los 14 servicios sin swap (`22 976 + 1 536 = 24 512 MiB` sobre `cx53`), `0` eventos `max` y `0` OOM (`spark-worker` 3 412 MiB, `streaming` 2 670 MiB); con 90 días sembrados (46,7 M de filas en `cp_metrics_1m`, 1,89 M de sesiones), `gold build --target prod` tarda `163,2 s` (`1 085,6 MiB` anónimos), las 6 páginas de `dashboard` cargan en `3,15 s` (`637,5 / 768 MiB`) y `/me/sessions` sin `since` responde en `402,8 ms` p50 / `473,2 ms` p95 ([detalle](docs/performance.md#producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria)) |
| API base, 50 clientes a la vez sobre `/me` | 435–520 peticiones/s con p95 ≈ 136–155 ms y 131–143 MiB de memoria ([método](docs/api.md#memoria-y-rendimiento)) |
| Datos del titular, 40 clientes × 5 páginas de 4 000 filas y exportaciones a la vez | 1 174–1 203 MiB de pico sobre 1 536 MiB con el contenedor ya usado, el peor caso (789 MiB recién creado); en la PR 14, con páginas de 10 000 y solo recién creado, 623–684 MiB sobre 1 024 ([detalle](docs/api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)); `live` con 15–28 s de retraso en una ronda y 1,5–17 s en otra, sin contar el corte de emisión del simulador (PR 14); 200 consultas a 10/s sin ningún 503 del lakehouse, aunque 33 y 73 de 200, según la tanda, recibieron 503 `busy`: el semáforo, no el almacén (PR 14); una consulta cuesta ≈ 0,7 ms por fichero sin compactar del día (PR 14) ([detalle](docs/api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)) |
| Cuadro de mando, seis sesiones a la vez con un mes de Gold | Ninguna página fallida; 465 MiB de pico sobre 768 con el contenedor ya usado (586 la carga de DuckDB sola); Salud refresca sola cada 10 s sus bloques vivos (como mucho 3 peticiones HTTP cada 10 s para todo el proceso) y enseñó la parada del driver en 11,2 s como mucho ([detalle](docs/dashboard.md#memoria)) |

Qué es exactamente una vez y qué no: [Garantías y límites](docs/streaming.md#garantías-y-límites).

## 📚 Documentación

- [Especificación de diseño](docs/design/2026-11-02-streamhouse-design.md): arquitectura, decisiones, fases y riesgos.
- [Arquitectura de producción](docs/architecture.md): topología en un servidor, redes internas, cuatro subdominios, seis
  identidades S3, rol de servicio en Postgres y ubicación de secretos.
- [Despliegue en Hetzner](docs/deploy.md): pasos manuales del propietario (Terraform, DNS, secretos, entorno de GitHub y
  primera etiqueta) y verificación local frente al servidor real.
- [Publicación y despliegue](docs/release.md): preparar una versión, ensayar, publicar por etiqueta con SBOM y
  procedencia, desplegar por digest, verificar desde fuera y volver atrás.
- [Plataforma local](docs/local-dev.md): requisitos, comandos, puertos, `make e2e` y solución de problemas.
- [Contratos de eventos](docs/contracts.md): campos, versionado, topics, esquemas JSON y DDL de Spark.
- [Streaming](docs/streaming.md): el driver de Spark, las tablas Bronze y Silver, la cuarentena y la DLQ, los agregados por conector, sitio y sesión, el plano de control (mantenimiento y backfill), el latido y cómo inspeccionar el lakehouse.
- [Modelo de datos](docs/data-model.md): Gold, el esquema en estrella de dbt (dos hechos y seis dimensiones), sus
  claves, sus tests, cómo consultarlo y lo medido.
- [Paridad con Databricks Free Edition](docs/databricks.md): bundle declarativo, muestra con manifiesto, job serverless
  de cuatro tareas sobre Unity Catalog, tolerancias y tabla de paridad.
- [Calidad de datos](docs/quality.md): las suites de Great Expectations por capa, dónde quedan los resultados y las
  Data Docs, cómo leer un fallo y cómo añadir una expectativa.
- [Auditoría del Art. 10](docs/ai-act-art10-audit.md): qué mira el informe de representatividad y sesgos, su
  metodología y sus límites (sin valor de asesoramiento legal).
- [Orquestación](docs/orchestration.md): Airflow, sus once DAG, los pools y el 409, el proxy del socket de Docker,
  los usuarios `admin` y `demo`, la memoria medida y qué hacer cuando un DAG se atasca.
- [API de portabilidad](docs/api.md): claves con roles, errores, límite de peticiones, auditoría encadenada con su
  verificación, su ancla diaria y sus límites, el acceso del titular a sus datos (formatos, frescura, cursor), las
  concesiones a terceros, las exportaciones, el barrido, la memoria y el rendimiento medidos y su runbook.
- [Cuadro de mando](docs/dashboard.md): las seis páginas de Streamlit con sus fuentes, su caché y su frescura, los
  ajustes, lo que enseña cuando una fuente falla, la memoria medida, sus límites y su runbook.
- [Observabilidad](docs/observability.md): logs JSON con cinco claves fijas, catálogo de `/metrics` del driver y de la
  API, relojes, reglas de alerta compartidas, webhook firmado y la página Salud.
- [Cumplimiento del Data Act y del RGPD](docs/data-act-compliance.md): qué artículo cubre cada operación, con su
  evidencia, qué es dato del titular, qué demuestra la auditoría y sus límites (sin valor de asesoramiento legal).
- [Runbook](docs/runbook.md): arrancar y parar, salud, recuperación de cada pieza, backfill, reinicios, mantenimiento,
  caos y rendimiento.
- [Rendimiento](docs/performance.md): latencias, lotes, memoria y CPU medidos, y la proyección a ×10.
- [Decisiones de arquitectura (ADR)](docs/adr/README.md).
- [Cómo contribuir](CONTRIBUTING.md) y [política de seguridad](SECURITY.md).
- [Changelog](CHANGELOG.md).

## 🗺️ Estado

| Fase | Estado |
|---|---|
| 0 Fundaciones: tooling y CI | hecha |
| 1 Plataforma local, contratos de eventos y simulador | hecha |
| 2 Streaming: Bronze, Silver, agregaciones, resiliencia | hecha (abierto: memoria del worker en ejecuciones largas) |
| 3 Orquestación, modelado y calidad | hecha: Airflow con el backfill y el mantenimiento (PR 10), Gold con dbt tras cada backfill (PR 11) y calidad de datos con Great Expectations más el informe del Art. 10 (PR 12) |
| 4 API de portabilidad y cuadro de mando | hecha: la base de la API, con claves, auditoría encadenada, `/health` y `/ready` (PR 13); el acceso del titular a sus datos en cuatro formatos (PR 14); las concesiones a terceros, las exportaciones con enlaces firmados, el barrido y el ancla diaria de la auditoría (PR 15); y el cuadro de mando en Streamlit sobre Gold, la calidad, la salud del streaming con un token de solo lectura y una demostración de la API (PR 16) |
| 5 Producción: observabilidad, infraestructura, despliegue | hecha en código y verificada en local: observabilidad unificada con `/metrics` y alertas, stack de producción tras Caddy con redes internas, identidades S3 separadas, Terraform en Hetzner, copia nocturna verificada, presupuesto medido a 50 ev/s y 90 días y flujo automático de publicación por etiqueta y despliegue por digest; pendiente ejecutar en la cuenta del propietario los pasos manuales de Hetzner, DNS y primera etiqueta `v0.1.0` ([deploy.md](docs/deploy.md)) |
| 6 Databricks y cierre | en curso: bundle de Databricks Free Edition, paridad DuckDB–Databricks y workflow manual hechos en código y verificados en local ([databricks.md](docs/databricks.md)) |

## 📄 Licencia

[MIT](LICENSE).
