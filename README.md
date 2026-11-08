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
make optimize                             # mantenimiento dentro del driver; también make vacuum, retention y backfill HOURS=2
```

Puertos, perfiles, credenciales y solución de problemas de la plataforma local: [docs/local-dev.md](docs/local-dev.md).

## 📚 Documentación

- [Especificación de diseño](docs/design/2026-11-02-streamhouse-design.md): arquitectura, decisiones, fases y riesgos.
- [Plataforma local](docs/local-dev.md): requisitos, comandos, puertos y solución de problemas.
- [Contratos de eventos](docs/contracts.md): campos, versionado, topics, esquemas JSON y DDL de Spark.
- [Streaming](docs/streaming.md): el driver de Spark, las tablas Bronze y Silver, la cuarentena y la DLQ, los agregados por conector, sitio y sesión, el plano de control (mantenimiento y backfill), el latido y cómo inspeccionar el lakehouse.
- [Decisiones de arquitectura (ADR)](docs/adr/README.md).
- [Cómo contribuir](CONTRIBUTING.md) y [política de seguridad](SECURITY.md).
- [Changelog](CHANGELOG.md).

## 🗺️ Estado

| Fase | Estado |
|---|---|
| 0 Fundaciones: tooling y CI | hecha |
| 1 Plataforma local, contratos de eventos y simulador | 🚧 en curso |
| 2 Streaming: Bronze, Silver, agregaciones, resiliencia | pendiente |
| 3 Orquestación, modelado y calidad | pendiente |
| 4 API de portabilidad y cuadro de mando | pendiente |
| 5 Producción: observabilidad, infraestructura, despliegue | pendiente |
| 6 Databricks y cierre | pendiente |

## 📄 Licencia

[MIT](LICENSE).
