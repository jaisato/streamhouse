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

Requisitos: [uv](https://docs.astral.sh/uv/) 0.13 o superior.

```bash
make install    # dependencias con uv (Python 3.12)
make ci         # lint, tipos, tests con cobertura y auditoría de dependencias
uv run streamhouse --version
```

## 📚 Documentación

- [Especificación de diseño](docs/design/2026-11-02-streamhouse-design.md): arquitectura, decisiones, fases y riesgos.
- [Decisiones de arquitectura (ADR)](docs/adr/README.md).
- [Cómo contribuir](CONTRIBUTING.md) y [política de seguridad](SECURITY.md).
- [Changelog](CHANGELOG.md).

## 🗺️ Estado

| Fase | Estado |
|---|---|
| 0 Fundaciones: tooling y CI | 🚧 en curso |
| 1 Plataforma local, contratos de eventos y simulador | pendiente |
| 2 Streaming: Bronze, Silver, agregaciones, resiliencia | pendiente |
| 3 Orquestación, modelado y calidad | pendiente |
| 4 API de portabilidad y cuadro de mando | pendiente |
| 5 Producción: observabilidad, infraestructura, despliegue | pendiente |
| 6 Databricks y cierre | pendiente |

## 📄 Licencia

[MIT](LICENSE).
