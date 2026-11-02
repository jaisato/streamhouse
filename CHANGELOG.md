# Changelog

Los cambios relevantes de este proyecto se documentan aquí. El formato sigue
[Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el proyecto usa
[versionado semántico](https://semver.org/lang/es/).

## [Unreleased]

### Añadido

- Plataforma local con Docker Compose (perfil `core`): Kafka 4.4 en modo KRaft, SeaweedFS como almacén S3 con los
  buckets `lakehouse`, `exports` y `quality`, y Postgres 17 con las bases de datos de la aplicación y de Airflow.
  Inicialización idempotente, puertos solo en `127.0.0.1`, Kafka UI en el perfil `ui` y objetivos
  `make env`, `make up`, `make down`, `make down-volumes`, `make ps` y `make logs`.
- Proyecto Python con uv (Python 3.12) y CLI `streamhouse` con `--version` y `config show`.
- Configuración por variables `STREAMHOUSE_*` con secretos enmascarados, errores que nombran la variable de entorno
  sin mostrar valores, y logging JSON estructurado configurado desde la CLI.
- Tooling: ruff, mypy estricto, pytest con cobertura mínima del 85 %, pip-audit, pre-commit con gitleaks y Makefile.
- CI en GitHub Actions con dos jobs, Calidad y Repositorio (actionlint y gitleaks), y Dependabot mensual agrupado
  para uv y github-actions (ADR-0002).
- Documentación base: spec de diseño, ADR-0001 sobre el stack y el alcance, plantilla de PR, `SECURITY.md` y
  `CONTRIBUTING.md`.
