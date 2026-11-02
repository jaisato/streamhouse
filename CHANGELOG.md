# Changelog

Los cambios relevantes de este proyecto se documentan aquí. El formato sigue
[Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el proyecto usa
[versionado semántico](https://semver.org/lang/es/).

## [Unreleased]

### Añadido

- Tests de integración (`make test-integration`): las tres comprobaciones del smoke y el comando `ops smoke` contra
  Kafka 4.4, SeaweedFS 4.51 (arrancado con el `entrypoint.sh` real) y Postgres 17 en contenedores de Testcontainers,
  con las mismas imágenes y el mismo bloque KRaft que `compose.yaml`. No forman parte de `pytest` ni de la cobertura.
  El workflow `integration.yml` solo se dispara con un push a `main` que toque `src/`, `tests/integration/`,
  `uv.lock`, `compose*.yaml` o `deploy/`, o a mano; nunca en las PR.
- `make smoke` (`streamhouse ops smoke`): comprueba que Kafka (metadatos e ida y vuelta de un mensaje único por el
  topic `streamhouse.smoke`), el almacén S3 (existencia de los buckets y escritura, lectura y borrado de un objeto) y
  Postgres (`select 1` y versión del servidor) responden. Imprime una línea por servicio y sale con código 1 si
  alguno falla, también si no se puede construir el cliente S3, sin interrumpir las demás comprobaciones; los
  detalles nombran el servicio y su endpoint y nunca incluyen secretos.
- Configuración por componente (`KafkaSettings`, `S3Settings` y `DatabaseSettings`, con los prefijos
  `STREAMHOUSE_KAFKA_`, `STREAMHOUSE_S3_` y `STREAMHOUSE_DB_`): cada proceso solo exige los secretos que usa, y
  `STREAMHOUSE_S3_ENDPOINT` debe ser una URL `http://` o `https://` con host y sin usuario ni contraseña (esas van en
  `STREAMHOUSE_S3_ACCESS_KEY` y `STREAMHOUSE_S3_SECRET_KEY`). Los clientes de Kafka, S3 y Postgres son extras opcionales
  (`producer` y `serving`) y la CLI sigue funcionando sin ellos.
- Plataforma local con Docker Compose (perfil `core`): Kafka 4.4 en modo KRaft, SeaweedFS como almacén S3 con los
  buckets `lakehouse`, `exports` y `quality`, y Postgres 17 con las bases de datos de la aplicación y de Airflow.
  Inicialización idempotente, puertos solo en `127.0.0.1`, Kafka UI en el perfil `ui` y objetivos
  `make env`, `make up`, `make down`, `make down-volumes`, `make ps` y `make logs`. El almacén solo se da por sano
  cuando el master de SeaweedFS tiene líder, y `objectstore-init` escribe un objeto de calentamiento en cada bucket:
  la primera escritura espera a que el master reserve volúmenes (unos 10 s en un arranque en frío, más de 20 s tras
  un reinicio), y así no la hereda el primer cliente real. `make up` espera a que terminen los trabajos de
  inicialización, no solo a que los servicios estén sanos.
- Proyecto Python con uv (Python 3.12) y CLI `streamhouse` con `--version` y `config show`.
- Configuración por variables `STREAMHOUSE_*` con secretos enmascarados, errores que nombran la variable de entorno
  sin mostrar valores, y logging JSON estructurado configurado desde la CLI.
- Tooling: ruff, mypy estricto, pytest con cobertura mínima del 85 %, pip-audit, pre-commit con gitleaks y Makefile.
- CI en GitHub Actions con dos jobs, Calidad y Repositorio (actionlint y gitleaks), y Dependabot mensual agrupado
  para uv y github-actions (ADR-0002).
- Documentación base: spec de diseño, ADR-0001 sobre el stack y el alcance, plantilla de PR, `SECURITY.md` y
  `CONTRIBUTING.md`.
