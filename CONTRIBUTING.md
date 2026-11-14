# Cómo contribuir

## Requisitos

- [uv](https://docs.astral.sh/uv/) 0.13 o superior: gestiona Python 3.12 y las dependencias.
- Docker Engine con Compose v2, para la plataforma local y los tests de integración.
- Java 17 o 21, para `make s3-compat` y, a partir de la fase de streaming, para los tests de PySpark.

## Puesta en marcha

```bash
make install                 # uv sync con todas las extras y los grupos dev y airflow
uv run pre-commit install    # ganchos: ruff, gitleaks, uv lock e higiene de ficheros
make ci                      # lo mismo que el CI: lint, tipos, tests (también los de los DAG), auditoría y repo
```

## Flujo de trabajo

1. Una rama por feature desde `main`, con prefijo `feat/`, `fix/`, `docs/`, `ci/`, `build/`, `test/` o `chore/`.
2. TDD: primero el test que falla, después el código mínimo que lo hace pasar.
3. Commits convencionales con ámbito y descripción en castellano, por ejemplo
   `feat(streaming): dedup por event_id con watermark`.
4. Antes de empujar, `make ci` en local: en un repositorio privado cada ejecución del CI consume minutos de pago.
   Si el cambio toca `src/`, `deploy/` o `compose*.yaml`, ejecuta también `make test-integration` (necesita
   Docker): las PR no lanzan los tests de integración. Si cambias un modelo de `streamhouse.contracts` o actualizas
   Pydantic, ejecuta `make schemas` y haz commit de `schemas/`: el test de deriva de `make ci` compara esos ficheros con
   los modelos (una PR de Dependabot que suba Pydantic se pone en rojo por eso hasta que se regeneren). Si tocas
   `airflow/dags/`, `make test-dags` (parte de `make ci`) comprueba que los DAG se cargan y sus horarios, pools y
   plazos; para verlos en marcha, `make docker-build-airflow` y el perfil `orchestration`
   ([docs/orchestration.md](docs/orchestration.md)).
   Los tests no leen ni tu `.env` ni las variables `STREAMHOUSE_*` de tu shell. Dentro de cada test,
   `_isolated_environment` (`tests/conftest.py`) esconde esas variables y lo ejecuta en su propio directorio temporal,
   donde no hay `.env`. Lo que corre fuera de un test no lo cubre: los ajustes que se construyen así (fixtures de
   sesión o de módulo, constantes de módulo) pasan por `isolated_settings`, del mismo fichero, que no lee ningún `.env`
   y esconde las variables mientras los construye, y las compilaciones de Gold de sesión y de módulo, que además
   cambian de directorio en su propio `MonkeyPatch.context()`, las esconden con `hide_streamhouse_variables`. Las dos
   esconden también los nombres en minúsculas, que pydantic-settings lee igual. Y la suite fija
   `PYTHON_DOTENV_DISABLED=1` para que dbt no vuelque en el entorno del proceso el `.env` que encuentra subiendo desde
   el directorio de trabajo.
5. PR contra `main` con la plantilla completa. Se fusiona con squash cuando el CI está en verde y la revisión está
   aprobada; el título de la PR pasa a ser el mensaje del commit en `main`.
6. Cada decisión con alternativas reales queda en un ADR en `docs/adr/`, y cada cambio visible en `CHANGELOG.md`
   bajo `[Unreleased]`.

## CI y protección de `main`

- `.github/workflows/ci.yml` corre en cada PR (y en nada más) con dos jobs, que son los checks obligatorios de
  `main`: **Calidad** (uv, ruff, mypy, tests con cobertura ≥ 85 %, tests de los DAG de Airflow y pip-audit, que avisa
  sin bloquear) y
  **Repositorio** (actionlint, shellcheck sobre los scripts, validación de los ficheros compose y gitleaks sobre todo
  el historial). Motivos del diseño en el [ADR-0002](docs/adr/0002-ci-en-un-solo-job-con-uv.md).
- `make ci` reproduce en local las mismas comprobaciones, con una diferencia: en local la auditoría de dependencias
  bloquea y en el CI solo avisa.
- `.github/workflows/integration.yml` ejecuta lo mismo que `make test-integration` (Kafka, SeaweedFS y Postgres
  reales en contenedores de Testcontainers) solo a mano (`gh workflow run integration.yml --ref <rama>`). No corre
  en las PR ni al fusionar, y no es un check obligatorio, para no gastar minutos de pago (ADR-0002).
  La plataforma local y sus comandos están en [docs/local-dev.md](docs/local-dev.md).
- Ningún workflow se ejecuta al fusionar en `main`: la fusión no repite el CI porque GitHub solo deja fusionar una PR
  cuyos dos checks pasaron sobre una rama al día con `main` (`strict: true` en la protección), y el árbol que llega a
  `main` es el que probó el CI. Lo que cuesta: cuando `main` avanza, las PR abiertas se quedan atrás y actualizarlas
  (`gh pr update-branch`) lanza una ejecución más del CI, solo en ese caso. Quien fusiona se asegura antes de que
  `make ci` y `make test-integration` han pasado en local con lo que sube. Las PR de dependencias (Dependabot) no
  pasan por la integración ni construyen imagen: tras fusionar una que toque las dependencias de ejecución o las
  imágenes, la integración se lanza a mano (`gh workflow run integration.yml`).
- `main` exige PR (sin aprobaciones obligatorias), los dos checks en verde sobre una rama al día con `main`, historial
  lineal y conversaciones resueltas, y no admite force-push. Los administradores pueden saltarse la protección (`enforce_admins: false`)
  para fusionar PR cuyo CI no llega a ejecutarse, como las que llevan `[skip ci]` o las que se quedan sin presupuesto
  de Actions. Para aplicarla desde la CLI:

  ```bash
  gh api -X PUT repos/jaisato/streamhouse/branches/main/protection --input .github/branch-protection.json
  ```

## Micro-benchmarks y su referencia

El job **Calidad** ejecuta, después de los tests unitarios, `uv run pytest tests/perf --benchmark-only
--benchmark-json=benchmark.json` (sin cobertura) y compara las medias con `tests/perf/baseline.json` mediante
`scripts/bench_compare.py --max-ratio 3.0`: falla si una media pasa de 3 veces la media de la referencia. Solo compara
si la referencia se midió en la misma arquitectura y el mismo sistema operativo (`machine` y `system` de
`machine_info`); si no, o si no hay referencia, solo avisa y sale con 0. El nombre del host no cuenta (cambia en cada
runner) y el modelo de CPU tampoco: los runners `ubuntu-24.04` de GitHub alternan AMD EPYC e Intel Xeon de una
ejecución a otra, y el umbral de 3 veces absorbe esa diferencia; cuando el modelo cambia, la salida lo anota con los
dos modelos. El `benchmark.json` de cada ejecución queda como artefacto `benchmark` 14 días.

La referencia se mide en el runner, nunca en un portátil: compara runner con runner. Cuando una PR cambia el
rendimiento a propósito (o la referencia se queda vieja tras cambiar de tipo de runner):

1. Descarga el artefacto de la primera ejecución del CI de la PR:
   `gh run download <run-id> -n benchmark -D /tmp/bench` (el id sale de `gh run list --branch <rama>`).
2. Guárdalo como referencia sin las muestras de cada ronda (`stats.data`) y haz commit en la misma PR:

   ```bash
   uv run python -c "import json, sys; d = json.load(open(sys.argv[1])); [b['stats'].pop('data', None) for b in d['benchmarks']]; open(sys.argv[2], 'w').write(json.dumps(d, indent=4) + '\n')" /tmp/bench/benchmark.json tests/perf/baseline.json
   ```

   Las muestras no hacen falta: `scripts/bench_compare.py` solo lee `stats.mean`. Con ellas, el artefacto pasa de 1 MB
   (los benchmarks de la auditoría guardan unas 17 000 muestras cada uno), y el gancho `check-added-large-files` de
   pre-commit corta en 512 KiB.
3. Explica el cambio de números en la descripción de la PR.

`make bench-save` genera el mismo fichero en local; sirve para mirar los números, no para hacer commit de ellos
(salvo que se ejecute en un runner equivalente).

## Estilo

- Python 3.12, ruff con `line-length = 100` y mypy estricto sobre `src/` y los guiones `scripts/_stack.py`,
  `scripts/chaos.py`, `scripts/perf.py`, `scripts/_perf_day.py` y `scripts/bench_compare.py` (`files` de `[tool.mypy]`
  en `pyproject.toml`).
- Identificadores, docstrings y comentarios de código en inglés; documentación y mensajes de commit en castellano.
- Cobertura mínima del 85 % de líneas y ramas sobre `tests/unit`.
- Ningún secreto en el repositorio: `.env` está ignorado y gitleaks revisa cada commit cuando los ganchos de
  pre-commit están instalados.
