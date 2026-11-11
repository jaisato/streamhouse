# 0002. CI en un único job con uv

- Estado: aceptado
- Fecha: 2026-11-02

## Contexto

Los proyectos Python del autor usan un workflow reutilizable (`jaisato/.github` → `python-ci.yml`) con cuatro jobs
en paralelo: lint, tipos, tests y auditoría. Cada uno instala las dependencias con pip por su cuenta.

streamhouse es un repositorio privado: cada minuto de GitHub Actions por encima de los incluidos en el plan se paga, y
la política del autor es mantener ese gasto al mínimo. A partir de la fase de streaming sus dependencias incluirán
PySpark, que solo se publica como sdist de unos 430 MB, además de delta-spark, dbt y Great Expectations. Instalarlas
tres veces por ejecución dominaría el coste, y la caché de pip del workflow reutilizable no guarda la rueda que uv
construye a partir del sdist.

## Decisión

- Un job `quality` con `astral-sh/setup-uv` y caché por `uv.lock`: instala una vez con `uv sync --locked --all-extras`
  y ejecuta en serie ruff, `ruff format --check`, mypy, pytest con cobertura (mínimo 85 %) y pip-audit, que avisa sin
  bloquear.
- Un job ligero `repo-checks` para los ficheros del repositorio: actionlint (con shellcheck) y gitleaks sobre el
  historial de la rama analizada; hadolint, compose y Terraform cuando existan esos ficheros.
- Los tests de integración irán en otro workflow que solo corre en `main` y a mano, a partir de la plataforma local.
- Se mantienen las reglas de la casa: acciones fijadas por SHA con su versión en un comentario, `permissions: {}`
  arriba y permisos mínimos por job, `persist-credentials: false`, concurrencia con cancelación y `timeout-minutes`.

## Alternativas consideradas

- **El workflow reutilizable `python-ci`.** Da consistencia entre repositorios, pero instala las dependencias pesadas
  en tres jobs por ejecución. La estimación es de unos 14 minutos facturables por ejecución, frente a unos 9 con un
  solo job.
- **Matriz de versiones de Python.** No aporta nada: las imágenes fijan Python 3.12.
- **Integración en cada PR.** Duplicaría el coste de cada PR. Se cubrirá ejecutando los tests de integración en
  local antes de empujar y con el workflow de integración en `main`.

## Consecuencias

- Menos minutos facturables, a cambio de más tiempo de reloj por ejecución, porque los pasos van en serie.
- Las mejoras futuras del workflow reutilizable no llegan solas a este repositorio. Dependabot (ecosistema
  `github-actions`, mensual) mantiene al día las acciones fijadas.
- Los nombres de los jobs (`Calidad` y `Repositorio`) son los checks obligatorios de la protección de `main`.

## Actualización (11-nov-2026)

Los minutos de Actions incluidos del mes se agotaron y cada minuto pasó a facturarse. En noviembre, el CI de la PR
sumó el 44 % de los 481 minutos del mes; el CI en cada push a `main`, el 32 %, y la integración en `main`, el 17 %. Cada
fusión costaba unos 28 minutos para probar otra vez un árbol que el CI de la PR ya había probado. Por eso `ci.yml`
corre solo en las PR e `integration.yml` solo a mano (`gh workflow run integration.yml --ref <rama>`); ninguno se
ejecuta al fusionar. La integración se ejecuta en local antes de subir (`make test-integration`). Los checks
obligatorios de `main` (`Calidad` y `Repositorio`) dependen ahora solo del CI de la PR. Lo decidido arriba sobre el
reparto en jobs no cambia.

Que el CI de la PR baste no es una convención: lo exige GitHub. La protección de `main` lleva `strict: true`
(`.github/branch-protection.json`), así que solo deja fusionar una PR cuyos dos checks pasaron sobre una rama al día con
`main`, y el squash deja en `main` el árbol que se probó. Sin esa condición, una PR en verde contra un `main` anterior
se podría fusionar después de que `main` avanzara, y nada probaría la combinación hasta la PR siguiente. Lo que cuesta:
cuando `main` avanza, cada PR abierta se queda atrás y actualizarla lanza una ejecución más del CI; solo entonces. Las PR
de dependencias (Dependabot) no pasan por la integración ni construyen imagen: tras fusionar una que toque las
dependencias de ejecución o las imágenes, la integración se lanza a mano (`gh workflow run integration.yml`).
