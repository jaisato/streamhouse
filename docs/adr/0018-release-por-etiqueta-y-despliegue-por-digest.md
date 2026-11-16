# 0018. Release por etiqueta y despliegue por digest

- Estado: aceptado
- Fecha: 2026-11-16

## Contexto

Con el stack de producción en un servidor único de Hetzner Cloud, el guardián SSH, las copias nocturnas y los topes de
memoria y privilegios ya cerrados ([ADR-0017](0017-infraestructura-de-produccion-en-un-servidor.md)), quedaba definir
cómo pasa un commit de `main` a producción y cómo se vuelve a una versión anterior sin sorpresas de suministro, de
coste ni de estado:

1. **Los commits de `main` no tienen ejecuciones propias de CI.** Para no duplicar minutos facturados en un repositorio
   privado ([ADR-0002](0002-ci-en-un-solo-job-con-uv.md)), `ci.yml` solo se ejecuta en pull requests y ningún workflow
   corre al fusionar en `main`; además `enforce_admins: false` permite que el propietario fusione un cambio de
   documentación con `[skip ci]`. Consultar check runs previos del commit etiquetado dejaría sin verificar cualquier
   squash de `main`, y las pruebas de integración tampoco corren en las pull requests.
2. **Las etiquetas de registro de contenedores son mutables y las cachés de GitHub Actions tienen 10 GB.** Desplegar en
   el servidor por `:vX.Y.Z` no garantiza que los doce contenedores propios ni las tareas efímeras de `DockerOperator`
   ejecuten los mismos bytes que superaron el escaneo de vulnerabilidades. Por otro lado, exportar capas de BuildKit a
   la caché de Actions (`type=gha`) desde una referencia de etiqueta aísla esa caché a esa única referencia e inunda la
   cuota compartida de 10 GB del repositorio, desplazando las cachés de `uv` e Ivy de las pull requests.
3. **Un job de CI tiene límite de tiempo y una sesión SSH puede cortarse a mitad de `docker compose up`.** Si el
   proceso de despliegue muere con la conexión SSH del runner, puede dejar servicios a medio recrear o el driver de
   streaming detenido.
4. **El borrado remoto de una etiqueta dispara `push` con `GITHUB_SHA` apuntando a la rama por defecto.** Sin guardas
   explícitas, eliminar una etiqueta antigua podría publicar `main` bajo el nombre borrado.
5. **Una caída breve del almacén S3 no debe tumbar al productor.** El simulador escribe partes Parquet de su manifiesto
   en SeaweedFS; con los 3 reintentos por defecto del cliente S3 de PyArrow y sin reintentos por parte en
   `ManifestWriter`, una parada de un minuto del almacén abortaba el proceso con `OSError`.

## Decisión

**1. Flujo único `.github/workflows/release.yml` con tres modos y verificación propia del commit.**

- `release.yml` solo se activa por `push` de etiquetas `v*.*.*` o a mano (`workflow_dispatch` con la entrada booleana
  `rehearsal=false`), parte de `permissions: {}` y nunca interpola expresiones `${{ }}` dentro de bloques `run:`.
- El job `verify` (`ubuntu-slim`, `if: github.event.deleted != true`) resuelve mediante `scripts/release.py mode` uno
  de tres modos exclusivos:
  - **`publish`** (`push` de etiqueta `vMAJOR.MINOR.PATCH`): comprueba con `scripts/release.py check` que la etiqueta
    coincide con `pyproject.toml`, la raíz de `uv.lock`, `info.version` de `docs/openapi.json` y una sección fechada no
    vacía de `CHANGELOG.md`, verifica que el objeto de la etiqueta resuelve a `GITHUB_SHA` y que `GITHUB_SHA` es
    ancestro de `origin/main`.
  - **`redeploy`** (`workflow_dispatch` sobre una etiqueta `vMAJOR.MINOR.PATCH` con `rehearsal=false`): repite las
    mismas comprobaciones de pertenencia y salta la compilación para resolver los digests ya publicados en GHCR y
    desplegarlos (sirve tanto para redesplegar como para volver atrás a una versión publicada).
  - **`rehearsal`** (`workflow_dispatch` con `rehearsal=true`): valida el árbol y construye, arranca y escanea las tres
    imágenes en el runner, calentando la caché `:buildcache` en GHCR sin publicar etiquetas de versión ni tocar el
    entorno `production`. Un `workflow_dispatch` sobre una rama con `rehearsal=false` falla en `verify` indicando la
    orden con `--ref vX.Y.Z`.
- Antes de publicar cualquier imagen en modo `publish`, `release.yml` invoca por `workflow_call` a `ci.yml` (omitiendo
  los micro-benchmarks, que solo corren en `pull_request`) y en paralelo a `integration.yml` con `build-images: false`
  sobre el propio `GITHUB_SHA` de la etiqueta.

**2. Construcción con BuildKit fijado, arranque, Trivy y publicación con procedencia SLSA y SBOM SPDX.**

- `scripts/image.sh` crea un builder `docker-container` con `moby/buildkit:v0.34.2` fijado por digest, inyecta los
  argumentos de `docker/versions.env` más `VERSION`, `REVISION` y `SOURCE_DATE_EPOCH` (fecha del commit) y utiliza solo
  caché de registro en GHCR (`type=registry`, `:buildcache`, `mode=max`, `ignore-error=true`), nunca `type=gha`.
- Cada leg de la matriz (`app`, `spark`, `airflow`, `fail-fast: false`, `linux/amd64`) construye primero con `--load`,
  ejecuta `make image-smoke` y `make image-scan` (Trivy fijado por digest, umbrales del ADR-0017) y, únicamente en modo
  `publish`, vuelve a exportar con `--push`, `--attest type=provenance,mode=max` y
  `--attest type=sbom,generator=docker/buildkit-syft-scanner:1.12.1@sha256:…`. Acto seguido comprueba que la etiqueta
  remota apunta al digest empujado y que el manifiesto `linux/amd64` publicado tiene exactamente el mismo identificador
  de configuración/manifiesto que la imagen local escaneada; si difieren, aborta con salida `1`.
- No se usa firma externa: en repositorios privados las atestaciones de artefactos de GitHub requieren Enterprise Cloud
  y `cosign` sin claves registraría la identidad del repositorio privado en el log público Rekor de Sigstore. La cadena
  de custodia entre la compilación y el servidor la garantiza el digest SHA-256 transmitido por SSH con huella fijada.

**3. Paquete determinista con `deploy/images.env`, despliegue por digest y desacople de la sesión SSH.**

- Tanto en `publish` (desde las salidas de `images`) como en `redeploy` (desde el job `resolve`, con `packages: read`),
  `scripts/release.py images-env` genera `deploy/images.env` con cuatro líneas exactas (`STREAMHOUSE_RELEASE_TAG` y los
  tres `STREAMHOUSE_{APP,SPARK,AIRFLOW}_DIGEST=sha256:…`), y `scripts/release.py package` construye un tar GNU
  reproducible (`uid/gid 0`, modos `0644`/`0755`, orden alfabético) con `compose.yaml`, `compose.prod.yaml`, `deploy/`,
  `scripts/wait-for-stack.sh` y `deploy/images.env`. En paralelo con `deploy`, el job `release` (`ubuntu-slim`,
  `contents: write`) crea o actualiza el Release de GitHub adjuntando `images.env` y las notas del `CHANGELOG.md` con
  las órdenes `imagetools inspect` para consultar SBOM y procedencia.
- El guardián `/usr/local/lib/streamhouse/ssh-gate` exige que todo tar recibido en `sync vX.Y.Z` contenga un fichero
  regular `deploy/images.env` (rechaza con salida `2` si falta). `deploy/scripts/lib.sh` lo parsea línea a línea **sin
  `source`** y exige coincidencia exacta con la etiqueta del directorio (salida `4` si falla).
- `compose.prod.yaml` exige los tres digests en las doce unidades propias (`image: ${…}:${IMAGE_TAG}@${…_DIGEST:?}`) y
  define en `airflow-scheduler` `STREAMHOUSE_APP_IMAGE: ${STREAMHOUSE_IMAGE}@${STREAMHOUSE_APP_DIGEST}` **sin etiqueta**
  para `StreamhouseDockerOperator`, que comprueba la presencia local con `cli.images(name=…)` y, ante referencias por
  digest en el almacén `containerd` de Docker 29, con `cli.inspect_image(…)` sin intentar nunca descargar desde el
  scheduler.
- `deploy/scripts/deploy.sh` valida primero los digests y después se relanza en una sesión propia con `setsid --fork`
  escribiendo en `/opt/streamhouse/logs/deploy-<UTC>-<tag>.log` (conserva los 20 últimos); el proceso padre de la
  sesión SSH sigue el fichero con `tail --pid` y propaga el código de salida del hijo. Si el runner agota su plazo o se
  corta la red, el despliegue o su vuelta atrás automática terminan igualmente bajo el cerrojo `flock` compartido con
  la copia nocturna.

**4. Un único secreto en el entorno `production` y verificación externa con `deploy_check.py`.**

- El job `deploy` corre bajo `environment: production` (restringido a etiquetas `v*`) con `concurrency: {group:
  production, cancel-in-progress: false}` y recibe un único secreto (`DEPLOY_SSH_KEY`), escrito en `$RUNNER_TEMP` con
  `umask 077` y borrado con `if: always()`. `DEPLOY_HOST`, `DEPLOY_KNOWN_HOSTS` y `STREAMHOUSE_DOMAIN` viven como
  variables del entorno; `deploy/scripts/remote.sh` invoca `ssh` con `StrictHostKeyChecking=yes` contra ese fichero
  (nunca `ssh-keyscan`) y traduce los códigos `1`–`6` y `255` a anotaciones `::error::` de Actions.
- Tras el despliegue remoto, el job ejecuta desde Internet `scripts/deploy_check.py --only api-health,dashboard-health
  --expect-version <X.Y.Z> --retry-for 180`. El mismo guion (`make deploy-check` y `make deploy-check-e2e`) verifica las
  doce comprobaciones públicas (los cuatro nombres, rutas ocultas `/ready` y `/metrics`, solo lectura en `airflow.`,
  redirección `/quality`, restricciones de `files.`, cabeceras HSTS/`nosniff` sin `Server` y validez/SAN/emisor TLS) y,
  con `--export-key-env`, una exportación completa descargada por enlace firmado desde `files.<dominio>`.

**5. Preparación de versiones en el último commit y resistencia del productor ante caídas breves de S3.**

- `make release-prepare VERSION=X.Y.Z` (`scripts/release.py prepare`) exige árbol limpio, actualiza `pyproject.toml`,
  `uv.lock` (comprobando que solo cambia la línea de versión raíz) y `docs/openapi.json` cuando sube el número, y mueve
  `[Unreleased]` a `## [X.Y.Z] - AAAA-MM-DD` sin hacer commit, etiqueta ni push. La preparación viaja como último
  commit de la pull request que cierra la versión (o en una PR mínima con `[skip ci]`), evitando ejecuciones extra.
- `s3_filesystem` eleva los reintentos del cliente S3 de PyArrow a `AwsStandardS3RetryStrategy(max_attempts=10)` y
  `ManifestWriter` reintenta cada escritura de parte ante `OSError` con esperas `(5, 15, 30)` s conservando el búfer en
  memoria. `make chaos-store` (`scripts/chaos.py --scenario store`) lo verifica deteniendo `objectstore` 60 s bajo
  carga sostenida antes de reconciliar sin margen de tardíos.

## Alternativas consideradas

- **Comprobar check runs previos en la API de GitHub en lugar de llamar a `ci.yml` e `integration.yml`.** En `main` no
  existen check runs del commit de squash y las pull requests tampoco ejecutan los tests de integración. Llamar ambos
  workflows por `workflow_call` sobre el commit etiquetado cuesta ~26–30 min facturados solo cuando se corta una
  versión y garantiza que exactamente ese árbol pasa todas las suites antes de publicar en GHCR.
- **Usar caché de GitHub Actions (`type=gha`) o acciones de terceros (`docker/build-push-action`, `login-action`).**
  Una caché `type=gha` escrita en `refs/tags/v0.1.0` no es visible para `refs/tags/v0.1.1` y consume 3–4 GB de los
  10 GB del repositorio; la caché `:buildcache` en GHCR se comparte entre ensayos y etiquetas sin coste de cuota. Usar
  `docker login --password-stdin` y `docker buildx` con BuildKit fijado evita añadir acciones externas a la cadena de
  suministro.
- **Firmar imágenes con `cosign` sin claves (Sigstore público).** Publicaría en el registro transparente público Rekor
  el nombre del repositorio privado y las identidades de sus workflows. Transportar los tres digests desde el workflow
  al servidor dentro del paquete sincronizado por SSH autenticado aporta integridad extremo a extremo sin exposición
  pública.
- **Pasar `STREAMHOUSE_APP_IMAGE` con etiqueta y digest (`repo:tag@sha256:…`) a `airflow-scheduler`.** Cuando una
  imagen se descarga por digest, Docker registra `repo@sha256:…` en `RepoDigests`; el filtro `cli.images(name=…)` del
  operador casa `repo@sha256:…` pero devuelve vacío para `repo:tag@sha256:…`, haciendo fallar las tareas programadas.

## Consecuencias

- **Inmutabilidad de punta a punta:** ningún servicio propio ni contenedor efímero de Airflow puede arrancar en
  producción sin su digest SHA-256 validado por `ssh-gate` y `lib.sh`, y volver atrás reutiliza por digest las imágenes
  locales conservadas de `.previous-tag` sin volver a descargar capas.
- **Coste acotado y predecible en GitHub Actions:** cero ejecuciones en pushes a ramas ni por horario; ~45–75 min
  facturados (~0,30–0,37 $) al publicar una etiqueta nueva, ~8–10 min (~0,05 $) al redesplegar o volver atrás y
  ~14–22 min (~0,10 $) en un ensayo opcional que deja caliente `:buildcache` en GHCR.
- **Supervivencia ante fallos del runner y del almacén:** una caída de la sesión SSH no interrumpe `deploy.sh`
  ni deja huérfano el cerrojo con la copia nocturna, y una parada breve de 60 s de `objectstore` ya no aborta el
  productor ni pierde eventos en la reconciliación estricta.
- **Límite operativo del guardián:** `/usr/local/lib/streamhouse/ssh-gate` pertenece a `root:root` fuera del árbol
  sincronizado; el usuario `deploy` no tiene `sudo`, por lo que cambiar `ssh-gate` en un servidor ya creado requiere
  entrar por la consola de Hetzner o recrear la máquina con Terraform.
