# Publicación de versiones y despliegue continuo

Cómo se prepara, ensaya, publica, despliega y revierte una versión de `streamhouse` mediante etiquetas semánticas
(`vMAJOR.MINOR.PATCH`), imágenes inmutables por digest en GHCR y el guardián SSH del servidor. La provisión inicial de
Hetzner, DNS y `.env` está en [deploy.md](deploy.md); la operación diaria y respuesta a incidentes, en el
[runbook de producción](runbook.md#producción); y la justificación arquitectónica, en el
[ADR-0018](adr/0018-release-por-etiqueta-y-despliegue-por-digest.md).

## Qué define una versión

Una versión se identifica por una etiqueta git anotada con forma estricta `vMAJOR.MINOR.PATCH` (sin prefijos `rc` ni
ceros a la izquierda, p. ej. `v0.1.0`) que apunta a un commit perteneciente a `main`. Antes de construir ni desplegar
nada, `make release-check TAG=vX.Y.Z` (`scripts/release.py check`) exige que coincidan cuatro artefactos del árbol:

1. `version` en `[project]` de `pyproject.toml` (`X.Y.Z`).
2. La entrada raíz `name = "streamhouse"` en `uv.lock` (`X.Y.Z`).
3. `info.version` en `docs/openapi.json` (`X.Y.Z`).
4. Una sección fechada `## [X.Y.Z] - AAAA-MM-DD` no vacía en `CHANGELOG.md`, manteniendo `## [Unreleased]` encima.

## Preparar una versión (`make release-prepare`)

Con el árbol de trabajo limpio y los cambios visibles anotados bajo `## [Unreleased]` en `CHANGELOG.md`:

```bash
make release-prepare VERSION=0.1.0
make release-check TAG=v0.1.0
```

Qué hace `scripts/release.py prepare`:

- Comprueba que `git status --porcelain` está vacío, que `[Unreleased]` tiene contenido y que `X.Y.Z` es mayor que la
  última sección publicada de `CHANGELOG.md` y mayor o igual que la versión actual de `pyproject.toml`.
- Si `X.Y.Z` sube respecto a `pyproject.toml`, ejecuta `uv version X.Y.Z` y `uv run streamhouse api openapi --out
  docs/openapi.json`, verificando que en `uv.lock` solo cambió la línea de versión raíz y en `docs/openapi.json` solo
  `info.version` (si cualquier dependencia se moviera, restaura los ficheros y aborta con salida `1`).
- Mueve el contenido de `[Unreleased]` bajo `## [X.Y.Z] - <fecha UTC>` e imprime las órdenes `git` siguientes: **nunca
  hace commit, ni crea la etiqueta, ni empuja al remoto**.

Dónde va ese commit:

- Como **último commit de la última pull request** que cierra la versión (así aprovecha la única ejecución de CI de esa
  PR sin gastar otra adicional).
- Si no queda ninguna PR abierta de código, en una PR dedicada `docs: prepara vX.Y.Z` con `[skip ci]` en el mensaje que
  fusiona el propietario: al empujar después la etiqueta `vX.Y.Z`, `release.yml` ejecuta igualmente toda la calidad y
  la integración sobre ese commit antes de publicar nada.

## Ensayar antes de etiquetar (`rehearsal=true`)

Para comprobar en los runners reales de GitHub el espacio en disco, la compilación con BuildKit, el arranque de las
tres imágenes, el escaneo de Trivy con la base de vulnerabilidades del día y la escritura de la caché `:buildcache` en
GHCR sin publicar etiquetas de versión ni tocar el servidor:

```bash
gh workflow run release.yml --repo jaisato/streamhouse --ref main -f rehearsal=true
gh run watch --repo jaisato/streamhouse
```

Ejecuta únicamente `verify` e `images` (sin el paso de publicación, sin `release` y sin `deploy`, por lo que no accede
al entorno `production` ni a `DEPLOY_SSH_KEY`). La etiqueta real posterior reutiliza las capas de `:buildcache` en
caliente.

## Publicar una versión

Una vez fusionada la PR de preparación en `main` y verificadas las puertas locales, crea y empuja **una sola etiqueta
anotada** apuntando al commit de squash en `main`:

```bash
git fetch origin
git tag -a v0.1.0 -m 'streamhouse v0.1.0' <sha-en-main>
git push origin v0.1.0
```

> Nunca empujes más de tres etiquetas en un mismo `git push` (GitHub omite los eventos `push` a partir de la cuarta) ni
> empujes a mano imágenes `ghcr.io/jaisato/streamhouse-*` antes de la primera etiqueta (si un paquete nace fuera de
> Actions, `GITHUB_TOKEN` no tendrá permiso de escritura automática sobre él).

### Secuencia de jobs en `.github/workflows/release.yml`

1. **`verify` («Versión», `ubuntu-slim`)**: salta si el evento es un borrado de etiqueta (`github.event.deleted !=
   true`), resuelve el modo (`publish`, `redeploy` o `rehearsal`), ejecuta `release.py check`, verifica que la etiqueta
   apunta exactamente a `GITHUB_SHA` y que `GITHUB_SHA` es ancestro de `origin/main`.
2. **`quality` («Calidad del commit») ∥ `integration` («Integración del commit»)**: solo en `publish`. Invocan por
   `workflow_call` a `ci.yml` (sin micro-benchmarks, con validación completa de Terraform y `cloud-init`) y a
   `integration.yml` (`build-images: false`) sobre el commit de la etiqueta.
3. **`images` («Imagen app / spark / airflow», `ubuntu-24.04`, `fail-fast: false`)**: espera a que `quality` e
   `integration` terminen en `success` (salvo en `rehearsal`). Construye cada imagen con BuildKit `v0.34.2` fijado por
   digest (`--load`), ejecuta `make image-smoke` y `make image-scan` (volcando el resumen a `$GITHUB_STEP_SUMMARY`) y,
   en `publish`, empuja `ghcr.io/jaisato/streamhouse-<imagen>:vX.Y.Z` adjuntando procedencia SLSA (`mode=max`) y SBOM
   SPDX (`docker/buildkit-syft-scanner:1.12.1`), verificando que la etiqueta remota apunta al digest empujado y que el
   manifiesto `linux/amd64` publicado coincide con la imagen local escaneada.
4. **`release` («Release de GitHub», `ubuntu-slim`)**: en paralelo con `deploy` cuando las tres imágenes están
   publicadas. Genera `images.env`, extrae las notas del `CHANGELOG.md` con las referencias `repo:tag@sha256:…` y crea
   (o actualiza de forma idempotente) el Release de GitHub adjuntando `images.env`.
5. **`deploy` («Despliegue», `ubuntu-24.04`, `environment: production`, `concurrency: production`)**: escribe
   `DEPLOY_SSH_KEY` y `DEPLOY_KNOWN_HOSTS` en `$RUNNER_TEMP` con `umask 077`, empaqueta la versión con
   `deploy/images.env`, ejecuta `remote.sh sync` y `remote.sh deploy` contra el servidor, comprueba desde Internet
   `api-health` (con `--expect-version`) y `dashboard-health` durante hasta 180 s, registra `remote.sh status` siempre
   y borra la clave temporal siempre.

### Coste estimado en GitHub Actions

Minutos **facturados** por ejecución (redondeo al minuto superior por job; `ubuntu-24.04` = `0,006 $/min`,
`ubuntu-slim` = `0,002 $/min`):

| Job | Runner | Publicar (frío) | Publicar (caliente) | Redesplegar / volver | Ensayo |
|---|---|---:|---:|---:|---:|
| `verify` | `ubuntu-slim` | 1 | 1 | 1 | 1 |
| `quality` → Calidad (sin benchmarks) | `ubuntu-24.04` | 19–21 | 19–21 | — | — |
| `quality` → Repositorio (con Terraform y cloud-init) | `ubuntu-24.04` | 2–3 | 2–3 | — | — |
| `integration` (sin construir imágenes) | `ubuntu-24.04` | 5–6 | 5–6 | — | — |
| `images` (`app` / `spark` / `airflow`) | `ubuntu-24.04` | 4–5 / 8–11 / 5–7 | 3 / 6–7 / 4 | — | 3–4 / 6–9 / 4–6 |
| `release` | `ubuntu-slim` | 1 | 1 | — | — |
| `resolve` | `ubuntu-24.04` | — | — | 1 | — |
| `deploy` | `ubuntu-24.04` | 8–12 | 6–8 | 5–8 | — |
| **Total facturado** | | **≈ 55–75 min (≈ 0,37 $)** | **≈ 45–55 min (≈ 0,30 $)** | **≈ 8–10 min (≈ 0,05 $)** | **≈ 14–22 min (≈ 0,10 $)** |

## Redesplegar o volver atrás a una versión publicada

El modo `redeploy` despliega cualquier etiqueta ya publicada en GHCR sin reconstruir imágenes (el job `resolve` lee los
tres digests publicados con `packages: read` y pasa directamente a `deploy`), usando el `release.yml` y los guiones del
commit de esa etiqueta:

```bash
# Volver atrás a v0.1.0 (o redesplegar la versión actual):
gh workflow run release.yml --repo jaisato/streamhouse --ref v0.1.0
gh run watch --repo jaisato/streamhouse
```

- Las migraciones de PostgreSQL son estrictamente aditivas: al volver a una etiqueta anterior la base no se degrada y
  `/ready` responde `200` con `ahead of code`.
- Como el servidor conserva en disco las imágenes de `.deployed-tag` y `.previous-tag`, volver a la versión inmediata
  anterior no descarga capas nuevas.
- Sin pasar por GitHub Actions (por ejemplo, ante una caída de GitHub), el propietario puede lanzar la misma vuelta
  atrás con su clave SSH administrativa ([runbook de producción](runbook.md#volver-a-una-versión-anterior)).

## Qué ocurre en el servidor

1. **Guardián SSH (`/usr/local/lib/streamhouse/ssh-gate`)**: propiedad de `root:root`, fuera de `/opt/streamhouse`. En
   `sync vX.Y.Z` valida ruta por ruta el tar recibido, rechaza enlaces o rutas ajenas, exige `deploy/images.env` como
   fichero regular (salida `2` si falta) e instala el árbol de forma atómica e idempotente en
   `/opt/streamhouse/releases/vX.Y.Z` sin sobrescribir nunca la versión activa en `current`.
2. **Validación sin `source` (`lib.sh load_images`)**: comprueba las cuatro líneas exactas de `deploy/images.env`, su
   formato `sha256:<64 hex>` y que `STREAMHOUSE_RELEASE_TAG` coincida con el directorio (salida `4` si no casa).
3. **Sesión desacoplada (`setsid`) y registros**: `deploy.sh` lanza el trabajador real en su propia sesión desconectada
   del terminal SSH y vuelca toda su salida a `/opt/streamhouse/logs/deploy-<UTC>-<tag>.log` (conservando los 20
   últimos). La sesión SSH sigue el registro con `tail --pid` y devuelve el código de salida del hijo; si el runner se
   cancela o cae la red, el despliegue termina igual en el servidor.
4. **Cerrojo compartido (`flock`), descarga previa y escritor único de Delta**: el trabajador adquiere
   `/opt/streamhouse/.lock` sin espera (salida `6` si `backup.sh`, `restore.sh` u otro despliegue están en curso),
   comprueba que el disco no supere el 85 % (salida `5`) y que sirva el directorio de estado `/opt/streamhouse/state`
   (lo crea si falta; si no es un directorio, no es de `deploy` o no admite escritura, salida `4`), descarga las
   imágenes de la versión pedida por digest (si falla, salida `4` sin haber tocado la versión en marcha), y solo
   entonces detiene `streaming` y conmuta `current`
   para no solapar dos drivers sobre Delta, y levanta la pila esperando a todos los healthchecks, `/health` y `/ready`.
5. **Vuelta atrás automática**: si el arranque o `/ready` fallan y existía `.deployed-tag`, vuelve a la última
   versión verificada (la de `.deployed-tag`) con las imágenes que ya tiene en disco, sin contactar con el registro,
   verifica que vuelve a responder y termina con salida **`1`** (el job `deploy` queda en rojo con mensaje
   explicativo; lo habitual es que el servicio siga operativo en la versión anterior, y `status` lo confirma). Si
   tampoco esa vuelve, sale con **`3`**.

## Imágenes, SBOM, procedencia e integridad sin firma

Cada imagen publicada en GHCR (`streamhouse-app`, `streamhouse-spark`, `streamhouse-airflow`) incluye en su índice OCI
un manifiesto de atestaciones con su SBOM en formato SPDX y su procedencia de compilación SLSA v1 (`mode=max`). Para
inspeccionarlos desde cualquier máquina con acceso de lectura al paquete:

```bash
REF="ghcr.io/jaisato/streamhouse-app:v0.1.0@sha256:<digest>"
docker buildx imagetools inspect "$REF" --format '{{json .SBOM}}'
docker buildx imagetools inspect "$REF" --format '{{json .Provenance}}'
```

Por qué no se firman con `cosign` ni `actions/attest-build-provenance`: en cuentas Free/Pro/Team de GitHub las
atestaciones nativas de artefactos en repositorios privados requieren Enterprise Cloud, y el modo sin claves de
`cosign` publica el nombre del repositorio privado y la identidad del workflow en el registro público de transparencia
Rekor de Sigstore. La integridad entre el runner y el servidor descansa en los digests SHA-256 verificados tras el
escaneo y entregados dentro del paquete sincronizado por SSH con clave de host fijada.

## Verificación externa (`make deploy-check`)

Desde cualquier estación con Python 3.12 (sin dependencias de terceros):

```bash
# Las 12 comprobaciones públicas (salud, rutas ocultas, solo lectura, cabeceras y certificados TLS):
make deploy-check DOMAIN=streamhouse.jasato.com VERSION=0.1.0

# Las 13 comprobaciones, incluida una exportación completa descargada por enlace firmado en files.<dominio>:
export STREAMHOUSE_DEMO_KEY="<clave-holder>"
make deploy-check DOMAIN=streamhouse.jasato.com VERSION=0.1.0 EXPORT_KEY_ENV=STREAMHOUSE_DEMO_KEY

# Contra el stack de producción aislado en local (`make e2e KEEP=1`):
make deploy-check-e2e VERSION=0.1.0
```

El guion imprime una línea `OK` o `FALLA` por comprobación (`dashboard-health`, `api-health`, `api-ready-hidden`,
`metrics-hidden`, `airflow-health`, `airflow-readonly`, `quality-redirect`, `files-unsigned`, `files-method`,
`files-other-bucket`, `headers`, `certificates` y, con `EXPORT_KEY_ENV`, `export-download`), lee la clave del entorno
por nombre sin aceptarla en argumentos ni imprimirla nunca y sale con `1` si falla alguna.

## Qué hacer si falla un release (por job)

| Job en rojo | Estado en GHCR y servidor | Qué hacer |
|---|---|---|
| `verify`, `quality` o `integration` | Nada publicado en GHCR ni tocado en el servidor | Corregir en una PR, borrar la etiqueta (`git push --delete origin vX.Y.Z && git tag -d vX.Y.Z`) y volver a etiquetar el nuevo squash (seguro solo porque aún no se publicó ninguna imagen) |
| `images` (falla `build`, `image-smoke` o `image-scan` antes de publicar ninguna leg) | Ningún paquete recibió la etiqueta `vX.Y.Z` (si falló `.trivyignore.yaml` caducado o un CVE nuevo, actualizar dependencia o justificación ≤ 90 días) | Igual que arriba si ninguna leg llegó a publicar; si alguna leg sí empujó su imagen, **no reutilices el número**: prepara y etiqueta la versión siguiente (`vX.Y.(Z+1)`) |
| `images` (una leg publicó y otra falló en `publish`) | Etiqueta parcial en GHCR; `release` y `deploy` no arrancan | Preparar y etiquetar la siguiente versión (`vX.Y.(Z+1)`): nada despliega etiquetas parciales |
| `release` | Imágenes publicadas (y `deploy` en curso o verde) | Relanzar el job fallido en la interfaz de Actions (`gh release` usa `--clobber` y edición idempotente) |
| `deploy` (salida `6`: cerrojo ocupado) | Imágenes y Release listos; el servidor estaba ejecutando la copia nocturna u otro despliegue | Esperar unos minutos a que libere `/opt/streamhouse/.lock` y lanzar `gh workflow run release.yml --ref vX.Y.Z` |
| `deploy` (salida `1`: volvió sola a la última versión verificada) | Lo habitual es que el servidor siga sano en la versión previa; confírmalo con `make deploy-status` | Leer `/opt/streamhouse/logs/deploy-*-vX.Y.Z.log` por SSH, corregir el defecto en una versión nueva `vX.Y.(Z+1)` |
| `deploy` (salida `4`: imágenes sin descargar, primer despliegue fallido o entorno; o `255` SSH) | La salida `4` nunca toca la última versión verificada (en un primer despliegue no la hay). Salvo en el primer despliegue fallido no se ha parado nada (como mucho, se ha creado el directorio de estado). Con `255`, fallo de red o SSH | Revisar `/opt/streamhouse/.env`, `ls -ld /opt/streamhouse/state`, login en GHCR (token caducado), acceso a GHCR y a Docker Hub, variables `DEPLOY_HOST`/`DEPLOY_KNOWN_HOSTS` y `/opt/streamhouse/logs/`; resuelto, lanzar `gh workflow run release.yml --ref vX.Y.Z` |

## Cifras de producción

Pendiente de rellenar tras ejecutar la primera etiqueta (`v0.1.0`), su comprobación completa (`make deploy-check`), el
redespliegue y la primera vuelta atrás real en el servidor de Hetzner (pasos 16–22 de [deploy.md](deploy.md)):

| Métrica en el servidor real | Valor medido |
|---|---|
| Duración y minutos facturados del primer `publish` (`v0.1.0`) | *pendiente de primera etiqueta* |
| Duración del job `deploy` (descarga inicial y posteriores en caliente) | *pendiente de primera etiqueta* |
| Duración de una vuelta atrás (`workflow_dispatch --ref v0.1.0`) | *pendiente de segunda versión* |
| Salida de `make deploy-check` (13 comprobaciones sobre TLS público) | *pendiente de primera etiqueta* |
| Uso de memoria por contenedor (`make deploy-status` / `docker stats`) | *pendiente de primera etiqueta* |
