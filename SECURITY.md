# Política de seguridad

## Versiones con soporte

Solo reciben correcciones la rama `main` y la última versión publicada.

## Cómo informar de una vulnerabilidad

No abras un issue público. Escribe al propietario del repositorio por un canal privado y describe el problema, el
impacto y cómo reproducirlo. La respuesta llega en un plazo de 72 horas.

## Medidas en vigor

- Los secretos solo viven en `.env`, ignorado por git, y en los secretos de GitHub. Nunca tienen valor por defecto en
  el código: si falta uno, la aplicación no arranca y la CLI indica qué variable de entorno falta.
- Los errores de validación de la configuración nunca incluyen los valores leídos del entorno ni de `.env`.
- gitleaks revisa cada commit en los clones que tienen instalados los ganchos de pre-commit, y el CI lo repite sobre
  todo el historial en cada PR (el CI no corre al fusionar en `main`: la protección exige que la PR esté al día con
  `main` y en verde).
- Las dependencias están fijadas en `uv.lock`; el CI las contrasta con la base de avisos de PyPI (pip-audit) en cada
  ejecución y Dependabot propone actualizaciones agrupadas cada mes.
- Las acciones de GitHub van fijadas por SHA y los workflows parten de `permissions: {}`.
- La salida de `streamhouse config show` enmascara los secretos.
- Seudonimización en el simulador: el identificador de cada conductor (`id_tag`) se sustituye por un HMAC-SHA256 con
  un *pepper* secreto (`STREAMHOUSE_PRODUCER_PEPPER`, de al menos 16 caracteres) antes de salir del productor. El
  `id_tag` en claro nunca sale del productor: no va en ningún evento, log ni manifiesto.
- El pepper es un secreto que vive fuera del lakehouse (en `.env` y en el entorno del contenedor), nunca junto a los
  datos que seudonimiza, y no aparece en logs, mensajes de error ni en la representación de la configuración.
- Cada `SessionStarted` lleva `pepper_version`, la versión del pepper con que se calcularon sus seudónimos.
- Rotar el pepper cambia todos los seudónimos: el mismo conductor pasa a ser otro en los datos nuevos y ya no se puede
  cruzar con lo emitido antes.
- Streaming (fase 2): las claves S3 se fijan en la sesión de Spark ya creada, nunca como propiedades del builder, así
  que no aparecen en la línea de órdenes de la JVM (un test lo comprueba en `/proc`); DuckDB recibe las suyas como
  parámetros preparados de un secreto temporal y sus errores nunca repiten el texto de ese paso. La UI del driver va
  apagada por defecto (y, encendida, solo en `127.0.0.1`), y el contenedor `streaming` es de solo lectura salvo `/tmp`.
- `STREAMHOUSE_STREAMING_CONTROL_TOKEN` es el secreto del plano de control del job: sin valor por defecto (sin él el
  driver no arranca), guardado como `SecretStr` (su representación lo enmascara) y nunca escrito en un log.
- `STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`, opcional y distinto del anterior, solo vale para `GET /health` y
  `GET /queries`: con él, una operación responde 403 sin ejecutarse. Es el único que recibe el cuadro de mando. Los
  dos se comparan en tiempo constante y su forma (ASCII imprimible, sin espacios alrededor) se valida al cargar los
  ajustes, sin enseñar el valor ([streaming.md](docs/streaming.md#el-token-de-solo-lectura)).

### API de portabilidad (fase 4)

Detalle en [docs/api.md](docs/api.md) y en el [ADR-0011](docs/adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md).

- **Claves**: `shk_<key_id>_<secreto>`, con 256 bits de secreto que se muestra una vez y no se guarda. En la base solo
  queda su HMAC-SHA256 con una subclave de `STREAMHOUSE_API_KEY_PEPPER` (obligatorio, sin valor por defecto, solo en el
  contenedor `api`), comparado en tiempo constante. Perder o cambiar el pepper invalida todas las claves. Ninguna clave
  aparece en logs, errores ni en el OpenAPI, y los errores de SQL ocultan sus parámetros.
- **Auditoría encadenada**: cada 403, cada alta y baja de clave y, desde la PR 14, cada acceso a datos se registran en
  una tabla de solo inserción encadenada con SHA-256, antes de responder; si no se puede registrar, no se sirve (503).
  La cadena delata una fila editada o borrada, pero no el recorte de las últimas filas ni una reescritura de quien sea
  dueño de la tabla: eso solo lo delatan el recuento y la cabeza guardados fuera de la base (`streamhouse api audit
  verify` los da siempre).
- **Sin clave**: `/health`, `/ready`, `/docs`, `/openapi.json` y `/quality/*`. `/ready` dice qué dependencia falla,
  nunca el texto del error, y en producción Caddy bloquea `/ready` y `/metrics*` con 404 en el borde. `/docs` fija
  `swagger-ui-dist@5.34.1` con SRI SHA-384, favicon `data:` y su propia CSP con hash del script en línea; `/quality/*`
  sirve por lista blanca (`data_docs/` y `art10/`, extensiones conocidas, ≤ 10 MiB, sin listado).
- **Límites de abuso**: 120 peticiones por minuto por clave (ráfaga de 30), como mucho 2 peticiones en vuelo a la vez
  por clave (`429 too_many_in_flight`), `limit_concurrency=48` global en uvicorn, cuotas de 24 h por titular para
  exportaciones (`10/día`) y concesiones (`20/día`), y cubo por IP de cliente para fallos de autenticación (`20/min`,
  ráfaga `10`, confiando en `X-Forwarded-For` solo desde la subred fija de Caddy). Los 401 dejan rastro por motivo en
  `/metrics` y en el log estructurado.

### Cuadro de mando (fase 4)

Detalle en [docs/dashboard.md](docs/dashboard.md) y en el [ADR-0014](docs/adr/0014-cuadro-de-mando-streamlit-sobre-gold.md).

- **Sin autenticación propia**: en local el host solo lo ve en `127.0.0.1:8501`; en producción queda detrás de Caddy
  con TLS, cabeceras de endurecimiento, CSP propia sin `'unsafe-eval'` y rechazo `403` en el borde de cualquier
  WebSocket `/_stcore/stream` cuyo `Origin` no coincida con `https://<dominio>`.
- **Solo agregados de Gold y de calidad**, leídos con DuckDB: ninguna consulta devuelve columnas del conductor. Lo
  personal solo sale de la API, con la clave de un titular de demostración (`STREAMHOUSE_DASHBOARD_DEMO_API_KEY`), y
  queda en su auditoría.
- **Secretos e identidad de almacén**: el servicio recibe el token de solo lectura del plano de control y la clave de
  demostración, nunca el token completo, el pepper de la API ni la contraseña de la base. La clave y el token no
  aparecen en la página (el `curl` lleva la clave enmascarada), ni en el log, ni en los errores: cada página enseña un
  texto fijo, sin traza ni ubicaciones, y Salud, del estado de cada query, solo la frase con que Spark lo empieza. En
  producción usa su propia identidad S3 `dashboard`, limitada a lectura y listado de `lakehouse` y `quality`.
- **Sin salida a Internet**: sin estadísticas de uso de Streamlit, sin consulta de IP pública en el arranque, sin
  favicon ni iconos de terceros y, en producción, dentro de una red Docker `internal: true` donde además Caddy corta en
  el borde los WebSocket de otro origen antes de que Tornado intente consultar `checkip.amazonaws.com`.

### Producción (fase 5)

Detalle de arquitectura en [docs/architecture.md](docs/architecture.md), despliegue en [docs/deploy.md](docs/deploy.md),
operación en [docs/runbook.md](docs/runbook.md#producción) y diseño en el
[ADR-0017](docs/adr/0017-infraestructura-de-produccion-en-un-servidor.md).

- **Activos protegidos**:
  - datos sintéticos del lakehouse y de las exportaciones asociados a seudónimos de conductores;
  - secretos criptográficos y credenciales (`/opt/streamhouse/.env`: peppers del productor y de la API, seis pares S3,
    contraseñas de Postgres y Airflow, tokens internos);
  - integridad de la cadena de auditoría (`audit_log` en PostgreSQL y sus anclas en `s3://quality/audit/anchors/`);
  - disponibilidad y cómputo del servidor en Hetzner Cloud (`cx53`) y su cuota mensual.
- **Actores considerados**:
  - visitante anónimo en Internet (escaneo, abuso de ancho de banda o intentos de fuerza bruta contra HTTP y SSH);
  - titular o tercero con una clave de API válida (o con la clave de demostración si se publica) que intenta agotar
    memoria, conexiones, espacio de exportaciones o leer fuera de su alcance;
  - proceso o contenedor comprometido dentro del stack (por ejemplo `api` o `dashboard`, los únicos alcanzables desde
    Caddy) que intenta escalar hacia la base, otros buckets o Internet;
  - atacante con acceso a la clave SSH de despliegue automatizado o a la cuenta de GitHub / GHCR.
- **Superficies de exposición**:
  - `80/tcp` y `443/tcp` en Caddy con los cuatro nombres (`<dominio>`, `api.<dominio>`, `airflow.<dominio>` solo lectura
    tras login y `files.<dominio>` solo `GET`/`HEAD` sobre `/exports/*`);
  - `22/tcp` en el anfitrión con `sshd` endurecido (`deploy` únicamente, claves `ed25519`, `fail2ban`);
  - paquetes de imágenes en GHCR y flujos de GitHub Actions que construyen y despliegan versiones.
- **Mitigaciones en vigor**:
  - **Aislamiento de red y puertos**: red `streamhouse` con `internal: true` y subred fija; ningún servicio salvo Caddy
    sale a Internet ni publica puertos en el host; `docker-socket-proxy` aislado en `docker-api` solo para el scheduler.
  - **Separación de privilegios en datos**: seis identidades S3 (`admin`, `lakehouse`, `api`, `signer` de solo lectura
    sobre `exports`, `dashboard` y `tasks`) y rol PostgreSQL `streamhouse_app` sin propiedad de tablas ni permiso para
    borrar o truncar `audit_log` ni alterar `alembic_version`. El master, el servidor de volúmenes y el filer de
    SeaweedFS (y sus gRPC), que no piden credenciales, escuchan solo en el loopback de su contenedor: desde la red
    interna solo responde la pasarela S3 (`8333`, con las seis identidades), y su gRPC (`18333`) rechaza las llamadas
    de administración que no sean locales.
  - **Endurecimiento de contenedores e imágenes**: imágenes base y de terceros fijadas por digest SHA-256, constraints
    de Airflow verificadas por suma SHA-256, escaneo con Trivy (cero HIGH/CRITICAL sin corregir en `app` y `airflow`,
    cero CRITICAL en `spark`), usuarios no root, `cap_drop: ALL`, `no-new-privileges`, `memswap_limit = memory` (cero
    swap) y tareas efímeras de `DockerOperator` con los mismos topes y `pids_limit=512`.
  - **Borde HTTP y enlaces**: HSTS, CSP por superficie, cuerpo ≤ 1 MB, logs de Caddy con query string redactada
    (`?REDACTED` para no filtrar `X-Amz-Signature` ni cursores), caducidad de 15 min en URLs prefirmadas y derrame de
    exportaciones acotado en volumen propio (`api-spill`, 8 GB) con latido cada 60 s.
  - **Guardián SSH y copias**: clave de administración acotada por `from=` en `authorized_keys`; clave de CI forzada a
    `/usr/local/lib/streamhouse/ssh-gate` (`root:root`, fuera del árbol sincronizado), que solo admite `sync`, `deploy`,
    `rollback` y `status`; cerrojo `flock` entre despliegue y copia nocturna; copias de 7 días con anclas verificadas.
- **Riesgos aceptados en `v0.1.0`**:
  - pertenecer al grupo `docker` en el servidor equivale en la práctica a `root` local para el usuario `deploy`
    (también está en `systemd-journal`, que solo le da lectura del journal para revisar la copia nocturna sin `sudo`);
  - `~deploy/.docker/config.json` guarda sin cifrar en el servidor un PAT clásico de GHCR limitado a `read:packages` y
    90 días de validez;
  - el puerto `22/tcp` permanece abierto en el cortafuegos de Hetzner (mitigado con solo `ed25519`, `fail2ban`, `from=`
    opcional en la clave del dueño y `command=` forzado en la de CI);
  - la identidad S3 `tasks` tiene lectura y escritura en los tres buckets porque `DockerOperator` reenvía el mismo juego
    de variables a todas las tareas programadas (el scheduler no está expuesto a Internet);
  - el inicio de sesión de Airflow no incorpora bloqueo por intentos fallidos en la propia aplicación ni Caddy aplica un
    límite global de peticiones por IP en el borde;
  - la clave SSH de CI equivale al control del stack en el servidor, porque despliega y ejecuta los guiones del paquete
    de la versión publicada (se protege mediante el entorno `production` de GitHub);
  - todo el sistema reside en un único servidor y tanto el disco vivo como las copias automáticas del proveedor están en
    la misma cuenta de Hetzner Cloud (aceptable para datos sintéticos de demostración);
  - publicar las credenciales de solo lectura del usuario `demo` de Airflow (o en el futuro una clave de demostración de
    la API) expone esas vistas a cualquier visitante dentro de las cuotas configuradas;
  - el servicio solo se ofrece por IPv4 (sin registros `AAAA` y con Caddy publicado en `0.0.0.0`): con su contenedor
    solo en IPv4, Docker entregaría las conexiones IPv6 con la dirección del puente y el límite de fallos de
    autenticación por IP las vería como un único cliente.

### Release y despliegue

Detalle operativo en [docs/release.md](docs/release.md), pasos manuales en [docs/deploy.md](docs/deploy.md) y diseño en
el [ADR-0018](docs/adr/0018-release-por-etiqueta-y-despliegue-por-digest.md).

- **Cadena de suministro e integridad de imágenes**:
  - `.github/workflows/release.yml` parte de `permissions: {}`, fija `actions/checkout` por SHA de 40 hexadecimales,
    prohíbe expresiones `${{ }}` dentro de bloques `run:` (comprobado por test estático) y ejecuta `ci.yml` e
    `integration.yml` sobre el propio `GITHUB_SHA` de la etiqueta antes de construir o publicar imágenes.
  - `scripts/image.sh` construye para `linux/amd64` con `moby/buildkit:v0.34.2` fijado por digest, usa únicamente caché
    `:buildcache` en GHCR (sin `type=gha`), arranca cada imagen en vacío (`make image-smoke`), la escanea con Trivy
    fijado por digest (`make image-scan`) y publica con procedencia SLSA v1 (`mode=max`) y SBOM SPDX generada con
    `docker/buildkit-syft-scanner:1.12.1` fijado por digest, verificando después que el manifiesto `linux/amd64`
    publicado coincide con la imagen local escaneada.
  - No se firma con Sigstore público ni con atestaciones nativas de GitHub. La decisión se tomó con el repositorio
    privado (`cosign` sin claves habría registrado su identidad en Rekor y las atestaciones exigían Enterprise Cloud);
    desde que es público, el 4-12-2026, ambas son posibles y quedan como mejora pendiente. En su lugar, los tres
    digests SHA-256 viajan en `deploy/images.env` dentro del paquete sincronizado por SSH con clave de host fijada
    (`StrictHostKeyChecking=yes`), `ssh-gate` rechaza paquetes sin `deploy/images.env` (salida `2`), `lib.sh` los valida
    sin `source` (salida `4`), `compose.prod.yaml` los exige en las doce unidades propias y `airflow-scheduler` pasa
    `STREAMHOUSE_APP_IMAGE` como `repo@sha256:…` sin etiqueta.

| Secreto o variable | Dónde vive | Quién lo usa | Qué permite a quien lo obtenga | Qué lo limita |
|---|---|---|---|---|
| `DEPLOY_SSH_KEY` | Secreto del environment `production` | Job `deploy` (solo etiquetas `v*`) | Consultar `status`, subir un paquete arbitrario a `releases/` y ejecutar `deploy` (sus guiones corren como `deploy`, cuyo grupo `docker` equivale a `root` local en el servidor) | Restringido al environment `production` (política de etiquetas `v*`); `restrict,command="/usr/local/lib/streamhouse/ssh-gate"` en `authorized_keys` (sin shell, túneles ni pty); no puede sobrescribir la versión activa en `current`; escrito en `$RUNNER_TEMP` con `0600` y borrado con `if: always()`; rotación documentada en el runbook |
| `GITHUB_TOKEN` de `images` | Efímero del job | Publicación en GHCR | Empujar etiquetas o cachés a los paquetes `streamhouse-*` del repositorio | Caduca al terminar el job; el servidor solo despliega los digests que le entrega un job `deploy` autorizado para una etiqueta `v*` |
| `GITHUB_TOKEN` de `release` | Efímero del job | Job `release` (`contents: write`) | Crear o editar Releases y contenido del repositorio | Dura ~1 min en `ubuntu-slim`; los eventos generados por `GITHUB_TOKEN` no disparan otros workflows |
| `GITHUB_TOKEN` de `resolve` | Efímero del job | Job `resolve` (`packages: read`) | Leer manifiestos de los paquetes del repositorio en GHCR | Permiso exclusivo de lectura |
| Token PAT de GHCR del servidor | `~deploy/.docker/config.json` (`0600`) | `docker compose pull` en el servidor | Leer **todos** los paquetes privados de la cuenta del propietario (GHCR exige PAT clásico para Docker CLI y ese ámbito no se acota por repositorio) | Solo permiso `read:packages` (sin escritura ni código) y caducidad de 90 días |
| `DEPLOY_HOST`, `DEPLOY_KNOWN_HOSTS`, `STREAMHOUSE_DOMAIN` | Variables del environment `production` | Job `deploy` | Nada confidencial por sí solas (datos públicos de red y huella ED25519 del host); quien pudiera alterarlas en el environment ya tendría acceso administrativo al repositorio | Política de entorno `production` y verificación estricta `UserKnownHostsFile` en `remote.sh` |

- **Riesgos adicionales aceptados en el flujo de release**:
  - `enforce_admins: false` en `main` permite al único propietario fusionar una PR de preparación `docs: prepara vX.Y.Z`
    con `[skip ci]`; el riesgo de código sin probar queda cubierto porque `release.yml` ejecuta siempre `ci.yml` e
    `integration.yml` sobre el commit etiquetado antes de publicar imágenes;
  - el guardián `/usr/local/lib/streamhouse/ssh-gate` (`root:root`) no se actualiza mediante `sync`/`deploy`; cambiar su
    código exige acceso de consola root en Hetzner o recrear el servidor con Terraform.
