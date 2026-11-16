# API de portabilidad

La API de portabilidad (EU Data Act y Art. 20 del RGPD;
[especificación](design/2026-11-02-streamhouse-design.md#7-servicio)) da a cada titular sus datos y, con su permiso,
se los da a un tercero. Tiene tres entregas:

- **La base (PR 13)**:
  - claves de API con tres roles;
  - un registro de auditoría de solo inserción, encadenado con SHA-256 y verificable;
  - errores JSON con códigos estables;
  - un límite de peticiones por clave;
  - `/health`, `/ready`, `/me` y `/admin/audit`.
- **El acceso del titular (PR 14)** ([Los datos del titular](#los-datos-del-titular)):
  - `/me/data` con los cuatro tipos de registro y `/me/sessions`, en JSON, NDJSON, CSV o Parquet, con un cursor firmado
    y las frescuras `settled` y `live`;
  - `/me/data/schema`;
  - todo auditado antes de responder.
- **Las concesiones y las exportaciones (PR 15)**:
  - [concesiones](#las-concesiones) del titular a una organización, con alcance, finalidad y caducidad, revocables al
    momento, y el acceso del tercero con ellas (`/grants/{grant_id}/…`);
  - [exportaciones](#las-exportaciones) asíncronas del titular, en ficheros Parquet o CSV con su manifiesto y enlaces
    firmados;
  - [el barrido](#el-barrido) de lo que vence y [el ancla diaria](#el-ancla-diaria) de la cadena de auditoría, fuera de
    la base.

Por qué está montada así, con sus alternativas: el [ADR-0011](adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md)
(la base), el [ADR-0012](adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md) (el acceso) y el
[ADR-0013](adr/0013-concesiones-exportaciones-y-barrido.md) (concesiones, exportaciones, barrido y memoria). Qué
artículo cubre cada operación: [data-act-compliance.md](data-act-compliance.md).

El contrato completo está en [openapi.json](openapi.json), que genera `make openapi`. Cada operación tiene un
`operationId` propio y estable, que no depende del nombre de la función que la sirve y es el que heredan los clientes
generados: `get_health`, `get_ready`, `get_me`, `list_audit_entries`, `verify_audit_chain`, `list_my_records`,
`list_my_sessions`, `get_record_schema`, `create_grant`, `list_my_grants`, `revoke_grant`, `list_received_grants`,
`list_granted_records`, `list_granted_sessions`, `request_export`, `list_my_exports` y `get_my_export`. `HEAD /health`
no es una operación aparte: es `GET /health` sin cuerpo. Las descripciones del documento están en castellano y toda
respuesta documenta su `X-Request-ID`.

## Arranque

```bash
make docker-build                       # la imagen de la aplicación, tras cambiar el código
COMPOSE_PROFILES=core,serving make up   # Kafka, el almacén S3, Postgres y la API en 127.0.0.1:8000
curl -s http://127.0.0.1:8000/health    # {"status":"ok","version":"0.1.0"}
```

El perfil `serving` levanta dos servicios con la imagen `streamhouse-app:local`:

| Servicio | Qué hace | Límite de memoria |
|---|---|---|
| `api-migrate` | Trabajo de un solo uso: `streamhouse api migrate` lleva la base `streamhouse` a la última revisión de Alembic de su código (`migrate.HEAD`), imprime `API database at revision <NNNN>` con ella y termina con 0. Repetirlo no cambia nada. Con la base en una revisión posterior a la de su código (una imagen anterior sobre una base que ya migró otra más nueva), no la toca: avisa en stderr y termina con 0 ([Volver a una imagen anterior](#volver-a-una-imagen-anterior)). Solo recibe la base: nunca ve el pepper. | 256 MiB |
| `api` | `streamhouse api serve`: FastAPI en un único proceso de uvicorn (sin cabecera `Server`, `timeout_keep_alive=5`, `limit_concurrency=48` y `forwarded_allow_ips` validado), en el puerto 8000 (en local, `127.0.0.1:8000`, `compose.override.yaml`), con el hilo que escribe las exportaciones en el mismo proceso. Arranca cuando `api-migrate` y `objectstore-init` han terminado bien. Su healthcheck pide `/health`. De solo lectura salvo `/tmp` y el volumen `api-spill` (`/var/lib/streamhouse/spill`). Lleva además `ARROW_DEFAULT_MEMORY_POOL=jemalloc`, `DUCKDB_JE_MALLOC_CONF=narenas:4`, sus `sysctls` de red y un intento de 1 s para resolver nombres ([por qué](#memoria-y-rendimiento)). | 1 536 MiB (512 en la PR 13, 1 024 en la PR 14; [por qué](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)) |

- **Desde el host**, sin contenedores: `make api-migrate`, `make api-serve` (en `127.0.0.1:8000`, así que con el perfil
  `serving` parado) y `make api-audit-verify`. Los tres leen `.env` y necesitan `make up`.
- **El arranque, medido** en un stack nuevo (perfiles `core` y `serving`, imágenes ya construidas): `api` queda
  `healthy` a los 26,9 s de `docker compose up`. Casi todo es la espera de `objectstore-init` (14 s, el calentamiento
  de SeaweedFS). `api-migrate` tarda 0,9 s, y uvicorn escucha 0,9 s después de que arranque su contenedor. El primer
  healthcheck llega a los 5 s; un `docker compose restart api` vuelve a `healthy` en 5,9 s.
- **`/ready` responde 503 en un stack recién creado**, y es lo esperado. Postgres está bien (`revision <NNNN>`), pero el
  lakehouse sale en rojo (`no Delta table`) hasta que el driver de streaming escribe `aggregates/charging_sessions`: con
  el perfil `streaming`, las primeras sesiones aparecen en el primer minuto. Por eso el healthcheck de compose usa
  `/health` y no `/ready`.

### Migraciones

Las revisiones de Alembic viven en el paquete (`src/streamhouse/api/migrations/versions`) y siguen estas reglas:

- **Se numeran con cuatro cifras** desde `0001`, cada una sobre la anterior, y se comparan como números.
  `streamhouse.api.migrate.HEAD` es la última. Un test comprueba la numeración.
- **Solo añaden**: tablas, columnas que admiten nulos o tienen valor por defecto, índices. Así el código de una
  revisión funciona sobre una base que va una por delante, y volver a la imagen anterior no exige bajar la base
  ([Volver a una imagen anterior](#volver-a-una-imagen-anterior)). No hay bajadas.
- **Una revisión publicada no se cambia.** Las bases que migró guardan lo que ejecutó entonces: si cambiara, las bases
  nuevas y las antiguas serían distintas sin nada que lo dijera. Las tablas de cada revisión van escritas en su script,
  no sacadas de los metadatos. Lo que solo entiende Postgres (los disparadores de la `0001`, el `CHECK` de 90 días de
  la `0002`, la revocación de privilegios de escritura sobre `audit_log` y `alembic_version` al rol `streamhouse_app`
  en la `0003`) va en una función propia de cada revisión, en `streamhouse.api.migrate` (`postgres_ddl_<NNNN>`), que no
  se vuelve a tocar. Un test renderiza con Alembic, sin base, lo que cada revisión ejecuta en Postgres, y lo compara
  con su instantánea (`tests/unit/api/revision_snapshots/<NNNN>.sql`). Si cambias lo que ejecuta una revisión
  publicada, el test falla diciendo que se añade otra.
- **Entre revisiones contiguas no cambia lo que la cadena de auditoría hashea** (`canonical_json`). Si una revisión
  añadiera a `audit_log` una columna que entrara en el hash, la imagen anterior, que no la conoce, vería cada fila
  nueva como `row_hash_mismatch`, y la nueva vería así las antiguas: la cadena fallaría cerrada, pero con un falso
  incidente en cada vuelta atrás. Una columna nueva de `audit_log` puede añadirse; cambiar lo que se hashea no cabe
  en una revisión más y pide su propia decisión.

Una revisión nueva lleva su script (`<NNNN>_….py`, con la anterior en `down_revision`), su función de DDL solo de
Postgres si la necesita, su instantánea (el test que falla imprime lo que hay que escribir en ella) y la subida de
`HEAD`.

### Variables

| Variable | Valor | Para qué |
|---|---|---|
| `STREAMHOUSE_API_KEY_PEPPER` | obligatoria, al menos 16 caracteres; `make env` genera 48 hexadecimales | El secreto de los HMAC de las claves ([Claves](#claves-y-roles)). Solo la recibe `api`. Cambiarlo invalida todas las claves emitidas ([runbook](#el-pepper-perdido-o-cambiado)). |
| `STREAMHOUSE_API_METRICS_TOKEN` | opcional (ASCII imprimible sin espacios alrededor); `make env` genera 48 hexadecimales | El token de `GET /metrics` ([Métricas](#métricas)). Sin él (o vacío), `/metrics` responde 404 `not_found`. En compose es opcional (`${STREAMHOUSE_API_METRICS_TOKEN:-}`): a un `.env` anterior, añádelo con `openssl rand -hex 24`. |
| `STREAMHOUSE_API_BIND_HOST`, `STREAMHOUSE_API_PORT` | `127.0.0.1` y 8000; en compose, `0.0.0.0` | Dónde escucha uvicorn. Dentro del contenedor, en todas sus interfaces; el host solo lo ve en `127.0.0.1`. |
| `STREAMHOUSE_API_PUBLIC_S3_ENDPOINT` | opcional; en `compose.yaml`, `http://localhost:8333`; en `compose.prod.yaml`, `https://files.<STREAMHOUSE_DOMAIN>` | La dirección del almacén que ve el cliente en los enlaces de descarga de las exportaciones: la firma incluye el host, así que un enlace firmado para otra dirección no vale. Sin ella, la del almacén (`STREAMHOUSE_S3_ENDPOINT`). |
| `STREAMHOUSE_API_SIGNING_ACCESS_KEY`, `STREAMHOUSE_API_SIGNING_SECRET_KEY` | opcionales (las dos o ninguna); obligatorias en `compose.prod.yaml` | La identidad S3 dedicada que firma los enlaces de descarga de las exportaciones (`signer`, con solo `Read:exports` en producción). Sin ellas se firma con `STREAMHOUSE_S3_ACCESS_KEY` y `STREAMHOUSE_S3_SECRET_KEY`. Definir solo una detiene el arranque nombrando la que falta. |
| `STREAMHOUSE_API_RATE_LIMIT_PER_MINUTE`, `STREAMHOUSE_API_RATE_LIMIT_BURST` | 120 y 30 | El [límite de peticiones](#límite-de-peticiones) por clave autenticada. Compose no las pasa al contenedor: allí valen siempre los valores por defecto. |
| `STREAMHOUSE_API_AUTH_FAILURES_PER_MINUTE`, `STREAMHOUSE_API_AUTH_FAILURES_BURST` | 20 y 10 (más de 0) | El cubo de fallos de autenticación por dirección IP ([Límite de peticiones](#límite-de-peticiones)). |
| `STREAMHOUSE_API_MAX_IN_FLIGHT_PER_KEY` | 2 (de 1 a `STREAMHOUSE_API_MAX_CONCURRENT_QUERIES`) | Las peticiones que una misma clave puede mantener en vuelo a la vez ([Límite de peticiones](#límite-de-peticiones)). |
| `STREAMHOUSE_API_LIMIT_CONCURRENCY` | 48 (al menos 8) | El tope de peticiones concurrentes de uvicorn para todo el proceso antes de rechazar con 503. |
| `STREAMHOUSE_API_FORWARDED_ALLOW_IPS` | `127.0.0.1` (`10.231.18.0/24` en `compose.prod.yaml`) | Lista separada por comas de direcciones IP o redes CIDR de confianza cuyos encabezados `X-Forwarded-For` y `X-Forwarded-Proto` se aceptan; cualquier valor mal formado o red con bits de host detiene el arranque. |
| `STREAMHOUSE_API_DUCKDB_MEMORY_LIMIT`, `STREAMHOUSE_API_DUCKDB_THREADS` | `256MB` y 2 | La instancia de DuckDB de las consultas y la sonda del lakehouse; los hilos valen también para la del trabajador de exportaciones. Las consultas nunca derraman a disco. |
| `STREAMHOUSE_API_MAX_CONCURRENT_QUERIES` | 4 | Los huecos del semáforo: las páginas que se leen y se escriben a la vez ([Los datos del titular](#los-datos-del-titular)). |
| `STREAMHOUSE_API_REQUEST_THREADS` | 16 (de 4 a 64) | Los hilos en los que corren las rutas síncronas; los de anyio eran 40. |
| `STREAMHOUSE_API_DEFAULT_PAGE_SIZE`, `STREAMHOUSE_API_MAX_PAGE_SIZE` | 1 000 y 4 000; el máximo admite hasta 4 999 | El tamaño de una página sin `limit` y el máximo de `limit`. Con más de 4 999, la API no arranca: DuckDB dejaría de leer la página con un Top-N ([por qué](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)). Hasta la PR 14, el máximo era 10 000. |
| `STREAMHOUSE_API_SETTLE_SECONDS` | 7 200 | El tiempo de asentamiento de `settled` (la marca de agua de 1 hora más el backfill horario). |
| `STREAMHOUSE_API_MAX_GRANTS_PER_DAY` | 20 (al menos 1) | Las concesiones que puede crear un titular en una ventana móvil de 24 horas ([Las concesiones](#las-concesiones)). |
| `STREAMHOUSE_API_EXPORT_WORKER_ENABLED` | `true` | Si el proceso corre el hilo que escribe las exportaciones. |
| `STREAMHOUSE_API_EXPORT_POLL_SECONDS` | 5 (más de 0) | Cada cuánto busca el hilo una exportación nueva mientras no hay ninguna. |
| `STREAMHOUSE_API_EXPORT_DUCKDB_MEMORY_LIMIT` | `256MB` | La memoria de la instancia de DuckDB propia del hilo de exportaciones ([Las exportaciones](#las-exportaciones)). |
| `STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY`, `STREAMHOUSE_API_EXPORT_DUCKDB_MAX_TEMP_DIRECTORY_SIZE` | `""` (en `compose.yaml`, `/var/lib/streamhouse/spill/exports`) y `8GB` | El directorio de derrame a disco y su tope para el DuckDB del trabajador de exportaciones, en el volumen `api-spill`; vacío desactiva el derrame. Al arrancar el trabajador se borran los restos temporales (`*.tmp` y `duckdb_temp*`) de ese directorio. |
| `STREAMHOUSE_API_MAX_OPEN_EXPORTS`, `STREAMHOUSE_API_MAX_EXPORTS_PER_DAY`, `STREAMHOUSE_API_EXPORT_RETENTION_DAYS` | 3, 10 y 7 (al menos 1) | Las exportaciones pendientes o en curso que puede tener un titular, las que puede pedir en 24 horas y los días que se guarda una exportación terminada. |
| `STREAMHOUSE_API_EXPORT_URL_TTL_SECONDS` | 900 (de 1 a 604 800) | Cuánto vale un enlace firmado de una exportación; nunca más que lo que le queda a la exportación. |
| `STREAMHOUSE_API_QUALITY_MAX_CONCURRENT`, `STREAMHOUSE_API_QUALITY_MAX_OBJECT_BYTES` | 4 (al menos 1) y `10485760` (10 MiB) | Los huecos simultáneos y el tamaño máximo por objeto de la ruta de solo lectura `/quality/` ([Las rutas](#las-rutas)). |
| `DUCKDB_JE_MALLOC_CONF` | en compose, `narenas:4` | La configuración del jemalloc que lleva dentro DuckDB: cuatro arenas en vez de una por CPU de la máquina, que retienen menos memoria en el pico. No arranca el hilo de purga ([qué hace cada pieza](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)). |

`compose.yaml` pasa al contenedor `STREAMHOUSE_API_BIND_HOST`, el pepper, el token de métricas, el endpoint público y
el directorio de derrame (`STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY=/var/lib/streamhouse/spill/exports`, sobre el
volumen `api-spill`); `compose.prod.yaml` añade las claves de firma (`STREAMHOUSE_API_SIGNING_*`) y la subred del proxy
(`STREAMHOUSE_API_FORWARDED_ALLOW_IPS`). Los demás `STREAMHOUSE_API_*` valen su valor por defecto. Un valor fuera
de su rango detiene el arranque con un error que nombra la variable, en vez de fallar cada petición. Compose fija además
la base (`postgres`), el almacén (`http://objectstore:8333` con las claves de `.env`, o con la identidad `api` en
producción), los tres buckets (`STREAMHOUSE_S3_LAKEHOUSE_BUCKET`, `STREAMHOUSE_S3_EXPORTS_BUCKET` y
`STREAMHOUSE_S3_QUALITY_BUCKET`) y `STREAMHOUSE_STREAMING_BUCKET`, porque Silver y los agregados viven en el bucket de
streaming. `api` recibe el bucket de calidad con la misma variable que el scheduler de Airflow, que la copia al
contenedor del barrido: el barrido escribe ahí el ancla de la auditoría, y `POST /admin/audit/verify` la busca ahí. Si
el barrido anclara en un bucket y la API buscara en otro, la comprobación del final de la cadena se apagaría. La
verificación lo dice (`anchor_consulted: false`, `anchor not consulted`) cuando el bucket donde busca no responde, por
ejemplo porque no existe; uno que existe y está vacío pasa por una cadena aún sin anclar (`no anchor yet`)
([El ancla diaria](#el-ancla-diaria)).

**Un `.env` anterior a la PR 13 no tiene `STREAMHOUSE_API_KEY_PEPPER`, y entonces no arranca ningún perfil**, no solo
`serving`: compose interpola todos los servicios de `compose.yaml` y se para con
`required variable STREAMHOUSE_API_KEY_PEPPER is missing a value`. Añádela con
`printf '\nSTREAMHOUSE_API_KEY_PEPPER=%s\n' "$(openssl rand -hex 24)" >> .env`.

## Las rutas

| Ruta | Clave | Qué devuelve |
|---|---|---|
| `GET /health`, `HEAD /health` | no | `{"status": "ok", "version": …}` (con `HEAD`, solo el 200). No pregunta nada a la base ni al almacén y no ocupa un hilo del pool de las rutas síncronas: responde aunque `/ready` y las rutas de datos los tengan todos esperando. |
| `GET /ready` | no | 200 `{"status": "ready", "checks": {"postgres": …, "lakehouse": …}}` si todas las sondas pasan en 3 s, o 503 `not_ready` con las mismas comprobaciones en `detail.checks`. En producción no se publica: Caddy responde `404` en `api.<dominio>` y solo se consulta dentro de la red interna (`deploy.sh`, `streaming_health` y Salud). |
| `GET /metrics` | `STREAMHOUSE_API_METRICS_TOKEN` | Las métricas Prometheus de la API ([Métricas](#métricas)), fuera de `openapi.json`. Sin token configurado responde 404 `not_found`; en producción Caddy responde además `404` a `/metrics*` en el borde, así que solo es accesible desde la red interna. No usa claves de API ni gasta su límite. |
| `GET /docs`, `GET /openapi.json` | no | La interfaz Swagger UI (fijada a `swagger-ui-dist@5.34.1` con SRI, fuera de `openapi.json`) y el documento OpenAPI. Sin Internet, `/docs` sale en blanco, pero `/openapi.json` funciona. |
| `GET /quality/`, `GET /quality/{path}` | no | Redirección 307 a `/quality/data_docs/index.html` y lectura estática acotada de Data Docs (`data_docs/`) e informes del Art. 10 (`art10/`) del bucket `quality` (fuera de `openapi.json`, abajo). |
| `GET /me` | cualquier rol | `{"key_id", "role", "subject", "rate_limit": {"per_minute", "burst"}}`: cada clave ve su propio sujeto, nunca el de otra. |
| `GET /me/data?type=…` | `holder` | Una página de los registros del titular de un tipo ([Los datos del titular](#los-datos-del-titular)). |
| `GET /me/sessions` | `holder` | Una página de las sesiones de carga del titular. |
| `GET /me/data/schema[?type=…]` | cualquier rol | El JSON Schema de un tipo o de las sesiones; sin `type`, la lista de los tipos con su `$id`. No se audita. |
| `POST /me/grants` | `holder` | 201 con la concesión creada ([Las concesiones](#las-concesiones)). |
| `GET /me/grants` | `holder` | Todas las concesiones del titular, con su estado (`active`, `revoked` o `expired`). |
| `DELETE /me/grants/{grant_id}` | `holder` | 204: una concesión vigente queda revocada desde ese momento. Una que ya había terminado responde también 204 y se queda como estaba: revocada, o `expired` si caducó. |
| `GET /grants` | `third_party` | Las concesiones vigentes hechas a la organización de la clave. |
| `GET /grants/{grant_id}/data?type=…`, `GET /grants/{grant_id}/sessions` | `third_party` | Una página de los registros o las sesiones del titular de la concesión, con los parámetros y formatos de `/me/*`, si el tipo está en su alcance. |
| `POST /me/exports` | `holder` | 202 con la exportación pedida, pendiente ([Las exportaciones](#las-exportaciones)). |
| `GET /me/exports` | `holder` | Las exportaciones del titular, la más nueva primero, sin enlaces. |
| `GET /me/exports/{export_id}` | `holder` | Una exportación; terminada y vigente, con su manifiesto y un enlace firmado por fichero. |
| `GET /admin/audit?limit=N` | `operator` | Las `N` filas más nuevas de la auditoría (1 a 500; 100 por defecto), con los hashes en hexadecimal. `actor_key_id`, `holder` y `action` dejan las filas iguales a cada uno que se dé, todos a la vez, y `before_id` (el `id` de la última fila de una página) da la página siguiente hacia atrás. |
| `POST /admin/audit/verify` | `operator` | El resultado de recorrer la cadena entera ([Verificar la cadena](#verificar-la-cadena)), en lotes de 1 000 filas y una verificación a la vez: otra pedida mientras tanto recibe 503 `busy`. |

`/health`, `/ready`, `/docs`, `/openapi.json` y `/quality/*` no piden clave y no gastan límite. Salvo la raíz exacta
`/quality/` (307 a `/quality/data_docs/index.html`), una ruta con barra final (`/me/`) no se redirige a la que no la
tiene: es un 404 `not_found` como cualquier ruta desconocida. Una redirección llegaría antes de autenticar, sin cuerpo
de error de la API y, detrás de un proxy mal configurado, mandaría al cliente a repetir su clave por HTTP.

**`/docs` fijado con SRI y su propia CSP**: en vez de la página por defecto de FastAPI (`swagger-ui-dist@5` sin hash y
favicon en `fastapi.tiangolo.com`), `/docs` sirve una página propia fuera de `openapi.json` que fija
`swagger-ui-dist@5.34.1` en `cdn.jsdelivr.net` con `integrity` SHA-384 y `crossorigin="anonymous"` en hoja de estilo y
script, lleva su propio icono en `data:image/svg+xml` y envía `Content-Security-Policy: default-src 'none'; script-src
https://cdn.jsdelivr.net 'sha256-…'; style-src https://cdn.jsdelivr.net; img-src 'self' data:; connect-src 'self';
frame-ancestors 'none'; base-uri 'none'`, con el SHA-256 exacto del único script en línea.

**`/quality/` pública, de solo lectura y por lista blanca**: el cuadro de mando enlaza las Data Docs de Great
Expectations y los informes del Art. 10 en `/quality/` (`STREAMHOUSE_DASHBOARD_DATA_DOCS_URL` en producción), que Caddy
encamina a `api:8000` bajo el nombre principal sin abrir el bucket `quality`:

- `GET /quality/` redirige (307) a `/quality/data_docs/index.html`; `GET /quality/{path}` solo lee claves que empiecen
  por `data_docs/` o `art10/`, sin `..`, `//`, `\` ni `%2e`/`%2f`/`%5c`/`%00` en la ruta cruda, con extensión en
  `QUALITY_TYPES` (`.html`, `.css`, `.js`, `.json`, `.md`, `.png`, `.svg`, `.ico`, `.woff2`) y de hasta 10 MiB
  (`STREAMHOUSE_API_QUALITY_MAX_OBJECT_BYTES`). Cualquier otro prefijo (`gx/results/…`, `audit/anchors/…`), recorrido,
  extensión u objeto mayor responde 404 `not_found` sin revelar si existe ni listar nada.
- Tiene su propio semáforo de 4 huecos (`STREAMHOUSE_API_QUALITY_MAX_CONCURRENT`, sin bloqueo: la quinta lectura a la
  vez recibe 503 `busy` con `Retry-After: 2`) y un cliente S3 con plazos cortos (2 s de conexión, 5 s de lectura, 0
  reintentos; 503 `lakehouse_unavailable` si el almacén falla, con `quality_store_unavailable` en el log).
- Sirve `Cache-Control: public, max-age=60`, `X-Content-Type-Options: nosniff` y la `Content-Security-Policy` medida
  sobre las Data Docs de GX 1.15.x: `default-src 'none'`, `script-src` con `'self'`, `'unsafe-inline'`,
  `https://cdn.jsdelivr.net`, `https://cdnjs.cloudflare.com`, `https://code.jquery.com`,
  `https://stackpath.bootstrapcdn.com` y `https://unpkg.com`, `style-src` con `'self'`, `'unsafe-inline'`,
  `https://cdn.jsdelivr.net`, `https://cdnjs.cloudflare.com`, `https://maxcdn.bootstrapcdn.com` y `https://unpkg.com`,
  `font-src` con `'self'`, `data:` y `https://cdnjs.cloudflare.com`, `img-src` con `'self'`, `data:` y
  `https://great-expectations-web-assets.s3.us-east-2.amazonaws.com`, `frame-ancestors 'none'` y `base-uri 'none'`.

Las sondas de `/ready` son dos:

- **`postgres`**: `SELECT 1` y la base en la revisión del código (`migrate.HEAD`) o en una posterior. Las revisiones
  son cuatro cifras y se comparan como números. El detalle es uno de estos, con `<base>` la revisión de la base y
  `<código>` la del código:
  - `revision <base>`: la base está en la revisión del código;
  - `revision <base> ahead of code <código>`: la base va por delante, y la sonda la da por buena
    ([Volver a una imagen anterior](#volver-a-una-imagen-anterior));
  - `revision none, expected <código>` en una base sin migrar, y `revision <base>, expected <código>` en una por
    detrás: en rojo hasta que `api migrate` la lleva a la revisión del código;
  - `revision <base> not recognised`: la revisión no es ninguna, porque no son cuatro cifras o es `0000`; en rojo, y
    `api migrate` sale con 1 por lo mismo.
- **`lakehouse`**: DuckDB lee el log de Delta de `s3://<bucket de streaming>/aggregates/charging_sessions`. El detalle
  es `version N` o `no Delta table`. Desde la PR 14 lee con la conexión compartida de las consultas, en un hueco del
  semáforo: si todos siguen ocupados pasados 2 s, el detalle es `busy`.

Cada sonda corre en su hilo con un plazo de 3 s, y como mucho hay una ejecución de cada una a la vez: las llamadas que
llegan mientras corre esperan su resultado. Una sonda que agota el plazo da `timeout`; una que falla da el tipo del
error (su texto va solo al log, porque puede nombrar servidores o buckets). Desde la PR 14, el resultado de cada sonda
se guarda 2 s desde que acaba: las llamadas de ese rato no la repiten, también si falló.

### Métricas

`GET /metrics` expone un registro propio de `prometheus-client` (sin series `*_created` y con `ProcessCollector` para la
memoria residente y los descriptores abiertos del proceso). Está fuera de `openapi.json` (`include_in_schema=False`),
exige `Authorization: Bearer <STREAMHOUSE_API_METRICS_TOKEN>` comparado en tiempo constante (`hmac.compare_digest`),
responde 404 `not_found` si `STREAMHOUSE_API_METRICS_TOKEN` no está definida y 401 `unauthorized` si falta o no
coincide, y nunca pasa por `authenticate` ni gasta fichas del limitador de ninguna clave de API.

| Familia | Tipo | Etiquetas y significado |
|---|---|---|
| `streamhouse_api_requests_total` | counter | `method` (`GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, `OPTIONS` u `other`), `route` (plantilla o `unmatched`), `status`: peticiones servidas, sin rutas en bruto, cursores ni seudónimos. |
| `streamhouse_api_request_duration_seconds` | histogram | `route`; cubos de 5 ms a 10 s (`perf_counter`). |
| `streamhouse_api_errors_total` | counter | `code` (códigos públicos de la tabla de [Errores](#errores), u `other` para `method_not_allowed` e `internal_error`). |
| `streamhouse_api_auth_failures_total` | counter | `reason` ∈ {`missing`, `malformed`, `unknown`, `bad_secret`, `revoked`, `expired`}: negativas de claves de API. |
| `streamhouse_api_audit_append_seconds`, `streamhouse_api_audit_lock_wait_seconds` | histogram | Duración total de `AuditLog.append` y espera de las sentencias del cerrojo asesor de la cadena; cubos de 1 ms a 5 s. |
| `streamhouse_api_audit_verifications_total` | counter | `result` ∈ {`ok`, `broken`, `anchor_mismatch`, `anchor_unreadable`, `anchor_unconsulted`} en `POST /admin/audit/verify`. |
| `streamhouse_api_duckdb_slots`, `streamhouse_api_duckdb_slots_in_use`, `streamhouse_api_duckdb_busy_total` | gauge, gauge, counter | `pool` ∈ {`queries`, `exports`}: capacidad, cursores en vuelo y rechazos por `PoolBusy`. |
| `streamhouse_api_arrow_allocated_bytes` | gauge | Bytes reservados en el pool por defecto de PyArrow. |
| `streamhouse_api_export_jobs`, `streamhouse_api_export_oldest_pending_age_seconds`, `streamhouse_api_export_worker_up` | gauge | Cola en Postgres (`status` ∈ {`pending`, `running`} y edad en segundos de la pendiente más antigua, `0` sin pendientes; consulta guardada 15 s) y `1`/`0` según viva el hilo del trabajador (ausente si el trabajador está apagado). |
| `streamhouse_api_audit_anchor_age_seconds`, `streamhouse_api_audit_anchor_readable` | gauge | Edad desde `written_at` del ancla más reciente y `1`/`0` según responda y sea legible el almacén; un hilo demonio la recarga en segundo plano cada 5 minutos para que una lectura de `/metrics` nunca espere al almacén. |
| `streamhouse_api_export_bucket_bytes` | gauge | Suma en bytes de todos los objetos del bucket `exports` (`ListObjectsV2` paginado con los plazos del ancla), recargada en segundo plano cada 5 minutos por `ExportBucketWatch`; alimenta la alerta `export_bucket_large` ([observability.md](observability.md)). |

Si una fuente falla al recolectar (por ejemplo, la base caída al leer la cola de exportaciones), su familia se omite, se
registra un aviso `api_metrics_source_failed` con `source` y el tipo del error, y `/metrics` sigue respondiendo 200 con
el resto.

## Claves y roles

Una clave tiene la forma `shk_<key_id>_<secreto>`:

- **`key_id`**: 16 hexadecimales aleatorios. Es el índice para buscarla y lo que aparece en los logs y en la auditoría.
- **Secreto**: 43 caracteres base64url (`token_urlsafe(32)`, 256 bits). Se muestra una vez, al crearla, y no se guarda:
  la tabla `api_keys` guarda `HMAC-SHA256(k_api, secreto)`, con `k_api = HMAC-SHA256(pepper, "streamhouse/api-key")`.
  La comparación es en tiempo constante.

Solo vale en `Authorization: Bearer <clave>` (la palabra `Bearer`, en cualquier mezcla de mayúsculas y minúsculas). Una
clave mal formada cuesta lo mismo que una desconocida: una consulta y un HMAC.

| Rol | Sujeto | Para qué |
|---|---|---|
| `holder` | su `driver_pseudo_id`: 64 hexadecimales en minúscula | El titular: lee sus propios datos (`/me/data`, `/me/sessions`), los concede y los exporta. |
| `third_party` | el identificador de la organización: `^[a-z0-9][a-z0-9-]{2,62}$` | Un tercero: lee los datos de un titular con su concesión (`/grants`, `/grants/{grant_id}/…`). |
| `operator` | ninguno | El personal que opera el servicio: `/admin/*`. |

Cualquier rol puede usar `/me` y `/me/data/schema`; solo `holder`, `/me/data`, `/me/sessions`, `/me/grants` y
`/me/exports`; solo `third_party`, `/grants`; solo `operator`, `/admin/*`. Un test recorre la matriz entera (rol × ruta
× método, y sin clave). Las claves se gestionan desde la CLI, dentro del contenedor:

```bash
KEY=$(docker compose exec -T api streamhouse api keys create --role operator --label "yo, en local")
# stderr: key 25e0f9dc9a9e0eca: operator, expires never. Keep it now: it is not shown again.
curl -s -H "Authorization: Bearer $KEY" http://127.0.0.1:8000/me

docker compose exec api streamhouse api keys create --role holder --subject <driver_pseudo_id> --expires-days 30
docker compose exec api streamhouse api keys list            # KEY_ID ROLE STATE CREATED EXPIRES SUBJECT LABEL
docker compose exec api streamhouse api keys revoke <key_id>
```

- **`keys create`** escribe la clave sola en stdout (para que un script la recoja) y el aviso en stderr. Con `-T`,
  `docker compose exec` no mezcla las dos salidas. `--expires-days` va de 1 a 36 500; sin él, la clave dura hasta que
  se revoca. Un sujeto que no encaja con el rol es un error de uso (salida 2), no escribe nada y no repite el sujeto.
- **`keys list`** muestra todas las claves, también las revocadas y caducadas, con su estado (`active`, `revoked` o
  `expired`). Nunca muestra un secreto.
- **`keys revoke`** pide el `key_id`, no la clave. Si pegas la clave entera, sale con 2 sin repetirla. Una clave
  inexistente o ya revocada sale con 1 (`no active key with id …`).
- **`keys demo`** (`make api-keys` desde el host) crea una clave de cada rol para probar: `holder` para el conductor
  con más sesiones del agregado (empate: el seudónimo menor), `third_party` para `demo-partner` y `operator`, todas
  con la etiqueta `demo`. Escribe en stdout una línea `<rol> <clave>` por clave, una sola vez. Con `--holder
  <driver_pseudo_id>` no lee el almacén. Si falla una, revoca las que ya había creado y no imprime ninguna. No es
  idempotente: cada ejecución crea tres claves más, y las anteriores siguen valiendo hasta que se revocan
  (`keys list`, `keys revoke`). La clave `holder` es la que usa la demostración del cuadro de mando
  ([abajo](#la-demostración-del-cuadro-de-mando)).
- **Un error de la base acaba el comando con una línea y salida 1**, nunca con una traza. En una base sin migrar,
  `keys create|list|revoke` y `audit verify` dicen
  ``the API database has no tables yet: run `streamhouse api migrate` first``; `migrate` no da ese consejo, porque
  es él quien migra. Si otra transacción retiene el bloqueo de la cadena de auditoría más de 5 s, `keys
  create|revoke|demo` dicen `the audit chain is busy, try again in a moment: LockNotAvailable: …`: la base respondió,
  y basta con repetir el comando ([runbook](#la-api-no-arranca-o-no-está-lista)). Los comandos que no auditan
  (`keys list`, `audit verify`, `migrate`) no toman ese bloqueo: allí un `LockNotAvailable` sale como cualquier otro
  error, `the API database failed: LockNotAvailable: …`. Cualquier otro error da su tipo y
  la primera línea del error del driver (`the API database did not answer: OperationalError: …`), nunca la sentencia
  ni sus valores, que en `keys create` serían el HMAC del secreto, el sujeto y la etiqueta. El motor oculta además
  los parámetros en el texto de todo error de SQL (`hide_parameters`), así que tampoco llegan a los logs del servidor.
- **Un comando lanzado con `docker compose exec api` corre dentro del contenedor y cuenta en su límite de memoria.**
  Con siete comandos así, uno detrás de otro (crear claves, `audit verify` y `keys list`), el pico del cgroup de `api`
  pasó de 146 a 194 MiB mientras el servidor ocupaba 127–131 MiB: cada uno suma unos 60 MiB mientras corre. Para
  lanzar muchos, usa `docker compose run --rm --no-deps api api keys create …`, que va en un contenedor aparte.

Crear y revocar una clave se audita en la misma transacción que el cambio (`key.created` y `key.revoked`, con `key_id`
y rol en los detalles, y la organización en `subject` si la clave es de un tercero, porque `api_keys.subject` se puede
editar después). La etiqueta no se audita, porque es texto libre y podría llevar datos personales. **Estas filas no
tienen actor**: la CLI no tiene identidad propia, así que la fila no dice quién creó o revocó la clave. Lo dice, fuera
de la cadena, quién tenía acceso al contenedor (`docker compose exec`) en ese momento.

### La demostración del cuadro de mando

La página Portabilidad del [cuadro de mando](dashboard.md) es un cliente más de esta API, con la clave de un titular
(`STREAMHOUSE_DASHBOARD_DEMO_API_KEY`, la línea `holder` de `make api-keys`):

- llama a `/me`, `/me/sessions?limit=10` y `/me/data?type=<tipo>&limit=10`, muy por debajo del máximo de una página
  (4 000), por la red interna (`STREAMHOUSE_DASHBOARD_API_URL`, `http://api:8000`), y enseña cada respuesta con su
  `curl` equivalente hacia `STREAMHOUSE_DASHBOARD_PUBLIC_API_URL` (vacía en local, `https://api.<dominio>` en
  producción) y la clave enmascarada (`shk_…****`);
- un estado que no es 200 (un 401 de una clave revocada, un 429 del límite, un 503 sin lakehouse) se enseña con su
  código y su cuerpo; si la API no responde, la página dice «No se ha podido llamar a la API de portabilidad.»;
- el cliente no sigue redirecciones y espera 5 s como mucho; no tiene caché, así que cada repintado de la página son
  tres peticiones que cuentan contra el límite de la clave (120 por minuto, ráfaga de 30) y dos filas en la
  auditoría (`sessions.read` y `data.read`, del titular de la demostración; `/me` no se audita).

El cuadro de mando no lee nada más a través de la API: lo agregado de la red lo lee de Gold con DuckDB
([ADR-0014](adr/0014-cuadro-de-mando-streamlit-sobre-gold.md)), con su directorio temporal en el volumen
`dashboard-spill` (`STREAMHOUSE_DASHBOARD_DUCKDB_TEMP_DIRECTORY=/var/lib/streamhouse/spill/dashboard`, tope de `2GB`,
para que un derrame nunca cuente como `tmpfs` contra la memoria del contenedor). En el stack de verificación, sus
peticiones con la clave de demostración fueron todas 200 (`/me`, `/me/sessions` y `/me/data`), con 2 sesiones y 10
lecturas del titular, y con `api` parada la página dio su texto fijo en 1,0 s.

## Los datos del titular

Qué es exactamente «dato del titular», y qué no, está en
[data-act-compliance.md](data-act-compliance.md#qué-son-sus-datos). En resumen:

- `/me/data` lee de Silver las filas con el `driver_pseudo_id` del titular, de cuatro tipos: `meter_values`,
  `session_started`, `session_ended` y `payment_receipts`.
- `/me/sessions` lee siempre `aggregates/charging_sessions`: una fila por sesión, con `is_complete` (llegaron los
  tres eventos: el de inicio, el de final y el recibo). La API no lee Gold.
- El titular sale siempre de la clave: ningún parámetro ni cursor lo cambia.

```bash
KEYS=$(docker compose exec -T api streamhouse api keys demo)   # o make api-keys desde el host: una línea por rol
HOLDER=$(echo "$KEYS" | awk '$1 == "holder" {print $2}')
curl -s -H "Authorization: Bearer $HOLDER" "http://127.0.0.1:8000/me/data?type=meter_values&limit=100"
curl -s -H "Authorization: Bearer $HOLDER" -o page.parquet "http://127.0.0.1:8000/me/data?type=meter_values&format=parquet"
curl -s -H "Authorization: Bearer $HOLDER" "http://127.0.0.1:8000/me/sessions?freshness=live"
curl -s -H "Authorization: Bearer $HOLDER" "http://127.0.0.1:8000/me/data/schema?type=sessions"
```

### Parámetros

| Parámetro | Valores | Qué hace |
|---|---|---|
| `type` | `meter_values`, `session_started`, `session_ended`, `payment_receipts` | Obligatorio en `/me/data`: cada tipo tiene sus columnas. |
| `format` | `json`, `ndjson`, `csv`, `parquet` | Gana a `Accept`. Otro valor (también en mayúsculas) es 422. |
| `freshness` | `settled` (por defecto), `live` | El corte de la página (abajo). |
| `limit` | de 1 a 4 000; 1 000 por defecto | Cuántos registros, como mucho. Con más, 422 (`less_than_equal`, `le: 4000`). Hasta la PR 14, el máximo era 10 000 ([por qué bajó](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)). |
| `cursor` | el de la página anterior | Para seguir; sin él, la primera página. |
| `since`, `until` | horas con zona | `[since, until)` sobre `event_time`, o sobre `started_at` en las sesiones. `since` posterior a `until` es 422. Con cualquiera de los dos, una sesión con `started_at` nulo queda fuera; sin ellos, sale al final. |

### Frescura y corte

Una página de `/me/data` trae lo anterior a su `as_of`, con un corte estricto (`event_time < as_of`); en
`/me/sessions` el corte acota el inicio (`started_at < as_of`, abajo). Las razones están en el
[ADR-0012](adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md).

| | `as_of` | `complete_until` | `partial` |
|---|---|---|---|
| `settled` (por defecto) | ahora − 2 h | `as_of` | `false` |
| `live` | ahora | `as_of` − 2 h | `true` |

- **`settled`** solo trae lo asentado: la marca de agua de Silver es de 1 hora, y el backfill horario recupera lo que
  llega más tarde. Las páginas de un recorrido de `/me/data` no cambian; las de `/me/sessions`, sí (abajo).
- **`live`** llega hasta el último micro-lote de Silver. Medido con un titular cargando en ese momento: su última
  lectura llega con 15–28 s de retraso en una ronda y 1,5–17 s en otra (12 muestras cada una, fuera del corte de abajo);
  son hasta 10 s entre lecturas más el retraso de Silver. Lo tardío puede aparecer después, detrás del cursor: en la
  verificación, DuckDB, consultado justo después de un recorrido `live`, contó una lectura más que el recorrido.
- **El simulador corta la emisión 270 s de cada 10 minutos** (la ráfaga de `config/faults.yaml`: los dispositivos
  retienen lo suyo y lo reenvían de golpe). Durante el corte, `live` va hasta 4,5 minutos por detrás: es el
  dispositivo, no la API.
- **Un recorrido nunca mueve su corte**: las páginas siguientes toman `as_of` del cursor, aunque el reloj avance.

**En las sesiones, el corte acota el inicio y cada sesión sale con su estado actual.** `charging_sessions` es un
agregado que un `MERGE` reescribe a medida que llegan el final y el recibo, y la API lee siempre su última versión:

- Una sesión que empezó antes del corte sale con el final, la energía, el recibo y el `updated_at` que tenga al
  leerla, aunque llegaran después del corte. Con las fixtures, una página `settled` cortada en 11:00:01, con
  `partial` a `false`, trae una sesión que empezó a las 11:00 con su final de las 11:03 y una actualización de dos
  días después. Así que la misma página, pedida otra vez, puede traer otra cosa: `partial` habla del inicio, y es
  `is_complete` quien dice si una sesión todavía puede cambiar.
- Las sesiones con `started_at` nulo (el recibo llegó antes que el inicio) salen siempre, al final y con cualquier
  corte, salvo con `since` o `until`. Cuando reciben su inicio pasan a su sitio en el orden: si ese sitio queda en el
  cursor o detrás de él (en lo ya leído), o si el inicio es posterior al `as_of`, la sesión no sale en ese recorrido.
  Lo segundo es lo habitual en `settled`: el inicio llega casi en tiempo real, después del corte (ahora − 2 h), así
  que una sesión que salía con `started_at` nulo deja de salir en las páginas `settled` y vuelve, ya en su sitio,
  cuando el corte alcanza su inicio.
- **Un cliente que sincroniza** vuelve a leer las sesiones con `is_complete` falso: en el recorrido siguiente, con un
  `since` que no pase del inicio de la más antigua de ellas o, si alguna tenía `started_at` nulo, sin `since` (puede
  recibir cualquier inicio). Con `is_complete` verdadero ya llegaron los tres eventos, y lo que ya tiene valor no
  cambia: solo `updated_at`, si llega un evento repetido o tardío.

### Paginación

El orden es `(event_time, event_id)`, y en las sesiones `(started_at, session_id)`, con las sesiones de `started_at`
nulo al final. Cada página da el cursor de la siguiente: `next_cursor` en JSON (`null` en la última), `X-Next-Cursor`
en los demás formatos (ausente en la última).

El cursor es opaco y va firmado (HMAC con una subclave del pepper), y mide unos 230 caracteres (unos 280 bajo una
concesión). Vale para el mismo tipo, la misma frescura y la misma vía: las rutas del titular o una misma concesión. Uno
alterado, de otro tipo, frescura o vía, mal formado o de más de 512 caracteres es 400 `invalid_cursor`, sin citarlo.
Cambiar el pepper invalida los cursores en curso.

### Formatos

El formato lo elige `format`; sin él, la cabecera `Accept` con sus calidades; sin `Accept`, JSON. Un `Accept` que no
admite ninguno es 406 `not_acceptable`, con los cuatro tipos de medio en `detail.available`.

| Formato | Tipo de medio | El corte va en |
|---|---|---|
| `json` | `application/json` | el cuerpo: `{"data": [...], "next_cursor", "as_of", "complete_until", "partial"}` |
| `ndjson` | `application/x-ndjson` | `X-Next-Cursor`, `X-As-Of`, `X-Complete-Until` y `X-Partial` |
| `csv` | `text/csv; charset=utf-8` (RFC 4180, cabecera, `\r\n`) | las mismas cabeceras |
| `parquet` | `application/vnd.apache.parquet` (zstd) | las mismas cabeceras |

- **Los mismos valores en los cuatro.** Toda hora va en UTC con seis decimales y `Z` (`2026-11-02T10:00:00.000000Z`);
  en Parquet, `timestamp[us, tz=UTC]`. Los importes van en JSON y CSV como texto exacto (`"2.97"`); en Parquet, como
  `decimal128`. En CSV, un nulo es un campo vacío y un booleano, `true` o `false`.
- **Al leer el CSV, declara los importes como decimales**: la detección automática de DuckDB los lee como `DOUBLE`.
- **El CSV no neutraliza fórmulas**: un texto que empieza por `=`, `+`, `-` o `@` va tal cual, y una hoja de
  cálculo puede leerlo como fórmula.
- **El cuerpo se escribe entero antes de responder**, dentro del hueco del semáforo, y sale con
  `Content-Length`. Ningún formato se envía por lotes.
- **Toda respuesta con datos personales** lleva `Cache-Control: no-store`, y en el OpenAPI su base legal
  (`x-legal-basis`) y la marca `x-personal-data`. El esquema (`/me/data/schema`) declara su base legal, pero no lleva
  datos personales: va sin `no-store`, y una caché puede guardarlo.

### Cuatro consultas a la vez

Las páginas se leen con una instancia de DuckDB por proceso (la del trabajador de exportaciones es otra), con un
semáforo de 4 huecos (`max_concurrent_queries`):

1. La petición espera un hueco 2 s como mucho; si no lo hay, 503 `busy` con `Retry-After: 2`, nunca una cola.
2. En su hueco: pregunta al almacén si responde (un listado del log de la tabla por httpfs, unos 1,4 ms), lee la
   página y escribe el cuerpo. Las filas se sueltan antes de devolver el hueco.
3. Sin el hueco: audita la página con su número exacto de filas y envía el cuerpo.

Antes del semáforo están los hilos de las rutas síncronas (`request_threads`, 16). Con más peticiones simultáneas que
hilos, las de más esperan a un hilo libre antes de llegar al semáforo: es latencia, no `busy`. En la PR 14, con 40
clientes pidiendo páginas JSON de 10 000 filas, la mediana fue de 6–7 s y apenas hubo `busy` (1–6 de 200); con las
páginas de 4 000 de la PR 15, 2,8–3,0 s en JSON, NDJSON y CSV y ningún `busy`, con una exportación a la vez
([Memoria y límites](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)).

### El esquema

`GET /me/data/schema?type=<tipo>` da el JSON Schema (Draft 2020-12) de un registro de ese tipo, y con `type=sessions`
el de una sesión: cada columna, su tipo, su patrón y si admite nulos, todas obligatorias y ninguna de más. Su `$id`
(`https://streamhouse.jasato.com/schemas/export/<tipo>.v1.json`) cambia con la versión. Sin `type`, la lista de los
tipos con su `$id`. Cada registro lleva además su `schema_version`.

## Las concesiones

Una concesión es el permiso que da un titular a una organización para leer parte de sus datos: qué tipos (`scope`),
para qué (`purpose`), desde qué día (`data_since`) y hasta cuándo (`expires_at`). Es el reparto con terceros del Data
Act (Art. 5 y 6) y la transmisión directa del RGPD (Art. 20(2)): [data-act-compliance.md](data-act-compliance.md).

```bash
GRANT=$(curl -s -X POST -H "Authorization: Bearer $HOLDER" -H "Content-Type: application/json" \
  -d '{"grantee": "acme-fleet", "scope": ["meter_values", "sessions"], "purpose": "Gestionar la recarga de la flota"}' \
  http://127.0.0.1:8000/me/grants | jq -r .id)
curl -s -H "Authorization: Bearer $PARTNER" http://127.0.0.1:8000/grants                       # las vigentes, para la organización
curl -s -H "Authorization: Bearer $PARTNER" "http://127.0.0.1:8000/grants/$GRANT/data?type=meter_values&limit=100"
curl -s -X DELETE -H "Authorization: Bearer $HOLDER" http://127.0.0.1:8000/me/grants/$GRANT    # 204: revocada
```

| Campo | Valores | Qué hace |
|---|---|---|
| `grantee` | el sujeto de las claves `third_party` de la organización (`^[a-z0-9][a-z0-9-]{2,62}$`) | A quién se concede. |
| `scope` | uno o más de `meter_values`, `session_started`, `session_ended`, `payment_receipts` y `sessions`, sin repetir | Lo que puede leer. `sessions` da cada sesión como la ve el titular en `/me/sessions`, con los campos de su fin y de su recibo (la energía, los importes, el medio y el estado del pago y el id del recibo), aunque la concesión no incluya `payment_receipts`. |
| `purpose` | de 10 a 500 caracteres, sin caracteres de control (ni saltos de línea ni tabuladores), sin separadores de línea ni de párrafo (U+2028, U+2029) y sin los controles de incrustación, anulación y aislamiento de dirección (de U+202A a U+202E y de U+2066 a U+2069); las marcas de dirección y los caracteres de unión de ancho cero sí valen | La finalidad que declara el titular. Queda en la auditoría (`grant.created`), y cada lectura lleva el id de la concesión. |
| `expires_at` | hora con zona, después de ahora y como mucho 90 días después | Cuándo deja de valer. Sin ella, a los 30 días. |
| `data_since` | una fecha | Desde las 00:00 UTC de ese día. Sin ella, todos los datos. |

- **El titular sale de la clave**, nunca del cuerpo: una concesión solo puede darla el dueño de los datos.
- **La caducidad se cuenta en horas absolutas.** La base repite el límite con un `CHECK` de 2 160 horas, que no depende
  de la zona de la sesión ni de un cambio de hora. Una concesión de 91 días es 422.
- **Revocar vale desde que se confirma.** `DELETE /me/grants/{grant_id}` responde 204. Con una concesión que ya había
  terminado responde igual, pero no cambia ni audita nada: una revocada sigue revocada y una caducada sigue `expired`,
  la haya recogido ya el barrido o no. Una ajena o inexistente es 404.
- **El estado** de `GET /me/grants` es el del momento de la respuesta: `active`, `revoked` o `expired`. Una concesión
  termina una sola vez, revocada o caducada.
- **Como mucho 20 creadas en 24 horas** por titular (`STREAMHOUSE_API_MAX_GRANTS_PER_DAY`, ventana móvil `created_at >
  ahora − 24 h` sobre todos los estados, incluidas las revocadas y caducadas). La 21.ª responde 409
  `grant_quota_exceeded` con `Retry-After` (segundos hasta que vence la más antigua de la ventana, al menos 1), sin
  escribir fila ni auditar. El recuento y el alta van bajo el cerrojo asesor por titular
  `pg_advisory_xact_lock(7245, <clave del titular>)` (plazo de 5 s, antes del de la cadena `7243`), de modo que dos
  peticiones simultáneas nunca superan la cuota.

**El tercero** lee con las mismas rutas de datos, bajo la concesión: `GET /grants/{grant_id}/data?type=…` y `GET
/grants/{grant_id}/sessions`, con los parámetros, los formatos, la paginación y el corte de `/me/*`
([Los datos del titular](#los-datos-del-titular)).

- **Cada petición vuelve a leer la concesión**, sin caché, y otra vez justo antes de entregar la página. Una revocada o
  caducada deja de servir en la petición siguiente, también a mitad de un recorrido. Medido en el stack: la primera
  lectura tras la revocación dio 404 a los 4 ms del 204 (y a los 5 ms en la segunda verificación). Una lectura cuya
  segunda comprobación coincide con la revocación (unos milisegundos) todavía sale, con su fila de auditoría detrás de
  la de la revocación.
- **404 sin distinguir el motivo**: ajena, revocada, caducada o inexistente dan la misma respuesta, con el mismo cuerpo
  (`no grant to you in force has that id`), y no se auditan. Así la API no dice a un tercero si una concesión existe.
- **Fuera del alcance, 403 `out_of_scope`**, auditado como `access.denied` con el tipo pedido, el titular y la
  concesión ([Qué se audita](#auditoría-encadenada)). Va después del 404: una concesión que no vale da 404 aunque el
  tipo tampoco esté en su alcance.
- **`data_since` acota todas las páginas**, también con cursor: el `since` efectivo es el más tardío entre el pedido y
  las 00:00 UTC de `data_since`. Con un `until` anterior, la página va vacía, no es un error. En las sesiones la cota es
  sobre el inicio, así que una sesión con `started_at` nulo no sale bajo una concesión con `data_since`.
- **El cursor queda atado a su concesión**: uno de las rutas del titular, o de otra concesión, es 400 `invalid_cursor`
  ([Paginación](#paginación)).
- **Cada página se audita como `grant.data.read`**, con la concesión, el titular, el tercero y las cotas de lo
  entregado, antes de enviarse.
- **Las listas no se auditan** (`GET /me/grants`, `GET /grants`), como `/me`: devuelven el seudónimo del titular y van
  con `no-store`, pero no leen datos.

## Las exportaciones

Una exportación es una copia de los datos del titular en ficheros, que la API escribe aparte y el titular descarga con
enlaces firmados: el acceso del Art. 4(1) del Data Act y la portabilidad del Art. 20(1) del RGPD. Solo para el propio
titular: el tercero ya lee de forma continua con su concesión.

```bash
EXPORT=$(curl -s -X POST -H "Authorization: Bearer $HOLDER" -H "Content-Type: application/json" \
  -d '{"format": "parquet"}' http://127.0.0.1:8000/me/exports | jq -r .id)     # 202, pending
curl -s -H "Authorization: Bearer $HOLDER" http://127.0.0.1:8000/me/exports/$EXPORT  # pending, running o succeeded
```

- **El cuerpo**: `format` (`parquet`, por defecto, con zstd; o `csv`, RFC 4180 con cabecera) y `types` (los de
  `scope`; sin él, los cuatro tipos de registro y las sesiones).
- **Un fichero por tipo**, con lo que darían `/me/data` y `/me/sessions` con `freshness=settled` en el momento de
  escribirse y en el mismo orden (en CSV, el mismo texto, byte a byte), más un `manifest.json` con `export_id`,
  `format`, `as_of`, `schema_version` y, por tipo, el objeto, sus filas y su SHA-256, releído del almacén.
- **Como mucho 3 abiertas y 10 pedidas en 24 horas** por titular (`STREAMHOUSE_API_MAX_OPEN_EXPORTS` y
  `STREAMHOUSE_API_MAX_EXPORTS_PER_DAY`), ambas comprobadas bajo el cerrojo por titular
  `pg_advisory_xact_lock(7244, <clave del titular>)`: primero el tope de abiertas (la cuarta responde 409
  `too_many_exports`) y después la ventana móvil `created_at > ahora − 24 h` sobre todos los estados, incluidas
  terminadas, fallidas y caducadas (la 11.ª responde 409 `export_quota_exceeded` con `Retry-After`, sin escribir fila ni
  auditar).
- **`GET /me/exports/{export_id}`**:
  - pendiente, en curso o fallida: su estado (la fallida, con `error`, el texto que ve el titular);
  - terminada y sin caducar: su manifiesto y un enlace firmado por fichero (`files`), que valen 15 minutos
    (`STREAMHOUSE_API_EXPORT_URL_TTL_SECONDS`) y nunca más que lo que le queda a la exportación (`url_expires_at`);
  - caducada: 410 `export_expired`; ajena o inexistente: 404.
- **Los enlaces se auditan antes de existir** (`export.url_issued`, con cuántos ficheros y hasta cuándo valen) y no se
  guardan en ningún sitio: cada consulta firma otros. Sin auditoría no hay enlaces. Si se configuran
  `STREAMHOUSE_API_SIGNING_ACCESS_KEY` y `STREAMHOUSE_API_SIGNING_SECRET_KEY` (en producción, la identidad `signer`, con
  permiso exclusivo `Read:exports`), `X-Amz-Credential` expone solo esa clave de lectura y nunca la identidad de trabajo
  de `api`. Un enlace firmado lo puede usar quien lo tenga mientras vale: es un límite
  ([data-act-compliance.md](data-act-compliance.md#límites-conocidos)).
- **Caducan a los 7 días** (`STREAMHOUSE_API_EXPORT_RETENTION_DAYS`) y el barrido borra sus ficheros
  ([El barrido](#el-barrido)).

**El trabajador.** Un hilo del propio proceso de la API escribe las exportaciones, una a una (por qué ahí y no en
Airflow: [ADR-0013](adr/0013-concesiones-exportaciones-y-barrido.md)).

- **Al arrancar limpia su directorio de derrame** (`clear_spill` sobre `STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY`):
  borra cualquier `*.tmp` o subdirectorio `duckdb_temp*` que dejara un proceso interrumpido, sin tocar nada fuera de él.
- **Busca trabajo cada 5 s** (`STREAMHOUSE_API_EXPORT_POLL_SECONDS`). Antes de reclamar pregunta a la base si hay
  pendientes y al almacén si responde: **con el almacén caído no reclama**, y las exportaciones esperan en la cola.
  Medido con el almacén parado: tres exportaciones siguieron `pending` 40 s (log `export_store_unavailable` cada 7–10 s,
  sin el nombre del almacén) y terminaron solas 30 s después de volver a arrancarlo, con un solo intento.
- **Late cada 60 s mientras escribe** (`HEARTBEAT_INTERVAL_S = 60`, columna `export_jobs.heartbeat_at` añadida en la
  revisión `0003`): un hilo auxiliar actualiza el latido solo si el trabajo sigue `running` en ese intento (un fallo del
  latido registra `export_heartbeat_failed` sin abortar la escritura), y el barrido mide los 30 min de abandono sobre
  `coalesce(heartbeat_at, started_at)`, de modo que una exportación larga con su trabajador vivo no vuelve a la cola.
- **Su propia instancia de DuckDB**, de 256 MB (`STREAMHOUSE_API_EXPORT_DUCKDB_MEMORY_LIMIT`), salida de la misma
  fábrica de conexiones que la de las consultas: los mismos plazos cortos de httpfs, con derrame a disco en el volumen
  `api-spill` (`STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY=/var/lib/streamhouse/spill/exports`, acotado a `8GB` por
  `STREAMHOUSE_API_EXPORT_DUCKDB_MAX_TEMP_DIRECTORY_SIZE`; las consultas siguen sin derrame) y con subidas en partes de
  unos 5 MiB, cuatro a la vez. Escribe cada fichero con un `COPY (SELECT …) TO …` directo al almacén, en
  `s3://<exports>/holders/<titular>/<trabajo>/<intento>/<tipo>.<formato>`: un directorio por intento, para que dos
  intentos nunca escriban los mismos objetos.
- **Cuánto tarda**: en el stack, de 4,8 a 5,5 s desde el 202 hasta `succeeded` (peor caso visto, 5,46 s, en seis
  exportaciones Parquet y CSV de un titular del simulador), casi todo la espera del sondeo; la escritura, menos de un
  segundo. Con 450 000 lecturas de un titular y derrame activo, la escritura tardó 1,06 s en Parquet y 1,52 s en CSV
  ([abajo](#el-derrame-a-disco-del-trabajador-de-exportaciones)).
- **El límite de tamaño**: una exportación que supere tanto los 256 MB de RAM como el tope de derrame (`8GB` en compose,
  o sin directorio de derrame) falla limpia, con el texto
  `ExportTooLarge: the export does not fit in the memory of the service: ask for it with fewer types, or in CSV`, sin
  ficheros ni subidas a medias. Las cifras medidas, en [Memoria y
  límites](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15).
- **Un final que la base no puede anotar** (no responde, el cerrojo de la cadena tarda demasiado o el pool no da
  conexión) se reintenta tres veces (a 1, 2 y 4 s) y, si sigue sin poder, el trabajo queda en curso con sus ficheros: el
  barrido lo devuelve a la cola pasados 30 minutos. No se marca fallido, porque fallar es definitivo. Cualquier otro
  error del final falla el trabajo con su causa, salvo que la fila pruebe que una llamada anterior ya lo había
  confirmado.
- **Al fallar, el trabajador borra lo que escribió** (y aborta sus subidas multiparte), como mejor esfuerzo; el barrido
  es la red. Si duda de si su intento llegó a confirmarse, deja los ficheros para el barrido.
- **Al parar la API** deja de reclamar y espera 5 s como mucho; un trabajo que sigue en curso queda `running` y el
  barrido lo devuelve a la cola.
- `streamhouse api exports run` (`make export-run`) vacía la cola a mano, con el mismo código; se apaga el hilo con
  `STREAMHOUSE_API_EXPORT_WORKER_ENABLED=false`.

## Errores

Todo error es JSON `{"error": "<código>", "detail": …}`, y toda respuesta lleva `X-Request-ID`: el del cliente si
casa entero con `^[A-Za-z0-9-]{8,64}$` y, si no, un UUIDv7 nuevo. Los códigos son contrato público: un cliente puede
decidir según ellos.

| Código | Estado | Cuándo | Cabeceras |
|---|---|---|---|
| `invalid_cursor` | 400 | El cursor no es uno que la API haya dado para esta misma consulta: de otro tipo, frescura o vía (las rutas del titular u otra concesión), alterado, mal formado o de más de 512 caracteres. El texto nunca cita el cursor. | |
| `unauthorized` | 401 | Sin cabecera, otro esquema o una clave mal formada, desconocida, revocada o caducada. La respuesta es idéntica en todos los casos. Un 401 no se audita: solo queda la línea del log. | `WWW-Authenticate: Bearer` |
| `forbidden` | 403 | El rol de la clave no puede usar la ruta. Antes de responder se audita `access.denied`, con el método, la plantilla de la ruta, los roles que pide y el `request_id`. | |
| `out_of_scope` | 403 | Bajo una concesión vigente, el tipo pedido (o las sesiones) no está en su alcance. Se audita como `access.denied`, con el tipo en `details` y el titular y la concesión en sus columnas. | |
| `not_acceptable` | 406 | Ningún formato cabe en la cabecera `Accept`. `detail.available` da cada formato con su tipo de medio. | |
| `invalid_request` | 422 | Un parámetro o un cuerpo no vale: un `format` desconocido, un `limit` fuera de 1–4 000, un `since` posterior a `until`, un `grant_id` o `export_id` que no es un UUID, una concesión de más de 90 días o con una finalidad fuera de 10–500 caracteres o con caracteres de control, separadores de línea o controles de dirección. `detail` es la lista de problemas de Pydantic sin los valores recibidos. | |
| `not_found` | 404 | Ninguna ruta casa, tampoco con una barra final de más (`/me/`): no hay redirecciones. También la concesión que no vale para el tercero (ajena, revocada, caducada o inexistente, sin distinguir el motivo y sin auditar), la concesión ajena o inexistente al revocarla, y la exportación ajena o inexistente. | |
| `too_many_exports` | 409 | El titular ya tiene el máximo de exportaciones pendientes o en curso (3 por defecto). | |
| `export_quota_exceeded` | 409 | El titular ya pidió el máximo de exportaciones en las últimas 24 horas (10 por defecto, en cualquier estado). No escribe ni audita nada. | `Retry-After` (segundos enteros, al menos 1) |
| `grant_quota_exceeded` | 409 | El titular ya creó el máximo de concesiones en las últimas 24 horas (20 por defecto, en cualquier estado). No escribe ni audita nada. | `Retry-After` (segundos enteros, al menos 1) |
| `export_expired` | 410 | La exportación caducó (o le queda menos de un segundo): sus ficheros se borran. Se pide otra. | |
| `method_not_allowed` | 405 | La ruta existe con otro método. | `Allow` |
| `rate_limited` | 429 | La clave gastó su límite de peticiones, o la dirección IP agotó el cubo de fallos de clave y envió `Authorization`. | `Retry-After` (segundos enteros, al menos 1), `X-RateLimit-Remaining: 0` |
| `too_many_in_flight` | 429 | La clave ya mantiene en vuelo el máximo de peticiones simultáneas (2 por defecto), incluido el envío completo del cuerpo en streaming. | `Retry-After: 1` |
| `audit_unavailable` | 503 | No se pudo escribir la fila de auditoría de un acceso, así que el acceso no se hace (no se entregan datos ni enlaces): la base no responde, otra transacción retiene el bloqueo de la cadena más de 5 s o la cadena rechaza la fila. También un cambio auditado en su misma transacción que no se pudo hacer: crear o revocar una concesión, pedir una exportación. | `Retry-After: 5` |
| `database_unavailable` | 503 | La base no responde en cualquier paso, también al autenticar: no conecta en 5 s (`connect_timeout`) o el pool no da una conexión en 5 s (`pool_timeout`). | `Retry-After: 5` |
| `busy` | 503 | `POST /admin/audit/verify` mientras corre otra verificación: va una a la vez. En las rutas de datos (`/me/data`, `/me/sessions` y las del tercero, `/grants/{grant_id}/data` y `/grants/{grant_id}/sessions`), ningún hueco del semáforo de DuckDB se liberó en 2 s. En `/quality/{path}`, los 4 huecos de lectura de calidad están ocupados. | `Retry-After: 5` (verificación) o `Retry-After: 2` (datos y `/quality/`) |
| `lakehouse_unavailable` | 503 | El almacén no respondió, o la tabla que hay que leer aún no existe. Nunca es una página vacía: no dice que el titular no tenga datos. No se audita. | `Retry-After: 5` |
| `not_ready` | 503 | Lo devuelve `/ready` cuando falla una sonda; `detail.checks` dice cuál. | `Retry-After: 5` |
| `internal_error` | 500 | Cualquier otro error. `detail` es solo `{"request_id": …}`: el texto del error va al log, nunca al cliente. | `X-Request-ID` |

## Límite de peticiones

Tres acotaciones viven en memoria del proceso y se aplican en orden al autenticar:

1. **Fallos de clave por dirección IP** (`STREAMHOUSE_API_AUTH_FAILURES_PER_MINUTE=20`,
   `STREAMHOUSE_API_AUTH_FAILURES_BURST=10`). Cada petición con `Authorization` que falla con 401 descuenta una ficha
   del cubo de esa IP; una clave válida no gasta nada ni crea cubo. Con el cubo de la IP vacío, cualquier petición con
   `Authorization` desde ella —incluso con una clave buena— recibe 429 `rate_limited` antes de consultar las claves, sin
   afectar a las demás direcciones. La IP real del cliente solo se lee de `X-Forwarded-For` cuando la conexión procede
   de un proxy listado en `STREAMHOUSE_API_FORWARDED_ALLOW_IPS` (`127.0.0.1` por defecto).
2. **Cubo de peticiones por clave** (`STREAMHOUSE_API_RATE_LIMIT_PER_MINUTE=120`, `STREAMHOUSE_API_RATE_LIMIT_BURST=30`):
   caben 30 peticiones seguidas y se recupera una cada 0,5 s. Solo gasta una clave que ya se autenticó, así que un
   desconocido no puede crear cubos de claves. Todo cubo lleno que lleva 10 minutos sin usarse se olvida.
3. **Dos peticiones en vuelo por clave** (`STREAMHOUSE_API_MAX_IN_FLIGHT_PER_KEY=2`, siempre menor o igual que
   `STREAMHOUSE_API_MAX_CONCURRENT_QUERIES`): una dependencia `yield` con `scope="request"` reserva un hueco al
   autenticar y lo devuelve solo cuando termina de enviarse toda la respuesta (incluidos los generadores de streaming) o
   cuando falla la ruta. La tercera petición simultánea de la misma clave recibe 429 `too_many_in_flight` con
   `Retry-After: 1` ([runbook](#429-too_many_in_flight)). Por encima, uvicorn acota el proceso entero a 48 conexiones
   concurrentes (`STREAMHOUSE_API_LIMIT_CONCURRENCY`), sin cabecera `Server` y con `timeout_keep_alive=5`.

- **Medido**: 31 peticiones seguidas a `/me` con la misma clave tardaron 57 ms. Las 30 primeras dieron 200 y la 31, 429
  con `Retry-After: 1` y `X-RateLimit-Remaining: 0`.
- **Vive en el proceso.** Vale porque hay un único proceso de uvicorn
  ([ADR-0011](adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md)). Reiniciar `api` vacía las peticiones en vuelo y
  llena todos los cubos. Con más de un proceso o réplica, cada uno tendría los suyos y haría falta estado compartido.

## Auditoría encadenada

La tabla `audit_log` guarda una fila por acción auditada: cuándo (`occurred_at`), quién (`actor_key_id`,
`actor_role`), qué (`action`, `outcome`, `details`), sobre qué titular (`holder`, su `driver_pseudo_id`) y con qué
concesión (`grant_id`, desde la PR 15). Cada fila se encadena con la anterior:

```text
row_hash = SHA-256(prev_hash ‖ canonical_json(fila))       prev_hash de la primera = 32 bytes a cero
```

- **`canonical_json`**: claves ordenadas, sin espacios, UTF-8 sin escapes, horas en UTC con microsegundos y `Z`, UUID
  como texto. Rechaza un `float` en cualquier punto de `details` (`TypeError`): `verify` vuelve a calcular el hash con
  lo que devuelve Postgres, y JSONB no devuelve igual todo número en coma flotante. Un valor así se guarda como texto o
  como entero de una unidad menor.
- **Una inserción** va en la misma transacción que el cambio que audita, tras tomar `pg_advisory_xact_lock(7243)`: dos
  escrituras simultáneas leen la cabeza de la cadena una tras otra. Si el cambio se revierte, su fila se va con él.
  El reloj del servicio pone la hora (`AuditLog.entry`).
- **La espera del bloqueo tiene plazo**: 5 s como mucho (`SET LOCAL lock_timeout = '5000ms'` justo antes de tomarlo y
  `DEFAULT` justo después, así que el resto de la transacción no lo hereda). Si otra transacción lo retiene más,
  Postgres cancela la espera con `LockNotAvailable` (SQLSTATE `55P03`): la inserción falla, el cambio se revierte con
  ella y la API responde 503 `audit_unavailable`, o la CLI sale con 1 diciendo `the audit chain is busy, try again
  in a moment`. Sin plazo, una transacción que tomara el
  bloqueo y no terminara colgaría cada petición auditada hasta agotar los hilos, `/ready` incluida.
- **La cadena falla cerrada.** La sesión de Postgres va siempre en `READ COMMITTED` (lo fija el motor, sea cual sea el
  valor del servidor), que es lo que necesita el bloqueo. Si aun así una transacción leyera una cabeza vieja,
  `prev_hash` es único: la segunda fila tras la misma cabeza da un error de integridad, el cambio auditado se revierte
  con ella y la API responde 503 `audit_unavailable`. Una bifurcación nunca se guarda.
- **Un acceso se audita antes de responder.** Si la fila no se puede escribir (la base no responde, o la cadena rechaza
  la fila), el acceso no se hace: 503 y ningún dato.
- **Disparadores.** Postgres rechaza `UPDATE` y `DELETE` (por fila) y `TRUNCATE` (por sentencia) con
  `audit_log is append-only`. Comprobado con `psql` como `streamhouse`: los tres fallan.
- **La sesión** va en UTC (`TimeZone=UTC`, así que `timestamptz` vuelve en UTC), con un pool de 5 conexiones (más 10 de
  desborde, el valor de SQLAlchemy), plazos de conexión y de pool de 5 s, `statement_timeout=15000` (15 s por
  sentencia; desactivado en `api migrate`, y levantado con `SET LOCAL statement_timeout = 0` dentro de la transacción de
  `AuditLog.verify`), `idle_in_transaction_session_timeout=60000` (60 s), `keepalives=1` (`keepalives_idle=10`,
  `keepalives_interval=5`, `keepalives_count=3`) y `tcp_user_timeout=30000` (30 s).

Qué se audita:

| Acción | Cuándo | Detalles |
|---|---|---|
| `key.created`, `key.revoked` | Crear o revocar una clave (CLI). `holder` es el sujeto si la clave es de un titular; el actor, nulo, porque la CLI no tiene identidad. | `key_id`, `role` y, si es de un tercero, `subject` (la organización) |
| `access.denied` | Un 403. Por rol (`forbidden`): actor y rol de la clave. Por alcance (`out_of_scope`, PR 15): además, el titular y la concesión en sus columnas. | `method`, `path` (la plantilla) y `required_roles` (por rol) o `type` (por alcance: el tipo pedido, o `sessions`) |
| `data.read`, `sessions.read` | Una página de `/me/data` o `/me/sessions` (PR 14), antes de enviarla. `holder` es el titular de la clave. | `type`, `format`, `freshness`, `rows` (el número exacto de filas de la página), `as_of`, `since` y `until` (las cotas efectivas, en UTC, o nulas) y la clave de la primera y la última fila: `first_instant`, `first_id`, `last_instant` y `last_id` (`event_time` y `event_id`, o `started_at` y `session_id`; nulas si la página va vacía, y el instante nulo en una sesión con `started_at` nulo) |
| `grant.data.read` | Una página del tercero bajo una concesión, antes de enviarla. Actor: la clave del tercero; `holder` y `grant_id`, los de la concesión. | Los mismos que `data.read` (con `type` = `sessions` en las sesiones); `since` ya es el efectivo, con el `data_since` de la concesión |
| `grant.created` | El titular crea una concesión. | `grantee`, `scope`, `purpose`, `expires_at` y `data_since` |
| `grant.revoked` | El titular revoca una concesión vigente (revocar una ya terminada no escribe nada). | `grantee` |
| `grant.expired` | El barrido, una vez por concesión que pasó su `expires_at` sin revocarse. Sin actor ni `request_id`. | `grantee`, `expires_at` |
| `export.requested` | El titular pide una exportación. | `export_id`, `format`, `types` |
| `export.url_issued` | Antes de firmar los enlaces de una exportación terminada; la consulta que no llega a firmar (le queda menos de 1 s) deja la fila igual: puede sobrar, nunca faltar. | `export_id`, `files` (cuántos), `url_expires_at`; nunca una URL |
| `export.succeeded` | El trabajador termina una exportación. Sin actor ni `request_id`. | `export_id`, `expires_at` |
| `export.failed` | Una exportación falla, o se da por perdida tras su último intento. Sin actor ni `request_id`. | `export_id`, `attempts`, `error` (el texto que ve el titular) |
| `export.expired` | El barrido marca caducada una exportación. Sin actor ni `request_id`. | `export_id` |

Los cambios de estado de las concesiones y las exportaciones se auditan en la misma transacción que el cambio, con el
`request_id` de la petición cuando la hay: las filas que escriben el trabajador y el barrido no lo llevan, porque no
vienen de una petición. **No se auditan**: un 401 (queda en el log), un error de parámetros o de cursor (no se lee
nada), un 503 del lakehouse, `/me`, `/me/data/schema`, las listas (`GET /me/grants`, `GET /grants`, `GET /me/exports`),
la consulta de una exportación que aún no tiene enlaces, los 404 de una concesión o una exportación que no vale, los 409
(`too_many_exports`, `export_quota_exceeded` y `grant_quota_exceeded`: la petición no escribe nada), el 410
`export_expired`, los 429 (`rate_limited` y `too_many_in_flight`), el reclamo de un trabajo por el trabajador y
su vuelta a la cola, la anotación del borrado de los ficheros de una exportación (la columna `files_deleted_at` de su
fila: se audita su caducidad o su fallo, no el borrado), ni la lectura de `/admin/audit` por un operador: esa lectura
queda en el log de peticiones con su `key_id`, no en la cadena. Si un operador tiene que dejar rastro en la cadena al
mirar seudónimos, la salida es una acción `audit.read`.

**La retención de la auditoría.** En esta fase `audit_log` no se borra nunca y guarda seudónimos sin plazo. Fijar un
plazo, y un recorte que la cadena y el ancla puedan verificar, es una decisión pendiente del operador del servicio.

### Verificar la cadena

```bash
docker compose exec api streamhouse api audit verify          # o make api-audit-verify desde el host
# audit chain whole: 56 rows, head 25049355022904581e4f7a570dd041e8b260e8e9da877a7775e18e154b40341f; no anchor yet
docker compose exec api streamhouse api audit verify --json   # lo mismo, en un objeto JSON
```

`verify` recorre la cadena entera por orden de `id`, en lotes de 10 000 filas, y cuenta todas las comprobaciones que
fallan: tras una fila rota sigue, tomando como eslabón anterior el `row_hash` que guarda esa fila. Sale con 0 si está
entera y con 1 si no. `POST /admin/audit/verify` devuelve lo mismo en JSON, pero en lotes de 1 000 filas y de una en
una: con lotes de 10 000, cada verificación llegaba a unos 33 MB de pico (3 MB con lotes de 1 000), y quince a la vez
(lo que admite el pool) podían tumbar el contenedor, entonces de 512 MiB. Una segunda petición mientras corre otra
recibe 503 `busy` con `Retry-After: 5`. Un hueco en los `id` (una inserción que se revirtió) no es una rotura: cuenta
el orden, no la numeración.

- **`ok: true`**: `breaks` es 0, `rows` es el total de filas y `head_hash` el `row_hash` de la última.
- **`ok: false`**: `breaks` cuenta las comprobaciones que fallan en toda la cadena. Cada fila tiene dos, y se miran
  por separado:
  - **el enlace** (`prev_hash_mismatch`): su `prev_hash` guardado es el `row_hash` guardado de la anterior, o el génesis
    en la primera. Falla si se borró una fila de antes o alguien cambió los hashes guardados;
  - **el hash propio** (`row_hash_mismatch`): su `row_hash` es el hash de su `prev_hash` guardado y su contenido. Falla
    si se editó la fila.

  `first_broken_id` es la fila de la primera comprobación que falla y `reason`, cuál; si en esa fila fallan las dos,
  manda el enlace. `rows` sigue contando las filas intactas antes de la primera rotura, y `head_hash` es el hash de la
  última de ellas (`null` si la rota es la primera).

Cuánto suma cada manipulación a `breaks`:

| Manipulación | `breaks` |
|---|---|
| Ninguna: la cadena está intacta | 0 |
| Editar el contenido de una fila | 1: su hash propio |
| Editar el `row_hash` guardado de una fila del medio | 2: su hash propio y el enlace de la siguiente |
| Editar el `row_hash` guardado de la última fila | 1: su hash propio (no hay siguiente) |
| Editar el `prev_hash` guardado de una fila | 2: su enlace y su hash propio |
| Borrar una fila del medio | 1: el enlace de la siguiente |
| Borrar una racha de filas seguidas | 1: un solo hueco, sin forma de saber cuántas eran |
| Borrar una fila y editar el contenido de la siguiente | 2 |
| Borrar las últimas filas | 0: no se ve desde dentro de la cadena ([Lo que la cadena no detecta](#lo-que-la-cadena-no-detecta)) |

`breaks` no es un número de filas tocadas: dos manipulaciones distintas pueden sumar lo mismo. Sirve para comparar con
la verificación anterior.

```text
audit chain broken at row 20 (row_hash_mismatch), 2 breaks in all: 19 rows whole before it, head b65f0102…458d; no anchor yet
{"anchor_consulted": true, "anchor_date": null, "anchor_ok": null, "breaks": 2, "first_broken_id": 20, "head_hash": "b65f0102…458d", "ok": false, "reason": "row_hash_mismatch", "rows": 19}
```

### El ancla diaria

La cadena no ve un recorte del final, así que el [barrido](#el-barrido) guarda fuera de la base un ancla al día, en el
bucket de calidad (`STREAMHOUSE_S3_QUALITY_BUCKET`, `quality`): `audit/anchors/<AAAA-MM-DD>.json`, con la fecha en
UTC. Cada barrido de ese día la sobrescribe con la cadena tal como la deja, pero solo si la cadena cumple el ancla
más reciente, la de antes (las anclas solo avanzan: abajo); con la cadena vacía y sin ancla anterior no escribe nada.

```json
{"date": "2026-11-18", "head_hash": "9c1e…77b0", "head_id": 58, "rows": 56, "written_at": "2026-11-18T10:15:02.123456Z"}
```

`rows` son las filas de la cadena hasta su última fila, `head_id`, cuyo `row_hash` es `head_hash`. `audit verify` y
`POST /admin/audit/verify`, tras recorrer la cadena, leen el ancla más reciente hasta hoy (UTC) y comprueban que la
fila `head_id` sigue ahí con ese `row_hash` y que hasta ella hay `rows` filas. Una clave con una fecha posterior a hoy
(un reloj adelantado, una copia a mano) no cuenta: se deja aparte y va al log (`audit_anchor_ahead`). El resultado gana
tres campos:

- `anchor_date`: el día del ancla con la que se comparó, o `null` si no hay ninguna;
- `anchor_ok`: si la cadena cuadra con ella, o `null` sin ancla;
- `anchor_consulted`: si se pudo consultar el almacén de las anclas. `true` si respondió, con un ancla, sin ninguna
  todavía o con una que no se entiende; `false` si no respondió o no hay almacén que mirar (la CLI sin sus ajustes).

`ok` exige además que `anchor_ok` no sea `false`, y `audit verify` sale entonces con 1. Con la cadena entera y un ancla
que no cuadra, `reason` es `anchor_mismatch` y `first_broken_id` es `null`. Si el objeto del ancla más reciente no es
un ancla (otra forma, un objeto ajeno, o la fecha de dentro no es la de su clave), `anchor_ok` es `false` y `reason`,
`anchor_unreadable`: un ancla que no se entiende no apaga la comprobación. Si la cadena ya tiene roturas, `reason` y
`first_broken_id` siguen describiendo la primera, y `anchor_ok` dice además si falla el ancla. Sin ninguna ancla, o
con el almacén sin responder, no falla nada: la verificación es la de la cadena sola, y ni `ok` ni la salida cambian.
Los distingue `anchor_consulted`:

- **el almacén respondió y no hay ancla** (`anchor_consulted: true`, la línea termina en `; no anchor yet`): lo normal
  hasta que el barrido escribe la primera;
- **no se pudo consultar** (`anchor_consulted: false`, la línea termina en `; anchor not consulted`): el almacén no
  respondió, o la CLI no tiene sus ajustes. El error del almacén va al log (`audit_anchor_unavailable`, sin el bucket
  ni la dirección del almacén). Mientras dure, la comprobación del final de la cadena está apagada
  ([qué mirar](#la-verificación-no-consulta-el-ancla)).

Las anclas tienen su propio cliente, que espera 2 s a conectar y 5 s cada respuesta y no reintenta (el cliente común
del almacén reintenta 3 veces: 4 intentos de hasta 30 s cada uno): un almacén colgado cuesta a la verificación unos
segundos (14 como mucho, entre listar y leer, mientras las anclas quepan en una página de listado: menos de 1 000), no
minutos con su turno tomado. La CLI la lee con los ajustes del almacén (`STREAMHOUSE_S3_*`), nunca con el pepper; sin
esos ajustes verifica la cadena sola, lo dice en stderr y su línea termina en `; anchor not consulted`.

```text
audit chain whole: 58 rows, head 9c1e…77b0; anchor of 2026-11-18 holds
audit chain whole: 58 rows, head 9c1e…77b0; no anchor yet
audit chain whole: 58 rows, head 9c1e…77b0; anchor not consulted
audit chain whole but not as its anchor of 2026-11-18 says (anchor_mismatch): 55 rows, head 4a0d…e512
audit chain whole but its anchor of 2026-11-18 cannot be read (anchor_unreadable): 58 rows, head 9c1e…77b0
```

**Las anclas solo avanzan.** Antes de escribir una, el barrido lee la más reciente (sin tolerar errores) y comprueba que
la cadena actual la cumple, igual que `verify`. Si no la cumple, no escribe nada: el paso del ancla falla
(`AnchorNotHeld`), el barrido sale con 1 y el ancla anterior se queda como estaba, así que `audit verify` sigue dando
`anchor_mismatch`. Tampoco escribe si no puede leer la anterior (el almacén falla) o si lo que hay en su clave no es un
ancla: sin comprobar la de antes no pone otra encima. Así, el barrido de cada hora es además un detector de recortes, y
uno que ya se vio no se da por bueno a la hora siguiente ([El barrido no escribe el
ancla](#el-barrido-no-escribe-el-ancla)).

«Las anclas solo avanzan» vale entre barridos sucesivos, no entre dos a la vez: dos barridos simultáneos escriben la
misma clave del día y gana el último, que puede dejar el ancla unas filas por detrás de la cabeza. El barrido siguiente
la adelanta. El DAG no se solapa consigo mismo; dos a la vez solo llegan con un `api sweep` lanzado a mano.

**Qué protege el ancla y qué no.** Solo delata el recorte hecho por quien puede escribir en la base **y no** en
`audit/anchors/` del bucket de calidad. No ve:

- **el recorte de quien también puede reescribirla.** En local (`compose.yaml`), `api` y el barrido comparten la única
  identidad del almacén y el rol dueño de la base, así que allí el ancla no separa privilegios. En producción
  (`compose.prod.yaml` + `deploy/seaweedfs/entrypoint.sh`), cada servicio recibe su identidad S3: `api` solo tiene
  `Read:quality` y `List:quality` (no puede escribir ni borrar en `quality/audit/anchors/` ni en `lakehouse`), `signer`
  solo `Read:exports`, y la escritura de anclas y la limpieza del barrido quedan en la identidad `tasks` del scheduler
  (no expuesto a Internet). El prefijo de las anclas no está versionado: es un límite aceptado frente a quien posea las
  credenciales administrativas del almacén;
- **la cola escrita desde la última ancla**, que no cubre ninguna. Con el barrido de cada hora, hasta una hora de filas.
  **Mientras el paso del ancla falla no se escribe ninguna**, así que esa cola crece sin límite hasta que alguien
  resuelva el fallo ([El barrido no escribe el ancla](#el-barrido-no-escribe-el-ancla));
- **nada, si nadie mira.** No hay una verificación programada de la cadena entera: `audit verify` se lanza a mano. El
  barrido de cada hora comprueba la cadena contra el ancla anterior antes de escribir la nueva (por eso un recorte ya
  anclado deja el DAG en rojo), pero no recorre los hashes de todas las filas.

### Lo que la cadena no detecta

- **Borrar las últimas filas.** Una cadena más corta sigue entera. Comprobado: con los disparadores desactivados, borrar
  la fila 56 deja `audit chain whole: 55 rows` con la cabeza que había antes de esa fila. Desde dentro de la cadena
  solo lo delata comparar `rows` y `head_hash` con una copia anterior guardada fuera de la base: es lo que hace
  [el ancla diaria](#el-ancla-diaria), salvo con la cola escrita desde la última.
- **El dueño de la tabla puede quitar los disparadores.** `audit_log` pertenece al rol `streamhouse` (`api-migrate`). En
  local, `api` usa también ese rol, y `ALTER TABLE audit_log DISABLE TRIGGER USER` funciona con él: los disparadores
  paran un `UPDATE` o un `DELETE` por error, no a quien posea `STREAMHOUSE_DB_PASSWORD`. En producción
  (`compose.prod.yaml`), `deploy/postgres/init/02-app-role.sh` crea el rol sin privilegios de dueño `streamhouse_app` y
  la revisión `0003` le revoca `UPDATE`, `DELETE` y `TRUNCATE` sobre `audit_log` e `INSERT`, `UPDATE` y `DELETE` sobre
  `alembic_version`: `api` y el scheduler corren como `streamhouse_app`, que solo puede insertar y leer en `audit_log` y
  no puede quitar ni alterar los disparadores (`must be owner of table audit_log`). Quien tenga las credenciales del
  dueño (`streamhouse` o `postgres`) sigue pudiendo reescribir la cadena, y frente a él protege el ancla diaria en el
  almacén.

## El barrido

`streamhouse api sweep` (`make api-sweep` desde el host) hace de una vez lo que vence con el tiempo. Lo lanza cada hora,
al minuto 15, el DAG `portability_sweep` de Airflow
([orchestration.md](orchestration.md#portability_sweep-y-un-dag-en-rojo-que-no-se-arregla-solo)), que puede esperar su
turno detrás de otras tareas de Docker. Da cinco pasos, en este orden:

1. **Concesiones caducadas**: audita `grant.expired` una vez por cada concesión que ha pasado su `expires_at` sin
   revocarse. Una cuya fila tiene bloqueada otra transacción queda para el barrido siguiente.
2. **Exportaciones abandonadas**: las que llevan más de 30 minutos en curso (su trabajador murió) vuelven a la cola, o
   pasan a fallidas en su tercer intento (`export.failed`).
3. **Exportaciones caducadas**: las terminadas que han pasado su plazo (`STREAMHOUSE_API_EXPORT_RETENTION_DAYS`, 7
   días) pasan a `expired` (`export.expired`).
4. **Ficheros**: borra el directorio entero de cada exportación caducada, y de cada fallida pasados 30 minutos desde
   que falló (su trabajador, si se dio por abandonado, aún podría escribir), cuyos ficheros no consta que se hayan
   borrado (`s3://<exports>/holders/<titular>/<trabajo>/`, con todos sus intentos y sus subidas multiparte a
   medias), y solo después anota el borrado en la fila del trabajo (`files_deleted_at`, que no se audita: [Qué se
   audita](#auditoría-encadenada)). Si el borrado o su anotación fallan, el trabajo vuelve a salir en el
   barrido siguiente: son datos personales que deben desaparecer a su plazo. Tampoco borra ni anota, y lo cuenta como
   limpieza fallida, si el titular no es un seudónimo (64 hexadecimales) o si los ficheros del trabajo están fuera de
   ese directorio (su `object_prefix`, como tras cambiar `STREAMHOUSE_S3_EXPORTS_BUCKET`): borraría nada y el
   borrado anotado escondería los que se quedan ([runbook](#la-limpieza-de-ficheros-falla)). Una exportación fallida no
   guarda dónde escribió: si el bucket de exportaciones cambia, lo que un trabajador colgado dejase en el anterior ya no
   se encuentra.
5. **Ancla de la auditoría**, al final, para que recoja las filas que acaba de escribir el propio barrido, y solo
   si la cadena cumple el ancla anterior ([El ancla diaria](#el-ancla-diaria)).

Un paso que falla no impide los siguientes: queda en el log y el resumen lo nombra. El comando lee solo la base y el
almacén, nunca el pepper. Imprime una línea, o un objeto JSON con `--json`, y sale con 0 si todos los pasos fueron
bien, y con 1 si alguno falló (el barrido siguiente lo repite) o si la base no responde, siempre sin traza. Repetirlo
no hace dos veces nada.

```text
sweep: grants expired 1, exports taken back 0, exports expired 2, exports cleaned 3 (7 objects), cleanups failed 0; anchor 2026-11-18 (56 rows)
{"anchor": {"date": "2026-11-18", "head_hash": "9c1e…77b0", "head_id": 58, "rows": 56, "written_at": "2026-11-18T10:15:02.123456Z"}, "cleanups_failed": 0, "exports_cleaned": 3, "exports_expired": 2, "failed": [], "grants_expired": 1, "objects_deleted": 7, "ok": true, "requeued": 0}
```

`exports taken back` (`requeued` en el JSON) cuenta las exportaciones abandonadas que el barrido recupera, vuelvan a la
cola o pasen a fallidas por agotar sus intentos; `exports cleaned`, las exportaciones cuyo directorio se borró y se
anotó, y entre paréntesis los objetos borrados; `cleanups failed`, las que quedan para el barrido siguiente.

**Sin el DAG no se barre.** El trabajador de exportaciones vive en `api` (perfil `serving`), pero la otra mitad del
ciclo de vida de una exportación, y de una concesión, es este barrido, y solo lo lanza el DAG `portability_sweep`
(perfil `orchestration`). Los DAG nacen en pausa (`AIRFLOW_DAGS_PAUSED`,
[orchestration.md](orchestration.md#variables)). Con `serving` sin `orchestration`, o con el DAG en pausa:

- los ficheros de una exportación caducada no se borran: la API da 410 `export_expired` y los objetos siguen en el
  bucket;
- un trabajo que un reinicio de `api` dejó en curso no vuelve a la cola y cuenta para el tope de 3 abiertas: con tres
  así, ese titular recibe 409 `too_many_exports` en cada petición;
- no se audita `grant.expired` ni se escribe el ancla.

Para suplirlo, `make api-sweep` a mano o desde un cron cada hora. Y al revés: el DAG necesita la base migrada. Con
`orchestration` y una base que nunca migró `api-migrate` (ni `make api-migrate`), la tarea falla cada hora con
``the API database has no tables yet: run `streamhouse api migrate` first``.

## Logs

Cada petición deja una sola línea JSON, `api_request`, con `method`, `path`, `status`, `duration_ms`, `request_id` y
`key_id` (el de la clave que se autenticó, si alguna lo hizo):

- `path` es la plantilla de la ruta (`/admin/audit`), nunca lo que envió el cliente. Si ninguna ruta casa, es `null`.
- En un 401 de una ruta con clave de API, la respuesta HTTP es idéntica sea cual sea el problema, pero `api_request`
  añade `auth` (`missing`, `malformed`, `unknown`, `bad_secret`, `revoked` o `expired`) y, cuando lo recibido tenía la
  forma de una clave (`unknown`, `bad_secret`, `revoked` y `expired`), `presented_key_id` (sus 16 hexadecimales
  públicos, nunca el secreto; `key_id` sigue siendo `null`). Cada intento cuesta igualmente una búsqueda y un HMAC.
- Nunca se registran cabeceras ni la query string. El log de acceso de uvicorn está apagado, y sus propias líneas
  salen por el mismo manejador JSON.
- `api_metrics_source_failed` avisa con `source` y el tipo del error (`error`) cuando falla un colector de `/metrics`.
- Otras líneas: `api_internal_error`, `api_database_unavailable`, `audit_append_failed` y `audited_change_failed`
  llevan el `request_id` o la acción y el tipo del error, nunca su texto. Las tres últimas añaden el tipo del error del
  driver (`cause`) y su SQLSTATE (`sqlstate`), si los hay, porque al cliente le llega el mismo 503 por causas
  distintas: una contraseña errónea, un fallo de DNS, un `ConnectionTimeout` o un bloqueo de la cadena retenido
  (`LockNotAvailable`, `55P03`). `audit_append_failed` es una fila de auditoría que no se pudo escribir;
  `audited_change_failed`, un cambio auditado en su misma transacción (una concesión hecha o revocada, una exportación
  pedida) que no se pudo hacer, falle el cambio o su fila.
  `api_probe_timed_out` y `api_probe_failed` llevan la sonda y, la segunda, el error como `api_lakehouse_unavailable`
  (abajo).
- `api_lakehouse_unavailable` (PR 14) lleva el `request_id`, el tipo de registro, el tipo del error (`error`) y su
  primera línea (`message`), recortada a 300 caracteres. Antes se quitan la URI, las credenciales de una URL, lo que
  va entre comillas (también `b'…'`), las URL, los `host:puerto` (salvo una palabra de contador como `line:12` o
  `offset:3`), las IPv4 y las IPv6 entre corchetes, las rutas absolutas, las relativas de tres partes o más o que acaban
  en un fichero con extensión, y los nombres de los servicios del stack, con puerto o sin él. Son patrones, y algo con
  otra forma se queda: un host de fuera del stack sin puerto, una IPv6 sin corchetes, una ruta `file:` sin `//`, una
  que empieza por `./`, `../` o `~/`, una entre acentos graves o pegada tras `:` o `;`, o una relativa de dos partes
  sin extensión. Si la conexión no llegó a prepararse, solo los tipos (`error`,
  `cause`), porque su texto nombra el almacén. La traza de un error interno (500), que el servidor registra, lleva el
  texto completo del error. Los mensajes de error de la CLI (`streamhouse api …`), que lee el operador en su
  terminal, conservan las ubicaciones.
- `api_arrow_memory_pool` (PR 14), al arrancar, dice qué pool de memoria usa Arrow: `jemalloc` en compose. Si dice
  `mimalloc`, el pyarrow instalado no trae jemalloc, y la memoria medida deja de valer.
- El barrido (PR 15): `sweep_step_failed` lleva el paso (`step`) y el error, y `sweep_cleanup_failed` el `export_id`
  de la exportación cuyos ficheros no se pudieron borrar o anotar, nunca su titular, su directorio ni el nombre de
  los buckets de exportaciones y de calidad.
  `audit_anchor_unavailable` es un almacén que no respondió al leer el ancla, y `audit_anchor_ahead` una clave de
  ancla con una fecha posterior a hoy, que no cuenta. Un error de la base sale solo con sus tipos y su SQLSTATE, como
  en `audit_append_failed`; cualquier otro, con su tipo y su primera línea sin el bucket, la dirección del almacén ni
  lo que va entre comillas, como en `api_lakehouse_unavailable`.
- El trabajador de exportaciones (PR 15) registra cada trabajo con su `export_id` y su intento (`attempt`), **nunca el
  titular, el directorio, el bucket ni una URL**: `export_succeeded` (con las filas), `export_failed` (el tipo del
  error y su primera línea sin ubicaciones), `export_overtaken` (otro intento se le adelantó y borra lo suyo),
  `export_completion_retried`, `export_left_running`, `export_not_completed`, `export_failure_not_recorded`,
  `export_outcome_unknown`, `export_cleanup_failed`, `export_heartbeat_failed` (un latido que la base no pudo anotar; el
  trabajo sigue), `export_store_unavailable` (el almacén no contestó: no reclama), `export_worker_round_failed` y
  `export_worker_still_running` (al parar la API, el trabajo seguía en curso pasados los 5 s de espera: queda `running`
  hasta que el barrido lo devuelve a la cola). En `/quality/`, un fallo del almacén registra `quality_store_unavailable`
  sin el nombre del bucket. Los enlaces firmados no van nunca a un log.
- Un error de SQL nunca muestra los parámetros de su sentencia (`hide_parameters` en el motor): una traza que llegue
  al log del servidor dice `[SQL parameters hidden due to hide_parameters=True]`.

Comprobado sobre unas 100 000 líneas de log de todos los servicios (88 639 `api_request`) tras crear 53 claves y
usarlas: ninguna clave, ningún secreto, ningún `shk_` y ninguna query string. La única línea con «Bearer» es un aviso de
SeaweedFS sobre su propio filer. En la PR 15, sobre 5 815 líneas de los logs de `api` (724, con 693 `api_request`) y de
todos los servicios del proyecto, Airflow incluido, tras crear 36 claves, firmar los enlaces de varias exportaciones y
fallar otra por tamaño: ninguna clave ni su parte secreta, ninguno de los 13 secretos del `.env`, ningún
`X-Amz-Signature` ni `X-Amz-Credential`. En el log de `api`, ningún `s3://`, nombre del almacén, `holders/`, query
string ni seudónimo.

**El log del propio almacén no es tan discreto.** SeaweedFS registra en el suyo cada directorio que vacía, y al borrar
los ficheros de una exportación escribe su ruta, con el seudónimo del titular: `EmptyFolderCleaner: deleting empty
folder /buckets/exports/holders/<seudónimo>/<trabajo>` (5 líneas en la verificación de la PR 15). No es un log de la
API ni lo controla su código: quien guarde o envíe los logs del almacén guarda seudónimos, y su retención es la de esos
logs ([data-act-compliance.md](data-act-compliance.md#límites-conocidos)).

## Memoria y rendimiento

### Memoria y rendimiento de la base (PR 13)

Medido el 11-11-2026 en el portátil de referencia (WSL 2, 12 núcleos lógicos), en un proyecto de compose aislado con
los perfiles `core` y `serving`, con `docker stats` cada 2–5 s y el pico del cgroup (`memory.peak`). La carga la
generan 50 clientes a la vez desde un contenedor aparte de la misma red, cada uno con su clave y su conexión
persistente:

- `/me`, ráfaga: 30 peticiones por clave, 1 500 en total;
- `/me`, sostenido: 20 s seguidos, con las claves ya sin ráfaga, así que la mayoría recibe 429;
- `/ready`: 15 s y 45 s, sin clave, con la tabla de sesiones y sin ella.

| Situación | Memoria de `api` | Peticiones/s | Latencia p50 / p95 | CPU |
|---|---|---|---|---|
| Recién arrancado, antes del primer `/ready` | 75,7 MiB (13 hilos) | — | — | 0,1 % |
| En reposo tras el primer `/ready` (DuckDB cargado) | 123,6–127 MiB (25 hilos) | — | — | 0,1 % |
| 50 clientes, `/me`, ráfaga | 131–138 MiB | 435–445, todas 200 | 109–110 / 151–155 ms | 160–175 % |
| 50 clientes, `/me`, sostenido | 132–143 MiB | 517–521: 2 600–2 950 de 200 y el resto 429 | 93 / 136 ms | 160–176 % |
| 50 clientes, `/ready`, 15 s | sube hasta 194–205 MiB | 557–605 | 70–85 / 139–147 ms | 480–615 % |
| 50 clientes, `/ready`, 45 s, con la tabla y sin ella | meseta de 210–225 MiB | 528 y 580 | 73–91 / 145–153 ms | 490–615 % |

- **El pico del cgroup fue de 239 MiB, un 47 % del límite de 512 MiB**, y el límite no cambió en la PR 13. Incluye el
  `python` del healthcheck, que cada 10 s suma unos 10–14 MiB durante un instante (de ahí muestras sueltas de 141–144
  MiB en reposo). Las páginas de datos de la PR 14 lo llevaron a 1 024 MiB
  ([abajo](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)), y las dos instancias de DuckDB de la PR 15, a 1 536
  ([abajo](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)).
- **`/me` casi no mueve la memoria.** Con 50 clientes, ninguna petición dio 503: el pool de Postgres (5 conexiones y
  10 de desborde) bastó.
- **`/ready` es la ruta cara.** Cada ejecución de la sonda del lakehouse abre una conexión DuckDB nueva (extensiones
  `httpfs` y `delta` y secreto S3), y eso explica la CPU y los hilos (hasta 158). El primer `/ready` tras arrancar
  tarda 328 ms; los siguientes, unos 60–70 ms. Al terminar la carga, la memoria no vuelve a bajar (el asignador se la
  queda), pero tampoco sigue creciendo: 26 180 peticiones en 45 s la dejaron en la misma meseta.
- **El vuelo único funciona en el stack real**: 76 567 llamadas a `/ready` ejecutaron la sonda de Postgres 4 408 veces,
  unas 17 llamadas por ejecución.
- `/ready` es público en el contenedor y no tiene límite propio: en producción, Caddy bloquea `/ready` con 404 en el
  nombre público `api.` (solo se consulta por `docker compose exec` durante el despliegue). En la PR 14, la sonda del
  lakehouse usa la conexión DuckDB compartida y guarda su resultado 2 s: las cifras nuevas, abajo.

### Memoria y rendimiento del acceso a los datos (PR 14)

> **Nota (12-11-2026).** Desde la PR 15 una página trae como mucho 4 000 filas, así que las páginas de 10 000 de este
> apartado ya no se pueden pedir. Estas medidas son de entonces y siguen siendo ciertas como tales, con dos límites que
> no se vieron: el titular sintético tenía 25 000 lecturas (con uno de 100 000, la misma carga pedía 1 044–1 051 MiB) y
> **se midió solo con el contenedor recién creado**, no con uno que ya hubiera trabajado. Lo medido ahora, con dos
> instancias de DuckDB y 1 536 MiB, está en
> [Memoria y límites (PR 15)](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15).

Medido el 11-11-2026 en el mismo portátil y en un proyecto de compose aislado (`streamhouse-verify-pr14`), con los
perfiles `core`, `streaming` y `serving`:

- un backfill de tres horas a 50 ev/s (514 329 registros) más el productor en vivo;
- para las páginas de 10 000 filas, que ningún conductor real alcanza (unas 1 400 lecturas en una sesión de 4 horas),
  una tabla sintética de un millón de lecturas con el esquema de Silver, 25 000 de un mismo titular, en un bucket
  aparte;
- la memoria, del cgroup de `api`: el pico (`memory.peak`, a cero tras reiniciarlo), lo que queda 5 s después y
  `memory.events`.

**Memoria.** La primera verificación (512 MiB) acabó con el kernel matando `api` (`oom-kill`, `anon-rss` de 508 MB)
con 40 clientes × 5 páginas Parquet de 10 000 filas: el semáforo acotaba las consultas, pero la página se escribía
después de soltar el hueco, en hasta 40 hilos. Ahora:

- la página se lee y se escribe dentro del hueco, y sus filas se sueltan antes de devolverlo;
- los hilos son 16 (`request_threads`);
- `api` tiene 1 024 MiB;
- Arrow escribe con jemalloc.

| 40 clientes × 5 páginas de 10 000 filas | Pico | Tras la carga (5 s) |
|---|---:|---:|
| JSON (5,5 MB por página) | 623–658 MiB | 424–460 MiB |
| Parquet (0,7 MB por página) | 647–684 MiB | 499–530 MiB |

- **Ningún OOM** en diez tandas (`memory.events` sin `max` ni `oom_kill`) y ningún `lakehouse_unavailable`: el
  pico queda en el 61–67 % de 1 024 MiB. Recién arrancada, `api` ocupa 88–89 MiB; tras el primer `/ready`, 127; tras
  el primer `/ready` y una primera página pequeña, 229–235.
- **Por número de páginas Parquet a la vez** (32 en total): 1 → 266 MiB, 4 → 364, 8 → 455 y 16 → 609 (en la primera
  verificación: 283, 419, 512 y, en la repetición, el OOM). Con 4 y con 8 a la vez, las 32 dieron 200; también cinco
  a la vez en la primera verificación: cada consulta suelta su hueco en una fracción de segundo, así que la quinta no
  espera 2 s.
- **Por qué jemalloc en Arrow.** Con el pool por defecto, mimalloc, cada hilo guardaba lo que le había costado escribir
  su Parquet: el pico era de 798–813 MiB. Con jemalloc, de 660–685 MiB. Solo vale la variable de entorno
  (`ARROW_DEFAULT_MEMORY_POOL`): `pyarrow.set_memory_pool` no llega al escritor de Parquet (764 y 748 MiB). La app
  escribe al arrancar qué pool usa (`api_arrow_memory_pool`).
- **Lo que no sirvió**:
  - `MALLOC_ARENA_MAX=2`: 786–842 MiB, y con JSON tocó el límite;
  - 2 o 3 consultas a la vez en vez de 4: 783 y 813 MiB;
  - DuckDB solo declaraba 70 MiB (su caché de ficheros); el resto era de Arrow y de los asignadores.
- **La latencia con 40 clientes** es la de esperar un hilo o un hueco: en Parquet, p50 de 0,9–1,3 s; en JSON, que se
  escribe en Python, p50 de 6–7 s, con 1–6 `busy` de 200.

**`/ready`**, con 50 clientes y la tabla de sesiones de las fixtures, como en la PR 13: 30 000 peticiones en 19 s,
**unas 1 570 por segundo**, p50 de 31 ms y p95 de 38 ms, con 81–118 % de CPU y la memoria plana (130–133 MiB). En la
PR 13 eran 557–605 por segundo, con un p95 de 139–147 ms y 480–615 % de CPU. La sonda se ejecuta como mucho cada 2 s,
y cada ejecución tarda 8–14 ms sobre la conexión compartida, frente a 60–70 ms abriendo una nueva.

**Conexiones.** Cada consulta leía cada fichero de su tabla que no podía podar, por una conexión nueva:

- 690 conexiones con 688 ficheros en la partición del día;
- en la primera verificación, tras unas 126 consultas en 14 s, las lecturas del minuto siguiente dieron 503
  `lakehouse_unavailable`: se habían agotado los puertos efímeros;
- ahora la conexión de DuckDB reutiliza las suyas (`httpfs_connection_caching`), y `api` reutiliza los puertos en
  `TIME_WAIT` y tiene de 1024 a 65535;
- 200 consultas a 10 por segundo: antes, 28 `lakehouse_unavailable` y 28 231 sockets en `TIME_WAIT` (todos los
  puertos); ahora, ninguno, con 1 408–2 517 sockets en `TIME_WAIT`. En esas dos tandas, 33 y 73 de las 200
  recibieron 503 `busy`: el semáforo repartiendo la carga, no el almacén (abajo).

**El límite: los ficheros sin compactar de la partición del día.** Una consulta lee todos los ficheros del día que no
puede podar. Medido el 11-11-2026, cuando Silver escribía cuatro ficheros por commit (uno por partición de Spark) y la
partición del día solo se compactaba de noche:

| Ficheros del día (commits) | Conexiones, con caché | Mediana, con caché | Mediana, sin caché |
|---:|---:|---:|---:|
| 688 (173) | 3 | 280 ms | 431 ms |
| 836 (210) | 7 | 371 ms | 721 ms |
| 1 020 (256) | 7 | 516 ms | 855 ms |

- Eran unos **0,7 ms por fichero**, y la partición crecía unos 12 ficheros por minuto con el tráfico del simulador.
- Con 1 020 ficheros, 4 huecos servían unas 8 consultas por segundo: de 200 a 10 por segundo, 73 recibieron `busy`.
  En otra tanda, sobre una partición cuyos ficheros no se contaron, las 200 dieron 200.
- Al final de un día habrían sido unos 17 000 ficheros: extrapolando, varios segundos por consulta.

**Con la compactación horaria y un fichero por partición y commit**, medido el 13-11-2026 en el día simulado
([performance.md](performance.md#la-compactación-horaria-un-día-simulado)): 500 ev/s durante tres horas, una pasada en
los minutos 60, 120 y 180 y, cada 5 minutos, 100 lecturas de `/me/data` y 100 de `/me/sessions` a 10 por segundo con la
clave de un titular:

- **Antes de compactar**, en la primera hora, la partición del día de `silver_meter_values` llegó a 483 ficheros. Las
  pasadas la dejaron en 29 y 26 cinco minutos después (6 tras la tercera, ya sin productor), y entre una y otra volvió
  a subir hasta 433 y 394. La de `charging_sessions` no pasó de 62.
- **Ninguna de las 7 600 lecturas recibió `busy` ni `lakehouse_unavailable`.** En los 10 minutos anteriores a cada
  pasada, el p95 no pasó de 225 ms en `/me/data` ni de 97 ms en `/me/sessions`.
- **El límite ya no son los ficheros.** La mediana de `/me/data` fue de 46–60 ms hasta el minuto 110, con 29 a 483
  ficheros; en el 115 dio un escalón a 91 ms, a la vez que la memoria de `api` saltaba de 434 a 575 MiB, y siguió en
  91–176 ms con 26 a 433. El informe no dice qué cambió. Extrapolada en línea recta, pasaría de 1 s al final del día
  (de 1 a 1,5 s según el tramo; solo orientativo, porque la recta cruza ese escalón:
  [extrapolación](performance.md#extrapolación-a-24-horas)). La de `/me/sessions`, 48–72 ms todo el día.
- Las dos medidas no se comparan cifra a cifra (la API del día ya lleva los cambios de la PR 15), pero con 483
  ficheros la mediana de `/me/data` fue de 50 ms, frente a 280 ms con 688.
- Sin Airflow, o con los DAG en pausa como en local, la partición vuelve a crecer hasta un `make compact`.

**Almacén caído.**

- **Antes**: el 503 tardaba 53–59 s, porque delta-kernel reintenta durante un minuto y no respeta los ajustes de
  httpfs ni una interrupción.
- **Ahora**: la página pregunta antes por httpfs (`http_timeout` de 3 s y 1 reintento), y `api` resuelve nombres
  con un intento de 1 s.
- **Medido**, con el contenedor del almacén parado y 24 lecturas, 6 a la vez:
  - 503 `lakehouse_unavailable` en 2–4 s, con un p95 de 4,0 s en cinco tandas;
  - `/ready` da `timeout` a los 3 s;
  - la sonda no retiene el hueco más allá.
- **Al volver el almacén**, la primera lectura funciona sin reiniciar `api` (200 en 0,1–3,9 s). Tras 5 y 15 minutos
  sin tráfico, o tras reiniciar el almacén, ninguna lectura falla por una conexión que el almacén ya cerró.
- **La pregunta cuesta** unos 1,4 ms (p95 de 1,9 ms) en una página `live` de 1 000 lecturas, que tarda 66 ms (p50).
- **Ventana residual**: un almacén que cae después de la pregunta, o que lista pero no sirve los ficheros, sigue
  costando el minuto de delta-kernel, con el hueco retenido; cuatro así dejan las lecturas en `busy` ese minuto.

**La auditoría bajo carga.** El bloqueo de la cadena se espera 5 s como mucho. Con 40 clientes × 5 páginas de 10 000
filas, en cinco tandas JSON (1 000 peticiones) 2 recibieron 503 `audit_unavailable` (`LockNotAvailable` en el log),
una en cada una de dos tandas, sin datos, como manda auditar antes de responder. En cinco tandas Parquet (otras 1 000),
ninguna.

**Un cliente que no lee retiene memoria acotada.** Un cuerpo ya escrito vive hasta que el cliente lo lee, pero cada
clave mantiene como mucho dos peticiones en vuelo a la vez (`STREAMHOUSE_API_MAX_IN_FLIGHT_PER_KEY`, retenidas hasta que
acaba el envío del cuerpo) y uvicorn corta en 48 las conexiones concurrentes del proceso
(`STREAMHOUSE_API_LIMIT_CONCURRENCY`, con `timeout_keep_alive=5`).

### Memoria y límites de las concesiones y las exportaciones (PR 15)

Medido el 12-11-2026 en el mismo portátil, en un proyecto de compose aislado (`streamhouse-verify-pr15`, perfiles `core`
y `serving`), con tablas sintéticas de Silver en buckets aparte, porque ningún titular del simulador pasa de unos
cientos de lecturas:

- **«tramos»**: 2,5 M de lecturas, con siete titulares de 100 000, 200 000, 250 000, 300 000, 350 000, 400 000 y 500
  000;
- **«mixta»**: 1,3 M, con titulares de 25 000 (el tamaño de la carga de referencia de la PR 14) y de 300 000;
- **la memoria**, del cgroup de `api`: una traza cada 0,2 s de la memoria (`memory.current`), la memoria anónima, el
  swap y los eventos `max`, y el pico (`memory.peak`);
- **una tanda**: 40 clientes × 5 páginas Parquet del tamaño máximo, con 8 claves del mismo titular. «Con exportación»:
  una exportación Parquet de 300 000 filas a la vez.

Los tiempos llevan la carga de otras pruebas que corrían en la misma máquina; la memoria no.

**Qué suma el presupuesto de `api`.**

- El proceso: Python, FastAPI y sus bibliotecas, unos 180 MiB en reposo tras la primera página.
- La instancia de DuckDB de las consultas: su `memory_limit` de 256 MB para los cuatro huecos juntos (lo que lee y
  ordena cada página y la caché de ficheros del almacén).
- La instancia del trabajador de exportaciones: otros 256 MB, con los búferes de sus subidas dentro.
- Los búferes de cada página (sus filas en Arrow y el cuerpo escrito), acotados por el tamaño de página y los huecos.
- Lo que los asignadores aún no han devuelto al sistema: el jemalloc de DuckDB, el de Arrow y las arenas de glibc.

**Las dos causas de lo que no cabía**, medidas al verificar esta PR con 1 024 MiB:

1. **Con más de 5 000 filas pedidas, DuckDB ordena todas las del titular.** La consulta de una página es `… WHERE
   driver_pseudo_id = ? … ORDER BY event_time, event_id LIMIT ? + 1`. Con 10 001 filas pedidas (el máximo de entonces),
   `EXPLAIN ANALYZE` da `ORDER_BY` + `STREAMING_LIMIT` y no un Top-N: la ordenación recibe todas las lecturas del
   titular para devolver 10 001.
   - Lo que DuckDB contaba de esa ordenación crece con el titular: 5, 21–24, 100 y 178 MiB por consulta con 25 000,
     100 000, 300 000 y 500 000 lecturas.
   - Con cuatro a la vez pasa de los 256 MB desde unas 250 000 lecturas: DuckDB intenta derramar a disco, el sistema de
     ficheros del contenedor es de solo lectura (`IOException … Read-only file system` en el log), y la página sale
     como 503 `lakehouse_unavailable`. Fue así en 185 de 200 páginas con 300 000 lecturas, y en 138 y 196 de 200 con
     250 000 y 500 000, con 1,5–1,8 GiB de memoria anónima.
   - Un titular de 100 000 lecturas, sin exportaciones, ya pedía 1 044–1 051 MiB.
2. **Lo que DuckDB no cuenta son páginas que los asignadores no devuelven.** Medido dentro de un proceso con el camino
   de una página de la API (titular de 100 000, cuatro huecos, 16 hilos, 200 páginas de 10 000), el pico de 1 024 MiB se
   repartía así:
   - unos 455 del jemalloc de DuckDB (lo que soltaba y retenía);
   - 147 de las arenas de glibc (96 montones: 8 por CPU);
   - 61 del jemalloc de Arrow;
   - y lo vivo: 233 contados por DuckDB, 52 en uso de glibc y 72 de la base del proceso.

   Aparte, en un proceso con solo la conexión del trabajador de exportaciones (no con el camino de una página): tras una
   exportación de 300 000 filas se quedaba con 296 MiB más mientras DuckDB decía usar 7, y a los 60 s seguían ahí.

**Por qué 4 000 filas por página, y no más.**

- **La regla de DuckDB 1.5.6**: hasta 5 000 filas pedidas usa siempre un Top-N, que guarda solo las de la página; por
  encima, ordena todas si el límite pasa del 0,7 % de las filas que estima.
- **La consulta pide una fila de más** para saber si hay otra página, así que la página más grande que sale siempre con
  Top-N, estime lo que estime, es de 4 999 filas.
- **El máximo por defecto es 4 000.** El ajuste no admite más de 4 999: con más, la API no arranca y el error nombra la
  variable.
- **5 000 no basta**: pide 5 001 y ya es `ORDER_BY`. En la medida de las palancas, las páginas de 5 000 dieron lo mismo
  que las de 10 000 (1 022 frente a 1 039 MiB).
- **Un test vigila el plan**: saca el plan (`EXPLAIN`) de una página del tamaño máximo para cada tipo, vía y cursor, y
  exige `TOP_N`.
- **Con Top-N, una página guarda solo sus filas.** Con páginas de 4 000 y sin exportación (medido con 2 GiB):
  - titular de 100 000: 734 MiB, frente a 1 039 con páginas de 10 000;
  - titular de 500 000: 830 MiB y ningún 503, frente a 1 837 con 196 páginas en 503.
- **Lo que aún crece con el titular** es la caché de ficheros de DuckDB: 35, 84 y 105 MiB tras una página de los
  titulares de 100 000, 250 000 y 500 000. Va dentro del `memory_limit` y se puede desalojar, así que tiene tope.

**Qué hace cada pieza del asignador, que no son lo mismo:**

- **`DUCKDB_JE_MALLOC_CONF=narenas:4`**, en el entorno de `api` (compose).
  - Qué hace: el jemalloc de DuckDB trabaja con cuatro arenas en vez de una por CPU de la máquina, y retiene menos en el
    pico. Con páginas de 10 000 y 2 GiB: 804–858 MiB frente a 1 039–1 067.
  - Quién la lee: solo el jemalloc de DuckDB.
  - Lo que no hace: **no arranca el hilo de purga**. En DuckDB 1.5.6, `background_thread:true` en esa variable deja el
    hilo apagado, como se ve al leer el estado del asignador con el `duckdb_je_mallctl` que exporta la librería.
- **El ajuste de DuckDB `allocator_background_threads`**, que fija la función que monta cada instancia de DuckDB del
  servicio (`store_connections`, que vive en `streamhouse.lakehouse.duck` y monta también la conexión del cuadro de
  mando: aquí, la de las consultas y la del trabajador).
  - Qué hace: arranca el hilo de purga de ese jemalloc, que devuelve al sistema en segundos lo que DuckDB suelta.
  - Medido en el stack: tras una exportación de 300 000 filas, la memoria anónima del proceso pasa de 178 MiB en
    reposo a 242, y a los 10 s se queda en 230: 52 MiB más. Antes del arreglo, en el mismo stack, la misma exportación
    dejaba 129 MiB más (de 257 a 386), que no bajaron en 180 s. Los 296 de arriba son de otra medida, en un proceso
    aparte con solo la conexión del trabajador.
- **Cuándo se apaga el hilo de purga.**
  - El hilo es del proceso, y lo decide la última instancia de DuckDB que se abre o se cierra: una abierta sin el
    ajuste, o cerrar una de las dos mientras la otra sigue abierta, lo apaga para todo el proceso.
  - Hoy ningún camino vivo lo hace: la instancia del trabajador solo se cierra al apagarse la aplicación.
  - Un test lee el estado real del asignador tras abrir las dos instancias, en los dos órdenes; solo vale donde DuckDB
    lleva jemalloc (Linux).

**Lo medido con la configuración definitiva:**

| Caso | Pico de memoria anónima / `memory.peak` | Eventos `max` / swap | Páginas |
|---|---:|---|---|
| **Contenedor ya usado, la medida de referencia** (1 536 MiB): una tanda, una exportación sola, otra tanda, y cuatro tandas, cada una con una exportación a la vez (300 000 en Parquet; 400 000 en CSV, que falla; 350 000 en Parquet, que falla; 350 000 en CSV, la mayor que sale), titular de 500 000; dos repeticiones | 1 145–1 152 / 1 174–1 203 MiB (**76–78 % de 1 536**) | 0 / 0 | 200 de 200 en las 12 tandas |
| Contenedor recién creado (1 536 MiB): titular de 500 000, una tanda con exportación | 768 / 789 MiB (51 %) | 0 / 0 | 200 × 200, p50 de 2,3 s |
| Recién creado (con 1 024 MiB, la demanda no depende del límite mientras no lo alcance): titulares de 500 000, 100 000 y 25 000 (la referencia), una tanda con exportación | 766 / 787, 701 / 724 y 666 / 691 MiB | 0 / 0 | 200 × 200; p50 de 2,0, 1,4 y 1,0 s |
| Recién creado (1 024 MiB): titular de 100 000 en JSON, NDJSON y CSV, con exportación | 613 / 632, 606 / 629 y 629 / 650 MiB | 0 / 0 | 200 × 200; p50 de 2,8–3,0 s |

- **El contenedor ya usado es el peor caso y la medida que vale.** Uno en marcha no vuelve a su reposo:
  - entre tandas se queda en 490–650 MiB: la caché de ficheros de DuckDB, las arenas de glibc y la instancia del
    trabajador;
  - una exportación sube unos 300 MiB al momento;
  - y una tanda lo lleva a 830–890.
- **Lo que deja cada cosa** (memoria anónima, con 1 024 MiB):
  - en reposo, 178 MiB;
  - tras una exportación de 300 000 filas: 242 al momento y 230 a los 10, 30 y 60 s;
  - tras una tanda de páginas: 660 al momento y 462 a los 10, 30 y 60 s.
- **Tras una exportación que se queda sin memoria.** Antes del arreglo del asignador (el 12-11-2026, en la primera
  verificación, con 1 024 MiB), la memoria no volvía a su nivel: una exportación CSV de 400 000 filas que falló por
  memoria dejó el contenedor en 613 MiB (`memory.current`) a los 30 s, frente a 386 antes de pedirla. Con la
  configuración definitiva no se midió por separado: la secuencia del contenedor ya usado (la primera fila de la tabla)
  incluye en cada repetición dos exportaciones que fallan por memoria, y su pico es la medida de referencia; al acabar
  la secuencia entera, el contenedor quedó en 650–652 MiB (`memory.current`). La cifra aislada tras una sola exportación
  fallida no se midió.

**Por qué el límite subió de 1 024 a 1 536 MiB.**

- 1 024 MiB se fijó en la PR 14 para un proceso con una sola instancia de DuckDB; ahora lleva dos.
- Con 1 024, el contenedor ya usado llegó al límite y pasó a swap (125–203 MiB, con 1 146–3 274 eventos `max`); con
  2 GiB, su demanda real fue de 1 211–1 218 MiB. En 1 536 queda en el 79 %; medido en 1 536, en el 76–78 %.

Las alternativas medidas y descartadas:

| Alternativa | Medido | Por qué no |
|---|---|---|
| `MALLOC_ARENA_MAX=2` y seguir en 1 024 MiB | El contenedor ya usado cabe: 864 / 897 MiB (memoria anónima / `memory.peak`), el 88 %, sin eventos ni swap | Por encima del 85 % de margen, y un 18–45 % más de latencia en las páginas |
| El DuckDB del trabajador con 128 MB | 969 / 1 004 MiB (memoria anónima / `memory.peak`) con el contenedor ya usado | Fallan **todas** las exportaciones desde 300 000 filas (el límite cae a entre 100 000 y 200 000 en Parquet) y el pico apenas baja |
| Que el trabajador comparta el presupuesto de las consultas (un hueco del semáforo) | Sin medir | Es código; queda como posibilidad |
| 3 huecos en vez de 4 (páginas de 10 000, 2 GiB) | 948 / 974 MiB sin exportación, 1 085 / 1 110 con ella | Casi no baja |
| 1 hilo de DuckDB en vez de 2 | 1 069 / 1 103 y 1 246 / 1 287 MiB | Peor, y la exportación tarda 6,8 s en vez de 3,7 |
| Purga inmediata (`dirty_decay_ms:0,muzzy_decay_ms:0` en `DUCKDB_JE_MALLOC_CONF`) | 560 / 625 y 609 / 661 MiB con páginas de 10 000 | Un 30 % más de latencia, las exportaciones hasta 3 veces más lentas con páginas de 4 000, y no arregla la ordenación: el titular de 250 000 siguió con 154 de 200 páginas en 503 |

**El límite de filas de una exportación sin derrame (PR 15)**, un tipo por titular:

- **Parquet**: 300 000 filas bien (15,3 MiB); 350 000 fallaban sin `temp_directory`.
- **CSV**: 350 000 bien (105,7 MiB); 400 000 fallaban sin `temp_directory`.
- El límite es por fichero (un tipo), porque cada tipo se escribe aparte: pedir menos tipos no ayuda si uno solo no
  cabe; en CSV caben más filas.
- **Cómo falla**: con el texto que ve el titular (`ExportTooLarge: the export does not fit in the memory of the
  service: ask for it with fewer types, or in CSV`), sin objetos del trabajo en el bucket, sin subidas multiparte a
  medias, sin reiniciar `api`, y la exportación siguiente sale bien.
- **Para comparar**, un conductor que carga a diario genera del orden de 40 000 lecturas al año.
- **Los plazos cortos de red** del trabajador (`http_timeout` de 3 s y un reintento) no hicieron fallar ninguna: la
  mayor entonces, un CSV de 105,7 MiB, unas 22 partes de 5 MiB.

#### El derrame a disco del trabajador de exportaciones

Con `STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY=/var/lib/streamhouse/spill/exports` y
`STREAMHOUSE_API_EXPORT_DUCKDB_MAX_TEMP_DIRECTORY_SIZE=8GB` sobre el volumen `api-spill` (mientras la instancia de las
consultas sigue con `temp_directory = ''`), el DuckDB del trabajador mantiene `memory_limit = '256MB'` y vuelca a disco
los bloques de ordenación que exceden su memoria. Medido el 15-11-2026 en el mismo portátil, en un proyecto aislado
(`streamhouse-measure-spill`) con `memswap_limit: 1536M` (cero swap permitido en el cgroup), muestreo del cgroup v2 y
del directorio de derrame cada 20 ms desde el host (sin `docker exec` durante la medida) y una tabla Delta sintética de
450 000 lecturas desordenadas de `meter_values` de un único titular (135,8 MiB de memoria anónima en reposo tras el
primer `/ready`):

| Formato (450 000 filas) | Estado | Escritura / total | Fichero escrito | Derrame pico en `api-spill` | Anónima pico / `memory.peak` | Eventos `max` / swap / `oom_kill` |
|---|---|---:|---:|---:|---:|---|
| Parquet (zstd) | `succeeded` | 1,06 s / 1,59 s | 35,31 MiB | 39,41 MiB (`0` al terminar) | 523,9 / 576,8 MiB (37,6 % de 1 536) | 0 / 0 / 0 |
| CSV | `succeeded` | 1,52 s / 2,04 s | 135,81 MiB | 29,97 MiB (`0` al terminar) | 556,3 / 590,5 MiB (38,4 % de 1 536) | 0 / 0 / 0 |

Ambas exportaciones —por encima de los techos de 350 000 (Parquet) y 400 000 (CSV) que fallaban sin derrame— terminan
limpias en menos de 2 s de escritura, borran sus ficheros temporales al acabar `COPY` (`0` bytes restantes en
`api-spill`), y dejan el pico del contenedor por debajo del 39 % de los 1 536 MiB sin tocar swap.

**Lo que no se midió:**

- las sesiones y las rutas del tercero con páginas del tamaño máximo (la consulta de sesiones sigue la misma regla de
  Top-N, y un titular tiene cientos de sesiones, no cientos de miles);
- el comportamiento del hilo de purga durante horas y su coste exacto de CPU;
- el umbral de Top-N sobre Silver real. Se midió en tablas sintéticas; la cota de 5 000 no depende de la estimación,
  pero lo que pasa por encima sí;
- el reparto del presupuesto entre el trabajador y las consultas.

**Límites que quedan:**

- **El umbral de Top-N y el asignador son los de DuckDB 1.5.6.** Un test vigila el plan; el estado del hilo de purga,
  otro. **Una subida de versión de DuckDB obliga a repetir estas medidas.**
- **Las exportaciones quedan acotadas por los 8 GB de `api-spill`**
  (`STREAMHOUSE_API_EXPORT_DUCKDB_MAX_TEMP_DIRECTORY_SIZE`), además de los 256 MB de RAM del trabajador: si una
  ordenación supera ese tope en disco, falla igual con `ExportTooLarge`.
- **El contenedor usa swap en local si no se le prohíbe.** `compose.yaml` solo fija `deploy.resources.limits.memory`, y
  Docker concede entonces tanto swap como memoria (`memory.swap.max` = el límite). En `compose.prod.yaml` todos los
  servicios de larga duración llevan `memswap_limit` igual a su límite de memoria (cero swap para contenedores), y las
  tareas de `DockerOperator` fijan también `memswap_limit = mem_limit`.
- **Cuotas por titular, disco compartido entre titulares.** Un titular puede pedir como mucho 10 exportaciones cada 24
  horas (`STREAMHOUSE_API_MAX_EXPORTS_PER_DAY`, además de las 3 abiertas) y crear 20 concesiones cada 24 horas
  (`STREAMHOUSE_API_MAX_GRANTS_PER_DAY`). Muchos titulares distintos exportando la misma semana siguen sumando espacio
  en el bucket de exportaciones durante los 7 días de retención; `streamhouse_api_export_bucket_bytes` y la alerta
  `export_bucket_large` (10 GiB por defecto) avisan antes de llenar el disco.
- **Las listas no paginan.** `GET /me/grants`, `GET /grants` y `GET /me/exports` devuelven todas las filas de una vez,
  y crecen con el tiempo.

## Lo verificado

### Lo verificado en la base (PR 13)

El 11-11-2026, en un proyecto de compose aislado (`streamhouse-verify-pr13`, sin `compose.override.yaml` ni puertos en
el host, con su propia red y sus volúmenes, borrado al terminar), con la imagen construida en esta rama. Las peticiones
salen de contenedores efímeros en la red del proyecto.

| Comprobación | Resultado |
|---|---|
| Arranque | `api-migrate` termina con 0 (`Running upgrade -> 0001`, `API database at revision 0001`) y `api` queda `healthy` a los 26,9 s; 0 reinicios. |
| Rutas públicas | `/health` 200; `/ready` 503 `not_ready` con `postgres` bien (`revision 0001`) y `lakehouse` en rojo (`no Delta table`), `Retry-After: 5`; `/docs` 200 (HTML con los recursos de `cdn.jsdelivr.net`); `/openapi.json` 200. Toda respuesta lleva `X-Request-ID`. |
| `/ready` con datos | Tras subir al bucket la tabla de sesiones de `tests/fixtures/lakehouse`: 200 con `lakehouse: version 2`. |
| Sin clave | `/me` y `/admin/audit` 401 con `WWW-Authenticate: Bearer`; una clave con el último carácter cambiado, el mismo 401. Una ruta inexistente 404 `not_found`; `DELETE /me` 405 `method_not_allowed` con `Allow: GET`. |
| Claves | `keys create --role operator` → solo la clave en stdout y `key 25e0f9dc9a9e0eca: operator, expires never…` en stderr; `/me` 200 con `subject: null`; una clave `third_party` ve su propio sujeto. Un sujeto de titular que no es hexadecimal sale con 2. |
| Roles | `holder` y `third_party` en `/admin/audit` y `POST /admin/audit/verify`: 403 `forbidden`, con su fila `access.denied` (actor, rol, método, plantilla y el `request_id` de la respuesta). `limit=0` → 422 `invalid_request` sin el valor recibido. |
| Límite | 31 peticiones seguidas: 30 × 200 y la 31, 429 con `Retry-After: 1` y `X-RateLimit-Remaining: 0` (57 ms en total). |
| Disparadores | `UPDATE`, `DELETE` y `TRUNCATE` de `audit_log` con `psql` como `streamhouse`: `ERROR: audit_log is append-only`. La sesión, en UTC. |
| `audit verify` | 0 y `audit chain whole` con 5, 55 y 56 filas. Leer `/admin/audit` no añadió filas. |
| Revocar | `keys revoke 283bc7a9304c46a3` → `revoked …`; la clave da 401; `keys list` la marca `revoked`; una fila `key.revoked`. Repetirlo sale con 1, y pegar la clave entera sale con 2 sin repetirla. |
| Límites de la cadena | Como `streamhouse`, con los disparadores desactivados: borrar la última fila deja la cadena «entera» con una fila menos (salida 0); editar la fila 20 da salida 1, `row_hash_mismatch`, `rows: 19` y la cabeza de la fila 19. |
| Logs | Ninguna clave, secreto, `shk_` ni query string en los logs de ningún servicio ([Logs](#logs)). |
| Memoria | [Memoria y rendimiento](#memoria-y-rendimiento). |
| Defecto encontrado | Cada ejecución de la sonda de Postgres escribía dos líneas INFO de Alembic («Context impl PostgresqlImpl.» y «Will assume transactional DDL.»): 8 816 líneas durante la prueba. `current_revision` lee ahora la tabla de versiones sin crear un contexto de migración; con la imagen corregida, cada `/ready` deja solo su línea `api_request`. |

Los arreglos que llegaron después de esta verificación (el plazo del bloqueo de la cadena, `busy` en la verificación,
`HEAD /health` sin hilos, la ruta con barra final, los errores de la CLI y de SQL sin datos) los comprueban los tests
unitarios y los de integración con Postgres real, no el stack de compose. La imagen que construye el CI de integración
genera además el OpenAPI dentro de ella (`api openapi`).

### Lo verificado en el acceso a los datos (PR 14)

El 11-11-2026, en un proyecto de compose aislado (`streamhouse-verify-pr14`), con los perfiles `core`, `streaming` y
`serving`:

- **Datos**: tres horas de historia por backfill (`produce --backfill-from … --backfill-to …`) y el productor en vivo,
  así que hubo datos asentados y en vivo sin tocar `STREAMHOUSE_API_SETTLE_SECONDS`.
- **Dos rondas**: una con la primera versión de la PR (que encontró los tres defectos de abajo) y otra con la final.
- **Las peticiones** salen de contenedores efímeros en la red del proyecto, y el recuento directo, de DuckDB con la
  misma configuración que la API.
- **Los titulares** son seudónimos del simulador, ficticios.

| Comprobación | Resultado |
|---|---|
| `live` con una sesión en curso | La última lectura llega con 14,8–28,3 s de retraso (12 muestras); con la imagen final, 1,5–16,9 s (otras 12, fuera del corte de emisión del simulador). `partial: true` y `complete_until` = `as_of` − 2 h. |
| Recorrer todas las páginas en NDJSON y comparar con DuckDB | Con `settled`, 262 lecturas en 6 páginas, y en la ronda final 393 en 8, iguales a DuckDB con el mismo `as_of`; inicios, finales, recibos y sesiones, también. Un solo `as_of` por recorrido, en orden, sin duplicados y solo filas del titular. Con `live`, iguales salvo en una: DuckDB, consultado justo después, contó 677 lecturas y el recorrido 676 (`partial`: lo reciente puede completarse después). |
| Descargas abiertas con DuckDB | Parquet (zstd, `TIMESTAMP WITH TIME ZONE`), CSV, NDJSON y JSON con las mismas filas (262; 395 en la ronda final); Parquet frente a CSV, `EXCEPT` en los dos sentidos: 0. Todas con `Content-Length` y `no-store`. |
| Errores | 422 para `format=xml`, `format=JSON`, sin `type`, `type=heartbeats`, `limit=10001` (el máximo de entonces; desde la PR 15, 4 001) y `0`, `since` posterior a `until` o sin zona, y `freshness=now`. 406 para un `Accept` imposible. 400 `invalid_cursor` para un cursor alterado, de otro tipo, de otra frescura, de registros en `/me/sessions`, basura o de 600 caracteres. Ninguno deja fila de auditoría. |
| Esquema y roles | El índice con sus cinco `$id`; el esquema en `application/schema+json`; una clave `operator` en `/me/data`, 403. |
| Descargas Parquet de 10 000 filas a la vez | Cinco a la vez: las cinco dieron 200. Con 4 y con 8 a la vez (32 en total), todas 200, con picos de 364 y 455 MiB. Una quinta solo recibe `busy` si ningún hueco se libera en 2 s: con carga sostenida, 1–6 de 200 con 40 clientes JSON. `/ready`, con el semáforo lleno, tardó hasta 2,4 s y siempre dio 200, sin llegar a `busy`. |
| Auditoría | Una fila `data.read` o `sessions.read` por página, con su número exacto de filas; la segunda página de un recorrido lleva el `as_of` del cursor. `audit verify` sale con 0. |
| Conexión compartida | La API lee del almacén real con el secreto y las extensiones de la conexión del pool. |
| Almacén parado y vuelto a arrancar | Ver [Memoria y rendimiento](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14): 503 `lakehouse_unavailable` en 2–4 s y recuperación sin reiniciar `api`. |
| Logs | En unas 34 000 líneas de todos los servicios, ninguna clave, ningún `shk_` ni query string. |
| **Defectos encontrados y arreglados** en la PR 14 | (1) El kernel mataba `api` (512 MiB) con 40 clientes × 5 páginas de 10 000 filas. (2) Cada consulta abría una conexión por fichero, y en un minuto se agotaban los puertos (503 durante un minuto). (3) Con el almacén caído, el 503 tardaba 53–59 s y retenía los huecos. Las cifras de antes y después, en [Memoria y rendimiento](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14). |

### Lo verificado en las concesiones y las exportaciones (PR 15)

El 12-11-2026, en un proyecto de compose aislado (`streamhouse-verify-pr15`, sin `compose.override.yaml` ni puertos en
el host, con su red, sus volúmenes, su fichero de entorno con secretos propios y sus etiquetas de imagen, borrado al
terminar). Tuvo dos fases:

- **La primera**: perfiles `core`, `streaming` y `serving` (y `orchestration` para el DAG), con tres horas de historia
  por backfill (540 996 registros; 397 371 lecturas y 2 628 sesiones en Silver).
- **La segunda**, tras el arreglo de la memoria: `core` y `serving`, con las tablas sintéticas de
  [Memoria y límites](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15).

Las peticiones salen de contenedores efímeros en la red del proyecto; los cambios de fechas, de SQL en la base del
proyecto. Los tiempos llevan la carga de otras pruebas que corrían en la máquina.

| Comprobación | Resultado |
|---|---|
| Concesiones | Creada (201, `no-store`, 30,000 días por defecto); el tercero la ve en `GET /grants` (otra organización, ninguna) y lee páginas solo del titular, con cursor. Un tipo fuera de su alcance y las sesiones sin `sessions`: 403 `out_of_scope`. Otra organización y un id inexistente: 404 con el mismo cuerpo; un id que no es UUID, 422. 91 días o una finalidad con un carácter de control: 422; 90 días menos un minuto: 201. |
| Revocación | 204, y la siguiente lectura del tercero, 404 a los 4 ms (5 ms en la segunda fase); revocarla otra vez, 204; desaparece de `GET /grants` y sale `revoked` en `GET /me/grants`. |
| `data_since` | Con `data_since` de un día, la concesión devuelve exactamente las lecturas de ese día en adelante: 181 de las 587 del titular (comparadas por `event_id`); en la segunda fase, 118 de 207. Un `until` anterior: página vacía. |
| Cursores entre vías | Un cursor del titular en la ruta del tercero, y al revés: 400 `invalid_cursor`. |
| Auditoría del recorrido | `grant.created`, `grant.data.read` con sus cotas (`since`, `until`, `first_*`, `last_*`), `access.denied` con `type` y la concesión, y `grant.revoked`, cada una con el `request_id` de su respuesta. |
| Exportaciones | Tres rondas de Parquet y CSV de los cinco tipos: de 4,8 a 5,5 s desde el 202 hasta `succeeded` (peor caso, 5,46 s). Los 30 ficheros, descargados con sus enlaces firmados: SHA-256 y filas iguales al manifiesto; las filas, iguales a las de DuckDB con el mismo `as_of`. Otro titular pide la exportación: 404. La cuarta abierta: 409 `too_many_exports`. |
| Almacén caído | Con el almacén parado, tres exportaciones siguen `pending` 40 s sin gastar intentos (`export_store_unavailable` en el log, sin el nombre del almacén) y terminan solas a los 30 s de arrancarlo. |
| Barrido | Con una concesión, una exportación vencida y otra abandonada (fechas cambiadas con SQL), `api sweep --json` sale con 0: `grants_expired 1`, `requeued 1`, `exports_expired 1`, `exports_cleaned 1`, `objects_deleted 6`. El directorio de la exportación queda vacío en el bucket (0 objetos, 0 subidas multiparte), la fila `expired` con su borrado anotado, y la abandonada termina en su segundo intento. Un segundo barrido no hace nada dos veces. |
| Ancla | El barrido la escribe y `audit verify` da `anchor of 2026-11-12 holds`. Con las dos últimas filas borradas (con los disparadores desactivados, en esa base): `anchor_mismatch`, salida 1. Un barrido después sale con 1 (`AnchorNotHeld`), el objeto del ancla no cambia (mismo ETag) y `audit verify` sigue en `anchor_mismatch`. El paso de apartar anclas del runbook, con la AWS CLI, funciona tal cual (cambiando solo el endpoint y con las credenciales del almacén). Un objeto que no es un ancla en su clave: `anchor_unreadable`, y el barrido falla con `UnreadableAnchor`. |
| DAG `portability_sweep` | Al despausarlo, Airflow lanzó la ejecución del último intervalo, y además una manual: las dos `success` (5,0 y 2,1 s), con `grant.expired` auditado y el ancla escrita por el contenedor de la tarea. |
| Página del tamaño máximo | `limit=4000`: 200, en `/me/data` y bajo una concesión; `limit=4001`: 422 (`less_than_equal`, `le: 4000`). |
| Memoria y límites | [Memoria y límites (PR 15)](#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15): el contenedor ya usado, al 76–78 % de 1 536 MiB, sin eventos `max` ni swap; las exportaciones, hasta 300 000 filas en Parquet y 350 000 en CSV, y más fallan limpias. |
| Logs | Ni claves, ni secretos, ni enlaces firmados, ni ubicaciones en el log de `api` ([Logs](#logs)); el del almacén sí registra rutas con seudónimos. |
| **Defecto encontrado y arreglado** en la PR 15 | Con 1 024 MiB, el contenedor `api` no cabía con el trabajador: páginas que ordenaban todas las lecturas del titular (503 desde unas 250 000) y asignadores que no devolvían la memoria; un contenedor ya usado llegaba al límite y pasaba a swap. Se arregló con la página de 4 000 filas, el asignador de DuckDB y 1 536 MiB. |

## Runbook

### Una clave filtrada

1. Busca su `key_id`: los 16 hexadecimales que siguen a `shk_`. `keys list` muestra todos.
2. Revócala: `docker compose exec api streamhouse api keys revoke <key_id>`. Desde ese momento da 401, y la revocación
   queda en la auditoría (`key.revoked`).
3. Mira qué hizo. `GET /admin/audit?actor_key_id=<key_id>` da las filas que hizo ella, de la más nueva hacia atrás
   (`before_id` para seguir). Las de su alta y su baja llevan su `key_id` en `details`, no como actor; todo su rastro
   en la cadena, de una vez, con `psql`:
   `docker compose exec postgres psql -U streamhouse -d streamhouse -c "SELECT id, occurred_at, action, outcome, holder, details FROM audit_log WHERE actor_key_id = '<key_id>' OR details->>'key_id' = '<key_id>' ORDER BY id"`.
   Su rastro en el log, en las líneas con su `key_id` (`docker compose logs api | grep <key_id>`).
4. Crea otra para su dueño (`keys create`) y dásela por un canal seguro.

### El pepper perdido o cambiado

Las claves se guardan como HMAC con una subclave de `STREAMHOUSE_API_KEY_PEPPER`. Si el pepper cambia o se pierde,
**todas las claves emitidas dejan de valer** (401), y no hay forma de recuperarlas: solo se guardó su HMAC. Desde la
PR 14, tampoco valdrán los cursores de paginación que ya se hayan dado. La auditoría no usa el pepper y no cambia.

1. Pon un pepper nuevo en `.env` (`openssl rand -hex 24`).
2. Recrea `api`: `COMPOSE_PROFILES=core,serving make up`.
3. `keys list` sigue mostrando las claves antiguas como `active`. Revócalas con `keys revoke`, porque ya no
   autentican nada, y crea claves nuevas para cada dueño.

Guarda una copia del pepper fuera de `.env`: perderlo cuesta todas las claves. No es el pepper del simulador
(`STREAMHOUSE_PRODUCER_PEPPER`, el de los seudónimos).

### La cadena está rota

`audit verify` sale con 1 (`audit chain broken at row N (…)`), o sale con 0 pero con menos filas, o con otra cabeza,
que la copia que guardaste. Trátalo como un incidente:

1. **No toques la tabla**: las filas son la prueba. Haz una copia:
   `docker compose exec -T postgres pg_dump -U streamhouse -d streamhouse -t audit_log > audit_log-$(date -u +%F).sql`.
2. **Mira las roturas.** `breaks` dice cuántas comprobaciones fallan en toda la cadena
   ([qué suma cada manipulación](#verificar-la-cadena)), y la salida describe la primera, en la fila N.
   `row_hash_mismatch` en la fila N: esa fila se editó. `prev_hash_mismatch`: se borró una fila de antes de N (o una
   racha seguida, que cuenta como un solo hueco), o alguien cambió los hashes guardados. Las `rows` filas de antes de
   la primera rotura están intactas. Para ver las de alrededor:
   `docker compose exec postgres psql -U streamhouse -d streamhouse -c "SELECT * FROM audit_log WHERE id BETWEEN N-2 AND N+1"`.
3. **Comprueba los disparadores**:
   `SELECT tgname, tgenabled, tgfoid::regproc FROM pg_trigger WHERE tgrelid = 'audit_log'::regclass AND NOT tgisinternal`
   tiene que dar `audit_log_append_only` y `audit_log_append_only_truncate`, los dos en `O` (activos) y con la función
   `audit_log_append_only`. Si faltan o están en `D`, alguien con el rol `streamhouse` (o el superusuario) los quitó.
   Activos no basta: el dueño también puede reemplazar el cuerpo de la función y dejar los disparadores en su sitio.
   `SELECT prosrc FROM pg_proc WHERE proname = 'audit_log_append_only'` tiene que dar solo
   `RAISE EXCEPTION 'audit_log is append-only';` entre `BEGIN` y `END;`.
4. **Busca quién tenía acceso.** Con `STREAMHOUSE_DB_PASSWORD` o con `POSTGRES_PASSWORD` se pueden quitar los
   disparadores y tocar la tabla.

El servicio sigue funcionando: las filas nuevas se encadenan con la última que haya. Pero `verify` seguirá dando la
fila N como primera rotura, porque no hay orden para «reparar» la cadena: reescribirla es justo lo que la cadena existe
para delatar. Como `verify` recorre la cadena entera y mira las dos comprobaciones de cada fila, una manipulación nueva
en otra fila no queda oculta tras la rotura conocida. Para saber si la hay, anota `breaks`, `first_broken_id` y
`reason` de cada verificación y compáralos con los de la anterior: cualquier cambio es un incidente nuevo. Tres límites:

- una racha de filas borradas seguidas suma 1 aunque fueran varias;
- un recorte del final de la cadena no suma nada: lo delata el ancla (`anchor_mismatch`, abajo), salvo en la cola
  escrita desde la última ([Lo que la cadena no detecta](#lo-que-la-cadena-no-detecta));
- volver a editar una fila que ya falla su hash propio deja el mismo resultado: la rotura de la fila N ya contaba, y
  editarla otra vez no suma nada. Solo lo delata una copia de esa fila guardada al investigar la primera rotura (el
  `pg_dump` del paso 1).

### La verificación no consulta el ancla

`audit verify` termina en `; anchor not consulted`, o `POST /admin/audit/verify` da `anchor_consulted: false`: la
cadena se comprobó sola, sin su ancla, así que un recorte del final no se vería. `ok` y la salida no cambian. Qué mirar:

- **La CLI sin los ajustes del almacén** lo dice en stderr (`the chain is checked without its anchor: …`): faltan
  `STREAMHOUSE_S3_ACCESS_KEY` o `STREAMHOUSE_S3_SECRET_KEY` en `.env`.
- **Si no, la línea `audit_anchor_unavailable`** del log (el de `api`, o la salida de la CLI) da el tipo del error:
  - `EndpointConnectionError`, o un plazo agotado: el almacén no responde (`make ps`, `make logs SERVICE=objectstore`);
  - `NoSuchBucket`: el bucket de calidad no existe. `STREAMHOUSE_S3_QUALITY_BUCKET` tiene que ser el mismo para `api` y
    para el barrido, y estar entre los que crea `objectstore-init` (`STREAMHOUSE_S3_BUCKETS`);
  - `AccessDenied`: la identidad del almacén no puede listar o leer `audit/anchors/` en ese bucket.

`; no anchor yet` es otra cosa: el almacén respondió y no hay ancla. Es lo normal hasta el primer barrido; si sigue así
con el DAG del barrido corriendo cada hora, el barrido no está anclando (su log,
[abajo](#el-barrido-no-escribe-el-ancla)), o el barrido y la API miran buckets distintos que existen los dos.

### El barrido no escribe el ancla

`api sweep` sale con 1 con `audit_anchor` entre los pasos fallidos, y su stderr dice `the sweep did not finish
audit_anchor: the anchor was not written, and if the chain no longer holds the anchor before it, or that anchor cannot
be read, no later sweep will fix it: see the runbook in docs/api.md`. El log dice por qué en `sweep_step_failed` (`step:
audit_anchor`), y el DAG `portability_sweep` queda en rojo cada hora. **Mientras dure no se escribe ningún ancla**, así
que la cola sin anclar crece. Según el error:

- **`AnchorNotHeld`** (`the audit chain does not hold its anchor of <día>: no new anchor is written over it`): la
  cadena no cumple el ancla más reciente, y `audit verify` da `anchor_mismatch`. Tiene tres causas:
  - **Un recorte o una reescritura.** Es la cadena rota del apartado anterior: trátalo como un incidente y **no toques
    las anclas**, que son la prueba de cuántas filas había. Cada barrido seguirá fallando, y es lo esperado: el ancla
    anterior no se sustituye mientras la cadena no la cumpla.
  - **La base se restauró desde una copia.** La cadena restaurada es la de la copia: le faltan las filas escritas
    después, así que es más corta que las anclas de esos días. Aparta a sabiendas las anclas posteriores a la copia
    ([Apartar anclas](#apartar-anclas)).
  - **La base se recreó y no hay copia que restaurar.** Es el caso corriente en local: el volumen de Postgres se borró
    y el bucket conserva las anclas viejas. La cadena nueva no puede cumplir ninguna de ellas: apártalas todas
    ([Apartar anclas](#apartar-anclas)).
- **`UnreadableAnchor`** (`the object of the anchor of <día> holds no anchor`): el objeto del ancla más reciente no es
  un ancla, y `audit verify` da `anchor_unreadable`. Mira quién lo escribió: el barrido solo escribe anclas que se leen.
  Mientras siga ahí, el barrido no escribe otra: guarda constancia y apártalo ([Apartar anclas](#apartar-anclas)).
- **Un error del almacén** (`ClientError`, `EndpointConnectionError`…): no se pudo leer la anterior. El barrido
  siguiente lo vuelve a intentar; si persiste, revisa el bucket de calidad y las credenciales del almacén.

### Apartar anclas

Es el procedimiento común de los casos de arriba que lo piden. Se hace solo a sabiendas, porque las anclas son la prueba
de cuántas filas tenía la cadena.

1. Guarda constancia de por qué las apartas y de cuáles: son el registro de cuántas filas se perdieron.
2. Muévelas, de la más reciente hacia atrás, fuera del prefijo que se lee (a `audit/anchors-set-aside/`), hasta que
   `audit verify` dé `anchor_ok: true` con la más reciente que quede, o no quede ninguna. Usa un nombre de destino que
   no pise otro ya apartado (con la hora, por ejemplo): apartar dos veces el mismo día con el mismo nombre sobrescribe
   la primera copia.

   ```bash
   set -a; . ./.env; set +a        # las claves del almacén, sin imprimirlas
   AWS_ACCESS_KEY_ID=$STREAMHOUSE_S3_ACCESS_KEY AWS_SECRET_ACCESS_KEY=$STREAMHOUSE_S3_SECRET_KEY AWS_DEFAULT_REGION=us-east-1 \
     aws --endpoint-url http://localhost:8333 s3 mv s3://quality/audit/anchors/2026-11-18.json \
     s3://quality/audit/anchors-set-aside/2026-11-18-0930.json
   ```

   `http://localhost:8333` es el puerto que publica `compose.override.yaml`; desde un contenedor de la red del stack, el
   almacén es `http://objectstore:8333`. El paso está comprobado en el stack de verificación de la PR 15 con la AWS CLI
   1.46, con ese segundo endpoint.
3. `audit verify` da la cadena sin ancla (`; no anchor yet`) o con la que queda (`holds`), y el barrido siguiente vuelve
   a escribir la del día sobre la cadena actual.

No borres las apartadas ni escribas un ancla a mano: el barrido es el único que las escribe.

### Una exportación fallida o demasiado grande

`GET /me/exports/{export_id}` da `failed`, y `error` dice por qué (lo mismo que la línea `export_failed` del log, con
su `export_id` y su intento):

- **`ExportTooLarge: …`**: un tipo supera los 256 MB de RAM más el tope de derrame en disco del trabajador
  (`STREAMHOUSE_API_EXPORT_DUCKDB_MAX_TEMP_DIRECTORY_SIZE`, `8GB` en `api-spill`; o los 256 MB solos si se desactivó
  `STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY`, en cuyo caso falla desde unas 350 000 filas en Parquet o 400 000 en
  CSV: [el derrame](#el-derrame-a-disco-del-trabajador-de-exportaciones)). El log dice `OutOfMemoryException`. El
  titular puede pedirla en CSV o sin el tipo que no cabe; un tipo no se puede partir.
- **`the export did not finish in any of its attempts`**: se dio por perdida en su tercer intento, porque cada uno se
  quedó en curso más de 30 minutos ([Un trabajo abandonado](#un-trabajo-abandonado)).
- **Otro error** (`IOException`, `OperationalError`…): el tipo y su primera línea, sin ubicaciones. El almacén que deja
  de responder a mitad de un trabajo lo falla; uno que ya estaba caído no, porque el trabajador no reclama.

El titular pide otra: una fallida no cuenta para el tope de abiertas. El barrido borra sus ficheros pasados 30 minutos.

### La limpieza de ficheros falla

`api sweep` sale con 1 con `file_cleanup` entre los pasos fallidos, y el log tiene una línea `sweep_cleanup_failed` con
el `export_id` (nunca el titular ni el directorio). El borrado no se anota y el barrido siguiente lo repite.

- **Si es el almacén** (caído, o sin permiso de borrar), se resuelve solo cuando vuelve o tiene el permiso.
- **Si los ficheros están fuera del directorio que borra el barrido**, la exportación cuenta como limpieza fallida en
  cada pasada, y el barrido sale con 1 cada hora. Pasa cuando su `object_prefix` es de otro bucket porque cambió
  `STREAMHOUSE_S3_EXPORTS_BUCKET`. No hay comando para ello:
  1. `SELECT id, holder, object_prefix FROM export_jobs WHERE id = '<export_id>'` (con el `psql` de [Una clave
     filtrada](#una-clave-filtrada)).
  2. Borra a mano su directorio, `holders/<titular>/<trabajo>/`, en el bucket donde esté, con la AWS CLI como en
     [Apartar anclas](#apartar-anclas):
     `aws --endpoint-url … s3 rm --recursive s3://<bucket>/holders/<titular>/<trabajo>/`.
  3. Anota el borrado: `UPDATE export_jobs SET files_deleted_at = now() WHERE id = '<export_id>'`.

  Mientras tanto, `GET /me/exports/{export_id}` de las exportaciones terminadas antes del cambio da 500
  `internal_error` hasta que caducan: sus ficheros no están donde la API firmaría los enlaces, y no firma ninguno (la
  traza del log dice `the succeeded export … is not where its files are`).

Una exportación fallida no guarda dónde escribió: lo que un trabajador colgado dejase en un bucket anterior no aparece
en la base, y solo se encuentra listando ese bucket.

### Un trabajo abandonado

Una exportación que se queda `running` tiene dos causas: su trabajador murió (la API se reinició a mitad o la paró el
kernel), o no pudo anotar el final (`export_left_running` en el log: la base o el cerrojo de la cadena no respondieron
en sus reintentos). No hace falta tocar nada:

- el barrido la devuelve a la cola cuando lleva más de 30 minutos sin latido (`coalesce(heartbeat_at, started_at)`,
  `requeued` en su resumen; un trabajador vivo actualiza `heartbeat_at` cada 60 s);
- el trabajador la escribe otra vez, en un directorio de intento nuevo, y en el stack de verificación la terminó en su
  segundo intento;
- en el tercer intento se da por fallida (`export.failed`).

Los ficheros de los intentos anteriores se borran con el directorio entero del trabajo cuando la exportación caduca o
falla. Para verlas:
`SELECT id, attempts, started_at, heartbeat_at FROM export_jobs WHERE status = 'running' ORDER BY started_at`.

### La API no arranca o no está lista

- **`make up` con cualquier perfil dice `required variable STREAMHOUSE_API_KEY_PEPPER is missing a value`**: tu `.env`
  es anterior a la PR 13 ([Variables](#variables)).
- **`api` no arranca porque `api-migrate` falló**: `make logs SERVICE=api-migrate`. Suele ser la base: Postgres no
  está sano o la contraseña de `.env` no es la del volumen.
- **`/ready` da `postgres: revision none, expected <NNNN>`**: la base no está migrada. Ejecuta
  `docker compose up api-migrate` o `make api-migrate`. Con `revision <base>, expected <NNNN>`, la base está por
  detrás del código: lo mismo.
- **`/ready` da `postgres: revision <base> ahead of code <NNNN>`** (en verde): corre una imagen anterior sobre una base
  que migró una más nueva. Es lo esperado tras [volver a una imagen anterior](#volver-a-una-imagen-anterior).
- **`api-migrate` falla con `the API database could not be migrated: UnknownRevision: …`, y `/ready` da `postgres:
  revision … not recognised`**: la base está en una revisión que no tiene ningún código, porque no son cuatro cifras
  o es `0000` (las revisiones van seguidas desde `0001`). Alguien escribió a mano en `alembic_version`, o la base es
  de otra aplicación. No toques nada hasta saber cuál:
  `docker compose exec postgres psql -U streamhouse -d streamhouse -c "SELECT version_num FROM alembic_version"`.
- **`api-migrate` falla con `the API database could not be migrated: CommandError: …`**: es un error del propio
  Alembic con los scripts del paquete, no de la revisión de la base; `/ready` dice lo que vea en la base. La línea
  dice cuál.
- **`/ready` da `lakehouse: no Delta table`**: todavía no hay sesiones en el lakehouse. Es lo normal en un stack nuevo
  sin el perfil `streaming`.
- **503 `database_unavailable`**: la base no respondió en 5 s. Mira `make ps` y `make logs SERVICE=postgres`; la API se
  recupera sola cuando vuelve, porque el pool sustituye las conexiones muertas. La línea `api_database_unavailable`
  del log dice la causa (`cause`, `sqlstate`).
- **503 `audit_unavailable` con `cause: LockNotAvailable`** en la línea `audit_append_failed` (una lectura o una
  entrega de enlaces) o `audited_change_failed` (crear o revocar una concesión, pedir una exportación), o `keys
  create|revoke` dicen `the audit chain is busy, try again in a moment`: otra transacción retiene
  el bloqueo de la cadena más de 5 s. Un `POST /me/exports` espera además, antes, el cerrojo de las peticiones de su
  titular (`pg_advisory_xact_lock(7244, <clave del titular>)`), y un `POST /me/grants`, el suyo (`7245`), con el mismo
  plazo: hasta 10 s en total. Para ver quién retiene uno u otro:
  `SELECT a.pid, a.state, a.xact_start, a.query, l.classid, l.objid FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory' AND l.granted AND ((l.objsubid = 1 AND l.classid = 0 AND l.objid = 7243) OR (l.objsubid = 2 AND l.classid IN (7244, 7245)))`.
  Si no termina sola, `SELECT pg_terminate_backend(<pid>)` cierra su sesión y revierte su transacción (cancelar solo la
  consulta no basta: el bloqueo dura hasta que acaba la transacción). Las peticiones vuelven a auditarse en cuanto se
  suelta.
  Un 503 suelto así con mucha carga de páginas JSON grandes es esperable ([La auditoría bajo
  carga](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)): el cliente repite tras `Retry-After`.

### 429 `too_many_in_flight`

La clave ya tiene en vuelo el máximo de peticiones simultáneas (`STREAMHOUSE_API_MAX_IN_FLIGHT_PER_KEY`, 2 por defecto)
y la respuesta lleva `Retry-After: 1`. El hueco no se suelta al devolver las cabeceras, sino cuando termina de enviarse
todo el cuerpo (o falla la ruta):

- **Cliente legítimo en paralelo o que lee despacio**: serializa sus descargas o consume los cuerpos enteros antes de
  lanzar más peticiones con la misma clave, y reintenta pasado `Retry-After`. Otras claves no comparten sus huecos.
- **Peticiones enganchadas en la base o el almacén**: en Postgres ninguna sentencia pasa de 15 s (`statement_timeout`);
  en el almacén, revisa si responde lento (`make logs SERVICE=api` y `SERVICE=objectstore`), porque una consulta a
  DuckDB retiene tanto el hueco de la clave como uno de los cuatro del semáforo.

### 409 `export_quota_exceeded` y `grant_quota_exceeded`

`POST /me/exports` devuelve 409 `export_quota_exceeded` cuando el titular ya pidió 10 exportaciones en las últimas 24
horas (`STREAMHOUSE_API_MAX_EXPORTS_PER_DAY`), y `POST /me/grants` devuelve 409 `grant_quota_exceeded` cuando ya creó 20
concesiones en las últimas 24 horas (`STREAMHOUSE_API_MAX_GRANTS_PER_DAY`). Cuentan todas las filas de ese titular con
`created_at > ahora − 24 h`, incluidas las exportaciones fallidas o caducadas y las concesiones revocadas o caducadas;
la respuesta incluye `Retry-After` con los segundos que faltan para que salga de la ventana la más antigua:

- **Cliente en bucle tras un fallo**: si las exportaciones fallan seguidas (`GET /me/exports` las muestra `failed`),
  corrige antes la causa ([Una exportación fallida o demasiado grande](#una-exportación-fallida-o-demasiado-grande)) en
  vez de reintentar hasta agotar la cuota del día.
- **Ver cuándo vence la ventana de un titular**:
  `docker compose exec postgres psql -U streamhouse -d streamhouse -c "SELECT id, status, created_at FROM export_jobs WHERE holder = '<driver_pseudo_id>' AND created_at > now() - interval '24 hours' ORDER BY created_at"`.
  (Para concesiones, la misma consulta sobre `grants`.) No borres filas para «vaciar» la cuota: las filas ya quedaron
  encadenadas en `audit_log`.

### Volver a una imagen anterior

Cada cambio de esquema solo añade: tablas, columnas que admiten nulos o tienen valor por defecto, índices. Por eso el
código de una revisión funciona sobre una base que va una revisión por delante, y volver a la versión anterior de la
API no exige bajar la base. Las revisiones son cuatro cifras y se comparan como números.

**Vale desde la revisión `0002` (el código actual está en la `0003`).** La imagen de la PR 14, la de la `0001`, no
tiene esta política: sobre una base en `0002` o `0003`, su `/ready` da `revision …, expected 0001` (en rojo) y su
`api migrate` falla, porque Alembic no conoce esa revisión. Volver a la imagen de la PR 14 no está cubierto. Volver de
una imagen en la `0003` (`heartbeat_at` nula y privilegios de `streamhouse_app`) a una en la `0002` sí lo está:

1. **Despliega la imagen anterior.** En local: `make docker-build` desde el commit de la versión anterior y
   `COMPOSE_PROFILES=core,serving make up` (en producción, `gh workflow run release.yml --ref v<anterior>` o
   `deploy.sh rollback`; [release.md](release.md)).
2. **`api-migrate` ve la base por delante, no la toca y termina con 0.** Escribe en stderr una línea como
   `the API database is at revision 0003, later than this code's 0002: left as it is`, y `api` arranca.
3. **`/ready` da la base por buena**, con un detalle como `revision 0003 ahead of code 0002`. Las tablas y columnas
   nuevas siguen ahí, y el código anterior no las usa. Al volver a la imagen nueva, las encuentra como las dejó.

No hay bajada de revisión: nada se borra, tampoco lo que añadió la revisión más nueva. La compatibilidad solo se
garantiza con una revisión de diferencia. Una imagen dos revisiones por detrás también arrancaría, porque el código
no cuenta cuántas lleva de ventaja la base, pero nadie ha comprobado que funcione.

### Las lecturas de datos fallan o tardan

- **503 `busy` en `/me/data`, `/me/sessions` o las rutas del tercero** (`/grants/{grant_id}/data` y `/sessions`): los
  4 huecos de DuckDB siguieron ocupados 2 s. Con poca carga y muchos `busy`, mira cuánto tarda una página. Una causa
  habitual son los ficheros sin compactar de la partición del día
  ([el límite](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)). Los junta la
  [compactación horaria](streaming.md#compactación-horaria), en Airflow a los :40 de cada hora, en las tablas de
  Silver y en `charging_sessions`, también su partición de hoy y la de `start_date` nulo, que el `OPTIMIZE` nocturno
  no toca: vale para `/me/data` y para `/me/sessions`. Sin Airflow, o con sus DAG en pausa, lánzala con
  `make compact` y mira en su resultado cuántos ficheros quitó cada tabla (`files_removed`). Si la partición ya estaba
  compactada y siguen los `busy`, la causa no son los ficheros: mira cuántas consultas llegan a la vez y cuánto tarda
  cada página.
- **503 `lakehouse_unavailable`**: la línea `api_lakehouse_unavailable` dice el tipo del error.
  - `Could not resolve hostname` o `Could not connect`: el almacén no responde (`make ps`, `make logs
    SERVICE=objectstore`). La API se recupera sola cuando vuelve: no hace falta reiniciarla.
  - Un error de Delta con la tabla: aún no existe (stack nuevo sin el perfil `streaming`) o le faltan ficheros.
- **Todo `busy` durante un minuto con el almacén caído a ratos**: es la ventana residual del almacén caído. Las páginas
  que ya habían preguntado retienen su hueco el minuto de reintentos de delta-kernel. Pasa sola.
- **La memoria de `api` sube más de lo medido**: mira `api_arrow_memory_pool` al arrancar (`make logs SERVICE=api`).
  Si no dice `jemalloc`, el pyarrow de la imagen no lo trae, y Arrow ha vuelto a mimalloc.
