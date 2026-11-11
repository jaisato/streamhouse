# API de portabilidad

La API de portabilidad (EU Data Act y Art. 20 del RGPD;
[especificación](design/2026-11-02-streamhouse-design.md#7-servicio)) da a cada titular sus datos y, con su permiso,
se los da a un tercero. Tiene dos entregas:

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

Las concesiones y las exportaciones llegan en la PR 15. Por qué está montada así, con sus alternativas: el
[ADR-0011](adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md) (la base) y el
[ADR-0012](adr/0012-acceso-del-titular-fuentes-frescura-y-formatos.md) (el acceso). Qué artículo cubre cada operación:
[data-act-compliance.md](data-act-compliance.md).

El contrato completo está en [openapi.json](openapi.json), que genera `make openapi`. Cada operación tiene un
`operationId` propio y estable, que no depende del nombre de la función que la sirve y es el que heredan los clientes
generados: `get_health`, `get_ready`, `get_me`, `list_audit_entries`, `verify_audit_chain`, `list_my_records`,
`list_my_sessions` y `get_record_schema`. `HEAD /health` no es una operación aparte: es `GET /health` sin cuerpo. Las
descripciones del documento están en castellano y toda respuesta documenta su `X-Request-ID`.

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
| `api` | `streamhouse api serve`: FastAPI en un único proceso de uvicorn, en el puerto 8000 (en local, `127.0.0.1:8000`, `compose.override.yaml`). Arranca cuando `api-migrate` y `objectstore-init` han terminado bien. Su healthcheck pide `/health`. De solo lectura salvo `/tmp`. Lleva además `ARROW_DEFAULT_MEMORY_POOL=jemalloc`, sus `sysctls` de red y un intento de 1 s para resolver nombres ([por qué](#memoria-y-rendimiento)). | 1 024 MiB (512 en la PR 13) |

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
  la `0002`) va en una función propia de cada revisión, en `streamhouse.api.migrate` (`postgres_ddl_<NNNN>`), que no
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
| `STREAMHOUSE_API_BIND_HOST`, `STREAMHOUSE_API_PORT` | `127.0.0.1` y 8000; en compose, `0.0.0.0` | Dónde escucha uvicorn. Dentro del contenedor, en todas sus interfaces; el host solo lo ve en `127.0.0.1`. |
| `STREAMHOUSE_API_PUBLIC_S3_ENDPOINT` | opcional; en compose, `http://localhost:8333` | La dirección del almacén que verá el cliente en los enlaces de descarga. La usan las exportaciones de la PR 15. |
| `STREAMHOUSE_API_RATE_LIMIT_PER_MINUTE`, `STREAMHOUSE_API_RATE_LIMIT_BURST` | 120 y 30 | El [límite de peticiones](#límite-de-peticiones). Compose no las pasa al contenedor: allí valen siempre los valores por defecto. |
| `STREAMHOUSE_API_DUCKDB_MEMORY_LIMIT`, `STREAMHOUSE_API_DUCKDB_THREADS` | `256MB` y 2 | La conexión DuckDB de las consultas y la sonda del lakehouse; los hilos valen también para la del trabajador de exportaciones. |
| `STREAMHOUSE_API_MAX_CONCURRENT_QUERIES` | 4 | Los huecos del semáforo: las páginas que se leen y se escriben a la vez ([Los datos del titular](#los-datos-del-titular)). |
| `STREAMHOUSE_API_REQUEST_THREADS` | 16 (de 4 a 64) | Los hilos en los que corren las rutas síncronas; los de anyio eran 40. |
| `STREAMHOUSE_API_DEFAULT_PAGE_SIZE`, `STREAMHOUSE_API_MAX_PAGE_SIZE` | 1 000 y 10 000 | El tamaño de una página sin `limit` y el máximo de `limit`. |
| `STREAMHOUSE_API_SETTLE_SECONDS` | 7 200 | El tiempo de asentamiento de `settled` (la marca de agua de 1 hora más el backfill horario). |
| `STREAMHOUSE_API_EXPORT_WORKER_ENABLED` | `true` | Si el proceso corre el hilo que escribe las exportaciones. |
| `STREAMHOUSE_API_EXPORT_POLL_SECONDS` | 5 (más de 0) | Cada cuánto busca el hilo una exportación nueva mientras no hay ninguna. |
| `STREAMHOUSE_API_EXPORT_DUCKDB_MEMORY_LIMIT` | `256MB` | La conexión DuckDB propia del hilo de exportaciones, que no derrama a disco. |
| `STREAMHOUSE_API_MAX_OPEN_EXPORTS`, `STREAMHOUSE_API_EXPORT_RETENTION_DAYS` | 3 y 7 (al menos 1) | Las exportaciones pendientes o en curso que puede tener un titular, y los días que se guarda una exportación terminada. |

Compose solo pasa al contenedor `STREAMHOUSE_API_BIND_HOST`, el pepper y el endpoint público: los demás
`STREAMHOUSE_API_*` valen siempre su valor por defecto. Un valor fuera de su rango detiene el arranque con un error que
nombra la variable, en vez de fallar cada petición. Compose
fija además la base (`postgres`), el almacén (`http://objectstore:8333` con las claves de `.env`), los buckets y
`STREAMHOUSE_STREAMING_BUCKET`, porque Silver y los agregados viven en el bucket de streaming. Los ajustes de las
exportaciones son de la PR 15.

**Un `.env` anterior a la PR 13 no tiene `STREAMHOUSE_API_KEY_PEPPER`, y entonces no arranca ningún perfil**, no solo
`serving`: compose interpola todos los servicios de `compose.yaml` y se para con
`required variable STREAMHOUSE_API_KEY_PEPPER is missing a value`. Añádela con
`printf '\nSTREAMHOUSE_API_KEY_PEPPER=%s\n' "$(openssl rand -hex 24)" >> .env`.

## Las rutas

| Ruta | Clave | Qué devuelve |
|---|---|---|
| `GET /health`, `HEAD /health` | no | `{"status": "ok", "version": …}` (con `HEAD`, solo el 200). No pregunta nada a la base ni al almacén y no ocupa un hilo del pool de las rutas síncronas: responde aunque `/ready` y las rutas de datos los tengan todos esperando. |
| `GET /ready` | no | 200 `{"status": "ready", "checks": {"postgres": …, "lakehouse": …}}` si todas las sondas pasan en 3 s, o 503 `not_ready` con las mismas comprobaciones en `detail.checks`. |
| `GET /docs`, `GET /openapi.json` | no | El Swagger UI de FastAPI y el documento OpenAPI. Swagger UI carga sus recursos de `cdn.jsdelivr.net` y el favicon de `fastapi.tiangolo.com` (los dos cuentan para una CSP): sin Internet, la página sale en blanco, pero `/openapi.json` funciona. |
| `GET /me` | cualquier rol | `{"key_id", "role", "subject", "rate_limit": {"per_minute", "burst"}}`: cada clave ve su propio sujeto, nunca el de otra. |
| `GET /me/data?type=…` | `holder` | Una página de los registros del titular de un tipo ([Los datos del titular](#los-datos-del-titular)). |
| `GET /me/sessions` | `holder` | Una página de las sesiones de carga del titular. |
| `GET /me/data/schema[?type=…]` | cualquier rol | El JSON Schema de un tipo o de las sesiones; sin `type`, la lista de los tipos con su `$id`. No se audita. |
| `GET /admin/audit?limit=N` | `operator` | Las `N` filas más nuevas de la auditoría (1 a 500; 100 por defecto), con los hashes en hexadecimal. `actor_key_id`, `holder` y `action` dejan las filas iguales a cada uno que se dé, todos a la vez, y `before_id` (el `id` de la última fila de una página) da la página siguiente hacia atrás. |
| `POST /admin/audit/verify` | `operator` | El resultado de recorrer la cadena entera ([Verificar la cadena](#verificar-la-cadena)), en lotes de 1 000 filas y una verificación a la vez: otra pedida mientras tanto recibe 503 `busy`. |

`/health`, `/ready`, `/docs` y `/openapi.json` no piden clave y no gastan límite. Una ruta con barra final (`/me/`) no
se redirige a la que no la tiene: es un 404 `not_found` como cualquier ruta desconocida. Una redirección llegaría antes
de autenticar, sin el cuerpo de error de la API y, detrás de un proxy mal configurado, mandaría al cliente a repetir su
clave por HTTP.

**Riesgo conocido de `/docs`**: el Swagger UI que sirve FastAPI es `swagger-ui-dist@5`, sin versión exacta ni SRI, y se
carga en el mismo origen donde se pega la clave para probar las rutas. Un CDN comprometido o una versión nueva
maliciosa tendrían esa clave a su alcance. Se decide con el proxy de producción (PR 18): servir los recursos desde la
imagen con versión fija, o apagar `/docs` fuera de local.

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
| `holder` | su `driver_pseudo_id`: 64 hexadecimales en minúscula | El titular: lee sus propios datos (`/me/data`, `/me/sessions`). |
| `third_party` | el identificador de la organización: `^[a-z0-9][a-z0-9-]{2,62}$` | Un tercero: leerá los datos de un titular con su concesión (PR 15). |
| `operator` | ninguno | El personal que opera el servicio: `/admin/*`. |

Cualquier rol puede usar `/me` y `/me/data/schema`; solo `holder`, `/me/data` y `/me/sessions`; solo `operator`,
`/admin/*`. Las claves se gestionan desde la CLI, dentro del contenedor:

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
  (`keys list`, `keys revoke`).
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
| `limit` | de 1 a 10 000; 1 000 por defecto | Cuántos registros, como mucho. |
| `cursor` | el de la página anterior | Para seguir; sin él, la primera página. |
| `since`, `until` | horas con zona | `[since, until)` sobre `event_time`, o sobre `started_at` en las sesiones. `since` posterior a `until` es 422. Con cualquiera de los dos, una sesión sin inicio queda fuera; sin ellos, sale al final. |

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
- Las sesiones sin inicio (el recibo llegó antes) salen siempre, al final y con cualquier corte, salvo con `since` o
  `until`. Cuando reciben su inicio pasan a su sitio en el orden: si ese sitio queda en el cursor o detrás de él (en
  lo ya leído), o si el inicio es posterior al `as_of`, la sesión no sale en ese recorrido. Lo segundo es lo habitual
  en `settled`: el inicio llega casi en tiempo real, después del corte (ahora − 2 h), así que una sesión que salía sin
  inicio deja de salir en las páginas `settled` y vuelve, ya en su sitio, cuando el corte alcanza su inicio.
- **Un cliente que sincroniza** vuelve a leer las sesiones con `is_complete` falso: en el recorrido siguiente, con un
  `since` que no pase del inicio de la más antigua de ellas o, si alguna no tenía inicio, sin `since` (puede recibir
  cualquier inicio). Con `is_complete` verdadero ya llegaron los tres eventos, y lo que ya tiene valor no cambia: solo
  `updated_at`, si llega un evento repetido o tardío.

### Paginación

El orden es `(event_time, event_id)`, y en las sesiones `(started_at, session_id)`, con las sesiones sin inicio al
final. Cada página da el cursor de la siguiente: `next_cursor` en JSON (`null` en la última), `X-Next-Cursor` en los
demás formatos (ausente en la última).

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

La API tiene una conexión DuckDB por proceso, con un semáforo de 4 huecos (`max_concurrent_queries`):

1. La petición espera un hueco 2 s como mucho; si no lo hay, 503 `busy` con `Retry-After: 2`, nunca una cola.
2. En su hueco: pregunta al almacén si responde (un listado del log de la tabla por httpfs, unos 1,4 ms), lee la
   página y escribe el cuerpo. Las filas se sueltan antes de devolver el hueco.
3. Sin el hueco: audita la página con su número exacto de filas y envía el cuerpo.

Antes del semáforo están los hilos de las rutas síncronas (`request_threads`, 16). Con más peticiones simultáneas que
hilos, las de más esperan a un hilo libre antes de llegar al semáforo: es latencia, no `busy`. Con 40 clientes
pidiendo páginas JSON de 10 000 filas, la mediana fue de 6–7 s y apenas hubo `busy` (1–6 de 200).

### El esquema

`GET /me/data/schema?type=<tipo>` da el JSON Schema (Draft 2020-12) de un registro de ese tipo, y con `type=sessions`
el de una sesión: cada columna, su tipo, su patrón y si admite nulos, todas obligatorias y ninguna de más. Su `$id`
(`https://streamhouse.jasato.com/schemas/export/<tipo>.v1.json`) cambia con la versión. Sin `type`, la lista de los
tipos con su `$id`. Cada registro lleva además su `schema_version`.

## Errores

Todo error es JSON `{"error": "<código>", "detail": …}`, y toda respuesta lleva `X-Request-ID`: el del cliente si
casa entero con `^[A-Za-z0-9-]{8,64}$` y, si no, un UUIDv7 nuevo. Los códigos son contrato público: un cliente puede
decidir según ellos.

| Código | Estado | Cuándo | Cabeceras |
|---|---|---|---|
| `invalid_cursor` | 400 | El cursor no es uno que la API haya dado para esta misma consulta: de otro tipo, frescura o vía (las rutas del titular u otra concesión), alterado, mal formado o de más de 512 caracteres. El texto nunca cita el cursor. | |
| `unauthorized` | 401 | Sin cabecera, otro esquema o una clave mal formada, desconocida, revocada o caducada. La respuesta es idéntica en todos los casos. Un 401 no se audita: solo queda la línea del log. | `WWW-Authenticate: Bearer` |
| `forbidden` | 403 | El rol de la clave no puede usar la ruta. Antes de responder se audita `access.denied`, con el método, la plantilla de la ruta, los roles que pide y el `request_id`. | |
| `not_acceptable` | 406 | Ningún formato cabe en la cabecera `Accept`. `detail.available` da cada formato con su tipo de medio. | |
| `invalid_request` | 422 | Un parámetro no vale (también un `format` desconocido, un `limit` fuera de rango o un `since` posterior a `until`). `detail` es la lista de problemas de Pydantic sin los valores recibidos. | |
| `not_found` | 404 | Ninguna ruta casa, tampoco con una barra final de más (`/me/`): no hay redirecciones. | |
| `method_not_allowed` | 405 | La ruta existe con otro método. | `Allow` |
| `rate_limited` | 429 | La clave gastó su límite. | `Retry-After` (segundos enteros, al menos 1), `X-RateLimit-Remaining: 0` |
| `audit_unavailable` | 503 | No se pudo escribir la fila de auditoría de un acceso, así que el acceso no se hace: la base no responde, otra transacción retiene el bloqueo de la cadena más de 5 s o la cadena rechaza la fila. | `Retry-After: 5` |
| `database_unavailable` | 503 | La base no responde en cualquier paso, también al autenticar: no conecta en 5 s (`connect_timeout`) o el pool no da una conexión en 5 s (`pool_timeout`). | `Retry-After: 5` |
| `busy` | 503 | `POST /admin/audit/verify` mientras corre otra verificación: va una a la vez. En `/me/data` y `/me/sessions`, ningún hueco del semáforo de DuckDB se liberó en 2 s. | `Retry-After: 5` (verificación) o `Retry-After: 2` (datos) |
| `lakehouse_unavailable` | 503 | El almacén no respondió, o la tabla que hay que leer aún no existe. Nunca es una página vacía: no dice que el titular no tenga datos. No se audita. | `Retry-After: 5` |
| `not_ready` | 503 | Lo devuelve `/ready` cuando falla una sonda; `detail.checks` dice cuál. | `Retry-After: 5` |
| `internal_error` | 500 | Cualquier otro error. `detail` es solo `{"request_id": …}`: el texto del error va al log, nunca al cliente. | `X-Request-ID` |

## Límite de peticiones

Cada clave tiene un cubo de fichas en memoria: caben 30 peticiones seguidas (la ráfaga) y se recupera a 120 por
minuto, una cada 0,5 s. Solo gasta una clave que ya se autenticó, así que un desconocido no puede crear cubos. Un cubo
lleno que lleva 10 minutos sin usarse se olvida: la memoria no acumula las claves que ya no preguntan.

- **Medido**: 31 peticiones seguidas a `/me` con la misma clave tardaron 57 ms. Las 30 primeras dieron 200 y la 31, 429
  con `Retry-After: 1` y `X-RateLimit-Remaining: 0`.
- **Vive en el proceso.** Vale porque hay un único proceso de uvicorn
  ([ADR-0011](adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md)). Reiniciar `api` llena todos los cubos. Con más
  de un proceso o réplica, cada uno tendría su cubo y una clave podría gastar la suma: entonces hace falta un contador
  compartido.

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
  desborde, el valor de SQLAlchemy) y los plazos de 5 s de la tabla de errores.

Qué se audita hoy (PR 13 y PR 14):

| Acción | Cuándo | Detalles |
|---|---|---|
| `key.created`, `key.revoked` | Crear o revocar una clave (CLI). `holder` es el sujeto si la clave es de un titular; el actor, nulo, porque la CLI no tiene identidad. | `key_id`, `role` y, si es de un tercero, `subject` (la organización) |
| `access.denied` | Un 403. | `method`, `path` (la plantilla), `required_roles` |
| `data.read`, `sessions.read` | Una página de `/me/data` o `/me/sessions` (PR 14), antes de enviarla. `holder` es el titular de la clave. | `type`, `format`, `freshness`, `rows` (el número exacto de filas de la página), `as_of`, `since` y `until` (las cotas efectivas, en UTC, o nulas) y la clave de la primera y la última fila: `first_instant`, `first_id`, `last_instant` y `last_id` (`event_time` y `event_id`, o `started_at` y `session_id`; nulas si la página va vacía) |

Las otras acciones del registro (`grant.*`, incluida `grant.data.read`, y `export.*`) las escribe la PR 15. No se
auditan un 401 (queda en el log), un error de parámetros o de cursor (no se lee nada), un 503 del lakehouse, `/me`,
`/me/data/schema` ni la lectura de `/admin/audit` por un operador: esa lectura queda en el log de peticiones con su
`key_id`, no en la cadena. Si un operador tiene que dejar rastro en la cadena al mirar
seudónimos, la salida es una acción `audit.read`.

### Verificar la cadena

```bash
docker compose exec api streamhouse api audit verify          # o make api-audit-verify desde el host
# audit chain whole: 56 rows, head 25049355022904581e4f7a570dd041e8b260e8e9da877a7775e18e154b40341f; no anchor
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
| Editar el `row_hash` guardado de una fila | 2: su hash propio y el enlace de la siguiente |
| Editar el `prev_hash` guardado de una fila | 2: su enlace y su hash propio |
| Borrar una fila del medio | 1: el enlace de la siguiente |
| Borrar una racha de filas seguidas | 1: un solo hueco, sin forma de saber cuántas eran |
| Borrar una fila y editar el contenido de la siguiente | 2 |
| Borrar las últimas filas | 0: no se ve desde dentro de la cadena ([Lo que la cadena no detecta](#lo-que-la-cadena-no-detecta)) |

`breaks` no es un número de filas tocadas: dos manipulaciones distintas pueden sumar lo mismo. Sirve para comparar con
la verificación anterior.

```text
audit chain broken at row 20 (row_hash_mismatch), 2 breaks in all: 19 rows whole before it, head b65f0102…458d; no anchor
{"anchor_date": null, "anchor_ok": null, "breaks": 2, "first_broken_id": 20, "head_hash": "b65f0102…458d", "ok": false, "reason": "row_hash_mismatch", "rows": 19}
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
dos campos:

- `anchor_date`: el día del ancla con la que se comparó, o `null` si no hay ninguna;
- `anchor_ok`: si la cadena cuadra con ella, o `null` sin ancla.

`ok` exige además que `anchor_ok` no sea `false`, y `audit verify` sale entonces con 1. Con la cadena entera y un ancla
que no cuadra, `reason` es `anchor_mismatch` y `first_broken_id` es `null`. Si el objeto del ancla más reciente no es
un ancla (otra forma, un objeto ajeno, o la fecha de dentro no es la de su clave), `anchor_ok` es `false` y `reason`,
`anchor_unreadable`: un ancla que no se entiende no apaga la comprobación. Si la cadena ya tiene roturas, `reason` y
`first_broken_id` siguen describiendo la primera, y `anchor_ok` dice además si falla el ancla. Sin ninguna ancla, o
con el almacén sin responder, no falla nada: la verificación es la de la cadena sola, y el error del almacén va al log
(`audit_anchor_unavailable`, sin el bucket ni la dirección del almacén). Las anclas tienen su propio cliente, que espera
2 s a conectar y 5 s cada respuesta y no reintenta: un almacén colgado cuesta a la verificación unos segundos (14 como
mucho, entre listar y leer), no minutos con su turno tomado. La CLI la lee con los ajustes del almacén
(`STREAMHOUSE_S3_*`), nunca con el pepper; sin esos ajustes verifica la cadena sola y lo dice en stderr.

```text
audit chain whole: 58 rows, head 9c1e…77b0; anchor of 2026-11-18 holds
audit chain whole but not as its anchor of 2026-11-18 says (anchor_mismatch): 55 rows, head 4a0d…e512
audit chain whole but its anchor of 2026-11-18 cannot be read (anchor_unreadable): 58 rows, head 9c1e…77b0
```

**Las anclas solo avanzan.** Antes de escribir una, el barrido lee la más reciente (sin tolerar errores) y comprueba
que la cadena actual la cumple, igual que `verify`. Si no la cumple, no escribe nada: el paso del ancla falla
(`AnchorNotHeld`), el barrido sale con 1 y el ancla anterior se queda como estaba, así que `audit verify` sigue dando
`anchor_mismatch`. Tampoco escribe si no puede leer la anterior (el almacén falla) o si lo que hay en su clave no es un
ancla: sin comprobar la de antes no pone otra encima. Así, el barrido de cada hora es además un detector de recortes,
y uno que ya se vio no se da por bueno a la hora siguiente ([El barrido no escribe el ancla](#el-barrido-no-escribe-el-ancla)).

Lo que el ancla no ve: el recorte hecho por quien también puede reescribirla (quien escribe en el bucket de calidad),
y el de las filas escritas desde la última, que no cubre ninguna: entre dos anclas hay hasta una hora de cola sin
anclar, el intervalo del barrido.

### Lo que la cadena no detecta

- **Borrar las últimas filas.** Una cadena más corta sigue entera. Comprobado: con los disparadores desactivados, borrar
  la fila 56 deja `audit chain whole: 55 rows` con la cabeza que había antes de esa fila. Desde dentro de la cadena
  solo lo delata comparar `rows` y `head_hash` con una copia anterior guardada fuera de la base: es lo que hace
  [el ancla diaria](#el-ancla-diaria), salvo con la cola escrita desde la última.
- **El dueño de la tabla puede quitar los disparadores.** `audit_log` es del rol `streamhouse`, el mismo que migra y
  que usa la API. Comprobado: `ALTER TABLE audit_log DISABLE TRIGGER USER` funciona con ese rol. Los disparadores
  paran un `UPDATE` o un `DELETE` por error, de una persona o del código, no a quien quiere saltárselos. Una fila
  editada a propósito la delata la cadena. Pero quien escribe en la tabla y quita los disparadores puede reescribir la
  cadena desde una fila hasta el final, recalculando los hashes, y solo lo delata una cabeza guardada fuera (el ancla,
  si lo reescrito llega hasta su cabeza). Separar
  el rol que migra (el dueño) del rol de la aplicación (con solo `INSERT` y `SELECT` sobre `audit_log`) lo
  endurecería; no está hecho.

## El barrido

`streamhouse api sweep` (`make api-sweep` desde el host) hace de una vez lo que vence con el tiempo, y está pensado
para correr cada hora. Da cinco pasos, en este orden:

1. **Concesiones caducadas**: audita `grant.expired` una vez por cada concesión que ha pasado su `expires_at` sin
   revocarse. Una cuya fila tiene bloqueada otra transacción queda para el barrido siguiente.
2. **Exportaciones abandonadas**: las que llevan más de 30 minutos en curso (su trabajador murió) vuelven a la cola, o
   pasan a fallidas en su tercer intento (`export.failed`).
3. **Exportaciones caducadas**: las terminadas que han pasado su plazo (`STREAMHOUSE_API_EXPORT_RETENTION_DAYS`, 7
   días) pasan a `expired` (`export.expired`).
4. **Ficheros**: borra el directorio entero de cada exportación caducada, y de cada fallida pasados 30 minutos desde
   que falló (su trabajador, si se dio por abandonado, aún podría escribir), cuyos ficheros no consta que se hayan
   borrado (`s3://<exports>/holders/<titular>/<trabajo>/`, con todos sus intentos y sus subidas multiparte a
   medias), y solo después anota el borrado. Si el borrado o su anotación fallan, el trabajo vuelve a salir en el
   barrido siguiente: son datos personales que deben desaparecer a su plazo. Tampoco borra ni anota, y lo cuenta como
   limpieza fallida, si el titular no es un seudónimo (64 hexadecimales) o si los ficheros del trabajo están fuera de
   ese directorio (su `object_prefix`, como tras cambiar `STREAMHOUSE_S3_EXPORTS_BUCKET`): borraría nada y el
   borrado anotado escondería los que se quedan.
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

`exports taken back` (`requeued`) cuenta las devueltas a la cola y las fallidas en su último intento;
`exports cleaned`, las exportaciones cuyo directorio se borró y se anotó, y entre paréntesis los objetos borrados;
`cleanups failed`, las que quedan para el barrido siguiente.

## Logs

Cada petición deja una sola línea JSON, `api_request`, con `method`, `path`, `status`, `duration_ms`, `request_id` y
`key_id` (el de la clave que se autenticó, si alguna lo hizo):

- `path` es la plantilla de la ruta (`/admin/audit`), nunca lo que envió el cliente. Si ninguna ruta casa, es `null`.
- Nunca se registran cabeceras ni la query string. El log de acceso de uvicorn está apagado, y sus propias líneas
  salen por el mismo manejador JSON.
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
  primera línea (`message`), recortada a 300 caracteres y sin la URI, sin lo que va entre comillas, sin URL, sin
  `host:puerto` y sin direcciones IPv4. Puede quedar una ruta o un nombre de host que no tenga ninguna de esas formas
  (una ruta sin comillas, un host sin puerto). Si la conexión no llegó a prepararse, solo los tipos (`error`,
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
- Un error de SQL nunca muestra los parámetros de su sentencia (`hide_parameters` en el motor): una traza que llegue
  al log del servidor dice `[SQL parameters hidden due to hide_parameters=True]`.

Comprobado sobre unas 100 000 líneas de log de todos los servicios (88 639 `api_request`) tras crear 53 claves y
usarlas: ninguna clave, ningún secreto, ningún `shk_` y ninguna query string. La única línea con «Bearer» es un aviso de
SeaweedFS sobre su propio filer.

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
  ([abajo](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)).
- **`/me` casi no mueve la memoria.** Con 50 clientes, ninguna petición dio 503: el pool de Postgres (5 conexiones y
  10 de desborde) bastó.
- **`/ready` es la ruta cara.** Cada ejecución de la sonda del lakehouse abre una conexión DuckDB nueva (extensiones
  `httpfs` y `delta` y secreto S3), y eso explica la CPU y los hilos (hasta 158). El primer `/ready` tras arrancar
  tarda 328 ms; los siguientes, unos 60–70 ms. Al terminar la carga, la memoria no vuelve a bajar (el asignador se la
  queda), pero tampoco sigue creciendo: 26 180 peticiones en 45 s la dejaron en la misma meseta.
- **El vuelo único funciona en el stack real**: 76 567 llamadas a `/ready` ejecutaron la sonda de Postgres 4 408 veces,
  unas 17 llamadas por ejecución.
- `/ready` es público y no tiene límite: si se publica fuera de la máquina, conviene limitarlo en el proxy (PR 18). En
  la PR 14, la sonda del lakehouse usa la conexión DuckDB compartida y guarda su resultado 2 s: las cifras nuevas,
  abajo.

### Memoria y rendimiento del acceso a los datos (PR 14)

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
puede podar, y Silver escribe uno por micro-lote:

| Ficheros del día (commits) | Conexiones, con caché | Mediana, con caché | Mediana, sin caché |
|---:|---:|---:|---:|
| 688 (173) | 3 | 280 ms | 431 ms |
| 836 (210) | 7 | 371 ms | 721 ms |
| 1 020 (256) | 7 | 516 ms | 855 ms |

- Son unos **0,7 ms por fichero**.
- La partición crece unos **12 ficheros por minuto** con el tráfico del simulador.
- `OPTIMIZE` solo corre a las 02:30 ([orchestration.md](orchestration.md)).
- Con 1 020 ficheros, 4 huecos sirven unas 8 consultas por segundo: de 200 a 10 por segundo, 73 recibieron `busy`.
  En otra tanda, sobre una partición cuyos ficheros no se contaron, las 200 dieron 200.
- Al final de un día, unos 17 000 ficheros: extrapolando, varios segundos por consulta. **Compactar cada hora la
  partición del día queda para la fase siguiente.**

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

**Un cliente que no lee retiene memoria.** Un cuerpo ya escrito vive hasta que el cliente lo lee. Un cliente con clave
que pida páginas grandes y no lea las respuestas, o las lea despacio, retiene esos cuerpos, y hoy no hay tope de
conexiones ni de peticiones en vuelo por clave: el límite de peticiones (120 por minuto y clave) acota el ritmo, no la
memoria retenida. Hoy la API solo escucha en local. El tope de conexiones y de peticiones en vuelo por clave es
trabajo de la PR 18 (infraestructura de producción), con la exposición a Internet.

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

Los arreglos de la revisión final de la rama (el plazo del bloqueo de la cadena, `busy` en la verificación, `HEAD
/health` sin hilos, la ruta con barra final, los errores de la CLI y de SQL sin datos) llegaron después de esta
verificación: los comprueban los tests unitarios y los de integración con Postgres real, no el stack de compose. La
imagen que construye el CI de integración genera además el OpenAPI dentro de ella (`api openapi`).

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
| Errores | 422 para `format=xml`, `format=JSON`, sin `type`, `type=heartbeats`, `limit=10001` y `0`, `since` posterior a `until` o sin zona, y `freshness=now`. 406 para un `Accept` imposible. 400 `invalid_cursor` para un cursor alterado, de otro tipo, de otra frescura, de registros en `/me/sessions`, basura o de 600 caracteres. Ninguno deja fila de auditoría. |
| Esquema y roles | El índice con sus cinco `$id`; el esquema en `application/schema+json`; una clave `operator` en `/me/data`, 403. |
| Descargas Parquet de 10 000 filas a la vez | Cinco a la vez: las cinco dieron 200. Con 4 y con 8 a la vez (32 en total), todas 200, con picos de 364 y 455 MiB. Una quinta solo recibe `busy` si ningún hueco se libera en 2 s: con carga sostenida, 1–6 de 200 con 40 clientes JSON. `/ready`, con el semáforo lleno, tardó hasta 2,4 s y siempre dio 200, sin llegar a `busy`. |
| Auditoría | Una fila `data.read` o `sessions.read` por página, con su número exacto de filas; la segunda página de un recorrido lleva el `as_of` del cursor. `audit verify` sale con 0. |
| Conexión compartida | La API lee del almacén real con el secreto y las extensiones de la conexión del pool. |
| Almacén parado y vuelto a arrancar | Ver [Memoria y rendimiento](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14): 503 `lakehouse_unavailable` en 2–4 s y recuperación sin reiniciar `api`. |
| Logs | En unas 34 000 líneas de todos los servicios, ninguna clave, ningún `shk_` ni query string. |
| **Defectos encontrados y arreglados** en la PR 14 | (1) El kernel mataba `api` (512 MiB) con 40 clientes × 5 páginas de 10 000 filas. (2) Cada consulta abría una conexión por fichero, y en un minuto se agotaban los puertos (503 durante un minuto). (3) Con el almacén caído, el 503 tardaba 53–59 s y retenía los huecos. Las cifras de antes y después, en [Memoria y rendimiento](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14). |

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
no queda oculta tras la rotura conocida, tampoco en la misma fila N. Para saber si la hay, anota `breaks`,
`first_broken_id` y `reason` de cada verificación y compáralos con los de la anterior: cualquier cambio es un incidente
nuevo. Dos límites: una racha de filas borradas seguidas suma 1 aunque fueran varias, y un recorte del final de la
cadena no suma nada: lo delata el ancla (`anchor_mismatch`, abajo), salvo en la cola escrita desde la última
([Lo que la cadena no detecta](#lo-que-la-cadena-no-detecta)).

### El barrido no escribe el ancla

`api sweep` sale con 1 con `audit_anchor` entre los pasos fallidos, y el log dice por qué en `sweep_step_failed`
(`step: audit_anchor`):

- **`AnchorNotHeld`**: la cadena no cumple el ancla más reciente. Faltan filas hasta su cabeza, o se reescribieron.
  `audit verify` da `anchor_mismatch` con su fecha. Es la cadena rota del apartado anterior: trátalo como un incidente
  y **no toques las anclas**, que son la prueba de cuántas filas había. Cada barrido seguirá fallando, y es lo
  esperado: el ancla anterior no se sustituye mientras la cadena no la cumpla.
- **`UnreadableAnchor`**: el objeto del ancla más reciente no es un ancla (`audit verify` da `anchor_unreadable`). Mira
  quién lo escribió: el barrido solo escribe anclas que se leen. Mientras siga ahí, el barrido no escribe otra.
- **Un error del almacén** (`ClientError`, `EndpointConnectionError`…): no se pudo leer la anterior. El barrido
  siguiente lo vuelve a intentar; si persiste, revisa el bucket de calidad y las credenciales del almacén.

**Tras restaurar la base desde una copia.** La cadena restaurada es la de la copia: le faltan las filas escritas
después, así que es más corta que las anclas de esos días, y el barrido fallará con `AnchorNotHeld` hasta que un
operador, a sabiendas, las aparte. Hazlo así:

1. Guarda constancia de la restauración y de las anclas que apartas: son el registro de cuántas filas se perdieron.
2. Aparta las anclas posteriores a la copia, de la más reciente hacia atrás, fuera del prefijo que se lee (por ejemplo,
   a `audit/anchors-set-aside/`), hasta que `audit verify` dé `anchor_ok: true` con la más reciente que quede (o no
   quede ninguna):
   `aws --endpoint-url http://localhost:8333 s3 mv s3://quality/audit/anchors/2026-11-18.json s3://quality/audit/anchors-set-aside/2026-11-18.json`.
3. El barrido siguiente vuelve a escribir el ancla del día, sobre la cadena restaurada.

No borres las apartadas ni escribas un ancla a mano: el barrido es el único que las escribe.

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
- **503 `audit_unavailable` con `cause: LockNotAvailable`** en la línea `audit_append_failed`, o `keys create|revoke`
  dicen `the audit chain is busy, try again in a moment`: otra transacción retiene
  el bloqueo de la cadena más de 5 s. Para verla:
  `SELECT a.pid, a.state, a.xact_start, a.query FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory' AND l.objid = 7243 AND l.granted`.
  Si no termina sola, `SELECT pg_terminate_backend(<pid>)` cierra su sesión y revierte su transacción (cancelar solo la
  consulta no basta: el bloqueo dura hasta que acaba la transacción). Las peticiones vuelven a auditarse en cuanto se
  suelta.
  Un 503 suelto así con mucha carga de páginas JSON grandes es esperable ([La auditoría bajo
  carga](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)): el cliente repite tras `Retry-After`.

### Volver a una imagen anterior

Cada cambio de esquema solo añade: tablas, columnas que admiten nulos o tienen valor por defecto, índices. Por eso el
código de una revisión funciona sobre una base que va una revisión por delante, y volver a la versión anterior de la
API no exige bajar la base. Las revisiones son cuatro cifras y se comparan como números.

1. **Despliega la imagen anterior.** En local: `make docker-build` desde el commit anterior y
   `COMPOSE_PROFILES=core,serving make up`.
2. **`api-migrate` ve la base por delante, no la toca y termina con 0.** Escribe en stderr una línea como
   `the API database is at revision 0002, later than this code's 0001: left as it is`, y `api` arranca.
3. **`/ready` da la base por buena**, con un detalle como `revision 0002 ahead of code 0001`. Las tablas y columnas nuevas
   siguen ahí, y el código anterior no las usa. Al volver a la imagen nueva, las encuentra como las dejó.

No hay bajada de revisión: nada se borra, tampoco lo que añadió la revisión más nueva. La compatibilidad solo se
garantiza con una revisión de diferencia. Una imagen dos revisiones por detrás también arrancaría, porque el código
no cuenta cuántas lleva de ventaja la base, pero nadie ha comprobado que funcione.

### Las lecturas de datos fallan o tardan

- **503 `busy` en `/me/data` o `/me/sessions`**: los 4 huecos de DuckDB siguieron ocupados 2 s. Con poca carga y muchos
  `busy`, mira cuánto tarda una página. La causa habitual es el número de ficheros sin compactar de la partición del día
  ([el límite](#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)). `make optimize` compacta en el driver; el DAG de
  mantenimiento lo hace a las 02:30. Ese remedio vale para `/me/data` (Silver), no para `/me/sessions`: en
  `charging_sessions`, `OPTIMIZE` no toca la partición de hoy, que el `MERGE` reescribe en cada micro-lote, ni la de
  las sesiones sin inicio (`start_date` nulo).
- **503 `lakehouse_unavailable`**: la línea `api_lakehouse_unavailable` dice el tipo del error.
  - `Could not resolve hostname` o `Could not connect`: el almacén no responde (`make ps`, `make logs
    SERVICE=objectstore`). La API se recupera sola cuando vuelve: no hace falta reiniciarla.
  - Un error de Delta con la tabla: aún no existe (stack nuevo sin el perfil `streaming`) o le faltan ficheros.
- **Todo `busy` durante un minuto con el almacén caído a ratos**: es la ventana residual del almacén caído. Las páginas
  que ya habían preguntado retienen su hueco el minuto de reintentos de delta-kernel. Pasa sola.
- **La memoria de `api` sube más de lo medido**: mira `api_arrow_memory_pool` al arrancar (`make logs SERVICE=api`).
  Si no dice `jemalloc`, el pyarrow de la imagen no lo trae, y Arrow ha vuelto a mimalloc.
