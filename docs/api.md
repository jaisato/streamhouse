# API de portabilidad: la base

La API de portabilidad (EU Data Act y Art. 20 del RGPD;
[especificación](design/2026-11-02-streamhouse-design.md#7-servicio)) da a cada titular sus datos y, con su permiso,
se los da a un tercero. Esta primera entrega (PR 13) es la base sobre la que se montan esas rutas:

- claves de API con tres roles;
- un registro de auditoría de solo inserción, encadenado con SHA-256 y verificable;
- errores JSON con códigos estables;
- un límite de peticiones por clave;
- `/health`, `/ready`, `/me` y `/admin/audit`.

Los datos del titular llegan en la PR 14, y las concesiones y las exportaciones en la PR 15. Por qué está montada así,
con sus alternativas: [ADR-0011](adr/0011-api-fastapi-postgres-y-auditoria-encadenada.md). El contrato completo está en
[openapi.json](openapi.json), que genera `make openapi`. Cada operación tiene un `operationId` propio y estable
(`get_health`, `get_ready`, `get_me`, `list_audit_entries` y `verify_audit_chain`), que no depende del nombre de la
función que la sirve y es el que heredan los clientes generados; `HEAD /health` no es una operación aparte (es
`GET /health` sin cuerpo). Las descripciones del documento están en castellano y toda respuesta documenta su
`X-Request-ID`.

## Arranque

```bash
make docker-build                       # la imagen de la aplicación, tras cambiar el código
COMPOSE_PROFILES=core,serving make up   # Kafka, el almacén S3, Postgres y la API en 127.0.0.1:8000
curl -s http://127.0.0.1:8000/health    # {"status":"ok","version":"0.1.0"}
```

El perfil `serving` levanta dos servicios con la imagen `streamhouse-app:local`:

| Servicio | Qué hace | Límite de memoria |
|---|---|---|
| `api-migrate` | Trabajo de un solo uso: `streamhouse api migrate` lleva la base `streamhouse` a la última revisión de Alembic (`0001`), imprime `API database at revision 0001` y termina con 0. Repetirlo no cambia nada. Solo recibe la base: nunca ve el pepper. | 256 MiB |
| `api` | `streamhouse api serve`: FastAPI en un único proceso de uvicorn, en el puerto 8000 (en local, `127.0.0.1:8000`, `compose.override.yaml`). Arranca cuando `api-migrate` y `objectstore-init` han terminado bien. Su healthcheck pide `/health`. De solo lectura salvo `/tmp`. | 512 MiB |

- **Desde el host**, sin contenedores: `make api-migrate`, `make api-serve` (en `127.0.0.1:8000`, así que con el perfil
  `serving` parado) y `make api-audit-verify`. Los tres leen `.env` y necesitan `make up`.
- **El arranque, medido** en un stack nuevo (perfiles `core` y `serving`, imágenes ya construidas): `api` queda
  `healthy` a los 26,9 s de `docker compose up`. Casi todo es la espera de `objectstore-init` (14 s, el calentamiento
  de SeaweedFS). `api-migrate` tarda 0,9 s, y uvicorn escucha 0,9 s después de que arranque su contenedor. El primer
  healthcheck llega a los 5 s; un `docker compose restart api` vuelve a `healthy` en 5,9 s.
- **`/ready` responde 503 en un stack recién creado**, y es lo esperado. Postgres está bien (`revision 0001`), pero el
  lakehouse sale en rojo (`no Delta table`) hasta que el driver de streaming escribe `aggregates/charging_sessions`: con
  el perfil `streaming`, las primeras sesiones aparecen en el primer minuto. Por eso el healthcheck de compose usa
  `/health` y no `/ready`.

### Variables

| Variable | Valor | Para qué |
|---|---|---|
| `STREAMHOUSE_API_KEY_PEPPER` | obligatoria, al menos 16 caracteres; `make env` genera 48 hexadecimales | El secreto de los HMAC de las claves ([Claves](#claves-y-roles)). Solo la recibe `api`. Cambiarlo invalida todas las claves emitidas ([runbook](#el-pepper-perdido-o-cambiado)). |
| `STREAMHOUSE_API_BIND_HOST`, `STREAMHOUSE_API_PORT` | `127.0.0.1` y 8000; en compose, `0.0.0.0` | Dónde escucha uvicorn. Dentro del contenedor, en todas sus interfaces; el host solo lo ve en `127.0.0.1`. |
| `STREAMHOUSE_API_PUBLIC_S3_ENDPOINT` | opcional; en compose, `http://localhost:8333` | La dirección del almacén que verá el cliente en los enlaces de descarga. La usan las exportaciones de la PR 15. |
| `STREAMHOUSE_API_RATE_LIMIT_PER_MINUTE`, `STREAMHOUSE_API_RATE_LIMIT_BURST` | 120 y 30 | El [límite de peticiones](#límite-de-peticiones). Compose no las pasa al contenedor: allí valen siempre los valores por defecto. |
| `STREAMHOUSE_API_DUCKDB_MEMORY_LIMIT`, `STREAMHOUSE_API_DUCKDB_THREADS` | `256MB` y 2 | La conexión DuckDB de la sonda del lakehouse (y, desde la PR 14, la de las consultas). Compose tampoco las pasa al contenedor: allí valen siempre los valores por defecto. |

Compose fija además la base (`postgres`), el almacén (`http://objectstore:8333` con las claves de `.env`), los buckets y
`STREAMHOUSE_STREAMING_BUCKET`, porque Silver y los agregados viven en el bucket de streaming. Los demás
`STREAMHOUSE_API_*` (paginación, consultas, frescura y exportaciones) son de las PR 14 y 15.

**Un `.env` anterior a esta PR no tiene `STREAMHOUSE_API_KEY_PEPPER`, y entonces no arranca ningún perfil**, no solo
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
| `GET /admin/audit?limit=N` | `operator` | Las `N` filas más nuevas de la auditoría (1 a 500; 100 por defecto), con los hashes en hexadecimal. No filtra: para las filas de una clave, la consulta de `psql` del [runbook](#una-clave-filtrada). |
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

- **`postgres`**: `SELECT 1` y la base en la revisión `0001`. El detalle es `revision 0001`, o `revision none, expected
  0001` en una base sin migrar.
- **`lakehouse`**: DuckDB lee el log de Delta de `s3://<bucket de streaming>/aggregates/charging_sessions`. El detalle
  es `version N` o `no Delta table`.

Cada sonda corre en su hilo con un plazo de 3 s, y como mucho hay una ejecución de cada una a la vez: las llamadas que
llegan mientras corre esperan su resultado. Una sonda que agota el plazo da `timeout`; una que falla da el tipo del
error (su texto va solo al log, porque puede nombrar servidores o buckets).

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
| `holder` | su `driver_pseudo_id`: 64 hexadecimales en minúscula | El titular: leerá sus propios datos (PR 14). |
| `third_party` | el identificador de la organización: `^[a-z0-9][a-z0-9-]{2,62}$` | Un tercero: leerá los datos de un titular con su concesión (PR 15). |
| `operator` | ninguno | El personal que opera el servicio: `/admin/*`. |

En esta PR cualquier rol puede usar `/me`, y solo `operator` puede usar `/admin/*`. Las claves se gestionan desde la
CLI, dentro del contenedor:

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
- **Un error de la base acaba el comando con una línea y salida 1**, nunca con una traza. En una base sin migrar,
  `keys create|list|revoke` y `audit verify` dicen
  ``the API database has no tables yet: run `streamhouse api migrate` first``. Cualquier otro error da su tipo y la
  primera línea del error del driver (`the API database did not answer: OperationalError: …`), nunca la sentencia ni
  sus valores, que en `keys create` serían el HMAC del secreto, el sujeto y la etiqueta. El motor oculta además los
  parámetros en el texto de todo error de SQL (`hide_parameters`), así que tampoco llegan a los logs del servidor.
- **Un comando lanzado con `docker compose exec api` corre dentro del contenedor y cuenta en su límite de memoria.**
  Con siete comandos así, uno detrás de otro (crear claves, `audit verify` y `keys list`), el pico del cgroup de `api`
  pasó de 146 a 194 MiB mientras el servidor ocupaba 127–131 MiB: cada uno suma unos 60 MiB mientras corre. Para
  lanzar muchos, usa `docker compose run --rm --no-deps api api keys create …`, que va en un contenedor aparte.

Crear y revocar una clave se audita en la misma transacción que el cambio (`key.created` y `key.revoked`, con `key_id`
y rol en los detalles, y la organización en `subject` si la clave es de un tercero, porque `api_keys.subject` se puede
editar después). La etiqueta no se audita, porque es texto libre y podría llevar datos personales. **Estas filas no
tienen actor**: la CLI no tiene identidad propia, así que la fila no dice quién creó o revocó la clave. Lo dice, fuera
de la cadena, quién tenía acceso al contenedor (`docker compose exec`) en ese momento.

## Errores

Todo error es JSON `{"error": "<código>", "detail": …}`, y toda respuesta lleva `X-Request-ID`: el del cliente si
casa entero con `^[A-Za-z0-9-]{8,64}$` y, si no, un UUIDv7 nuevo. Los códigos son contrato público: un cliente puede
decidir según ellos.

| Código | Estado | Cuándo | Cabeceras |
|---|---|---|---|
| `unauthorized` | 401 | Sin cabecera, otro esquema o una clave mal formada, desconocida, revocada o caducada. La respuesta es idéntica en todos los casos. Un 401 no se audita: solo queda la línea del log. | `WWW-Authenticate: Bearer` |
| `forbidden` | 403 | El rol de la clave no puede usar la ruta. Antes de responder se audita `access.denied`, con el método, la plantilla de la ruta, los roles que pide y el `request_id`. | |
| `invalid_request` | 422 | Un parámetro no vale. `detail` es la lista de problemas de Pydantic sin los valores recibidos. | |
| `not_found` | 404 | Ninguna ruta casa, tampoco con una barra final de más (`/me/`): no hay redirecciones. | |
| `method_not_allowed` | 405 | La ruta existe con otro método. | `Allow` |
| `rate_limited` | 429 | La clave gastó su límite. | `Retry-After` (segundos enteros, al menos 1), `X-RateLimit-Remaining: 0` |
| `audit_unavailable` | 503 | No se pudo escribir la fila de auditoría de un acceso, así que el acceso no se hace: la base no responde, otra transacción retiene el bloqueo de la cadena más de 5 s o la cadena rechaza la fila. | `Retry-After: 5` |
| `database_unavailable` | 503 | La base no responde en cualquier paso, también al autenticar: no conecta en 5 s (`connect_timeout`) o el pool no da una conexión en 5 s (`pool_timeout`). | `Retry-After: 5` |
| `busy` | 503 | `POST /admin/audit/verify` mientras corre otra verificación: va una a la vez. | `Retry-After: 5` |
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
  ella y la API responde 503 `audit_unavailable`, o la CLI sale con 1. Sin plazo, una transacción que tomara el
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

Qué se audita en esta PR:

| Acción | Cuándo | Detalles |
|---|---|---|
| `key.created`, `key.revoked` | Crear o revocar una clave (CLI). `holder` es el sujeto si la clave es de un titular; el actor, nulo, porque la CLI no tiene identidad. | `key_id`, `role` y, si es de un tercero, `subject` (la organización) |
| `access.denied` | Un 403. | `method`, `path` (la plantilla), `required_roles` |

Las otras once acciones del registro (`data.read`, `sessions.read`, `grant.*` y `export.*`) las escriben las PR 14 y
15. No se auditan un 401 (queda en el log), `/me` ni la lectura de `/admin/audit` por un operador: esa lectura queda
en el log de peticiones con su `key_id`, no en la cadena. Si un operador tiene que dejar rastro en la cadena al mirar
seudónimos, la salida es una acción `audit.read`.

### Verificar la cadena

```bash
docker compose exec api streamhouse api audit verify          # o make api-audit-verify desde el host
# audit chain whole: 56 rows, head 25049355022904581e4f7a570dd041e8b260e8e9da877a7775e18e154b40341f
docker compose exec api streamhouse api audit verify --json   # lo mismo, en un objeto JSON
```

`verify` recorre la cadena por orden de `id`, en lotes de 10 000 filas, hasta la primera rotura. Sale con 0 si está
entera y con 1 si no. `POST /admin/audit/verify` devuelve lo mismo en JSON, pero en lotes de 1 000 filas y de una en
una: con lotes de 10 000, cada verificación llegaba a unos 33 MB de pico (3 MB con lotes de 1 000), y quince a la vez
(lo que admite el pool) podían tumbar el contenedor de 512 MiB. Una segunda petición mientras corre otra recibe 503
`busy` con `Retry-After: 5`. Un hueco en los `id` (una inserción que se revirtió) no es una rotura: cuenta el orden,
no la numeración.

- **`ok: true`**: `rows` es el total de filas y `head_hash` el `row_hash` de la última.
- **`ok: false`**: `first_broken_id` es la primera fila que no encaja, y `reason` dice por qué. `row_hash_mismatch`
  significa que esa fila se editó. `prev_hash_mismatch` significa que no sigue a la fila anterior: se borró una fila
  de antes, o alguien cambió los hashes guardados. En este caso, `rows` cuenta las filas intactas antes de la rotura
  y `head_hash` es el hash de la última de ellas (`null` si la rota es la primera).

```text
audit chain broken at row 20 (row_hash_mismatch): 19 rows whole before it, head b65f0102…458d
{"first_broken_id": 20, "head_hash": "b65f0102…458d", "ok": false, "reason": "row_hash_mismatch", "rows": 19}
```

### Lo que la cadena no detecta

- **Borrar las últimas filas.** Una cadena más corta sigue entera. Comprobado: con los disparadores desactivados, borrar
  la fila 56 deja `audit chain whole: 55 rows` con la cabeza que había antes de esa fila, y `verify` sale con 0. Solo
  lo delata comparar `rows` y `head_hash` con una copia anterior guardada fuera de la base. Por eso `verify` los
  imprime siempre. Un ancla diaria fuera de la base, que `verify` comparará sola, llega con el barrido de la PR 15.
- **El dueño de la tabla puede quitar los disparadores.** `audit_log` es del rol `streamhouse`, el mismo que migra y
  que usa la API. Comprobado: `ALTER TABLE audit_log DISABLE TRIGGER USER` funciona con ese rol. Los disparadores
  paran un `UPDATE` o un `DELETE` por error, de una persona o del código, no a quien quiere saltárselos. Una fila
  editada a propósito la delata la cadena. Pero quien escribe en la tabla y quita los disparadores puede reescribir la
  cadena desde una fila hasta el final, recalculando los hashes, y solo lo delata una cabeza guardada fuera. Separar
  el rol que migra (el dueño) del rol de la aplicación (con solo `INSERT` y `SELECT` sobre `audit_log`) lo
  endurecería; no está hecho.

## Logs

Cada petición deja una sola línea JSON, `api_request`, con `method`, `path`, `status`, `duration_ms`, `request_id` y
`key_id` (el de la clave que se autenticó, si alguna lo hizo):

- `path` es la plantilla de la ruta (`/admin/audit`), nunca lo que envió el cliente. Si ninguna ruta casa, es `null`.
- Nunca se registran cabeceras ni la query string. El log de acceso de uvicorn está apagado, y sus propias líneas
  salen por el mismo manejador JSON.
- Otras líneas: `api_internal_error`, `api_database_unavailable` y `audit_append_failed` llevan el `request_id` o la
  acción y el tipo del error, nunca su texto. Las dos últimas añaden el tipo del error del driver (`cause`) y su
  SQLSTATE (`sqlstate`), si los hay, porque al cliente le llega el mismo 503 por causas distintas: una contraseña
  errónea, un fallo de DNS, un `ConnectionTimeout` o un bloqueo de la cadena retenido (`LockNotAvailable`, `55P03`).
  `api_probe_timed_out` y `api_probe_failed` llevan la sonda y, la segunda, la primera línea del error, recortada a 300
  caracteres.
- Un error de SQL nunca muestra los parámetros de su sentencia (`hide_parameters` en el motor): una traza que llegue
  al log del servidor dice `[SQL parameters hidden due to hide_parameters=True]`.

Comprobado sobre unas 100 000 líneas de log de todos los servicios (88 639 `api_request`) tras crear 53 claves y
usarlas: ninguna clave, ningún secreto, ningún `shk_` y ninguna query string. La única línea con «Bearer» es un aviso de
SeaweedFS sobre su propio filer.

## Memoria y rendimiento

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

- **El pico del cgroup fue de 239 MiB, un 47 % del límite de 512 MiB**, así que el límite no cambia en esta PR.
  Incluye el `python` del healthcheck, que cada 10 s suma unos 10–14 MiB durante un instante (de ahí muestras sueltas
  de 141–144 MiB en reposo). La PR 15 sube el límite a 1 024 MiB, porque mete el trabajador de exportaciones en el
  mismo proceso.
- **`/me` casi no mueve la memoria.** Con 50 clientes, ninguna petición dio 503: el pool de Postgres (5 conexiones y
  10 de desborde) bastó.
- **`/ready` es la ruta cara.** Cada ejecución de la sonda del lakehouse abre una conexión DuckDB nueva (extensiones
  `httpfs` y `delta` y secreto S3), y eso explica la CPU y los hilos (hasta 158). El primer `/ready` tras arrancar
  tarda 328 ms; los siguientes, unos 60–70 ms. Al terminar la carga, la memoria no vuelve a bajar (el asignador se la
  queda), pero tampoco sigue creciendo: 26 180 peticiones en 45 s la dejaron en la misma meseta.
- **El vuelo único funciona en el stack real**: 76 567 llamadas a `/ready` ejecutaron la sonda de Postgres 4 408 veces,
  unas 17 llamadas por ejecución.
- `/ready` es público y no tiene límite: si se publica fuera de la máquina, conviene limitarlo en el proxy (PR 18). La
  PR 14 cambia la sonda del lakehouse para que use la conexión DuckDB compartida del proceso: estas cifras de `/ready`
  se vuelven a medir entonces.

## Lo verificado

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

## Runbook

### Una clave filtrada

1. Busca su `key_id`: los 16 hexadecimales que siguen a `shk_`. `keys list` muestra todos.
2. Revócala: `docker compose exec api streamhouse api keys revoke <key_id>`. Desde ese momento da 401, y la revocación
   queda en la auditoría (`key.revoked`).
3. Mira qué hizo. `GET /admin/audit` no filtra (solo da las 500 filas más nuevas), así que su rastro en la cadena se
   saca con `psql`: las filas que hizo ella (`actor_key_id`) y las de su alta y su baja (`details->>'key_id'`):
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
2. **Mira la rotura.** `row_hash_mismatch` en la fila N: esa fila se editó. `prev_hash_mismatch`: se borró una fila de
   antes de N, o alguien cambió los hashes guardados. Las `rows` filas de antes de la rotura están intactas. Para ver
   las de alrededor:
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

El servicio sigue funcionando: las filas nuevas se encadenan con la última que haya. Pero `verify` seguirá parando en
la fila N, porque no hay orden para «reparar» la cadena: reescribirla es justo lo que la cadena existe para delatar.

### La API no arranca o no está lista

- **`make up` con cualquier perfil dice `required variable STREAMHOUSE_API_KEY_PEPPER is missing a value`**: tu `.env`
  es anterior a esta PR ([Variables](#variables)).
- **`api` no arranca porque `api-migrate` falló**: `make logs SERVICE=api-migrate`. Suele ser la base: Postgres no
  está sano o la contraseña de `.env` no es la del volumen.
- **`/ready` da `postgres: revision none, expected 0001`**: la base no está migrada. Ejecuta
  `docker compose up api-migrate` o `make api-migrate`.
- **`/ready` da `lakehouse: no Delta table`**: todavía no hay sesiones en el lakehouse. Es lo normal en un stack nuevo
  sin el perfil `streaming`.
- **503 `database_unavailable`**: la base no respondió en 5 s. Mira `make ps` y `make logs SERVICE=postgres`; la API se
  recupera sola cuando vuelve, porque el pool sustituye las conexiones muertas. La línea `api_database_unavailable`
  del log dice la causa (`cause`, `sqlstate`).
- **503 `audit_unavailable` con `cause: LockNotAvailable`** en la línea `audit_append_failed`: otra transacción retiene
  el bloqueo de la cadena más de 5 s. Para verla:
  `SELECT a.pid, a.state, a.xact_start, a.query FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory' AND l.objid = 7243 AND l.granted`.
  Si no termina sola, `SELECT pg_terminate_backend(<pid>)` cierra su sesión y revierte su transacción (cancelar solo la
  consulta no basta: el bloqueo dura hasta que acaba la transacción). Las peticiones vuelven a auditarse en cuanto se
  suelta.
