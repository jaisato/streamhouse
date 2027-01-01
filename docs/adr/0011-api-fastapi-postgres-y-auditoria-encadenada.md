# 0011. API con FastAPI y Postgres, claves con HMAC y auditoría encadenada

- Estado: aceptado
- Fecha: 2026-11-11

## Contexto

La fase 4 pide una API de portabilidad: el titular descarga sus datos y puede dárselos a un tercero con una concesión
([especificación, §7](../design/2026-11-02-streamhouse-design.md#7-servicio)). Antes de servir un solo dato hace falta
la base: quién pregunta, con qué rol, cuánto puede preguntar, y un registro de cada acceso que no se pueda alterar en
silencio. Varias restricciones condicionan cómo:

- **FastAPI está fijado.** Airflow 3.4.1 exige `fastapi>=0.142.0`, y `uv sync --locked --all-extras --group airflow`
  tiene que seguir instalando todo junto: FastAPI 0.165.2, la versión de las constraints oficiales de Airflow 3.4.1.
- **Las bibliotecas que leen datos bloquean.** DuckDB, que leerá Delta y Parquet desde la PR 14, y psycopg no tienen una
  interfaz asíncrona que sirva aquí.
- **Postgres ya está en el stack**, con la base y el rol `streamhouse` creados por `deploy/postgres/init`.
- **Un solo escritor Delta** ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)): la API solo lee el lakehouse
  y solo escribe en Postgres (y, desde la PR 15, en el bucket de exportaciones).
- **Poca memoria**: 16 GB en producción para todo, y 512 MiB de partida para `api`.
- **Secretos**: nunca en logs, errores ni OpenAPI; las claves se muestran una vez y no se guardan.

## Decisión

**FastAPI 0.165.2 con rutas síncronas, servido por un único proceso de uvicorn** (`workers=1`, `access_log=False`,
`log_config=None`, `proxy_headers=True`); el threadpool de Starlette basta para lo que bloquea. La excepción es
`/health`, asíncrona porque no bloquea en nada: no ocupa un hilo del pool y responde aunque `/ready` los tenga todos;
admite también `HEAD`. Sin redirección de barras finales (`redirect_slashes=False`): `/me/` es un 404, no un 307
antes de autenticar. El proxy (Caddy) llega en la PR 18. `/docs` es el Swagger UI que trae FastAPI, con sus recursos
de un CDN; no hay ReDoc. `/health`, `/ready`, `/docs` y `/openapi.json` van sin clave y sin límite.

- **Postgres con SQLAlchemy 2.1 Core** (tablas en `MetaData`, sin ORM) y `postgresql+psycopg`, con un pool de 5. Cada
  sesión va en UTC (`-c TimeZone=UTC`) y en `READ COMMITTED`, sea cual sea el valor del servidor, y con plazos de 5 s
  para conectar (`connect_timeout`) y para esperar una conexión del pool (`pool_timeout`). Los errores de SQL ocultan
  los parámetros de su sentencia (`hide_parameters`), y la CLI acaba cualquier error de la base con una línea, sin la
  sentencia. **Alembic** sin
  `alembic.ini`, con los scripts dentro del paquete (`streamhouse.api:migrations`, viajan en el wheel). La revisión
  `0001` crea `api_keys` y `audit_log`. Migra el trabajo de un solo uso `api-migrate`, que solo recibe la base.
- **Claves opacas `shk_<key_id>_<secreto>`.** `key_id` son 16 hexadecimales aleatorios (el índice) y el secreto,
  `token_urlsafe(32)` (256 bits). En reposo solo se guarda `HMAC-SHA256(k_api, secreto)`, con
  `k_api = HMAC-SHA256(pepper, "streamhouse/api-key")`: cada uso del único `STREAMHOUSE_API_KEY_PEPPER` tiene su
  subclave por etiqueta (los cursores de la PR 14 usarán otra). Se compara con `hmac.compare_digest`. Una clave mal
  formada cuesta lo mismo que una desconocida.
- **Tres roles**: `holder` (sujeto = `driver_pseudo_id`), `third_party` (sujeto = identificador de la organización,
  `^[a-z0-9][a-z0-9-]{2,62}$`) y `operator` (sin sujeto). Solo `Authorization: Bearer`. Toda clave que no vale recibe el
  mismo 401.
- **Auditoría de solo inserción, encadenada.** `row_hash = SHA-256(prev_hash ‖ canonical_json(entrada))`, con una
  génesis de 32 bytes a cero.
  - `canonical_json` ordena las claves, no deja espacios, pone las horas en UTC con `Z` y rechaza un `float` en
    `details`, porque JSONB no devuelve igual todo número en coma flotante y `verify` recalcula con lo guardado.
  - Cada inserción va en la transacción del cambio que audita, tras `pg_advisory_xact_lock(7243)`, que espera 5 s como
    mucho (`SET LOCAL lock_timeout` solo para tomarlo): vencido el plazo, `LockNotAvailable` y 503, en vez de una
    petición colgada. La hora la pone el reloj del registro (`AuditLog.entry`).
  - **La cadena falla cerrada**: `prev_hash` es único, así que una transacción que leyera una cabeza vieja no bifurca
    la cadena, sino que falla con un error de integridad.
  - Un disparador rechaza `UPDATE`, `DELETE` y `TRUNCATE`.
  - Un acceso se audita **antes** de responder. Si la fila no se puede escribir, la respuesta es 503
    `audit_unavailable` y ningún dato.
  - Los 401 no se auditan, solo se registran en el log. La lectura de `/admin/audit` por un operador tampoco se audita:
    queda en el log de peticiones con su `key_id`.
  - `streamhouse api audit verify` recorre la cadena en lotes de 10 000 filas y da siempre el recuento y la cabeza.
    `POST /admin/audit/verify` da lo mismo, pero en lotes de 1 000 y de una en una (otra mientras tanto recibe 503
    `busy`): cada verificación ocupa una conexión y memoria mientras dura, y el pool admite quince a la vez.
- **Errores con códigos estables**, siempre `{"error", "detail"}`: `unauthorized` (401, `WWW-Authenticate: Bearer`),
  `forbidden` (403, auditado), `invalid_request` (422, sin los valores recibidos), `not_found` (404),
  `method_not_allowed` (405), `rate_limited` (429, `Retry-After` y `X-RateLimit-Remaining`), `audit_unavailable`,
  `database_unavailable`, `busy` y `not_ready` (503, `Retry-After: 5`) e `internal_error` (500, solo el `request_id`).
  Toda respuesta lleva `X-Request-ID`. El OpenAPI versionado (`docs/openapi.json`) documenta en cada ruta los errores
  que dan ella y sus dependencias (401, 403, 422, 429 y 503); no los que valen para cualquier ruta porque los da el
  enrutado o un fallo inesperado (404, 405 y 500), que están en [docs/api.md](../api.md#errores).
- **Límite de peticiones**: un cubo de fichas en memoria por `key_id` (120 por minuto, ráfaga de 30), consultado solo
  después de autenticar. Vale porque hay un solo proceso.
- **Disponibilidad**: `/ready` comprueba Postgres (en la revisión de cabeza) y el log de Delta de las sesiones en el
  bucket de streaming, cada sonda en vuelo único (una ejecución a la vez; las llamadas simultáneas comparten su
  resultado) y con un plazo de 3 s.
- **Logs**: una línea JSON por petición (método, plantilla de la ruta, estado, duración, `request_id` y `key_id`);
  nunca cabeceras ni query string.
- **Pruebas**: unitarias con SQLite en memoria (el mismo `MetaData` y las mismas migraciones) y dobles; de integración
  con Postgres real (Testcontainers) para lo que solo existe allí: el disparador, el bloqueo consultivo, el aislamiento
  y la concurrencia.

## Alternativas consideradas

- **Rutas asíncronas** (asyncpg o SQLAlchemy asíncrono). DuckDB no tiene interfaz asíncrona y acabaría igualmente en
  hilos. Serían dos formas de hablar con las fuentes para ganar poco: con rutas síncronas, un proceso atendió entre
  435 y 520 peticiones por segundo a `/me` con 50 clientes ([medido](../api.md#memoria-y-rendimiento)).
- **Varios procesos** (`workers > 1` o gunicorn). Multiplicarían la memoria de DuckDB y necesitarían un límite de
  peticiones compartido (Redis o Postgres): otro servicio, o una escritura por petición. Si la carga lo pide, la salida
  es un contador compartido.
- **ORM.** Son dos tablas y consultas sencillas; Core deja ver el SQL y no trae cargas perezosas.
- **JWT u OAuth2.** Revocar exige estado en el servidor de todas formas, y el plan no tiene un proveedor de identidad.
  Una clave opaca con HMAC es más simple y se revoca al momento.
- **bcrypt o argon2 para las claves.** Un KDF lento protege contraseñas de poca entropía. Con 256 bits de secreto no
  añade nada, y pondría un cálculo lento a propósito en cada petición.
- **Una tabla de auditoría sin cadena, solo con disparadores.** Su dueño puede quitarlos y editar sin dejar rastro. La
  cadena delata la edición, y el recuento con la cabeza, guardados fuera, delatan el recorte.
- **La auditoría fuera de Postgres** (un log externo o S3 con bloqueo de objetos). Sería más fuerte frente a quien
  administra la base, pero quedaría fuera de la transacción del cambio: un cambio podría confirmarse sin su fila, o al
  revés. El ancla diaria en S3 del barrido de la PR 15 recoge parte de esa ventaja sin perder la transacción.
- **Aislamiento `SERIALIZABLE` en vez del bloqueo consultivo.** Obligaría a reintentar los fallos de serialización en
  cada escritura auditada. El bloqueo ordena las inserciones sin reintentos, y el `prev_hash` único cubre el caso en que
  alguien cambie el aislamiento.
- **Servir los recursos de `/docs` desde la imagen.** Habría que versionar cerca de 1,5 MB de JavaScript de Swagger UI.

## Consecuencias

- **Un solo proceso.** El límite de peticiones y el estado de `/ready` viven en él: reiniciar `api` llena todos los
  cubos, y escalar a varias réplicas exige un contador compartido.
- **El pepper es crítico.** Perderlo o cambiarlo invalida todas las claves emitidas (y, desde la PR 14, los cursores),
  sin recuperación. Es obligatorio en compose: un `.env` anterior sin él impide arrancar cualquier perfil, no solo
  `serving` ([docs/api.md](../api.md#variables)).
- **Lo que la cadena no ve.** Borrar las últimas filas deja una cadena más corta pero entera. Solo lo delata comparar
  `rows` y `head_hash` con una copia anterior, hasta que el ancla diaria de la PR 15 lo haga sola. El rol dueño de la
  tabla, `streamhouse`, que también migra, puede quitar los disparadores; quien además escribe en la tabla puede
  reescribir la cadena desde una fila. Separar el rol que migra del de la aplicación lo endurecería, y queda pendiente.
  Cuando `verify` encuentra una rotura, `rows` y `head_hash` describen las filas intactas anteriores a ella, no la
  tabla entera.
- **La disponibilidad depende de Postgres.** Si la base no responde, las rutas con clave dan 503
  `database_unavailable`, y un acceso que no se puede auditar no se sirve. Una transacción que añadiera a la auditoría
  en `REPEATABLE READ` o `SERIALIZABLE` puede fallar con el error de integridad de `prev_hash`, y eso es un fallo de
  auditoría (503), no un dato inválido.
- **Una transacción que retenga el bloqueo de la cadena** más de 5 s hace fallar con 503 las peticiones auditadas
  mientras dura, en vez de colgarlas; el log (`audit_append_failed`, `cause: LockNotAvailable`) dice por qué.
- **El operador lee seudónimos sin dejar fila.** La lectura de `/admin/audit` solo queda en el log de peticiones. Si
  hace falta en la cadena, la salida es una acción `audit.read`.
- **Lo que hace la CLI no tiene actor en la cadena.** `keys create` y `keys revoke` quedan como `key.created` y
  `key.revoked` con `actor_key_id` y `actor_role` nulos, porque la CLI no tiene identidad propia: quién fue lo dice,
  fuera de la cadena, quién tenía acceso al contenedor.
- **Volver a una imagen anterior no funciona contra una base más nueva.** Con la base en una revisión que la imagen no
  conoce, `api migrate` falla con «Can't locate revision» y `/ready` da `revision X, expected Y`. La política de vuelta
  atrás (migraciones compatibles hacia atrás, o una bajada explícita) se decide al escribir la migración `0002`.
- **`/docs` depende de un CDN.** La CSP del proxy de la PR 18 tiene que permitirlo (`cdn.jsdelivr.net`, y
  `fastapi.tiangolo.com` por el favicon); sin Internet, `/docs` sale en blanco y `/openapi.json` sigue funcionando. Es
  `swagger-ui-dist@5` sin versión exacta ni SRI, cargado en el origen donde se pega la clave: un riesgo conocido que se
  decide con el proxy de producción (servir los recursos desde la imagen o apagar `/docs`).
- **`proxy_headers` necesita `forwarded_allow_ips`** detrás de Caddy (PR 18): uvicorn solo se fía de las cabeceras
  `X-Forwarded-*` que llegan de `127.0.0.1`.
- **Memoria medida**: 76 MiB recién arrancada, 124 MiB en reposo con DuckDB cargado, 131–143 MiB con 50 clientes sobre
  `/me` y hasta 239 MiB de pico del cgroup con 50 clientes sobre `/ready`, el 47 % de los 512 MiB. El límite no cambia
  en esta PR; la PR 15 lo sube a 1 024 MiB para el trabajador de exportaciones.

## Actualización (11-nov-2026)

El límite de `api` no esperó a la PR 15: subió a 1 024 MiB con la PR 14
([ADR-0012](0012-acceso-del-titular-fuentes-frescura-y-formatos.md)). En la verificación de esa PR en un stack real, con
512 MiB, el kernel mató `api` con 40 clientes pidiendo páginas de 10 000 filas, y, una vez escrita cada página dentro de
su hueco del semáforo de DuckDB, los picos medidos siguieron en 623–684 MiB, por encima de 512. Lo decidido arriba sobre
la base no cambia.

## Actualización (11-nov-2026): la vuelta atrás

La consecuencia «Volver a una imagen anterior no funciona contra una base más nueva» se resuelve antes de escribir la
migración `0002`, con una política de vuelta atrás:

- **Los cambios de esquema son compatibles una revisión hacia atrás**: solo se añaden tablas, columnas que admiten
  nulos o tienen valor por defecto, e índices. El código de una revisión funciona sobre una base que va una por
  delante.
- **Las revisiones son números de cuatro cifras** (`0001`, `0002`…), seguidos desde `0001`, y se comparan como
  enteros.
- **Con la base por delante del código**, `api migrate` avisa, no la toca y termina con 0, y la sonda de Postgres de
  `/ready` la da por buena con el detalle `revision X ahead of code Y`. Volver atrás es desplegar la imagen anterior:
  no hay bajadas de revisión.
- **Con la base por detrás o sin migrar**, todo sigue como arriba: `/ready` en rojo y `api migrate` migra.
- **Una revisión que no tiene ningún código** (no son cuatro cifras, o es `0000`) termina `api migrate` con una línea
  y salida 1, sin traza, y deja `/ready` en rojo con `revision X not recognised`.
- **Una revisión publicada no se cambia.** Lo que solo entiende Postgres va en una función propia de cada revisión
  (`postgres_ddl_0001`), y un test fija con una instantánea lo que cada una ejecuta en Postgres, tablas incluidas.
- **Entre revisiones contiguas no cambia lo que la cadena de auditoría hashea.** Si una revisión añadiera a
  `audit_log` una columna que entrara en `canonical_json`, la imagen anterior vería cada fila nueva como
  `row_hash_mismatch` (y la nueva, las antiguas): la cadena fallaría cerrada, pero con un falso incidente en cada
  vuelta atrás. Cambiar lo que se hashea no cabe en una revisión más y pide su propia decisión.

El procedimiento está en el [runbook](../api.md#volver-a-una-imagen-anterior) y las reglas de las revisiones, en
[Migraciones](../api.md#migraciones). Lo decidido arriba sobre la base no cambia.

## Actualización (12-nov-2026): tres destinos de escritura, 1 536 MiB y desde cuándo vale la vuelta atrás

- **La API escribe en tres sitios, no en dos.** El contexto de arriba dice que solo escribe en Postgres «(y, desde la
  PR 15, en el bucket de exportaciones)». Falta el tercero: el prefijo `audit/anchors/` del bucket de calidad, donde el
  barrido escribe el ancla diaria de la cadena de auditoría. Sigue sin escribir nunca en el lakehouse
  ([ADR-0013](0013-concesiones-exportaciones-y-barrido.md)).
- **El límite de `api` es de 1 536 MiB** desde la PR 15: el proceso lleva dos instancias de DuckDB, la de las consultas
  y la del trabajador de exportaciones, y un contenedor que ya había trabajado no cabía en 1 024. Las páginas de 10 000
  filas de la actualización anterior ya no se pueden pedir (el máximo es 4 000), y aquellas medidas eran de un
  contenedor recién creado ([ADR-0013](0013-concesiones-exportaciones-y-barrido.md)).
- **La política de vuelta atrás vale desde la PR 15**, la de la revisión `0002`. La imagen de la PR 14, la de la `0001`,
  no la tiene: sobre una base en `0002`, su `/ready` da `revision 0002, expected 0001` y su `api migrate` falla, porque
  Alembic no conoce esa revisión. Volver de la imagen de la PR 15 a la de la PR 14 no está cubierto; la primera vuelta
  atrás cubierta será la de una imagen con la `0003` a la de la `0002` (`revision 0003 ahead of code 0002`).

Lo decidido arriba sobre la base no cambia.
