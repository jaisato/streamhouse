# 0012. Acceso del titular: fuentes, frescura y formatos

- Estado: aceptado
- Fecha: 2026-11-11

## Contexto

La PR 14 da al titular acceso a sus datos: el acceso del Data Act (Art. 4(1)) y del RGPD (Art. 15 y 20(1)), sobre la
base de la PR 13 ([ADR-0011](0011-api-fastapi-postgres-y-auditoria-encadenada.md)). Antes de escribir una ruta hay que
contestar varias preguntas:

- **Qué datos son «suyos».** El lakehouse guarda eventos de la red entera: lecturas con y sin conductor, estados de los
  puntos de carga, latidos, rechazos, agregados por minuto y por sitio y los marts de Gold.
- **De qué tabla se leen.** Silver es el dato bruto validado. Las sesiones están dos veces: en el agregado
  `charging_sessions`, que el driver de streaming actualiza con `MERGE` casi en tiempo real, y en Gold
  (`fact_charging_session`), que dbt reconstruye entero cada hora.
- **Hasta cuándo.** Silver se completa con retraso: la marca de agua de la deduplicación es de 1 hora, y lo que llega
  más tarde lo recupera el backfill horario ([ADR-0007](0007-ventanas-sesiones-y-backfill.md)). Una consulta hasta
  «ahora» puede cambiar mientras se pagina.
- **Cómo se pagina** un resultado que puede crecer mientras se lee, sin que el cliente pueda pedir los datos de otro.
- **En qué formatos**, y cómo se elige uno.
- **Cómo lee la API el lakehouse.** DuckDB bloquea y gasta memoria, y `api` es un solo proceso. La sonda del
  lakehouse de la PR 13 abría una conexión nueva en cada ejecución.
- **Qué pasa si el lakehouse no responde**, o la tabla aún no existe.
- **Qué aguanta en el stack real.** La primera verificación en un stack de compose encontró tres defectos que los
  tests no podían ver:
  - el kernel mataba `api`, de 512 MiB, con 40 clientes pidiendo páginas de 10 000 filas;
  - cada consulta abría una conexión por fichero y agotaba los puertos del contenedor en un minuto;
  - con el almacén caído, el 503 tardaba casi un minuto.

  Se arreglaron en esta misma PR, y sus decisiones (memoria, conexiones y almacén caído) están aquí.

Restricciones: un solo escritor Delta ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)), así que la API solo
lee; todo en UTC; el único identificador personal es `driver_pseudo_id`, el seudónimo HMAC del conductor (con
`pepper_version`); cada acceso se audita antes de responder.

## Decisión

**«Sus datos»** son exactamente:

- las filas de `silver_meter_values`, `silver_session_started`, `silver_session_ended` y `silver_payment_receipts` cuyo
  `driver_pseudo_id` es el suyo: los cuatro tipos de registro de `/me/data`;
- sus sesiones: las filas de `aggregates/charging_sessions` con su `driver_pseudo_id`, en `/me/sessions`.

Quedan fuera `silver_status_notifications` y `silver_heartbeats` (describen el punto de carga, sin conductor), las
lecturas sin `driver_pseudo_id` (un conector en reposo), la cuarentena y Bronze (el registro crudo, rechazado o sin
validar, sin una columna `driver_pseudo_id` fiable por la que filtrar), los agregados por minuto, sitio o región (no son
personales) y Gold.

- **Columnas.** Cada registro lleva todas las columnas de su tabla menos las coordenadas de Kafka y las horas del
  proceso (`topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at`, `processed_at` y `produced_at`): lo que
  dice el evento, dónde y cuándo, más `region` y `event_date` del lakehouse. `schema_version` se exporta.
  `meter_values` lleva `driver_pseudo_id` sin `pepper_version`: no se añaden columnas derivadas al dato bruto. La
  versión del pepper viaja en `session_started` y en las sesiones, y cada lectura enlaza con ellas por `session_id`.
- **Fuentes.** `/me/data` lee siempre Silver. `/me/sessions` lee siempre `aggregates/charging_sessions`, en los
  dos modos de frescura. **La API no lee Gold**: no tiene telemetría por conductor, se reconstruye cada hora y daría a
  las sesiones otra forma según el modo. Las URI salen del bucket de streaming (`STREAMHOUSE_STREAMING_BUCKET`), donde
  viven Silver y los agregados.
- **Una sola forma de sesión.** Las columnas del agregado más `is_complete`, que es cierto cuando han llegado los
  tres eventos (`started_at`, `meter_start_wh`, `ended_at` y `receipt_id` no nulos). `started_at` solo no prueba que
  haya llegado el inicio, porque el evento de fin trae una copia que lo rellena; `meter_start_wh` solo lo trae el
  inicio. Gold (`fact_charging_session`) usa la misma condición. La expresión está definida una vez
  (`SESSION_DERIVED_COLUMNS`, en `api/portability/records.py`) y la usan la consulta y el esquema.
- **Sesiones sin inicio.** Una sesión con `started_at` nulo (el recibo llegó antes que el inicio) sigue siendo
  dato del titular: entra en el resultado con cualquier corte, al final (`ORDER BY started_at NULLS LAST,
  session_id`), y el cursor puede llevar un instante nulo. Con `since` o `until`, que son cotas sobre el inicio, queda
  fuera.
- **Frescura.** El corte es estricto: una página trae lo anterior a `as_of` (`event_time < as_of`; en sesiones,
  `started_at < as_of`).
  - `freshness=settled`, por defecto: `as_of = ahora − settle_seconds` (7 200 s: la marca de agua de 1 hora más el
    backfill horario) y `complete_until = as_of`. En `/me/data`, lo que devuelve ya no cambia: las páginas son
    estables.
  - En las sesiones, el corte acota **el inicio**, y cada sesión sale con su estado **actual**: el agregado se
    reescribe con `MERGE` a medida que llegan el final y el recibo, y la API lee su última versión. Una sesión que
    empezó antes del corte puede traer un final, un recibo y un `updated_at` posteriores, así que la misma página,
    pedida otra vez, puede cambiar; `is_complete` dice si una sesión todavía puede cambiar. Una sesión sin inicio que
    lo recibe pasa a su sitio en el orden: si ese sitio queda en el cursor o detrás de él (en lo ya leído), o si el
    inicio es posterior al `as_of`, no sale en ese recorrido. Lo segundo es lo habitual en `settled`, porque el inicio
    llega casi en tiempo real, después del corte: la sesión, que salía sin inicio (`started_at` nulo), deja de salir en
    las páginas `settled` y vuelve, ya en su sitio, cuando el corte alcanza su inicio. Un cliente que sincroniza vuelve
    a leer las sesiones con `is_complete` falso: desde el inicio de la más antigua o, si alguna tenía `started_at`
    nulo, sin `since`.
  - `freshness=live`: `as_of = ahora` y `complete_until = as_of − settle_seconds`. Llega hasta el último micro-lote de
    Silver; lo que llegue tarde puede aparecer después, detrás del cursor.
  - `partial` es `as_of > complete_until`. Las páginas siguientes de un recorrido toman `as_of` del cursor, y
    `complete_until` se deriva de él igual: un recorrido nunca mueve su corte.
- **Paginación por conjunto de claves** `(event_time, event_id)`, y en sesiones `(started_at, session_id)`. El cursor es
  opaco: base64url sin relleno de `{"v":2,"t":tipo,"f":frescura,"g":concesión|null,"a":as_of,"k":[último_instante|null,
  último_id]}` más un HMAC-SHA256 truncado a 16 bytes con `k_cursor = HMAC-SHA256(pepper, etiqueta del cursor)`, una
  subclave propia como la de las claves. `g` es la vía del recorrido: `null` en las rutas del titular y el id de la
  concesión bajo una concesión (PR 15; la versión 1 no lo llevaba). Mide unos 230 caracteres (unos 280 bajo una
  concesión) y se rechaza por encima de 512. Un cursor alterado, firmado con otra clave, de otro tipo, de otra frescura
  o de otra vía es 400 `invalid_cursor`, sin citarlo. **El titular sale siempre de la clave** (o de la concesión), nunca
  del cursor ni de un parámetro: un cursor ajeno solo trae datos del titular de la clave.
- **Tamaño de página**: `limit` 1 000 por defecto y 10 000 como mucho (`STREAMHOUSE_API_DEFAULT_PAGE_SIZE` y
  `STREAMHOUSE_API_MAX_PAGE_SIZE`). La consulta pide una fila de más para saber si hay página siguiente, y acota
  `event_date` para que DuckDB pode los días que no hacen falta.
- **Formatos.** `format=` gana; sin él decide `Accept`, con sus calidades (RFC 9110); sin `Accept`, JSON.
  - `json`: `{"data": […], "next_cursor", "as_of", "complete_until", "partial"}`.
  - `ndjson` (`application/x-ndjson`), `csv` (`text/csv; charset=utf-8`, RFC 4180 con cabecera) y `parquet`
    (`application/vnd.apache.parquet`, zstd): el corte en las cabeceras `X-Next-Cursor`, `X-As-Of`, `X-Complete-Until`
    y `X-Partial`.
  - Un `format` desconocido es 422 `invalid_request`, como cualquier parámetro que no vale; el 406
    `not_acceptable` queda para un `Accept` que no admite ningún formato.
  - Importes en JSON y CSV como texto exacto. Toda hora en UTC con seis decimales y `Z`; en Parquet,
    `timestamp[us, tz=UTC]`.
  - El CSV no neutraliza fórmulas: la portabilidad debe el valor exacto, y un importe negativo empieza por `-`.
  - La página pasa a Python en lotes de 1 000 filas, nunca entera. Ningún formato se envía por lotes: el cuerpo se
    escribe entero dentro del hueco del semáforo y sale con `Content-Length`.
- **DuckDB en la API**: una conexión por proceso (extensiones `httpfs` y `delta`, el secreto S3, `memory_limit` 256 MB y
  2 hilos) y un cursor por petición, que se pone en UTC al entregarse (un cursor no hereda el `SET TimeZone` de su
  conexión). Un semáforo de `max_concurrent_queries` (4) reparte los cursores. Una petición espera hueco 2 s como
  mucho; si no lo hay, 503 `busy` con `Retry-After: 2`, nunca una cola. Las rutas son síncronas (`def`): la espera
  ocurre en un hilo del pool de Starlette, no en el bucle de eventos.
- **Memoria**:
  - En el hueco se lee la página **y se escribe su cuerpo**; las filas se sueltan antes de devolverlo. Las páginas que
    se leen o se escriben a la vez nunca son más que los huecos. Un cuerpo ya escrito vive hasta enviarse.
  - Los hilos de las rutas síncronas son un ajuste, `request_threads` (16 por defecto, de 4 a 64), que la app fija al
    arrancar (los de anyio eran 40). Con más peticiones simultáneas que hilos, las de más esperan antes de llegar al
    semáforo: es latencia, no `busy`.
  - `api` tiene **1 024 MiB** y Arrow escribe con **jemalloc** (`ARROW_DEFAULT_MEMORY_POOL=jemalloc`). El pool por
    defecto de Arrow, mimalloc, retenía en cada hilo lo que costaba escribir Parquet. La app registra al arrancar qué
    pool usa Arrow.
- **Conexiones**: la conexión de DuckDB reutiliza sus conexiones con el almacén de un fichero al siguiente
  (`SET GLOBAL httpfs_connection_caching`). Compose da a `api` `net.ipv4.tcp_tw_reuse = 1` y los puertos efímeros
  de 1024 a 65535. No se activa ninguna caché de metadatos ni de contenido de HTTP: la sonda lee por httpfs
  `_last_checkpoint`, que cambia.
- **Un lakehouse que no responde**: un error de DuckDB al leer (la tabla aún no existe, un fichero que falta, el
  almacén caído) o una conexión que no llega a prepararse es 503 `lakehouse_unavailable` con `Retry-After: 5`, nunca
  una página vacía, que diría que el titular no tiene datos. No se audita. El log lo registra sin la ubicación.
- **En segundos**: delta-kernel, que lee el log para `delta_scan`, reintenta durante cerca de un minuto y no
  respeta ni los ajustes de httpfs ni una interrupción.
  - La página pregunta antes al almacén por httpfs, con un listado de `_delta_log/_last_checkpoint*` dentro de su
    hueco. Una ruta sin comodín no llegaría al almacén.
  - La conexión fija `http_timeout = 3` y `http_retries = 1`.
  - Compose da a `api` un único intento de 1 s para resolver nombres (`dns_opt`: `timeout:1 attempts:1`): con el
    contenedor del almacén parado, cada resolución costaba unos 5 s.
  - **Ventana residual**: un almacén que cae después de la pregunta, o que lista pero no sirve los ficheros, sigue
    costando el minuto de delta-kernel, con el hueco retenido.
- **`/ready`**: la sonda del lakehouse lee con la conexión compartida, en un hueco del semáforo como una consulta más;
  con todos ocupados durante la espera, sale en rojo con `busy`. Cada resultado se guarda 2 s, así que `/ready` no
  compite sin fin por el semáforo. Lee por httpfs, así que los plazos de httpfs también la acotan.
- **Auditoría**: la página se escribe, después se audita (`data.read` o `sessions.read`, y `grant.data.read` bajo una
  concesión en la PR 15, con `type`, `format`, `freshness`, `rows` y `as_of`) y solo entonces se envía. Una página que
  no se puede auditar no sale (503 `audit_unavailable`); una que no se puede escribir no deja fila.
- **Datos personales**: toda operación con un identificador personal lleva en el OpenAPI su base legal
  (`x-legal-basis`) y la marca `x-personal-data`, y responde con `Cache-Control: no-store`, por un mecanismo común
  (`api/personal.py`): `/me/data` y `/me/sessions` (`Data Act Art. 4(1)`, `GDPR Art. 15`, `GDPR Art. 20(1)`), `/me`
  (`GDPR Art. 15(1)`) y `GET /admin/audit` (`GDPR Art. 5(2)`). Declarar una base legal no es responder con datos
  personales: `/me/data/schema` declara la suya (`Data Act Art. 4(1)`, los metadatos necesarios para interpretar los
  datos), pero es un esquema estático, sin `x-personal-data` ni `no-store`, que una caché puede guardar.
- **Demo**: `streamhouse api keys demo` (`make api-keys`) crea una clave por rol para el conductor con más sesiones del
  agregado (empate: el seudónimo menor) y las escribe una vez en stdout; si falla una, revoca las ya creadas.
- **Rendimiento**: un micro-benchmark mide `fetch_page` sobre un millón de lecturas con la disposición de Silver
  (Parquet por `event_date`, ordenado por titular dentro del día), leídas con `read_parquet`.

## Alternativas consideradas

- **Las sesiones de Gold por defecto y las del agregado solo en `live`** (el plan original). Dos fuentes con dos formas
  de registro, una de ellas reconstruida cada hora, y la API leyendo marts que no son suyos. El agregado ya tiene todas
  las columnas. A cambio, sus páginas no son fijas como las de Silver: el corte acota el inicio y cada sesión sale con
  su estado actual (abajo, en las consecuencias).
- **Paginación por desplazamiento** (`offset`). Una fila que llega o desaparece entre dos páginas desplaza las demás, y
  cada página vuelve a recorrer las anteriores.
- **Cursor sin firma, o estado del recorrido en el servidor.** Sin firma, el cliente podría mover `as_of` o la clave a
  su gusto; con estado, cada recorrido abierto costaría memoria en un proceso con la memoria acotada. La firma
  cuesta un HMAC.
- **Solo `live`.** Las páginas de un recorrido podrían cambiar por los tardíos. `settled` por defecto da recorridos
  estables en `/me/data`; `live` queda para quien pide el tiempo real del Art. 4(1).
- **Una página vacía si el lakehouse no responde.** Diría «no tienes datos». Un 503 dice «inténtalo después».
- **Una cola de consultas en vez de 503 `busy`.** Ocultaría la espera y retendría hilos del pool de Starlette, que
  comparten todas las rutas síncronas, `/ready` incluida.
- **406 para un `format` desconocido.** Era la primera versión de `negotiate`; un parámetro que no vale es un 422 en
  toda la API.
- **Neutralizar fórmulas en el CSV** (un apóstrofo delante de `=`, `+`, `-` o `@`). Cambiaría el dato, y un importe
  negativo dejaría de ser un número.
- **Una conexión DuckDB por petición**, como la sonda de la PR 13: cada una carga las extensiones y crea el secreto
  S3, que costaba unos 60–70 ms y la mayor parte de la CPU de `/ready`.
- **Generar Delta en el benchmark.** Exigiría Spark en el paso de benchmarks del CI; Parquet con la misma disposición
  mide la misma consulta.
- **`pepper_version` en cada lectura.** Sería una columna derivada sobre el dato bruto: la lectura enlaza por
  `session_id` con su inicio, que la lleva.
- **Exportar Bronze o la cuarentena.** Bronze guarda el registro de Kafka sin validar y la cuarentena, lo rechazado:
  ninguno tiene una columna `driver_pseudo_id` fiable por la que filtrar.
- **Enviar NDJSON y CSV por lotes**, la primera versión. Se escribirían después de soltar el hueco, en tantos hilos a
  la vez como hubiera; con 40 clientes y 512 MiB, el kernel mataba `api`.
- **`MALLOC_ARENA_MAX=2`, menos consultas a la vez o menos `memory_limit`.** Medidos, no bajaban el pico de Parquet:
  - `MALLOC_ARENA_MAX=2`: 786 y 842 MiB, y con JSON el pico llegó a 1 024 MiB;
  - `max_concurrent_queries` a 2: 783 MiB;
  - `memory_limit` a 128 MB (medido sin HTTP): 887 MiB.
- **`pyarrow.set_memory_pool` en código.** Solo cambia el pool de las llamadas de Python; el escritor de Parquet usa el
  del C++, que solo cambia la variable de entorno (764 y 748 MiB, frente a 660–685).
- **Las cachés de metadatos y contenido de httpfs** (`enable_http_metadata_cache`,
  `validate_external_file_cache = 'NO_VALIDATION'`). Bajaban la consulta de 280 a 99 y 77 ms, pero guardan el tamaño o
  el contenido de un objeto, y `_last_checkpoint` cambia.
- **Interrumpir la consulta pasado un plazo.** `interrupt()` no corta a delta-kernel en sus reintentos: la consulta
  volvió a los 59,9 s.
- **Un cortacircuitos.** La pregunta previa ya da el 503 en segundos; un cortacircuitos solo tendría sentido para la
  ventana residual.
- **Un intento de 2 s para resolver nombres**, la primera versión. Con el almacén parado, el p95 del 503 fue de 6–10 s
  en cinco tandas, frente a 4 s con 1 s.

## Consecuencias

- **`settled` va 2 horas por detrás.** Es el precio de unas páginas de `/me/data` que no cambian. Quien necesita lo
  último usa `live`, sabiendo que lo más reciente puede completarse después (`partial`, `complete_until`).
- **Las páginas de sesiones no son fijas**, ni con `settled`: cada sesión sale con su estado actual y una sesión sin
  inicio cambia de sitio cuando lo recibe, así que un recorrido en curso puede no verla. `partial` habla del inicio;
  quien sincroniza se guía por `is_complete` y vuelve a leer las sesiones que lo tienen falso.
- **Cambiar el pepper invalida los cursores**, además de las claves: un recorrido a medias vuelve a empezar.
- **Cuatro consultas a la vez.** Una quinta espera hueco hasta 2 s, y solo si ninguno se libera recibe 503 `busy`.
  Medido: 4, 5 y 8 descargas Parquet de 10 000 filas a la vez dieron todas 200, porque cada consulta suelta el hueco en
  una fracción de segundo; `busy` solo aparece con carga sostenida (1–6 de 200 con 40 clientes JSON). `/ready` espera
  igual su hueco: tardó hasta 2,4 s con el semáforo lleno, sin llegar a `busy`. Las cifras están en
  [docs/api.md](../api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14).
- **El coste de una consulta crece con los ficheros sin compactar** de la partición del día: unos 0,7 ms por fichero
  (280 ms con 688 y 516 ms con 1 020). La partición crece unos 12 ficheros por minuto, y `OPTIMIZE` solo corre a las
  02:30. A lo largo del día, cada consulta cuesta más y los 4 huecos sirven menos. Compactar cada hora queda para la
  fase siguiente.
- **Memoria medida**: picos de 623–684 MiB del cgroup con 40 clientes × 5 páginas de 10 000 filas, en JSON y en
  Parquet, sobre 1 024 MiB. Tras la carga quedan 424–530 MiB.
- **Un cliente que no lee retiene memoria.** Un cuerpo ya escrito vive hasta que el cliente lo lee. Un cliente con
  clave que pida páginas grandes y no lea las respuestas, o las lea despacio, retiene esos cuerpos, y no hay tope de
  conexiones ni de peticiones en vuelo por clave: el límite de peticiones (120 por minuto) acota el ritmo, no la memoria
  retenida. Hoy la API solo escucha en local. El tope de conexiones y de peticiones en vuelo por clave es trabajo de la
  PR 18 (infraestructura de producción), con la exposición a Internet.
- **Un intento de 1 s para resolver nombres** (`dns_opt`) rige toda resolución de `api`, Postgres incluido: una
  respuesta perdida o un resolvedor que tarde más de 1 s es un 503. Importa cuando el almacén o la base no estén en el
  DNS de Docker.
- **La auditoría bajo carga.** Con 16 hilos escribiendo JSON, el bloqueo de la cadena pudo tardar más de 5 s: en cinco
  tandas JSON de 200 peticiones, 2 de las 1 000 recibieron 503 `audit_unavailable` (una en cada una de dos tandas); en
  cinco tandas Parquet, ninguna.
- **Un CSV abierto en una hoja de cálculo** puede interpretar como fórmula un texto que empiece por `=`. Es el dato
  exacto: la protección es cosa del programa que lo abre.
- **Las horas en Parquet** son `timestamp[us, tz=UTC]` y en los formatos de texto llevan siempre seis decimales; un
  cliente que compare texto con texto no ve dos formas del mismo instante.
- **El benchmark mide Parquet, no Delta**, y su referencia del runner llega en la PR siguiente.

## Actualización (12-nov-2026)

- **El tamaño de página máximo es de 4 000 filas**, no de 10 000
  ([ADR-0013](0013-concesiones-exportaciones-y-barrido.md)). Con más de 5 000 filas pedidas (la página y una más),
  DuckDB 1.5.6 ordena todas las lecturas del titular en vez de quedarse solo con las de la página, así que la memoria de
  una página crecía con el titular. El ajuste ya no admite más de 4 999.
- **El límite de `api` es de 1 536 MiB** desde la PR 15, no los 1 024 MiB de arriba: el proceso lleva dos instancias de
  DuckDB, la de las consultas y la del trabajador de exportaciones, y un contenedor que ya había trabajado no cabía en
  1 024 ([ADR-0013](0013-concesiones-exportaciones-y-barrido.md)).
- **Las medidas de memoria de arriba** (623–684 MiB con 40 clientes × 5 páginas de 10 000 filas) se tomaron con un
  titular sintético de 25 000 lecturas y **solo con el contenedor recién creado**. Siguen siendo ciertas como medidas de
  entonces, pero no son el peor caso: con uno de 100 000 lecturas, la misma carga pedía 1 044–1 051 MiB. Lo medido con
  la configuración de la PR 15, y con un contenedor que ya ha trabajado, está en
  [docs/api.md](../api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15).
- **«Sin inicio»**, en las sesiones de este ADR, quiere decir **con `started_at` nulo** (el recibo llegó antes que
  ningún evento con hora de inicio). Desde que `is_complete` exige el evento de inicio, también hay sesiones sin ese
  evento que tienen `started_at` relleno (lo trae una copia en el evento de fin): esas van en su sitio del orden y
  salen con `is_complete` falso.

Lo decidido arriba no cambia.
