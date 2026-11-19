# Cuadro de mando

Un cuadro de mando en Streamlit para quien opera la plataforma y para quien la evalúa: el estado de la red de carga
(sesiones, energía, ingresos, puntos de carga), el de las suites de calidad y del informe del Art. 10, el del streaming,
las métricas de la API y las alertas de la plataforma, y una demostración de la API de portabilidad. Lee Gold y los
resultados de calidad con DuckDB, pregunta al plano de control del driver con un token de solo lectura, consulta
`/ready` y `/metrics` de la API con su propio token y llama a la API con la clave de un titular de demostración. Las
decisiones y sus alternativas están en el [ADR-0014](adr/0014-cuadro-de-mando-streamlit-sobre-gold.md).

## Arranque

En compose es el servicio `dashboard` del perfil `serving`, junto a la API:

```bash
make docker-build docker-build-spark
COMPOSE_PROFILES=core,streaming,serving make up   # sin streaming también arranca: Salud dirá que no llega al driver
```

Las dos imágenes: la de la aplicación trae el cuadro de mando, y la de Spark, el driver que entiende el token de solo
lectura. Con una imagen de Spark anterior a esta PR, el driver responde 401 a ese token y Salud dice «No se ha podido
consultar el plano de control.».

Se abre en <http://localhost:8501> (`127.0.0.1:8501`, `compose.override.yaml`; el contenedor escucha en todas sus
interfaces y el host solo lo publica en `127.0.0.1`). Desde el host, sin el contenedor, `make dashboard` ejecuta
`streamhouse dashboard serve` con el `.env` en `127.0.0.1:8501` (con el perfil `serving` levantado, ese puerto ya lo
ocupa el contenedor).

`streamhouse dashboard serve`:

1. Lee los ajustes del cuadro de mando (`STREAMHOUSE_DASHBOARD_*`) y los del almacén (`STREAMHOUSE_S3_*`). Si falta
   alguno o no vale (un puerto fuera de 1–65535, una raíz de Gold o de calidad con `*`, `?` o `[`…), sale con 1 y
   nombra cada variable (`Falta la variable …`, `Valor no válido en …`), nunca su valor. Las del almacén son
   obligatorias siempre, también si Gold y la calidad están en raíces locales.
2. Monta una vez la conexión de DuckDB, como la montará la aplicación, y la cierra: un
   `STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT` que cumple el patrón pero DuckDB rechaza, una extensión que no carga o
   un secreto S3 que no se puede crear salen aquí, con 1, un texto fijo y una línea `dashboard_connection_not_set_up`
   con el tipo del error. Montarla no pregunta nada al almacén: el cuadro de mando arranca con el almacén caído.
3. Cede el proceso a `streamlit run` (`os.execv`): el proceso del contenedor es Streamlit, y un `docker stop` le llega
   directamente.

La clave de la demostración y el token de solo lectura son opcionales: sin ellos arranca, y sus páginas dicen que no
están configurados. En el stack de verificación, el contenedor estaba `healthy` 6,6 s después de la orden que lo
recreaba, y la primera página, que monta la conexión y llena la caché, tardó 0,73 s; las siguientes, 0,05–0,17 s.

**El servicio de compose:**

- **Lo que recibe**: las variables del almacén (endpoint, claves, región y los buckets `lakehouse` y `quality`), la URL
  del plano de control (`STREAMHOUSE_ORCHESTRATION_CONTROL_URL=http://streaming:8090`), el token de solo lectura del
  driver, el token de `/metrics` de la API (`STREAMHOUSE_API_METRICS_TOKEN`), los siete umbrales de alertas
  (`STREAMHOUSE_ALERTS_MAX_*`, el mismo ancla `*alert-thresholds` que `streaming_health`), la clave de demostración y el
  enlace a las Data Docs (los tokens, la clave y el enlace con `:-`, vacíos si no están en `.env`). **No recibe** ni el
  pepper de las claves de la API, ni la contraseña de la base, ni el token completo del plano de control.
- **De solo lectura**, con `/tmp` en tmpfs y `HOME=/tmp` (donde Streamlit guarda sus ficheros), usuario 10001,
  `no-new-privileges`, 768 MiB de límite ([Memoria](#memoria)).
- **Healthcheck** en `/_stcore/health`: 200 cuando Streamlit acepta navegadores, sin ejecutar ninguna página.
- **Depende de `api` sano** y resuelve los nombres con un solo intento de 1 s (`dns_opt`), como `api`: con un
  contenedor parado, una página dice en un par de segundos que su fuente no responde (medido abajo).

**Streamlit** se arranca sin navegador, sin estadísticas de uso (la opción y `STREAMLIT_BROWSER_GATHER_USAGE_STATS=false`
en la imagen), sin vigilar ficheros, con `browser.serverAddress=localhost` (sin él, escuchando en todas las
interfaces, Streamlit pregunta a un servicio de Internet la IP pública de la máquina para escribirla en su arranque),
con `client.showErrorDetails=none` (un error que una página no captura llega al navegador como un mensaje genérico, y
su tipo, su texto y su traza, al log) y con `client.toolbarMode=viewer`: el menú de la página trae solo las opciones de
quien mira, sin «Clear cache» ni «Deploy». Vaciar la caché de recursos abriría otra conexión de DuckDB, con otra
puerta, junto a la que retienen las consultas en curso; la interfaz ya no lo ofrece (un cliente fabricado que mande
ese mensaje lo tendrá que frenar el proxy de producción). Su log va al nivel de `STREAMHOUSE_LOG_LEVEL` pero nunca por
debajo de `info` (en `debug`, sus loggers del WebSocket escriben un trozo de cada trama, es decir, del contenido de las
páginas); los del cuadro de mando, en JSON y al nivel del proyecto, como los demás comandos. El favicon es un emoji que
dibuja el navegador, y los iconos de la navegación salen de una fuente que sirve el propio Streamlit: ninguno se pide a
terceros.

## Las seis páginas

Cada página es un guion de `src/streamhouse/dashboard/screens/` que `app.py` navega con `st.navigation`. El directorio
no se llama `pages` a propósito: Streamlit descubre por su cuenta uno con ese nombre junto al guion principal, y la
primera sesión tras arrancar recibía su menú antes que el de la aplicación
([ADR-0014](adr/0014-cuadro-de-mando-streamlit-sobre-gold.md)).

| Página | Ruta | Qué enseña | De dónde | Caché |
|---|---|---|---|---|
| Red | `/` | Ventana «Últimas 24 horas» (por defecto) o «Últimos 7 días»: Sesiones, Energía (kWh), Ingresos con IVA y Puntos de carga activos de las sesiones que **empezaron** en `[ahora − ventana, ahora)`, y debajo las sesiones y la energía de esas mismas sesiones por región (tabla y barras). La leyenda nombra la ventana en UTC | Gold: `fact_charging_session`, `dim_charge_point` | 5 min |
| Punto de carga | `/punto-de-carga` | Un punto (sus identificadores naturales, sin el miembro desconocido) y un rango de días UTC (por defecto los siete hasta hoy): la energía de esos días, la energía por hora UTC (barras) y sus sesiones | Gold: `fact_meter_reading_1min`, `dim_charge_point`, `fact_charging_session`, `dim_site` | 5 min |
| Sesiones | `/sesiones` | Un rango de días UTC y una región («Todas», por defecto, o una con sesiones en esos días): la tabla de sesiones, de la más reciente a la más antigua, con 500 filas como mucho (una línea lo dice cuando hay más), y los histogramas de duración y de energía **de las filas de la tabla** | Gold | 5 min |
| Calidad | `/calidad` | El último día con resultados de los siete hasta hoy (UTC): número de suites, cuántas con fallos críticos y con avisos, el veredicto del informe del Art. 10, la tabla de suites por capa y las métricas del informe; el botón a las Data Docs si `STREAMHOUSE_DASHBOARD_DATA_DOCS_URL` dice dónde se sirven | `s3://<quality>/gx/results/date=<día>/*.json` y `art10/date=<día>/report.json` | 1 h, por día |
| Salud | `/salud` | El estado del plano de control (todas las queries sanas, o cuáles no), una fila por query (sana, activa, último progreso, edad del último progreso, lote, filas, duración, offsets de Kafka por leer, estado en MiB, filas de estado y la frase con que Spark empieza su estado), el mantenimiento en curso, el retraso de Kafka por topic (barras), el heap JVM del driver, el resumen de la API («Peticiones», «% 5xx» y «p95 (ms)» acumulados desde el arranque de la API, rechazos 401 por causa, cola de exportaciones y edad del ancla de la auditoría), las alertas activas y la antigüedad de Gold | `GET /health` del plano de control (token de solo lectura, 5 s); `GET /ready` y `GET /metrics` de la API (`STREAMHOUSE_API_METRICS_TOKEN`, 5 s); Gold | 10 s el plano y la API (con refresco automático cada 10 s); 5 min Gold |
| Portabilidad | `/portabilidad` | Con la clave de demostración, las respuestas de `/me`, `/me/sessions?limit=10` y `/me/data?type=<tipo>&limit=10` (un selector elige el tipo), cada una con `X-Request-ID` propio y su `curl` equivalente con la clave enmascarada (`shk_…****`). Un estado que no es 200 se enseña con su código y su cuerpo | La API (`STREAMHOUSE_DASHBOARD_API_URL`, plazo de 5 s, sin seguir redirecciones) | ninguna |

- **Las definiciones de Red.** Una sesión cuenta por su inicio (`started_at` en la ventana); las que no tienen inicio no
  cuentan. Energía es la suma de `energy_kwh` del recibo e ingresos la de `price_total`, con IVA, en euros; una sesión
  sin recibo cuenta 0. Puntos activos son los puntos de carga distintos con al menos una de esas sesiones, sin el
  miembro desconocido de la dimensión. La tabla por región es de las mismas sesiones que los indicadores: suman lo mismo.
- **Los rangos de días** son días UTC enteros, de las 00:00 del primero al final del último. El selector no tiene
  tope: un rango largo no pesa más que los datos que haya, porque Sesiones nunca trae más de 501 filas y las demás
  consultas agregan.
- **La tabla de sesiones** lleva `session_id`, los identificadores naturales del punto y del sitio (vacíos para el
  miembro desconocido), región, inicio, fin, duración, energía, importe con IVA, motivo del fin y si está completa.
  Nunca una columna del conductor.
- **La energía de un punto** es la de los minutos cerrados de `fact_meter_reading_1min` (`energy_wh` / 1000) por hora
  UTC; las horas sin lecturas no aparecen.
- **La antigüedad de Gold** es ahora menos el `updated_at` más reciente de `fact_charging_session`: el último cambio de
  una sesión que Gold contiene, no la hora de la compilación.
- **Calidad** lee los JSON que escriben `streamhouse quality validate` y `art10-report`. Un fichero roto se deja fuera
  con un aviso `dashboard_quality_file_skipped` en el log; un día con suites y sin informe del Art. 10 dice «Sin
  informe del Art. 10 de ese día». Una raíz de Gold o de calidad con `*`, `?` o `[` no deja arrancar el servicio
  ([Ajustes](#ajustes)): DuckDB la tomaría por un patrón y podría leer otra raíz.
- **Las Data Docs** se publican en el bucket de calidad (`data_docs/`); el cuadro de mando no las sirve. Sin
  `STREAMHOUSE_DASHBOARD_DATA_DOCS_URL`, la página lo dice y no enlaza nada; en compose se fija en `.env`, desde donde
  la recibe el servicio.
- **El estado de una query, en Salud**, es solo la frase con que Spark lo empieza, de una lista cerrada: las de sus
  queries por micro-lotes («Initializing StreamExecution», «Initializing sources», «Waiting for next trigger», «Waiting
  for data to arrive», «Processing new data», «No new data but cleaning up state», «Getting offsets from», «Writing
  offsets to log», «Stopped» y «Terminated with exception»). Lo que Spark pone detrás no se enseña: tras «Getting
  offsets from», la fuente Delta que lee la query, con su ubicación en el almacén; tras «Terminated with exception», el
  mensaje del error con el que murió. Un estado que no empieza por ninguna sale vacío. Los nombres de las queries, de
  la operación de mantenimiento en curso, de los topics de Kafka, de las causas de 401 y de las etiquetas o resúmenes
  de las alertas salen solo si cumplen su patrón simple (hasta 32 minúsculas o `_`, con cifras en las queries y hasta
  64 `[a-z0-9._-]` en los topics); si no, «(nombre no válido)». El plano de control y `streamhouse streaming control`
  siguen dando el texto entero a quien opera.
- **Las alertas de Salud** aplican exactamente las mismas reglas y umbrales (`streamhouse.orchestration.alerts`) que el
  DAG `streaming_health`: las críticas (`driver_unreachable`, `query_unhealthy`, `api_not_ready`,
  `audit_anchor_unreadable` y `disk_high` por encima del 85 %) con `st.error`, las de aviso (`kafka_lag_high`,
  `ingest_idle`, `maintenance_failed`, `api_metrics_unreadable`, `export_queue_stalled`, `export_bucket_large`,
  `sweep_stale`, `disk_high` hasta ese 85 % y `backup_stale`) con `st.warning`, y «Sin alertas.» cuando ninguna
  salta ([observability.md](observability.md#reglas-de-alerta)). Sin `STREAMHOUSE_API_METRICS_TOKEN`, la API no se
  vigila en ese bloque y la página dice «Métricas de la API sin configurar.».

## La caché y la frescura

La caché es de Streamlit, del proceso y **compartida por todas las sesiones del navegador**:

- **Una conexión de DuckDB por proceso** (un cursor por consulta), montada con la misma función que las de la API
  (`streamhouse.lakehouse.duck.store_connections`): el secreto S3, UTC, `STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT`
  (256MB), 2 hilos, conexiones al almacén reutilizadas entre ficheros y un plazo de 3 s con un reintento por operación
  de red. Detrás de una puerta que deja correr como mucho `STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES` consultas a la
  vez, 4 por defecto ([abajo](#la-puerta-de-consultas)).
- **Los ajustes, el cliente del plano de control, el token de métricas de la API y los umbrales de alertas**, uno por
  proceso: un cambio de variables pide recrear el servicio (`docker compose up -d dashboard`). La página no ofrece
  vaciar esta caché: el menú de Streamlit no trae «Clear cache» ([Arranque](#arranque)).
- **Cada lectura guarda como mucho 64 respuestas** (una por combinación de ventana, días, región y punto): Gold, 5
  minutos; la salud del plano de control y las métricas de la API, 10 s; la calidad, una hora y por día (un día nuevo se
  consulta en el acto). **Ninguna lectura que falla se guarda** (ni Gold, ni calidad, ni «Sin resultados de calidad», ni
  el `/health` del driver, ni `/metrics` de la API): el siguiente repintado o refresco vuelve a intentarlo, así que los
  primeros resultados de calidad o la recuperación del driver o de la API salen en el siguiente ciclo, sin esperar a que
  caduque un error guardado (mientras no hay ningún resultado de calidad legible, cada repintado de Calidad vuelve a
  listar hasta siete días del almacén y, si hay ficheros ilegibles, a leerlos y a registrar
  `dashboard_quality_file_skipped` por cada uno).
- **Portabilidad no tiene caché**: cada repintado hace tres llamadas, que cuentan contra el límite de la clave (120
  por minuto, ráfaga de 30, por defecto).

La frescura, página a página:

- **Red, Punto de carga y Sesiones**: Gold se reconstruye cada hora, y cada respuesta se guarda hasta 5 minutos. Los
  indicadores de Red son de la ventana que acababa cuando se calcularon, como mucho 5 minutos antes.
- **Calidad**: el último día con resultados de los siete hasta hoy, guardado hasta una hora.
- **Salud**: los bloques vivos (Plano de control, Retraso de Kafka, Driver, API y Alertas) van en un fragmento
  automático (`st.fragment(run_every=10)`) y **se refrescan solos cada 10 s** sin reejecutar el apartado Gold. Con las
  fuentes sanas, una pestaña abierta (o varias a la vez, porque comparten `st.cache_data(ttl=10)`) cuesta como mucho **3
  llamadas HTTP cada 10 s** — 18 por minuto en todo el proceso, ninguna consulta a DuckDB: una a `GET /health` del
  driver y dos a la API (`GET /ready` y `GET /metrics`; si `STREAMHOUSE_API_METRICS_TOKEN` no está configurado, solo 1
  cada 10 s, 6 por minuto). Mientras una fuente está caída su fallo no se guarda, así que cada pestaña abierta en Salud
  reintenta esa fuente cada 10 s hasta que vuelve. La antigüedad de Gold queda fuera del fragmento y se recalcula al
  abrir o recargar la página sobre el último cambio guardado (5 min de caché): justo después de una reconstrucción puede
  exagerarla hasta 5 minutos, y con el reloj del contenedor por detrás del de Gold dice «menos de 1 min».
- **Portabilidad**: en vivo.
- **Mientras dure su caché, una página sigue enseñando lo último leído** aunque su fuente haya caído (medido abajo).

## La puerta de consultas

Todas las sesiones del navegador consultan la misma conexión de DuckDB, y su `memory_limit` es uno para todas. Sin
nada más, varias consultas grandes a la vez se reparten la memoria hasta que una no cabe: con un mes de Gold, cada
consulta de la tabla de sesiones usa entre 41 y 46 MiB del buffer de DuckDB mientras corre, y en los 244 MiB útiles de
256MB caben cinco; con seis a la vez, una fallaba con `OutOfMemoryException` (medido, [Memoria](#memoria)). Por eso
toda lectura de Gold y de los resultados de calidad pasa por una puerta:

- **Como mucho `STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES` consultas a la vez** (4 por defecto). Una consulta toma un
  hueco antes de abrir su cursor y lo devuelve al cerrarlo, también si falla; el hueco cubre la consulta y la lectura
  de su respuesta, y lo que la página hace después con ella va fuera.
- **Las demás esperan su turno, hasta 2 s.** Una consulta de una página dura unas centésimas con un mes de Gold y cada
  sesión ejecuta las suyas de una en una, así que la cola se despacha en ese plazo salvo con muchas decenas de
  sesiones a la vez o con el almacén caído (abajo). Pasado el plazo, la lectura falla como si su fuente no
  respondiera: la página enseña su texto fijo de siempre («No se ha podido leer Gold.» o «No se han podido leer los
  resultados de calidad.»), y el log, una línea `dashboard_query_wait_timeout` (en vez de la de la fuente ilegible)
  con `source` (`gold` o `quality`), `query` (en Gold, la lectura: `network_kpis`, `sessions`…) y `waited_s` (el
  plazo, 2.0). Lo que falla no se guarda: el siguiente repintado vuelve a intentarlo.
- **Lo que ve quien abre una página cuando hay cola**: el mismo indicador de siempre («Leyendo Gold…», «Leyendo los
  resultados de calidad…»), un poco más; lo medido, en [Lo verificado](#lo-verificado).
- **Los huecos no se reparten por orden de llegada**: una consulta que despierta puede perder el hueco que se acaba de
  liberar frente a otra que llega en ese momento. El plazo es lo que acota cuánto puede durar eso.
- **No pasan por la puerta** la salud del plano de control ni las métricas de la API en Salud (son HTTP), la API de
  Portabilidad ni las sentencias con las que se monta la conexión.
- **Los dos ajustes van atados.** Subir las consultas simultáneas sin subir `STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT`
  devuelve los `OutOfMemoryException` (unos 46 MiB por consulta de sesiones con un mes de Gold); subir el
  `memory_limit` pide subir también el límite de memoria del servicio en `compose.yaml` (768M), que tiene que dar
  sitio también a lo que DuckDB ocupa fuera de ese límite ([Memoria](#memoria)).

## Ajustes

| Variable | Por defecto | Qué es y qué se valida |
|---|---|---|
| `STREAMHOUSE_DASHBOARD_API_URL` | `http://api:8000` | Dónde llama a la API. `http://` o `https://`, con host, un puerto numérico si lo lleva y sin usuario ni contraseña (la clave va aparte); si no, no arranca y el mensaje pone `http://api:8000` de ejemplo |
| `STREAMHOUSE_DASHBOARD_GOLD_URI` | vacía: `s3://<STREAMHOUSE_S3_LAKEHOUSE_BUCKET>/gold` | La raíz de los marts (`<raíz>/<mart>.parquet`). Vacía o en blanco toma el bucket. Con `*`, `?` o `[` no arranca, nombrando la variable: DuckDB la leería como un patrón y leería también otras raíces (`…/gold*` leía `gold-old/` además de `gold/`) |
| `STREAMHOUSE_DASHBOARD_QUALITY_URI` | vacía: `s3://<STREAMHOUSE_S3_QUALITY_BUCKET>` | La raíz de los artefactos de calidad. Vacía o en blanco toma el bucket; con `*`, `?` o `[`, como la de Gold, no arranca |
| `STREAMHOUSE_DASHBOARD_DATA_DOCS_URL` | vacía (sin enlace) | El enlace a las Data Docs: vacía, una ruta de este mismo host que empieza por `/` (no `//` ni `/\`, que un navegador toma por otro host) o una URL `http(s)` con host y sin usuario ni contraseña; ningún espacio ni carácter de control. Cualquier otra cosa para el arranque, nombrando la variable. Compose la reenvía desde `.env` |
| `STREAMHOUSE_DASHBOARD_BIND_HOST` | `127.0.0.1` | Dónde escucha. Compose pone `0.0.0.0` dentro del contenedor |
| `STREAMHOUSE_DASHBOARD_PORT` | `8501` | Su puerto, de 1 a 65535; fuera de ese rango no arranca, nombrando la variable |
| `STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT` | `256MB` | El `memory_limit` de su DuckDB, uno para todas las consultas de todas las sesiones: un entero positivo de `KB`, `MB` o `GB`, comprobado al arrancar (y DuckDB tiene que aceptarlo). Va atado al siguiente y al límite de memoria del servicio ([la puerta](#la-puerta-de-consultas)) |
| `STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES` | `4` | Cuántas consultas corren a la vez en su DuckDB, sumando todas las sesiones del navegador; las demás esperan su turno. Un entero de 1 o más; con 0 no arranca y nombra la variable |
| `STREAMHOUSE_DASHBOARD_DEMO_API_KEY` | ninguno (secreto) | La clave de API del titular de la demostración. Vacía o en blanco cuenta como ausente: la página dice «Clave de demo sin configurar». Con caracteres que no caben tal cual en una cabecera (un salto de línea final, algo que no es ASCII imprimible), la página dice que no es válida, sin enseñarla |
| `STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN` | ninguno (secreto) | El token de solo lectura del plano de control ([streaming.md](streaming.md#el-token-de-solo-lectura)). Sin él, vacío o mal formado, Salud dice «Plano de control sin configurar.» y el log lleva un aviso `dashboard_control_plane_not_configured` que nombra la variable (`missing` o `invalid`), nunca su valor |
| `STREAMHOUSE_ORCHESTRATION_CONTROL_URL` | `http://streaming:8090` | La URL del plano de control, la misma variable que lee Airflow. Una que el cliente rechaza es también «sin configurar» |
| `STREAMHOUSE_API_METRICS_TOKEN` | ninguno (secreto) | El token Bearer de `GET /metrics` de la API (el mismo que lee `streaming_health`). Sin él, vacío o mal formado, Salud dice «Métricas de la API sin configurar.», omite las alertas de la API y escribe un aviso `dashboard_api_metrics_not_configured` con `missing` o `invalid`, nunca el valor |
| `STREAMHOUSE_ALERTS_MAX_OFFSETS_BEHIND`, `…_MAX_IDLE_S`, `…_MAX_EXPORT_WAIT_S`, `…_MAX_ANCHOR_AGE_S`, `…_MAX_EXPORT_BUCKET_BYTES`, `…_MAX_DISK_USED_PCT`, `…_MAX_BACKUP_AGE_S` | `100000`, `1800`, `1800`, `7200`, `10737418240`, `75`, `93600` | Los umbrales de alertas que comparten Salud y el DAG `streaming_health` (ancla `*alert-thresholds` en `compose.yaml`): no negativos; un valor no numérico o negativo muestra el texto fijo de configuración no válida en el bloque Alertas. `disk_high` y `backup_stale` enseñan solo cifras (el uso del disco y la edad de la copia), nunca una ruta ni un error del servidor; en local `disk_high` mira el disco del desarrollador (`…_MAX_DISK_USED_PCT=0` la apaga) y `backup_stale` no salta nunca, porque allí no hay copias que vigilar |
| `STREAMHOUSE_S3_ENDPOINT`, `…_ACCESS_KEY`, `…_SECRET_KEY`, `…_REGION`, `…_LAKEHOUSE_BUCKET`, `…_QUALITY_BUCKET` | los de `S3Settings` | El almacén, siempre obligatorio. El endpoint, con un puerto numérico si lo lleva |

Un puerto que no es numérico o está fuera de rango, en `STREAMHOUSE_DASHBOARD_API_URL`,
`STREAMHOUSE_DASHBOARD_DATA_DOCS_URL` o `STREAMHOUSE_S3_ENDPOINT`, para el arranque con el error de su variable. El
token de solo lectura y la URL del plano de control los lee la página de su entorno (`os.environ`), no de `.env`: para
`make dashboard` desde el host hay que exportarlos (con `STREAMHOUSE_ORCHESTRATION_CONTROL_URL=http://localhost:8090`),
y para la API, `STREAMHOUSE_DASHBOARD_API_URL=http://localhost:8000` (en `.env` vale).

Compose reenvía al servicio los dos ajustes de su DuckDB con sus valores por defecto
(`${STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES:-4}` y `${STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT:-256MB}`) y el
enlace a las Data Docs, vacío si no está (`${STREAMHOUSE_DASHBOARD_DATA_DOCS_URL:-}`), así que se fijan desde `.env`,
donde `.env.example` los trae comentados. El límite de memoria del contenedor (768 MiB) no es una variable: está en
`compose.yaml`.

## Cuando una fuente no está

Cada página captura los errores de sus fuentes y enseña un texto fijo, sin traza. **Nunca enseña una ubicación (una ruta
de Gold, el endpoint, una URL), ni un secreto, ni el texto de DuckDB**, que podría citarlos; del estado de una query,
Salud enseña solo la frase conocida con que empieza ([arriba](#las-seis-páginas)):

| Qué falla | Qué dice la página | Log |
|---|---|---|
| Gold ilegible: el almacén no responde, un mart no está o no es Parquet, o la conexión no se puede montar | «No se ha podido leer Gold.» (Red, Punto de carga, Sesiones y el apartado Gold de Salud) | `dashboard_gold_unreadable` con `query`, `error` (el tipo) y `message`, la primera línea del error con la raíz de Gold sustituida por `<source>` y cualquier otro lugar por `<location>` (o, en vez de `message`, `cause`: el tipo del error de DuckDB, si la conexión no se pudo montar porque no cargó una extensión o no se pudo crear el secreto S3) |
| La calidad ilegible: el almacén no responde o rechaza, o la conexión no se puede montar | «No se han podido leer los resultados de calidad.» | `dashboard_quality_unreadable` con los mismos campos que el de Gold salvo `query`: `error` y `message` (la raíz de calidad como `<source>`), o `cause` |
| Ningún resultado de calidad en los últimos 7 días | «Sin resultados de calidad en los últimos 7 días» | — |
| El plano de control no responde o rechaza | «No se ha podido consultar el plano de control.» | `dashboard_control_plane_unreachable` con el tipo y el estado |
| Sin token de solo lectura, o mal formado | «Plano de control sin configurar.» | `dashboard_control_plane_not_configured`, una vez por proceso |
| Sin token de métricas de la API, o mal formado | «Métricas de la API sin configurar.» (en Salud) | `dashboard_api_metrics_not_configured`, una vez por proceso |
| `GET /metrics` de la API no responde, rechaza o no es texto válido | «No se ha podido llamar a la API de portabilidad.» (en Salud) | `dashboard_api_unreachable` con la ruta (`/ready` o `/metrics`) y el tipo |
| La API no responde en Portabilidad | «No se ha podido llamar a la API de portabilidad.» | `dashboard_api_unreachable` con la ruta, `request_id` y el tipo |
| La API responde un error (429, 503…) en Portabilidad | «La API ha respondido <código>.» y su cuerpo | — |
| Sin clave de demostración | «Clave de demo sin configurar» | — |
| Ajustes del cuadro de mando, del almacén o de los umbrales de alertas no válidos | «La configuración del cuadro de mando no es válida.» | — |

**Medido en el stack de verificación** (con la puerta de cuatro huecos; [Lo verificado](#lo-verificado)), con el
almacén parado y la caché vacía, abriendo Sesiones a la vez con filtros distintos: una sesión enseñó su texto en 1,1 s;
cuatro, en 2,2 s; seis, cinco en 2,2 s y la sexta, que esperó turno, en 4,2 s; doce, diez en 2,3–2,4 s (las que no
consiguieron hueco en 2 s, con `dashboard_query_wait_timeout`) y dos en 4,1–4,2 s. **Seis sesiones con los mismos
filtros se pusieron en fila**: 2,1, 4,1, 6,2, 8,3, 10,3 y 12,4 s. Al volver el almacén, todo se recuperó sin reiniciar
el servicio. Un almacén que acepta la conexión y no contesta es el caso lento, por los plazos de DuckDB (3 s y un
reintento): de 5 a 9 s por consulta, medidos en los tests con un servidor que calla. Con la API parada, Portabilidad
dio su texto en 1,0 s. Sin `dns_opt` (un contenedor de la misma imagen), una página tardó 10,2 s en dar su texto con el
almacén parado, y Portabilidad 7,4 s con la API parada. Al parar `streaming`, Salud lo enseña en el siguiente refresco
en cuanto expiran los 10 s de su última respuesta buena (como mucho **11,2 s después de la orden de parada**, sumando
el segundo que tarda en fallar la consulta siguiente), y una pestaña abierta refresca sola sus bloques vivos cada 10 s
(`st.fragment(run_every=10)`). Como los fallos no se guardan, cuando el driver o la API vuelven el siguiente refresco
muestra sus datos de inmediato.

## Memoria

El límite del contenedor es de **768 MiB**, y suma tres partes:

- **el proceso de Streamlit**: Python, pandas y PyArrow, las sesiones del navegador y las cachés, como mucho 64
  respuestas por lectura: las de Sesiones, de 501 filas o menos; la lista de puntos de carga, entera (668 en la
  verificación); la energía de un punto, una fila por hora de los días elegidos, que no tienen tope; las demás, unas
  pocas filas;
- **el buffer de DuckDB**, que no pasa de su `memory_limit` (`STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT`, 256MB: 244 MiB
  útiles). Ahí van las consultas en curso (cada consulta de la tabla de sesiones usa entre 41 y 46 MiB con un mes de
  Gold, y [la puerta](#la-puerta-de-consultas) deja correr cuatro) y la caché de los ficheros que lee: 69 MiB tras leer
  los de un mes de Gold;
- **lo que queda fuera de ese límite**: lo que DuckDB lee del almacén camino de las respuestas y de pandas, y lo que su
  asignador aún no ha devuelto al sistema. No se midió aparte del proceso: la carga de DuckDB sola (Python, pandas y
  DuckDB, sin Streamlit) llegó a 586 MiB de pico con un buffer que no pasa de 244 MiB, y bajar el `memory_limit` subió
  el pico del servicio en vez de bajarlo (abajo).

**Cómo abre DuckDB.** Con `streamhouse.lakehouse.duck.store_connections`, la misma función que la API, que en cada
instancia enciende el hilo de purga del asignador de DuckDB (`allocator_background_threads`): el que devuelve al
sistema lo que DuckDB suelta. El hilo es del proceso y lo decide la última instancia que se abre o se cierra. El cuadro
de mando abre una sola, con la primera página que lee el almacén, y no la cierra mientras sirve, así que **desde esa
primera página el hilo queda encendido para todo el proceso**; antes no lo está (`serve` abre y cierra otra para
comprobar los ajustes, pero `os.execv` arranca Streamlit desde cero). Nadie más abre DuckDB en ese proceso: si algo lo
hiciera sin el ajuste, lo apagaría. Por eso la página no ofrece vaciar la caché de recursos (el menú de Streamlit no
trae «Clear cache», [Arranque](#arranque)): si se vaciara, la consulta siguiente abriría otra instancia, y si la vieja
se cerrara después (al terminar una consulta que la retenía), el hilo quedaría apagado para todo el proceso. El servicio
no lleva `DUCKDB_JE_MALLOC_CONF` (las cuatro arenas de `api`): su DuckDB usa las arenas por defecto, una por CPU de la
máquina.

### Lo medido, con un mes de Gold

En el stack de verificación, con 768 MiB de límite, la puerta de cuatro huecos y un Gold de 30 días (los marts reales
repetidos hacia atrás: 630 720 sesiones y 15,5 M de lecturas por minuto, en ficheros de grupos de unas 123 000 filas,
como los escribe dbt). Seis sesiones del navegador, simuladas por su WebSocket, recorren las seis páginas sin pausa con
las elecciones más amplias (la ventana de 7 días, el rango de días más amplio, un punto de carga distinto en cada vuelta
y cada una de las seis regiones). Memoria del cgroup cada 0,2 s:

| Carga | Páginas | `memory.current` | Memoria anónima | `memory.peak` | Página: p50 / p95 / la más lenta |
|---|---:|---:|---:|---:|---|
| Contenedor recién creado: una vuelta | 7 | hasta 229 MiB | hasta 221 MiB | 230 MiB | 0,71 s la primera; 0,05–0,16 s las demás |
| Recién creado: seis sesiones, 4 minutos | 4 875 | hasta 452 MiB | hasta 439 MiB | 458 MiB (60 %) | 0,29 / 0,48 / 0,82 s |
| **Contenedor ya usado: otras seis sesiones, 4 minutos (la medida de referencia)** | **4 740** | **hasta 444 MiB** | **hasta 426 MiB** | **465 MiB (61 % de 768)** | **0,30 / 0,47 / 0,82 s** |
| Ya usado: doce sesiones, 2 minutos | 2 520 | hasta 525 MiB | hasta 505 MiB | 534 MiB (69 %) | 0,58 / 0,83 / 1,88 s |
| **La carga de DuckDB sola**, sin Streamlit ni sus cachés: seis hilos con las lecturas más amplias detrás de la puerta, 2 minutos | 17 253 consultas | hasta 573 MiB | hasta 563 MiB | 586 MiB (76 %) | — |

En todas: **ninguna página con error ni excepción, ningún evento `max`, nada en swap y ningún `oom_kill`**. En reposo
tras cada carga, el proceso se queda en 278–283 MiB (264–266 de memoria anónima): retiene lo que el asignador aún no ha
devuelto, pero no crece de una carga a otra. Con doce sesiones llegó a más que con seis. Con el límite anterior, de
512 MiB, una ráfaga de doce sesiones se había quedado en 432 MiB, pero en otra corrida y con más carga en la máquina
(1 980 páginas frente a 2 520), así que las dos cifras no dicen por qué. La carga de DuckDB sola mide la parte de DuckDB
sin la caché de Streamlit delante, que es lo que pasa con muchas combinaciones de filtros distintas.

**Por qué 768 MiB, y por qué no bastaba lo demás** (medido en el mismo stack, con el Gold de 30 días):

- **Con 512 MiB, el límite anterior**, la puerta acababa con los fallos, pero el pico del contenedor ya usado llegaba a
  446 MiB (87 %), y a 451 (88 %) con tres huecos y doce sesiones; la carga de DuckDB sola llegaba al límite, con 2 120
  eventos `max` y 23 MiB en swap. Sin la puerta, seis sesiones daban 4 páginas fallidas de 4 830
  (`OutOfMemoryException`) y 468 MiB de pico.
- **Menos huecos no cambia nada**: con 3, 444–451 MiB, como con 4.
- **Bajar el `memory_limit` lo empeora**: con 160MB (y 3 huecos), 478 MiB (93 % de 512). La memoria que sobra está
  fuera de ese límite.
- **Las cuatro arenas del asignador de `api`** (`DUCKDB_JE_MALLOC_CONF=narenas:4`) no lo evitan: la carga de DuckDB sola
  seguía tocando los 512 MiB (4 eventos `max`), y sin puerta el pico del servicio solo bajaba de 468 a 449 MiB.
- **Sin la caché de ficheros de DuckDB** baja la memoria (425 MiB la carga sola), pero las lecturas van al almacén cada
  vez: 4,7 veces menos consultas en el mismo tiempo, y algunas agotaban el plazo de la puerta.

Con 768 MiB, la medida de referencia (seis sesiones con el contenedor ya usado) queda en el 61 %, doce sesiones en el
69 % y la carga de DuckDB sola en el 76 %.

**Lo que no se midió:** más de 30 días de historia y más de doce sesiones a la vez. **La memoria por consulta depende de
los ficheros de Gold**, que crecen con la historia: Silver y los agregados no tienen retención todavía y Gold se
reconstruye entero desde ellos. Con 30 días, el hecho de sesiones tenía seis grupos de filas, el mayor de unas 123 000
sesiones (menos de una semana al ritmo del simulador); con más historia, las consultas leen más grupos y tardan más, y
la caché de ficheros puede crecer hasta el `memory_limit`. Cuánto pide entonces cada consulta no se ha medido.

### Con unas horas de datos

Antes de la puerta y con el límite de 512 MiB, en el mismo stack, con el Gold de un backfill de tres horas (2 628
sesiones y 64 458 lecturas por minuto) y las mismas seis sesiones:

| Momento | `memory.current` | Memoria anónima | `memory.peak` |
|---|---:|---:|---:|
| En reposo, **antes de la primera página** (sin la conexión de DuckDB ni su hilo de purga) | 48 MiB | 44 MiB | 88 MiB (el `serve` que comprueba la conexión) |
| Primera vuelta por las seis páginas | 165 MiB | 157 MiB | 166 MiB |
| En reposo **tras la primera página** | 152–167 MiB | 145–158 MiB | 169 MiB |
| Una sesión navegando durante un minuto (780 páginas) | hasta 174 MiB | hasta 163 MiB | 177 MiB |
| Seis sesiones durante 5 minutos (5 760 páginas) | hasta 201 MiB | hasta 179 MiB | 203 MiB |
| Contenedor ya usado: otras seis sesiones durante 5 minutos (5 850 páginas) | hasta 211 MiB | hasta 194 MiB | 213 MiB |
| En reposo tras esa carga, 2 minutos | 181 MiB | 166 MiB | — |

Sin errores en las 12 390 páginas. Con pocos datos, DuckDB apenas ocupa: es el proceso de Streamlit. Tras la primera
tanda de seis sesiones se quedó 16 MiB por encima de su reposo (de 145 a 161 MiB de memoria anónima) y tras la segunda,
5 más (166), sin soltarlos en los 2 o 3 minutos siguientes. En la misma medida, `api` (que atiende la página de
Portabilidad) llegó a 331 MiB de `memory.peak` sobre sus 1 536.

### Los límites del perfil `serving` y del stack

Con lo que hay hoy en `compose.yaml`, frente al servidor de producción, uno de 16 GB para todo
([ADR-0001](adr/0001-stack-y-alcance.md)), en el que las tareas de Airflow corren de una en una. Lo medido, de las
verificaciones del cuadro de mando (`docker stats` del stack con `core`, `streaming`, `serving` y el productor en vivo):

| Servicio | Perfil | Límite | Medido |
|---|---|---:|---:|
| `api` | serving | 1 536 MiB | 108–277 MiB en uso; 331 de pico con seis sesiones en Portabilidad |
| `dashboard` | serving | 768 MiB | 465 MiB de pico ya usado con seis sesiones y un mes de Gold; 534 con doce ([arriba](#lo-medido-con-un-mes-de-gold)) |
| `api-migrate` (trabajo, solo al arrancar) | serving | 256 MiB | — |
| `spark-master`, `spark-worker`, `streaming` | streaming | 768, 3 584 y 3 072 MiB | 266–337 MiB, 2,4–2,6 GiB y 2,0–2,3 GiB |
| `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `docker-socket-proxy` | orchestration | 1 024, 1 024, 768 y 64 MiB | — |
| `airflow-init` (trabajo) | orchestration | 512 MiB | — |
| Contenedores de tarea de Airflow, de uno en uno | — | 1 536 MiB | — |
| `kafka`, `objectstore`, `postgres`, `producer` | core, streaming | sin límite | 1,5–1,8 GiB entre los cuatro |

| Suma | Límites |
|---|---:|
| **Perfil `serving`**, servicios de larga duración (`api` y `dashboard`) | **2 304 MiB** (2 560 con `api-migrate`) |
| Servicios de larga duración con límite, todo el stack (`serving` 2 304, `streaming` 7 424, `orchestration` 2 880) | **12 608 MiB (12,3 GiB)** |
| Más una tarea de Airflow | 14 144 MiB (13,8 GiB) |

Los límites fijos suman 12,3 GiB, y con una tarea de Airflow, 13,8 GiB: contando los 16 GB como 16 GiB, quedan unos
2,2 GiB para el sistema, la caché y los cuatro servicios sin límite, que ocupaban 1,5–1,8 GiB. Los recortes, si hacen
falta, los decide la infraestructura de producción.

## Lo que no muestra

- **Nada personal fuera de Portabilidad.** Las consultas de Gold no devuelven ninguna columna del conductor; los datos
  de un titular solo salen de la API, con su clave, y quedan en su auditoría.
- **Ni Silver, ni Delta, ni Postgres.** Gold se reconstruye cada hora y es lo que el cuadro de mando enseña; lo que
  pasa en los últimos minutos está en la API (`freshness=live`) y en el plano de control.
- **Ni el mantenimiento ni el backfill**: el token de solo lectura no puede lanzarlos.
- **Ni las Data Docs**, que sirve otro (arriba).

## Límites

- **No tiene autenticación propia.** En compose escucha en todas las interfaces de su contenedor (`0.0.0.0`) y el host
  solo lo ve en `127.0.0.1:8501`, pero cualquier contenedor de la red del proyecto llega a `dashboard:8501` sin
  credencial alguna (la verificación entró así); `make dashboard`, desde el host, escucha en `127.0.0.1`. Exponerlo
  (TLS, una identidad delante, las cabeceras de seguridad, el rechazo de los WebSocket de otro origen) es cosa de la
  infraestructura de producción. Ante
  un WebSocket cuyo `Origin` no coincide con su `Host`, Streamlit compara el origen con varias direcciones, entre ellas
  su IP pública, que consulta a `checkip.amazonaws.com`, y `server.corsAllowedOrigins` se mira después, así que no lo
  evita: lo cerrará el proxy.
- **Un solo proceso.** La caché es suya; no hay réplicas.
- **Las claves S3 son las de todos**: su conexión solo lee, pero la credencial no lo impone. Una identidad de solo
  lectura en el almacén llegará con la infraestructura de producción.
- **Una consulta que no cabe en el `memory_limit` falla, limpia.** El contenedor es de solo lectura y el directorio
  temporal de DuckDB (`.tmp`, relativo a `/app`) no se puede crear, así que no puede volcar a disco: en dos sondas con
  el contenedor como el del servicio (una agregación de 20 M de grupos y una ordenación de 40 M de filas) falló en 0,4
  y 0,5 s con `IOException` («Failed to create directory ".tmp": Read-only file system»). Sin la puerta, con un mes de
  Gold, varias consultas de sesiones a la vez fallaron con `OutOfMemoryException` (desde seis a la vez) y, con doce,
  también con esa `IOException`. En los dos casos la página enseña su texto fijo, sin colgarse. Con un mes de Gold y los
  valores por defecto (cuatro huecos y 256MB) no falló ninguna en las cargas medidas; pero la puerta reparte turnos, no
  memoria: con más historia, o con una consulta mucho mayor que las de hoy, una podría no caber, ni siquiera sola.
  Darle a DuckDB un directorio temporal es cosa de la infraestructura de producción.
- **Con el almacén caído, la misma página con los mismos filtros se pone en fila.** Streamlit calcula cada lectura de
  una en una por argumentos, y lo que falla no se guarda: cada sesión que abre esa misma página espera a que falle la
  de antes, unos 2 s por sesión (medido en [Lo verificado](#lo-verificado)). Con páginas o filtros distintos no pasa.
  Ya era así antes de la puerta, que no lo empeora.
- **Los huecos de la puerta no se reparten por orden de llegada** (arriba): el plazo de 2 s acota la espera.
- **El `curl` de Portabilidad lleva la URL con la que el cuadro de mando llama a la API**
  (`STREAMHOUSE_DASHBOARD_API_URL`), que en compose es la interna, `http://api:8000`: para ejecutarlo desde el host hay
  que cambiarla por la que publica la API, `http://localhost:8000`.
- **Gold crece con la historia.** Silver y los agregados no tienen retención todavía y Gold se reconstruye entero desde
  ellos, así que cada mes de funcionamiento suma otro mes a los ficheros que leen las páginas. Lo medido aquí es con un
  mes; con más, las consultas leen más y tardan más, y no se ha medido.
- **Las rutas**: `/red` no existe (Red solo está en `/`), y una ruta desconocida abre Red.

## Lo verificado

En un proyecto de compose aislado (sin `compose.override.yaml` ni puertos publicados, con sus propias imágenes, red,
volúmenes y secretos), con los perfiles `core`, `streaming` y `serving` y el productor en vivo. Gold, de un backfill de
tres horas a 50 ev/s (540 996 registros; 2 628 sesiones de seis regiones, 668 puntos de carga, 64 458 lecturas por
minuto) y una ejecución de las ocho suites de calidad y del informe del Art. 10. Las peticiones salieron de
contenedores de un solo uso en la red del proyecto: un cliente del WebSocket de Streamlit, como un navegador, y
`AppTest` con el entorno del servicio.

- **Las seis páginas** abren con datos y sin error ni excepción. La primera ejecución de una sesión recibe un solo
  mensaje de navegación, con las seis rutas en castellano, y cada ruta abre su página; `/red` y `/quality` abren Red.
- **Red cuadra con Gold**: los cuatro indicadores y la tabla por región, iguales a una consulta directa con DuckDB para
  el mismo instante, con las dos ventanas y con un instante que corta los datos (1 512 sesiones, 23 662,490 kWh,
  10 167,62 € y 634 puntos activos en las dos).
- **Punto de carga y Sesiones** con un punto y filtros reales: la energía, los recuentos y las filas (las tres primeras
  y, en una región de 903 sesiones, las 498–500 de la tabla de 500) iguales a la consulta directa.
- **Calidad** enseña el último día del bucket (8 suites, una con avisos, el informe del Art. 10); sin
  `STREAMHOUSE_DASHBOARD_DATA_DOCS_URL`, sin enlace, y con `/quality/`, con él.
- **Salud**: con el token de solo lectura, el estado de las cinco queries, su edad de progreso, estado, retraso de Kafka
  y heap del driver, además del resumen de `/metrics` de la API y las alertas; sin los tokens, sus avisos de «sin
  configurar»; contra el driver real, el token de solo lectura recibe 403 en las cuatro rutas de operación sin que se
  ejecute nada. Al parar `streaming`, la página lo enseña en cuanto expira su respuesta anterior (como mucho 11,2 s
  después de la orden de parada, por debajo de los 15 s de la fase) y refresca sus bloques vivos cada 10 s.
- **Portabilidad**, con la clave de un titular creada con `api keys demo`: `/me`, sus 2 sesiones y 10 lecturas; el
  `curl` lleva la clave enmascarada y la página no la enseña; con `api` parada, su texto fijo en 1,0 s; todas sus
  peticiones, de 10 filas, recibieron 200.
- **El almacén caído**: con la caché caliente, las páginas siguen enseñando lo último leído; con la caché vacía, cada
  página da su texto fijo en 1–2 s, unos 4 s la que espera turno, y la misma página con los mismos filtros en fila
  (cifras arriba, en [Cuando una fuente no está](#cuando-una-fuente-no-está)); ni ubicaciones ni secretos en la página
  ni en el log; al volver el almacén, todo vuelve sin reiniciar el servicio.
- **Nada sale de la máquina**: un contenedor que compartía el espacio de red del servicio capturó cada trama desde
  antes de que Streamlit escuchara y durante 19 minutos de carga (362 653 tramas): todas entre la red del proyecto o
  de loopback, salvo tramas de enlace local (ARP, IPv6 de enlace local y difusiones DHCP del puente), y las únicas
  consultas de DNS fueron `api`, `objectstore` y `streaming`. Ninguna a `checkip.amazonaws.com`, a `fonts.gstatic.com`
  ni de estadísticas de uso.
- **Logs**: en los del cuadro de mando y de `api`, ningún secreto del entorno, ni la clave de demostración, ni el
  seudónimo del titular, ni una ubicación del almacén, ni una traza.
- **Con un mes de Gold y la puerta**, ninguna página fallida en ninguna de las cargas (seis y doce sesiones), ni con 3
  ni con 4 huecos; con 4, las consultas esperaron turno 16 veces en 4 minutos de seis sesiones (0,05 s de mediana, 0,57
  como mucho) y ninguna en la ráfaga de doce: la puerta casi nunca actúa. Las cifras de memoria, [arriba](#memoria).

## Runbook

### Salud dice «Plano de control sin configurar.»

El servicio no tiene el token de solo lectura, o lo tiene mal formado. Un `.env` anterior a esta PR no lo lleva, y las
imágenes anteriores no lo entienden (el driver vive en la de Spark):

```bash
printf '\nSTREAMHOUSE_STREAMING_CONTROL_READ_TOKEN=%s\n' "$(openssl rand -hex 24)" >> .env
make docker-build docker-build-spark          # si las imágenes son de antes de esta PR
docker compose up -d streaming dashboard      # los dos lo leen al arrancar
```

Tiene que ser distinto de `STREAMHOUSE_STREAMING_CONTROL_TOKEN` (si es igual, el driver no arranca y lo dice) y ASCII
imprimible sin espacios alrededor. El log de `dashboard` dice cuál de las dos variables falta o no vale
(`dashboard_control_plane_not_configured`).

### Salud dice «No se ha podido consultar el plano de control.»

El driver no responde: el perfil `streaming` no está levantado, el contenedor está parado o reiniciándose, o el
driver no tiene el token de lectura (responde 401): no se recreó tras añadirlo a `.env`, o su imagen es anterior a esta
PR (`make docker-build-spark` y `docker compose up -d streaming`). `make streaming-health` y `docker compose logs
streaming` dicen cuál; el [runbook de streaming](runbook.md#muere-el-driver-de-streaming), qué hacer. Los fallos de
`/health` y de `/metrics` no se guardan en la caché, y una pestaña abierta en Salud refresca sus bloques vivos cada
10 s: cuando el driver o la API vuelven, el siguiente refresco ya enseña su estado sano. Si el bloque API dice
«Métricas de la API sin configurar.», añade `STREAMHOUSE_API_METRICS_TOKEN` en `.env` (por ejemplo con `openssl rand
-hex 24`) y recrea `api` y `dashboard` (`docker compose up -d api dashboard`).

### Una página dice que no está disponible

«No se ha podido leer Gold.» o «No se han podido leer los resultados de calidad.» tienen dos causas, y el log de
`dashboard` (`docker compose logs dashboard`) las distingue: cada lectura que falla deja **una** línea, la de una o la
de la otra.

- **La fuente no responde**: `dashboard_gold_unreadable` o `dashboard_quality_unreadable`, con el tipo del error
  (`error`) y su primera línea sin ubicaciones (`message`), y en Gold la lectura (`query`). Con `IOException`, «Could
  not resolve hostname» es el almacén parado y «No files found», un mart que no está porque Gold no se ha construido
  todavía (`make gold-build`, o el DAG `silver_to_gold_dbt`): mira el almacén (`docker compose ps objectstore`, el
  [runbook](runbook.md#se-cae-el-almacén-s3)). `OutOfMemoryException` es una consulta que no cupo en el
  `memory_limit`: con un mes de Gold y los valores por defecto no ocurrió, así que lo primero es un Gold mayor que lo
  medido (más historia, [Memoria](#memoria)), y después, si alguien subió
  `STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES` sin subir la memoria. Con `cause` en vez de `message`, la conexión no
  se pudo montar (una extensión que no carga o el secreto S3).
- **La cola de la puerta se agotó**: `dashboard_query_wait_timeout` con `source`, `query` y `waited_s` (2.0). Ninguna
  consulta consiguió hueco en 2 s: o hay muchas más sesiones a la vez de las que despacha, o los huecos están ocupados
  por consultas que tardan (con el almacén caído, cada una retiene el suyo unos 2 s hasta fallar). Si el almacén está
  bien y se repite, es carga: no subas las consultas simultáneas sin subir la memoria
  ([la puerta](#la-puerta-de-consultas)).
- «Sin resultados de calidad en los últimos 7 días» no es un error: no ha corrido `quality validate` (`make gx-validate
  DATE=<día>` o el DAG `quality_gx`). Los resultados salen en cuanto existen, al recargar la página: «sin resultados»
  no se guarda en la caché.
- No hace falta reiniciar el servicio cuando la fuente vuelve: las lecturas que fallan no se guardan.

### La API inalcanzable

«No se ha podido llamar a la API de portabilidad.»: `api` está parada o no sana (`docker compose ps api`, y el
[runbook de la API](api.md#la-api-no-arranca-o-no-está-lista)). «La API ha respondido 401»: la clave de demostración
no vale (revocada, o de otra base): crea otra con `make api-keys`, ponla en `.env` y `docker compose up -d dashboard`.
«429»: la página se ha repintado más de lo que deja el límite de la clave; espera un minuto. «503»: la API no llega al
lakehouse.

### Una página lenta

- **La primera visita tras arrancar** monta la conexión de DuckDB y llena la caché: medio segundo de más.
- **Una fuente caída** tarda unos 2 s en dar su texto (los plazos de red y el intento de resolución de 1 s), unos 4 s
  si espera turno en la puerta, y la misma página con los mismos filtros, en fila, unos 2 s por sesión.
- **Gold grande**: las consultas leen los ficheros de Gold del almacén, y cada respuesta se guarda 5 minutos. Con un mes
  de Gold y seis sesiones a la vez, la mitad de las páginas tardó 0,3 s o menos y la más lenta 0,82 s; con doce, 1,9 s
  ([Memoria](#memoria)). Con más historia, más. Mira `docker compose logs dashboard` (cada lectura que falla deja su
  línea) y `docker stats` (768 MiB de límite).
