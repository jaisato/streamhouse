# 0014. Cuadro de mando en Streamlit sobre Gold

- Estado: aceptado
- Fecha: 2026-11-12

## Contexto

La PR 16 cierra la fase 4 ([especificación, §7](../design/2026-11-02-streamhouse-design.md#7-servicio)) con un cuadro de
mando para quien opera la plataforma y para quien la evalúa: el estado de la red de carga, el de las suites de calidad
y el del streaming, y una demostración de la API de portabilidad. El
[ADR-0001](0001-stack-y-alcance.md) ya eligió Streamlit; quedaba decidir cómo lee, con qué credenciales y qué expone.
Las condiciones son las del resto del proyecto:

- **Lo personal, solo para su titular.** Gold guarda el seudónimo del conductor (`dim_driver`) y la API decide quién ve
  qué, con auditoría ([ADR-0011](0011-api-fastapi-postgres-y-auditoria-encadenada.md),
  [ADR-0012](0012-acceso-del-titular-fuentes-frescura-y-formatos.md)).
- **Un solo escritor Delta** ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)): nadie más que el driver
  escribe en el lakehouse, y su plano de control es también la puerta del mantenimiento.
- **Gold se reconstruye entero cada hora** en un Parquet por mart ([ADR-0009](0009-dbt-duckdb-y-marts-parquet.md)), y
  los resultados de calidad se escriben una vez al día en el bucket de calidad
  ([ADR-0010](0010-great-expectations-y-metodologia-del-art-10.md)).
- **16 GB en producción para todo**, y la exposición a Internet la decide la infraestructura de producción (PR 18).

## Decisión

### Streamlit, con navegación propia

- **Streamlit 1.67** en la imagen de la aplicación (extra `dashboard`: `streamlit`, `duckdb`, `pandas` y `numpy`).
  `streamhouse dashboard serve` valida los ajustes (el puerto, de 1 a 65535), monta una vez la conexión de DuckDB para
  fallar al arrancar si no se puede, y cede el proceso a `streamlit run` (`os.execv`), así que las señales del
  contenedor llegan al servidor.
- **Seis páginas con `st.navigation`**: Red, Punto de carga, Sesiones, Calidad, Salud y Portabilidad, con rutas en
  castellano (`/`, `/punto-de-carga`, `/sesiones`, `/calidad`, `/salud`, `/portabilidad`). Red es la de inicio y solo
  vive en `/`. Ninguna ruta toma `/quality/`, que queda para quien sirva las Data Docs.
- **Las páginas viven en `screens/`, no en `pages/`.** Streamlit descubre por su cuenta un directorio llamado
  exactamente `pages` junto al guion principal: con él, la primera sesión tras arrancar recibía antes un menú con los
  nombres de los ficheros y después el de `st.navigation`. Un test comprueba que la versión instalada sigue buscando
  ese nombre y que el directorio no lo lleva.
- **Nada sale de la máquina**, salvo una consulta que queda para producción ([Consecuencias](#consecuencias)): ante
  un WebSocket de otro origen, Streamlit consulta una dirección externa para conocer su IP. Por lo demás, sin
  estadísticas de uso, sin vigilar ficheros, con `browser.serverAddress=localhost` (escuchando en todas las interfaces
  sin él, Streamlit pregunta a un servicio de Internet la IP pública de la máquina para escribirla en su arranque) y
  con un emoji como favicon (un icono de Material de la página se pediría a `fonts.gstatic.com` en cada visita). Un
  error que una página no captura llega al navegador como un mensaje genérico (`client.showErrorDetails=none`); su
  traza, solo al log.
- **Un menú de quien mira** (`client.toolbarMode=viewer`): sin «Clear cache» ni «Deploy». Vaciar la caché de recursos
  abriría una segunda instancia de DuckDB, con su propia puerta, junto a la que retienen las consultas en curso (y
  cerrar la vieja después apagaría el hilo de purga del asignador para todo el proceso, abajo).

### Lee Gold y la calidad con DuckDB, sin pasar por la API

- **Gold** (`<gold_uri>/<mart>.parquet`, por defecto `s3://<lakehouse>/gold`) **y los artefactos de calidad**
  (`gx/results/date=<día>/` y `art10/date=<día>/report.json`, por defecto en `s3://<quality>`), con una conexión de
  DuckDB por proceso montada con la misma función que la API (`streamhouse.lakehouse.duck.store_connections`): el
  secreto S3, UTC, `STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT` (256MB), 2 hilos y plazos de red cortos (3 s y un
  reintento). Un cursor por consulta y todos los valores como parámetros, rutas incluidas.
- **Nunca Silver, Delta ni Postgres, y ninguna columna del conductor.** Las consultas de Gold no devuelven
  `driver_key` ni nada del conductor; lo personal solo se ve en la página de portabilidad, a través de la API.
- **Las raíces no admiten `*`, `?` ni `[`**: DuckDB las tomaría por un patrón y una raíz como `…/gold*` leería también
  la de al lado. Una así no deja arrancar el servicio, que nombra la variable.
- **Un fallo de lectura se registra igual en Gold y en calidad**: el tipo del error y su primera línea sin ubicaciones
  (la raíz y cualquier URL, `host:puerto` o ruta entre comillas), o el tipo del error de DuckDB si la conexión no se
  pudo montar. La página, un texto fijo.
- **Por qué no por la API**: lo que enseñan Red, Punto de carga, Sesiones y Calidad son agregados de toda la red, no
  datos de un titular. La API solo sirve datos por titular, con clave y auditoría, y lee Silver, no Gold. Sacar esos
  agregados por ella exigiría rutas nuevas sin titular y una clave con permiso para toda la red, que es justo lo que
  la API no tiene; leer Gold directamente no toca nada personal.

### La API, solo para la demostración, con una clave de demostración

- **Portabilidad** llama a `/me`, `/me/sessions?limit=10` y `/me/data?type=<tipo>&limit=10` con la clave de un titular
  (`STREAMHOUSE_DASHBOARD_DEMO_API_KEY`, que crea `make api-keys`), y enseña junto a cada respuesta el `curl`
  equivalente con la clave enmascarada (`shk_…****`). Un estado que no es 200 se enseña con su cuerpo: es la respuesta
  de la API, no un error de la página. Sin la clave, la página dice «Clave de demo sin configurar» y el resto del
  cuadro de mando funciona igual.
- **El cliente no sigue redirecciones** y tiene un plazo de 5 s: nunca reenvía la clave a otra dirección, y una API caída
  da su texto fijo en un par de segundos.

### Un token de solo lectura del plano de control

- **`STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`**, opcional y distinto del completo, que el driver acepta solo en
  `GET /health` y `GET /queries`. Con él, cualquier ruta de operación (`/maintenance/*`, `/backfill`) responde 403
  `{"error": "forbidden", "detail": "read-only token"}` con cualquier método, sin ejecutar nada; sin token o con uno
  desconocido, 401 como siempre. Los dos tokens se comparan en tiempo constante y siempre ambos.
- **El servicio `dashboard` solo recibe el de lectura.** Una página web que no tiene autenticación propia no debe poder
  lanzar un `VACUUM` ni un backfill: si alguien llegara a su contenedor o a su entorno, se llevaría un token que solo
  lee. Airflow (el scheduler) conserva el completo; el driver recibe los dos.
- **La forma de los dos tokens se valida al cargar los ajustes** del driver y de `streamhouse streaming control`: ASCII
  imprimible, sin espacios ni saltos de línea alrededor (un salto final de un fichero nunca casaría en el servidor, que
  recorta la cabecera). Uno mal formado para el arranque y nombra la variable, sin enseñar su valor.
- **Salud enseña menos de lo que dice el plano de control.** Del estado de cada query, solo la frase con que Spark lo
  empieza, de una lista cerrada (las de sus queries por micro-lotes: «Waiting for next trigger», «Getting offsets
  from»…), nunca lo que pone detrás: la fuente Delta que lee, con su ubicación en el almacén, o el mensaje del error
  con el que murió. Los nombres de las queries y de la operación en curso, que la página escribe en Markdown, solo si
  son nombres simples. La página no tiene autenticación; el operador tiene el texto entero en el plano de control y en
  `streamhouse streaming control`.

### La caché

- **De Streamlit, del proceso y compartida por todas las sesiones**: la conexión, los ajustes y el cliente del plano de
  control, uno por proceso (`st.cache_resource`); cada lectura guarda como mucho 64 respuestas (`st.cache_data`): las
  de Gold, 5 minutos (se reconstruye cada hora); la salud del plano de control, 10 s; la calidad, una hora, y por día,
  así que un día nuevo se consulta en el acto. Una lectura de Gold o de calidad que falla no se guarda, ni tampoco
  «sin resultados de calidad», para que los primeros salgan en cuanto existen; la salud guarda su respuesta también
  cuando el plano de control no contesta. Ninguna página se refresca sola: la caché acota lo viejo que puede ser lo
  que enseña al abrirla o recargarla.
- **Un solo reloj**: el instante de las páginas sale de una función (`cache.now`), y la ventana de Red se calcula una vez
  para sus indicadores y su tabla por región, que suman lo mismo.

### Una puerta para las consultas

- **Como mucho `STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES` consultas a la vez** sobre la conexión de DuckDB (4 por
  defecto), sumando todas las sesiones del navegador; las demás esperan su turno hasta 2 s y, pasado el plazo, la
  lectura falla con el texto fijo de su página y una línea `dashboard_query_wait_timeout`. El hueco cubre la consulta
  y la lectura de su respuesta. No pasan por ella la salud del plano de control (HTTP) ni la API.
- **Por qué.** Todas las sesiones comparten una instancia de DuckDB y su `memory_limit` (256MB, 244 MiB útiles). Con un
  mes de Gold (630 720 sesiones, 15,5 M de lecturas por minuto), cada consulta de la tabla de sesiones usa entre 41 y
  46 MiB mientras corre: caben cinco a la vez. Medido sin puerta: con seis a la vez, una `OutOfMemoryException`; con
  ocho, tres; con doce, además, `IOException`, porque DuckDB intenta volcar a disco y el contenedor es de solo lectura.
  En el servicio, seis sesiones recorriendo las páginas durante 4 minutos dieron «No se ha podido leer Gold.» 4 veces
  de 4 830. Con el Gold de unas horas no pasaba: el problema llega con la historia.
- **Los dos ajustes van atados**, y compose los reenvía desde `.env`: más consultas a la vez piden más `memory_limit`, y
  más `memory_limit`, más límite de memoria del contenedor.

### 768 MiB para el contenedor

- **El límite del servicio `dashboard` es de 768 MiB**, con la puerta de cuatro huecos y el `memory_limit` de 256MB
  como estaban. Suma el proceso de Streamlit con sus cachés, el buffer de DuckDB (que no pasa de su `memory_limit` y
  guarda las consultas en curso y la caché de los ficheros que lee) y lo que queda fuera de ese límite (lo que DuckDB
  lee camino de las respuestas y lo que su asignador aún no ha devuelto). Esa última parte no se midió por separado,
  pero bajar el `memory_limit` subió el pico en vez de bajarlo.
- **Por qué.** Con la puerta y 512 MiB ya no fallaba ninguna página, pero el pico del contenedor ya usado, con seis
  sesiones y un mes de Gold, llegaba a 446 MiB (87 %), y la carga de DuckDB sola, sin Streamlit ni sus cachés, al
  límite, con 2 120 eventos `max` y 23 MiB en swap. Con 768 MiB: 465 MiB (61 %) el contenedor ya usado, 534 MiB (69 %)
  con doce sesiones y 586 MiB (76 %) la carga de DuckDB sola, sin eventos `max` ni swap
  ([docs/dashboard.md](../dashboard.md#memoria)).

### Un proceso sin autenticación, publicado solo en `127.0.0.1`

- **Un proceso de Streamlit**, sin réplicas: la caché es suya.
- **Sin autenticación propia.** Escucha en todas las interfaces de su contenedor y en local el host solo lo ve en
  `127.0.0.1:8501` (`compose.override.yaml`); cualquier contenedor de la red del proyecto llega a él sin credencial.
  Exponerlo (TLS, identidad, cabeceras) es cosa del proxy de producción.

## Alternativas consideradas

- **Otra herramienta de cuadros de mando** (Grafana, Superset, Metabase). Traen autenticación y paneles hechos, pero
  son otro servicio con su propia base de metadatos y su memoria, otra forma de conectarse a Parquet en S3 y otra
  configuración que versionar; ninguna enseña de forma natural la demostración de la API con su `curl`. Streamlit
  reutiliza el código Python del proyecto (la conexión de DuckDB, el cliente del plano de control, los ajustes) y se
  prueba con `AppTest` en el CI.
- **Leer por la API.** Ver arriba: haría falta una clave con permiso sobre toda la red y rutas sin titular, que la API
  no tiene a propósito, y Gold no es una fuente de la API.
- **El token completo del plano de control.** Era lo que hacía `ControlClient.from_env` y lo más sencillo, pero daba a
  una página sin autenticación el poder de lanzar el mantenimiento y el backfill.
- **Las páginas en `pages/`**, como sugiere la documentación de Streamlit: ver arriba, el menú doble de la primera
  sesión.
- **Para las consultas que no cabían, más memoria en vez de la puerta**: con un `memory_limit` de 384MB salían bien seis
  y ocho consultas a la vez, pero doce no (cinco `IOException`): solo aplaza el problema y suma 256 MiB al perfil
  `serving`.
- **Un directorio temporal para DuckDB**, para que volcara en vez de fallar: en un tmpfs contaría contra la memoria del
  contenedor (como se descartó para la API, [ADR-0013](0013-concesiones-exportaciones-y-barrido.md)); en un volumen, es
  disco y configuración que decide la infraestructura de producción.
- **Los ajustes del asignador de la API** (`DUCKDB_JE_MALLOC_CONF=narenas:4` y el pool jemalloc de Arrow): el pico del
  contenedor bajó de 467,7 a 448,6 MiB y siguieron saliendo `OutOfMemoryException` (2 de 4 320 páginas).
- **Para el pico del contenedor, en vez de subir su límite**: menos huecos (con 3, 444–451 MiB en 512, igual que con 4);
  un `memory_limit` menor (con 160MB, 478 MiB: peor, porque lo que sobra está fuera de ese límite); las arenas del
  asignador de la API (la carga de DuckDB sola seguía tocando el límite); quitar la caché de ficheros de DuckDB (baja la
  memoria, pero las lecturas son 4,7 veces más lentas y agotan el plazo de la puerta).
- **Servir las Data Docs desde el cuadro de mando.** Viven en el bucket de calidad (`data_docs/`): servirlas desde aquí
  sería hacer de proxy del almacén en un servicio sin autenticación. El enlace queda apagado hasta que
  `STREAMHOUSE_DASHBOARD_DATA_DOCS_URL` (que compose reenvía desde `.env`) diga dónde las sirve otro (el plan de
  producción las pone en `/quality/` del proxy).

## Consecuencias

- **Lo que hereda la infraestructura de producción (PR 18)**:
  - **la exposición**: TLS, una identidad delante del cuadro de mando (no tiene usuarios) y el rechazo de los WebSocket
    de otro origen; ante uno de otro origen, Streamlit vuelve a consultar su IP pública para compararla, y
    `server.corsAllowedOrigins` no lo evita porque se mira después;
  - **las cabeceras** de seguridad (CSP, `X-Frame-Options`), que Streamlit no pone;
  - **una identidad de solo lectura en el almacén**: hoy el cuadro de mando usa las mismas claves S3 que el resto, con
    permiso de escritura; su conexión solo lee, pero la credencial no lo impone.
- **Memoria**: 768 MiB de límite, con una instancia de DuckDB de 256MB. El hilo de purga del asignador de DuckDB lo
  arranca la conexión del cuadro de mando al abrirse, con la primera página que lee el almacén, y vale para todo el
  proceso mientras viva: nadie más abre DuckDB en él, y la interfaz no ofrece vaciar la caché de recursos. Un cliente
  fabricado que mande el mensaje de vaciarla sí podría (Streamlit no le pide permisos): frenarlo es cosa del proxy de
  producción. El perfil `serving` suma 256 MiB más que con 512.
- **Gold crece con la historia**: Silver y los agregados no tienen retención todavía, así que lo que lee cada página
  crece cada mes. Lo medido es con 30 días y hasta doce sesiones; más historia o más sesiones piden medir otra vez.
- **Frescura acotada por la caché**: al abrirla o recargarla, una página puede enseñar Gold de hasta 5 minutos antes de
  lo último construido y la salud del streaming de hasta 10 s antes; ninguna se refresca sola, y mientras dure su
  caché, una página sigue enseñando lo último leído aunque su fuente haya caído.
- **El cuadro de mando no deja rastro de quién mira**: no hay usuarios ni auditoría propia. La página de portabilidad
  sí queda en la auditoría de la API, como lecturas del titular de demostración.
