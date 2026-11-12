# Rendimiento

Cuánto aguanta el pipeline de streaming en la máquina de desarrollo, medido con `make perf` (`scripts/perf.py`), y
qué cambiaría con diez veces más carga. Los micro-benchmarks (`make bench`) y su umbral en el CI están al final. Cómo
lanzarlo y por qué las pruebas de caos y de rendimiento se hacen así, en el
[runbook](runbook.md#método-de-las-pruebas); qué garantiza el pipeline, en
[Garantías y límites](streaming.md#garantías-y-límites).

## Cómo se mide

`make perf` levanta, para cada tasa, un proyecto de compose aislado y nuevo (`-p streamhouse-perf`, volúmenes
vacíos, sin puertos en el host; no toca el stack local), con la infraestructura y el driver de streaming con sus
cinco queries. Una ejecución corta del productor (5 ev/s durante 10 s) escribe las tablas de referencia que el
driver espera para arrancar; cuando el driver está sano empieza la ejecución medida: el productor en un contenedor
de un solo uso, a la tasa pedida durante 6 minutos (`--run-id perf-<tasa>-<ts>`, semilla 42,
`config/faults-steady.yaml`: los defectos de siempre sin ráfagas). Mientras corre, cada 15 s, el guion toma
`docker stats` (memoria y CPU) y el `/queries` del driver. Al acabar el productor espera a que Bronze y Silver se
vacíen (el mismo criterio que `make chaos`) y entonces:

- Lee el log del driver: una línea `query_progress` por micro-lote, así que las duraciones de los lotes de las cinco
  queries están completas (`/queries` solo enseña el último lote de cada consulta).
- Ejecuta DuckDB sobre las seis tablas tipadas de Silver en un contenedor de un solo uso de la imagen de Spark. Cada
  fila lleva `kafka_timestamp` (cuando el productor la emitió), `ingested_at` (cuando Bronze la escribió) y
  `processed_at` (cuando Silver la escribió). Se descartan los 2 primeros minutos y la ventana medida va del minuto 2
  al 6. La latencia es `processed_at − kafka_timestamp` de las filas emitidas en la ventana (p50, p95, p99 y
  máximo); las filas por minuto de Silver son las que Silver escribió dentro de la ventana, divididas entre 4.
- El retraso de Kafka publicado se mide en tiempo: `ingested_at − kafka_timestamp`, lo que tarda un evento en salir
  de Kafka hacia Bronze, con una estimación en eventos (p95 por la tasa). Las mediciones de esta página son anteriores
  a que el driver registrara `max_offsets_behind_latest` (el `maxOffsetsBehindLatest` de la fuente de Kafka) en cada
  línea `query_progress` y en `/queries`; desde entonces el informe da también `kafka_lag_offsets` (mediana, p95 y
  máximo de los lotes de Bronze de la ventana), que en estos informes es `null`.
- Una serie por minuto (filas, p50 y p95 de latencia, p95 y máximo del retraso de Kafka) dice si la latencia crece:
  la ejecución se da por **sostenida** si la pendiente (mínimos cuadrados) del p95 por minuto dentro de la ventana no
  pasa de +2 s por minuto (una cola que crece 2 s cada minuto es un déficit de un 3 % de la tasa) y el p95 del último
  minuto no pasa del doble del primero. Un pipeline que no da abasto acumula cola y su latencia sube minuto a minuto.

Cada tasa escribe `perf/perf-<tasa>.json` (claves fijas; `perf/` no va a git) e imprime una fila Markdown como las de
abajo. El guion sale con 1 si el productor no lo entregó todo o el pipeline no se vació. Los informes de las cifras
de esta página están en [`docs/perf/`](perf/README.md): antes y después a 1 000 ev/s, la matriz, el techo de 2 450 ev/s
y la prueba de resistencia.

## Condiciones

| | |
|---|---|
| Máquina | Portátil con Intel Core i9-14900HX; WSL 2 con 12 núcleos lógicos y 47 GiB; Docker Engine 29.9.3, Compose 5.7.0. Otros contenedores ajenos al proyecto seguían en marcha (poca carga). |
| Versiones | Spark 4.1.4 (standalone: un master y un worker), Delta 4.4.1, Kafka 4.4.0 (un broker, KRaft), SeaweedFS 4.51, DuckDB 1.5.6, Python 3.12. |
| Recursos | `spark-worker`: 2 núcleos, 2 GiB para ejecutores, límite de 3,5 GB; driver (`streaming`): `spark.driver.memory` 1500m, límite de 3 GB; un ejecutor de 1500m y 2 núcleos (`cores_max` 2). Kafka y SeaweedFS sin límite. |
| Streaming | `trigger_seconds` 5 (las cinco queries), `max_offsets_per_trigger` 50 000 (Bronze), `silver_max_files_per_trigger` 200, `shuffle_partitions` 4, almacén de estado RocksDB con changelog, planificador FAIR con un pool por query. |
| Topics | `ev.telemetry.meter_values` 12 particiones; `status`, `sessions` y `payments` 6; `heartbeat` 3. MeterValues son unas tres cuartas partes de los eventos. |

## Las optimizaciones de Silver (antes y después)

Hasta la PR 9, un lote de Silver hacía, sobre el lote en caché, un `distinct().collect()` de los tipos presentes y
un `isEmpty()` de los rechazados, y después hasta siete commits Delta uno detrás de otro (un tipo tras otro, la
cuarentena y la DLQ), de 2 a 4 s cada uno contra SeaweedFS. La PR 9 cambia tres cosas:

1. Un solo recuento por lote: `groupBy(reason IS NULL, event_type).count()`, recogido una vez (también llena la caché).
2. Los commits de los tipos presentes y de la cuarentena van a la vez, en un `ThreadPoolExecutor` de hasta 4 hilos.
   PySpark ata cada hilo de Python a uno de la JVM y las propiedades locales de Spark son de ese hilo, así que cada
   hilo escritor pone el pool `silver` del planificador FAIR y hereda el grupo de trabajos del micro-lote (para que
   `query.stop()` también cancele sus trabajos). El primer error falla el lote; los commits que ya entraron se saltan
   al repetirlo, por `txnAppId`/`txnVersion`. La DLQ se publica después de la cuarentena, como antes.
3. `spark.databricks.delta.snapshotPartitions` = `shuffle_partitions` (4) en la sesión. Delta reconstruye el estado de
   una tabla con un shuffle de 50 particiones por defecto en cada commit y cada lectura; con logs pequeños eso es casi
   todo sobrecoste de tareas en un worker de 2 núcleos.

Medido a 1 000 ev/s, 6 minutos, la misma semilla y el mismo stack nuevo, antes (imagen con el código de `36e5298`) y
después (las tres a la vez; no se midieron por separado):

| | Antes | Después |
|---|---:|---:|
| Lotes de Silver en la ventana | 5 | 29 |
| Lote de Silver, mediana / p95 / máx. | 42,7 / 44,0 / 44,0 s | 7,2 / 12,4 / 13,8 s |
| Filas por lote de Silver (mediana) | 40 124 | 7 055 |
| Latencia de extremo a extremo p50 / p95 / p99 | 59,2 / 85,9 / 91,1 s | 16,8 / 24,1 / 27,3 s |
| Bronze → Silver p50 / p95 | 54,0 / 82,6 s | 13,1 / 21,9 s |
| Retraso de Kafka (Kafka → Bronze) p50 / p95 | 4,7 / 10,5 s | 3,5 / 7,8 s |
| Lote de Bronze, mediana / p95 | 8,8 / 12,6 s | 6,8 / 9,6 s |
| Lote de `charging_sessions`, mediana | 5,1 s | 2,5 s |
| Filas de Silver escritas por minuto en la ventana | 52 945 | 57 005 |
| CPU media del driver / del worker | 44 % / 193 % | 109 % / 154 % |
| Memoria pico del driver / del worker | 2,10 / 3,15 GiB | 2,33 / 3,18 GiB |

El lote de Silver baja a la sexta parte y la latencia de extremo a extremo, a menos de un tercio. Bronze y las
sesiones también van más rápido: `snapshotPartitions` abarata cada commit Delta, no solo los de Silver, y el worker
trabaja menos (de 193 % a 154 % de CPU media; 200 % son sus dos ranuras de tarea, `SPARK_WORKER_CORES: 2`, y el
contenedor no tiene límite de CPU). "Antes" tampoco era sostenido: su p95 por minuto subía 2,8 s cada minuto (78 →
86 s en la ventana), por encima del criterio; "después", +0,06 s por minuto. El driver gasta más CPU (de 44 % a
109 %): cuatro commits a la vez y más lotes. Con 5 lotes en la ventana, las cifras de "antes" se apoyan en pocos
lotes, pero la diferencia es de un orden de magnitud. Las tres optimizaciones se quedan.

Una salvedad del método: en las ejecuciones publicadas, el drenaje daba el pipeline por vaciado cuando los `batch_id`
de Bronze y Silver no cambiaban durante 30 s (tres sondeos, cada 15 s). Eso pudo cortar el último lote en curso de
"antes", con lotes de Silver de unos 44 s, y dejar su latencia por debajo de la real; las ejecuciones optimizadas, con
lotes de 7 a 8 s, no se ven afectadas. Ahora el drenaje exige además que las queries estén inactivas (el `status` de
`/queries`: sin disparador activo ni datos pendientes) y que Bronze no tenga offsets de Kafka por leer
([Método de las pruebas](runbook.md#método-de-las-pruebas)).

## La matriz: 500, 1 000 y 2 000 ev/s (y 2 450, el techo del simulador)

Con las optimizaciones, un stack nuevo por tasa, 6 minutos y la ventana del minuto 2 al 6. "Filas de Silver por
minuto" son las que Silver escribió dentro de la ventana (las seis tablas tipadas; MeterValues son el 75 %); con
lotes de 7 a 8 s su borde corta algún lote, de ahí que queden un 2–3 % por debajo de lo emitido. Las latencias son de
extremo a extremo (`processed_at − kafka_timestamp`); el retraso de Kafka es `ingested_at − kafka_timestamp`.

| ev/s pedidos | ev/s entregados | Filas de Silver/min | Latencia p50 / p95 / p99 | Kafka → Bronze p95 | ¿Sostenido? |
|---:|---:|---:|---:|---:|:---:|
| 500 | 490 | 28 652 | 16,5 / 24,1 / 26,8 s | 8,5 s | sí |
| 1 000 | 988 | 57 005 | 16,8 / 24,1 / 27,3 s | 7,8 s | sí |
| 2 000 | 1 956 | 113 415 | 17,9 / 24,4 / 26,3 s | 7,2 s | sí |
| 2 450 | 2 390 | 139 256 | 17,2 / 23,5 / 24,9 s | 6,8 s | sí |

Lotes con filas en la ventana, mediana / p95 (y número de lotes):

| ev/s | `bronze` | `silver` | `cp_metrics_1m` | `charging_sessions` |
|---:|---:|---:|---:|---:|
| 500 | 7,0 / 10,1 s (33) | 6,8 / 12,5 s (30) | 0,8 / 1,4 s (29) | 2,4 / 5,3 s (43) |
| 1 000 | 6,8 / 9,6 s (34) | 7,2 / 12,4 s (29) | 1,1 / 1,4 s (29) | 2,5 / 5,5 s (43) |
| 2 000 | 5,5 / 9,2 s (41) | 8,4 / 11,9 s (28) | 1,3 / 3,7 s (27) | 2,7 / 5,8 s (41) |
| 2 450 | 5,5 / 8,7 s (42) | 8,5 / 13,6 s (27) | 1,4 / 4,8 s (26) | 2,7 / 6,9 s (40) |

`site_power_15m` no tiene lotes con filas en 6 minutos: sus ventanas de 15 minutos no se cierran.

Recursos (`docker stats` cada 15 s; memoria pico de toda la ejecución, CPU media dentro de la ventana, 100 % es un
núcleo):

| ev/s | Memoria pico driver / worker / Kafka | CPU media driver / worker / Kafka | CPU pico del worker |
|---:|---:|---:|---:|
| 500 | 2,46 / 2,68 / 0,59 GiB | 110 / 149 / 10 % | 274 % |
| 1 000 | 2,33 / 3,18 / 0,78 GiB | 109 / 154 / 19 % | 252 % |
| 2 000 | 2,43 / 3,38 / 0,74 GiB | 67 / 149 / 32 % | 229 % |
| 2 450 | 2,26 / 3,11 / 0,70 GiB | 79 / 189 / 37 % | 282 % |

Lo que dicen:

- **La latencia no depende de la tasa** entre 500 y 2 450 ev/s: unos 17 s de mediana y 24 s de p95. La marca el
  ciclo de los lotes, no el volumen: un evento espera en Kafka hasta el siguiente lote de Bronze (trigger de 5 s y
  lotes de 5 a 7 s: p95 de unos 8 s), luego al siguiente lote de Silver (otros 7 a 8 s) y Silver escribe con
  `processed_at` al final de su lote. Al duplicar la tasa los lotes llevan el doble de filas y apenas tardan más
  (Silver: de 3 600 a 16 400 filas por lote, de 6,8 a 8,4 s de mediana). El p95 por minuto se mantiene plano en las
  cuatro (de 21 a 26 s), así que ninguna acumula cola.
- **El worker está cerca de saturar sus dos ranuras de tarea a 2 450 ev/s.** El contenedor no tiene límite de CPU
  (solo de memoria); `SPARK_WORKER_CORES: 2` le da dos ranuras, que es lo que mide el 200 %. La CPU media fue de
  149 % entre 500 y 2 000 ev/s (el tiempo de un lote es sobre todo espera de los commits Delta contra el almacén, no
  cálculo) y de 189 % a 2 450; los picos de la matriz, de 229 % a 282 % (332 % en la prueba de resistencia), porque
  los procesos de Python del decodificador y la JVM pasan de las dos ranuras a ratos. Con las ranuras casi siempre
  ocupadas, el margen es poco aunque la latencia aún no crezca.
- **La memoria del worker también va justa**: 3,38 GiB de pico a 2 000 ev/s con un límite de 3,5 GB en compose (el
  heap del ejecutor de 1 500 MB, el del demonio, los procesos de Python del decodificador y RocksDB fuera del heap); la
  prueba de resistencia (abajo) llega a 3,45 GiB.

**Tasa máxima sostenible observada: unos 2 400 ev/s** (2 450 pedidos, 2 390 entregados): la latencia y el retraso de
Kafka siguen planos, pero el worker está cerca de saturar sus dos ranuras de tarea (189 % de media), así que el
techo de este stack está cerca. No se pudo pasar de ahí: con la configuración por defecto el simulador no genera más
de unos 2 500 ev/s (4 000 ev/s piden 15 712 puntos de carga en una región y el máximo es 9 999; el productor sale
con error y lo dice). Encontrar el punto en que Silver empieza a acumular necesitaría un simulador con más flota o
un worker más pequeño.

## Prueba de resistencia: 45 minutos a 500 ev/s

`make perf PERF_RATES= SOAK=45` (aquí, en la misma ejecución que la matriz): un stack nuevo, 45 minutos a 500 ev/s
(1 352 126 eventos, 501 entregados por segundo) y `docker stats` cada minuto. La latencia se mantuvo plana todo el
rato (p50 19,3 s, p95 25,8 s, p99 28,5 s; el p95 por minuto, entre 21 y 29 s sin tendencia) y no hubo reinicios ni
OOM. Memoria (MiB; minuto 0 es el arranque del productor, con el driver recién sano):

| Servicio | Min. 0 | Min. 15 | Min. 30 | Min. 41 | Pico | Pendiente 2.ª mitad | Límite |
|---|---:|---:|---:|---:|---:|---:|---:|
| `streaming` (driver) | 1 437 | 2 450 | 2 404 | 2 294 | 2 656 (min. 24) | −9,2 MiB/min | 3 GB (3 072 MiB) |
| `spark-worker` | 1 637 | 3 010 | 3 391 | 3 299 | 3 454 (min. 39) | +6,1 MiB/min | 3,5 GB (3 584 MiB) |

El último muestreo es del minuto 41: los cuatro minutos finales y el vaciado no dejaron muestras (la causa no quedó
registrada; lo más probable, `docker stats` sin contenedores, que leía todos los del host, incluidos otros ajenos al
proyecto, agotando su tiempo de 120 s bajo carga). El guion ahora pide `docker stats` solo de los contenedores del
proyecto, corta cada orden del muestreo a los 30 s y anota cada muestreo fallido. El resumen tampoco usa ya las
muestras tomadas antes de arrancar el productor (tiempo negativo), y un minuto sin muestra a menos de 2 minutos queda
vacío en vez de tomar la del minuto 41. Dos lecturas en mano con `docker stats` a los minutos 25 y 35
(3 260 y 3 286 MiB del worker; 2 294 y 2 367 del driver) coinciden con la serie.

- **El driver se estabiliza.** Sube en los primeros 5 minutos hasta unos 2,3 GiB y desde ahí oscila entre 2,1 y
  2,65 GiB sin tendencia (pendiente negativa en la segunda mitad): no hay fuga a la vista en 45 minutos. Su pico es
  el 86 % del límite de 3 GB. La duda que dejó la PR 8 ("el driver crece despacio") queda respondida para esta
  duración: crece al arrancar y luego se queda.
- **El worker sigue subiendo, cada vez más despacio**: +1 372 MiB en el primer cuarto de hora (de 1 637 MiB al
  arrancar el productor a 3 010; la resta es de las cifras sin redondear, 1 637,4 y 3 009,5 MiB; el ejecutor ya había
  arrancado con el driver, antes de la ejecución medida, y los procesos de Python del decodificador crecen con la
  carga), +381 entre los minutos 15 y 30, y oscila entre 3,2 y 3,45 GiB después. Su pico es el 96 % del límite. Lo
  esperable: el estado de deduplicación de Silver (RocksDB, fuera del heap) guarda cada `event_id` durante la marca
  de agua de 1 hora, así que en una prueba de 45 minutos todavía está creciendo (a 500 ev/s llegaría a 1,8 millones
  de claves a la hora y a partir de ahí se vaciaría por la cola). Es una inferencia: el progreso no expone el uso de
  memoria de RocksDB por query y no se midió por separado.

No se tocan los límites ni la configuración de RocksDB: los datos no separan cuánto del worker es RocksDB. Queda como
pregunta abierta para la PR 17/18, con lo que hace falta para responderla: una prueba de más de una hora (que pase la
marca de agua), a 2 000 ev/s, registrando `stateOperators[].memoryUsedBytes` y las métricas `rocksdb*` del progreso de
Silver; si RocksDB explica el crecimiento, activar `spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage` con un
`maxMemoryUsageMB` medido, o dar más memoria al worker (hoy 3,5 GB con un ejecutor de 1 500 MB).

## Proyección a ×10 (20 000 ev/s)

Una estimación razonada desde lo medido, no una medición.

- **Kafka.** 20 000 ev/s de unos 400 bytes son unos 8 MB/s: un broker lo aguanta, pero sin réplicas no hay
  tolerancia a fallos. Lo razonable son 3 brokers con factor de replicación 3. Las particiones fijan el paralelismo
  de lectura de Bronze: `meter_values` tiene 12 y el resto entre 3 y 6 (39 en total), suficientes para unos 12 a 16
  núcleos de ejecutor; más allá habría que subir `meter_values` a 24 o 48 (subir particiones cambia el reparto por
  clave, así que se hace con el topic vacío o aceptando el cambio de orden por conector durante la transición).
- **Spark.** A 2 000 ev/s el worker usa 1,5 núcleos de media para las cinco queries (1,9 a 2 450 ev/s, casi sus
  2), y el coste de un lote crece poco
  con las filas (Silver: de 6,8 s con 3 600 filas a 8,4 s con 16 400). A 20 000 ev/s un lote de 5 s de Bronze trae
  unas 100 000 filas y uno de Silver unas 150 000: el decodificador hace unos 50 000 mensajes por segundo y núcleo
  (`make bench`), así que solo decodificar se lleva 3 núcleos-segundo por lote. Hacen falta al menos 3 o 4 workers de
  4 núcleos (12 a 16 núcleos, el mismo orden que las particiones), `spark.cores.max` acorde,
  `spark.sql.shuffle.partitions` y `snapshotPartitions` a 16–32 y `max_offsets_per_trigger` por encima de los 100 000
  que entran en un trigger (hoy 50 000: a 20 000 ev/s Bronze iría siempre detrás). Un driver para las cinco queries
  sigue bastando (a 2 000 ev/s usó 0,7 núcleos); lo que crece es el trabajo de los ejecutores.
- **RocksDB.** El estado de deduplicación de Silver guarda una clave por evento durante la marca de agua (1 hora):
  a 20 000 ev/s son 72 millones de claves, varios GB por encima de los de hoy (×10). Hay que acotar la memoria de
  RocksDB (`spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage` y `maxMemoryUsageMB` por ejecutor), dar disco
  local rápido a los ejecutores para el estado y, si no basta, acortar la marca de agua de la deduplicación (el
  backfill horario recupera lo que llegue tarde). Los agregados guardan estado por conector y ventana, que no crece
  con la tasa sino con la flota.
- **Commits en S3.** El coste fijo de un commit Delta (de 2 a 4 s contra SeaweedFS en local; del orden de 100 a 300 ms
  contra S3 de verdad con pocas peticiones) no crece con las filas, así que más filas por lote abaratan cada fila. Con
  más tasa conviene un trigger algo mayor (10 a 15 s) para Silver y los agregados, que hace lotes más grandes y menos
  commits (y menos ficheros pequeños que compactar), a cambio de 5 a 10 s más de latencia. El `OPTIMIZE` diario pasa a
  ser imprescindible: a 20 000 ev/s Bronze escribe unos 17 000 ficheros al día si cada lote deja uno por partición de
  Kafka con datos.
- **Latencia.** Con el ciclo de lotes de hoy, la latencia de extremo a extremo seguiría en 20 a 30 s mientras ningún
  lote dure más que su trigger; el riesgo a ×10 es que Silver tarde más que su trigger y empiece a acumular, cosa que
  `make perf` detecta (la ejecución deja de ser "sostenida").

## Micro-benchmarks (`make bench`)

`tests/perf` mide con pytest-benchmark, en Spark local (`local[2]`), las piezas de Silver que más cuestan:

| Benchmark | Qué hace | Media en local | Media en el runner |
|---|---|---:|---:|
| `test_decode_10000_mixed_messages` | El decodificador del contrato sobre 10 000 mensajes (2 % malformados), sin Spark | 194 ms (unos 51 000 msg/s) | 264 ms (unos 37 900 msg/s) |
| `test_typed_payload_of_20000_meter_values_rows` | `typed_payload` de unas 15 000 filas de MeterValues (de 20 000 decodificadas, creadas con `createDataFrame`), evaluado con el sumidero `noop` | 318 ms | 567 ms |
| `test_write_silver_batch_of_20000_rows_into_local_delta` | `write_silver_batch` de las 20 000 filas en las siete tablas Delta locales (la DLQ, simulada) | 3,6 s | 7,8 s |

Los tiempos son de la máquina de la tabla de condiciones (medidos mientras corría la prueba de resistencia, así que
con algo de ruido); el módulo entero tarda unos 40 s.

`tests/perf/test_bench_api.py` mide lo que paga cada petición de la API:

| Benchmark | Qué hace | Media en local | Media en el runner |
|---|---|---:|---:|
| `test_canonical_json_of_a_data_read_entry` (PR 13) | El JSON canónico de una entrada de auditoría `data.read` | 7,4–7,8 µs | 8,7 µs |
| `test_chain_hash_of_a_data_read_entry` (PR 13) | Su SHA-256 encadenado | 8,1–8,2 µs | 9,5 µs |
| `test_first_page_of_a_holder_in_a_million_rows` (PR 14) | `fetch_page` de la primera página de 1 000 filas de un titular sobre un millón de lecturas | 8,9–9,2 ms | 19,1 ms |
| `test_middle_page_of_a_holder_in_a_million_rows` (PR 14) | La misma, a partir de su fila 5 000 | 8,9–9,3 ms | 18,9 ms |

- **El millón de lecturas** tiene todas las columnas de `silver_meter_values`, en Parquet por `event_date` (30 días) y
  ordenado por titular dentro del día, como lo deja el Z-order de Silver. Se lee con `read_parquet`, porque generar
  Delta exigiría Spark en el benchmark, y con un cursor de un pool con los límites de la API.
- **Generarlo cuesta 2,8–4,5 s** por sesión, y el fichero entero suma unos 5–6 s en local.
- **Las medias en local** son del portátil de la tabla de condiciones, de dos ejecuciones al escribir el benchmark.
- **Las del runner**, en las dos tablas, salen de la referencia: el artefacto `benchmark` del CI de la PR 14 (commit
  `1ad6837`, 11-11-2026), un AMD EPYC 9V74 (la anterior, del CI de `main` sobre `c34f86c`, era de un Intel Xeon
  Platinum 8573C), sin las muestras de cada ronda (`stats.data`, 1,5 MB que `bench_compare.py` no lee y que el gancho
  `check-added-large-files`, a 512 KB, no admite). Desde que el CI no corre en `main`, la referencia sale del CI de
  una PR ([CONTRIBUTING.md](../CONTRIBUTING.md#ci-y-protección-de-main)).
- **Esa referencia trae ya los siete**, también los dos del millón de filas de la PR 14, que hasta entonces
  `bench_compare.py` marcaba `new`. En la PR 15 ningún benchmark cambia: los de la página piden 1 000 filas, no el
  máximo de una página (que pasa de 10 000 a 4 000,
  [api.md](api.md#memoria-y-límites-de-las-concesiones-y-las-exportaciones-pr-15)), así que la referencia sigue siendo
  comparable.

En el CI, el job Calidad ejecuta todos los micro-benchmarks después de los tests unitarios y `scripts/bench_compare.py`
falla si una media pasa de 3 veces la media de `tests/perf/baseline.json`, una
referencia medida en el propio runner. Solo compara con la misma arquitectura y el mismo sistema operativo (si no,
avisa y sale con 0); el modelo de CPU puede cambiar entre runners de GitHub (EPYC o Xeon) y el umbral de 3 veces lo
absorbe, así que solo se anota. Cómo regenerarla:
[CONTRIBUTING](../CONTRIBUTING.md#micro-benchmarks-y-su-referencia).
