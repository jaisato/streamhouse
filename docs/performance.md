# Rendimiento

Cuánto aguanta el pipeline de streaming en la máquina de desarrollo, medido con `make perf` (`scripts/perf.py`), qué
consigue y qué cuesta la compactación horaria en un día simulado (`make perf-day`), y qué cambiaría con diez veces más
carga. Los micro-benchmarks (`make bench`) y su umbral en el CI están al final. Cómo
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
de esta página están en [`docs/perf/`](perf/README.md): antes y después a 1 000 ev/s, la matriz, el techo de 2 450 ev/s,
la prueba de resistencia y el día simulado.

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
  carga), +381 entre los minutos 15 y 30, y oscila entre 3,2 y 3,45 GiB después. Su pico es el 96 % del límite.
  Entonces se atribuyó, sin medirlo, al estado de deduplicación de Silver (RocksDB, fuera del heap), que guarda cada
  `event_id` durante la marca de agua de 1 hora y en 45 minutos todavía estaría creciendo.

El [día simulado](#la-memoria-en-el-día-simulado) midió esa pregunta, abierta aquí para la PR 17/18: una ejecución de
más de una hora, a 500 ev/s, con el estado de cada query registrado (`stateOperators[].memoryUsedBytes` y
`numRowsTotal`). **Lo que declara Spark del estado no explica el crecimiento del worker**: Silver llegó a unos 3,6
millones de filas hacia el minuto 120 y se quedó ahí, con unos 42 MiB declarados (93 de pico), mientras el worker
crecía unos 3 GiB, pasaba de 3,5 GB y tenía cuatro OOM. El cálculo de los límites propuestos desde esas cifras y su
comparación con el presupuesto de producción están en
[Dimensionamiento para producción](#dimensionamiento-para-producción); aquí no se tocan ni los límites de
`compose.yaml` ni la configuración de RocksDB.

## La compactación horaria: un día simulado

`make perf-day` (`scripts/perf.py --day`) mide lo que cambia la
[compactación horaria](streaming.md#compactación-horaria): cuántos ficheros tiene la partición del día a lo largo del
día, qué paga la API por leerla y cuánto le cuesta cada pasada al streaming. Hacen falta horas reales: los ficheros
salen de los commits y no de los eventos, así que subir la tasa no los multiplica, y sembrarlos antes de arrancar el
driver no sirve, porque `cp_metrics_1m` lee `silver_meter_values` como flujo desde su primera versión y procesaría la
siembra.

Medido el 13-11-2026, de 05:23 a 08:52 UTC, en la máquina de las [condiciones](#condiciones), con el código de la
compactación horaria y el escritor de un fichero por partición y commit
([Silver](streaming.md#una-sola-rama-de-bronze-a-las-tablas) y los agregados):

- **El stack.** Un proyecto de compose aislado y nuevo (`streamhouse-perf-day`, sin puertos en el host) con la
  infraestructura, el driver de streaming y la API (perfil `serving`). En ese proyecto, y solo en él, la API admite
  60 000 peticiones por minuto y clave (ráfaga de 1 000), para que la carga no reciba 429, y la memoria se mide con el
  límite que se explica en [La memoria en el día simulado](#la-memoria-en-el-día-simulado).
- **La carga.** El productor a 500 ev/s durante 190 minutos (semilla 42, `config/faults-steady.yaml`). La primera hora
  es el «antes» de la compactación, ya con un fichero por commit; las pasadas de los minutos 60, 120 y 180
  (`POST /maintenance/compact`, lo mismo que `make compact`) dan tres ciclos del «después».
- **Cada 5 minutos**, los ficheros vivos de las particiones de ayer y de hoy de las once tablas (DuckDB, los ficheros
  distintos de un `delta_scan`: no cuenta los sustituidos que siguen en el almacén hasta el `VACUUM`); 100 lecturas de
  `/me/data?type=meter_values` y después 100 de `/me/sessions`, a 10 por segundo, con la clave del titular con más
  sesiones (primera página y tamaño por defecto; la clave va en un fichero, nunca en la línea de órdenes, en el log ni
  en el informe), y tras cada ráfaga, los sockets de `api` hacia el almacén. La latencia de la API se cronometra con un
  reloj monótono.
- **Cada minuto**, `docker stats` y el cgroup de cada contenedor; **cada segundo**, el reloj de pared frente al
  monótono.
- **Al final**, el vaciado, un backfill de 4 horas, la reconciliación estricta y dos `OPTIMIZE` nocturnos seguidos.
- **Sale con 0** solo si el productor lo entregó todo, el pipeline se vació, la reconciliación da 0 perdidos y 0
  duplicados, ningún contenedor se reinició, no hubo ningún `query_failed` y cada pasada, también las dos nocturnas,
  respondió 200. El veredicto de la memoria no cambia el código de salida. Sale con 2, sin medir, si la ejecución
  cruzaría las 00:00 UTC: la partición de «hoy» cambiaría a mitad de medida.

El informe es [`perf/perf-day.json`](perf/perf-day.json). Los minutos de las muestras, de las pasadas y de la memoria
son los del guion: un reloj monótono desde el arranque del productor.

### El resultado: salida 1

**La medición no salió limpia: `make perf-day` salió con 1** (`ok: false`), con dos fallos:

1. **El backfill de 4 horas respondió 500** (un `Py4JJavaError` en un `count`): murió por
   `java.lang.OutOfMemoryError: Java heap space` en el ejecutor. Dos ejecutores seguidos salieron con el código 52 y
   una tarea falló cuatro veces, a los 48 s de empezar (log del driver).
2. **La reconciliación estricta dio 6 433 eventos perdidos**, 0 duplicados y 0 `pending_late`. Sin el backfill nadie
   restaura los muy tardíos, los más viejos que la marca de agua de Silver
   ([Lo que se descarta y cómo se recupera](streaming.md#lo-que-se-descarta-y-cómo-se-recupera)), y los 6 433 cuadran
   con los 6 453 `VERY_LATE` del productor. Se reparten por tipo como el tráfico: 4 864 de MeterValues, 1 386 de
   Heartbeat, 107 de StatusNotification y 76 de inicios, finales y recibos. `pending_late` es 0 porque son anteriores
   a la marca de agua: el backfill los habría restaurado.

Todo lo demás de la salida se cumplió:

- el productor entregó 5 728 471 de 5 728 471 eventos (502,5 por segundo), sin fallos, y el pipeline se vació;
- ningún contenedor se reinició (los siete `RestartCount`, a 0) y no hubo ningún `query_failed`;
- las tres pasadas y las dos nocturnas respondieron 200;
- ningún duplicado, los 28 650 malformados en la cuarentena y ningún `merge_conflict_retry` ni
  `merge_waited_for_compaction`.

**La compactación no es la causa, aunque lo agrava.** El backfill (de Bronze a Silver) no escribe con
`append_idempotent`, pero lee los ficheros que dejan la compactación horaria y el `OPTIMIZE` nocturno, con grupos de
filas de unos 126 MiB, y leerlos con dos tareas a la vez pide unos 500 MB más de heap que los ficheros pequeños de los
micro-lotes (medido después, sin caché: [El backfill](streaming.md#el-backfill), «La memoria»). Y un backfill de una
ventana de 4 horas a 500 ev/s no se había probado nunca: aquí la ventana cubría toda la ejecución, unos 5,7 millones
de mensajes en un solo trabajo (4 horas enteras a 500 ev/s serían 7,2 millones). Es el mismo límite que ya se vio con
una historia de 8 días ingerida de golpe: 7,87 millones de filas en una ventana de 2 horas, también con el código 52
([local-dev.md](local-dev.md#backfill)). Con el volumen normal de 50 ev/s, una hora son unos 180 000 registros. Lo que
sí coincide con las pasadas es la presión de memoria en el worker: el cgroup tocó por primera vez su límite de medida
al empezar la primera, sin matar nada, y dos de sus cuatro OOM fueron al empezar la segunda y la tercera
([La memoria en el día simulado](#la-memoria-en-el-día-simulado)).

**Lo que dejó pendiente**: partir por horas el backfill de una ventana larga o acotar su memoria, porque uno de una
ventana con millones de registros podía acabar igual. La PR 17 acotó su memoria (abajo).

**Diagnóstico y arreglo (PR 17).** Reproducido en local con una Bronze sintética de la misma forma (5,7 millones de
registros, ficheros compactados de un grupo de filas de hasta 128 MiB): la causa era la caché en el heap de la lectura
decodificada (`persist()`), que moría también sin compactar y con una ventana de 1 hora. La compactación no lo causa,
aunque sus ficheros de un solo grupo de filas suben lo que pide la lectura. El backfill cachea ahora en el disco local
y termina con 768 MB de heap ([El backfill](streaming.md#el-backfill), «La memoria»); en la verificación de 40 minutos
a 500 ev/s leyó 1 244 270 filas en 27,3 s y respondió 200 ([abajo](#esta-pr-frente-al-día-simulado)), a falta de
repetir el día entero.

Lo que mide la compactación (los ficheros, la API, las pasadas, las esperas del candado y los conflictos) sí quedó
medido, y es lo que sigue. La memoria tampoco salió limpia
([La memoria en el día simulado](#la-memoria-en-el-día-simulado)).

### Antes del día: la pasada corta a 500 ev/s

Con el escritor nuevo y antes del día, una ejecución de `make perf` a 500 ev/s (6 minutos, 13-11-2026) frente a la fila
de 500 ev/s de [la matriz](#la-matriz-500-1-000-y-2-000-evs-y-2-450-el-techo-del-simulador) (8-11-2026). Los umbrales
se fijaron antes de medir y son sobre medianas, que no mueve un salto suelto del reloj pero sí uno de +2,7 s cada 30 s
como los del día simulado ([El reloj](#el-reloj)):

| | 8-11 (cuatro ficheros por commit) | 13-11 (uno) | Umbral |
|---|---:|---:|---:|
| Latencia de extremo a extremo p50 | 16,5 s | 18,1 s | 19,0 s |
| Lote de Silver, mediana | 6,8 s | 6,3 s | 8,2 s |
| Lote de Bronze, mediana | 7,0 s | 6,8 s | 8,4 s |
| Lote de `cp_metrics_1m`, mediana | 0,82 s | 0,75 s | 1,3 s |
| Lote de `charging_sessions`, mediana | 2,4 s | 2,6 s | 2,9 s |
| Latencia p95 / p99 (solo informa) | 24,1 / 26,8 s | 23,0 / 24,8 s | — |
| CPU media del driver / del worker | 110 / 149 % | 75 / 119 % | — |

Ninguna cifra pasa su umbral. Bajan las medianas de lote, las colas de latencia y la CPU; solo la CPU no depende del
reloj de pared (Spark mide los lotes con él), así que una sola ejecución no prueba que sea el escritor. La mediana de
extremo a extremo sube 1,6 s (la de Bronze a Silver, 3,1 s), dentro del umbral, y **esa subida no se atribuye a
nada**: sale de restar marcas de pared, y en ninguna de las dos ejecuciones se muestreó el reloj. Horas después, el
mismo 13-11, sus saltos metían en el p50 de pared del día simulado un sesgo de alrededor de +1,8 s, del orden de esa
diferencia ([El reloj](#el-reloj)). El `MERGE` de sesiones no pasa por el escritor: su subida (+12 %) es deriva o ruido.

### Los ficheros y la API, muestra a muestra

Las muestras de los minutos 60, 120 y 180 son de justo antes de cada pasada:

| Minuto | Ficheros de `silver_meter_values` | Ficheros de `charging_sessions` | `/me/data` p50 / p95 / `busy` | `/me/sessions` p50 / p95 / `busy` | Sockets tras `/me/data` (abiertos / `TIME_WAIT`) | Sockets tras `/me/sessions` |
|---:|---:|---:|---:|---:|---:|---:|
| 5 | 44 | 29 | 46 / 72 ms / 0 | 50 / 73 ms / 0 | 4 / 1 002 | 4 / 1 434 |
| 10 | 82 | 40 | 50 / 69 ms / 0 | 59 / 81 ms / 0 | 1 / 704 | 3 / 1 711 |
| 15 | 125 | 48 | 46 / 71 ms / 0 | 58 / 82 ms / 0 | 1 / 1 264 | 3 / 2 519 |
| 20 | 166 | 56 | 50 / 75 ms / 0 | 62 / 85 ms / 0 | 2 / 1 470 | 3 / 2 565 |
| 25 | 207 | 49 | 53 / 73 ms / 0 | 56 / 86 ms / 0 | 1 / 1 738 | 3 / 2 418 |
| 30 | 247 | 62 | 60 / 78 ms / 0 | 64 / 93 ms / 0 | 2 / 1 598 | 3 / 2 387 |
| 35 | 287 | 55 | 56 / 70 ms / 0 | 63 / 88 ms / 0 | 1 / 1 722 | 3 / 2 439 |
| 40 | 327 | 56 | 52 / 69 ms / 0 | 62 / 88 ms / 0 | 1 / 1 662 | 2 / 2 740 |
| 45 | 366 | 52 | 52 / 70 ms / 0 | 61 / 84 ms / 0 | 1 / 1 480 | 3 / 2 278 |
| 50 | 405 | 52 | 52 / 74 ms / 0 | 58 / 88 ms / 0 | 1 / 1 358 | 3 / 2 636 |
| 55 | 444 | 49 | 52 / 74 ms / 0 | 66 / 94 ms / 0 | 1 / 1 156 | 3 / 1 536 |
| 60 | 483 | 48 | 50 / 67 ms / 0 | 60 / 87 ms / 0 | 1 / 836 | 3 / 1 423 |
| 65 | 29 | 16 | 52 / 75 ms / 0 | 60 / 86 ms / 0 | 1 / 978 | 3 / 2 518 |
| 70 | 68 | 22 | 46 / 66 ms / 0 | 59 / 103 ms / 0 | 1 / 806 | 3 / 1 368 |
| 75 | 106 | 21 | 50 / 68 ms / 0 | 69 / 104 ms / 0 | 1 / 365 | 3 / 665 |
| 80 | 143 | 25 | 59 / 85 ms / 0 | 63 / 105 ms / 0 | 2 / 1 858 | 3 / 2 377 |
| 85 | 181 | 26 | 53 / 65 ms / 0 | 63 / 86 ms / 0 | 1 / 1 402 | 3 / 1 889 |
| 90 | 218 | 27 | 51 / 65 ms / 0 | 63 / 94 ms / 0 | 1 / 848 | 3 / 1 506 |
| 95 | 251 | 26 | 52 / 84 ms / 0 | 62 / 89 ms / 0 | 2 / 1 269 | 3 / 2 070 |
| 100 | 287 | 26 | 49 / 70 ms / 0 | 63 / 84 ms / 0 | 1 / 650 | 3 / 1 276 |
| 105 | 325 | 21 | 46 / 74 ms / 0 | 66 / 106 ms / 0 | 2 / 301 | 3 / 1 197 |
| 110 | 360 | 26 | 52 / 67 ms / 0 | 64 / 90 ms / 0 | 1 / 1 356 | 3 / 2 176 |
| 115 | 397 | 25 | 91 / 148 ms / 0 | 62 / 97 ms / 0 | 3 / 614 | 3 / 1 112 |
| 120 | 433 | 24 | 109 / 156 ms / 0 | 68 / 102 ms / 0 | 3 / 1 807 | 3 / 2 591 |
| 125 | 26 | 6 | 114 / 152 ms / 0 | 60 / 100 ms / 0 | 3 / 1 010 | 4 / 2 365 |
| 130 | 63 | 15 | 108 / 142 ms / 0 | 65 / 97 ms / 0 | 3 / 403 | 3 / 1 889 |
| 135 | 100 | 19 | 123 / 160 ms / 0 | 62 / 86 ms / 0 | 4 / 1 700 | 4 / 2 077 |
| 140 | 136 | 19 | 122 / 169 ms / 0 | 66 / 111 ms / 0 | 3 / 1 036 | 3 / 2 312 |
| 145 | 173 | 19 | 118 / 163 ms / 0 | 66 / 94 ms / 0 | 3 / 416 | 3 / 1 725 |
| 150 | 209 | 17 | 126 / 163 ms / 0 | 71 / 106 ms / 0 | 3 / 1 596 | 3 / 3 270 |
| 155 | 244 | 21 | 120 / 169 ms / 0 | 68 / 107 ms / 0 | 3 / 742 | 3 / 1 928 |
| 160 | 274 | 20 | 154 / 255 ms / 0 | 72 / 105 ms / 0 | 4 / 700 | 4 / 2 242 |
| 165 | 308 | 17 | 152 / 198 ms / 0 | 63 / 90 ms / 0 | 3 / 1 506 | 3 / 2 140 |
| 170 | 343 | 18 | 143 / 195 ms / 0 | 64 / 86 ms / 0 | 3 / 508 | 3 / 1 242 |
| 175 | 378 | 17 | 176 / 225 ms / 0 | 62 / 88 ms / 0 | 4 / 1 556 | 4 / 2 184 |
| 180 | 394 | 19 | 133 / 147 ms / 0 | 51 / 58 ms / 0 | 2 / 500 | 2 / 957 |
| 185 | 6 | 2 | 138 / 180 ms / 0 | 48 / 52 ms / 0 | 4 / 700 | 4 / 1 400 |
| 190 | 6 | 2 | 139 / 168 ms / 0 | 49 / 58 ms / 0 | 2 / 700 | 2 / 1 400 |

Lo que dicen:

- **La compactación cumple su objetivo.** La partición del día de `silver_meter_values` sube unos 8 ficheros por
  minuto y llega a 483, 433 y 394 justo antes de cada pasada; cinco minutos después tiene 29, 26 y 6. La de
  `charging_sessions` no pasa de 62. En los minutos 180, 185 y 190 el productor ya había parado ([El reloj](#el-reloj)):
  los 6 ficheros del final son los que dejaron las tres pasadas, dos cada una.
- **Ninguna de las 7 600 lecturas recibió `busy` ni `lakehouse_unavailable`**: todas dieron 200.
- **La latencia de `/me/data` ya no sigue a los ficheros.** Su mediana fue de 46–60 ms hasta el minuto 110, con 29 a
  483 ficheros (50 ms con 483 y 52 ms con 29). En la muestra del 115 dio un escalón, de 52 a 91 ms (109 en la del
  120), a la vez que la memoria de `api` saltaba de 434 a 575 MiB
  ([La memoria en el día simulado](#la-memoria-en-el-día-simulado)), y desde ahí siguió entre 91 y 176 ms, subiendo
  despacio, con 26 a 433 ficheros. Qué cambió en el 115 no queda medido: el informe no guarda cuántas filas lee cada
  petición ni qué ocupa la memoria de `api`. `/me/sessions` se queda en 48–72 ms de mediana todo el día.
- **Las conexiones**: de 1 a 4 sockets abiertos hacia el almacén tras cada ráfaga, y de 301 a 3 270 en `TIME_WAIT`.
- **El 11-11-2026** (PR 14, con cuatro ficheros por commit y sin compactar hasta la noche), 688, 836 y 1 020 ficheros
  daban medianas de 280, 371 y 516 ms, y con 1 020, 73 de 200 lecturas a 10 por segundo recibieron `busy`
  ([api.md](api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)). Las dos medidas no se comparan cifra a cifra
  (la API es otra versión, con los cambios de la PR 15), pero ahora la partición no llega a 688 ficheros ni justo antes
  de una pasada.

### Lo que cuesta una pasada

Ficheros quitados → añadidos (`files_removed` → `files_added`) por tabla:

| | Minuto 60 | Minuto 120 | Minuto 180 |
|---|---:|---:|---:|
| Duración (en el driver, con reloj monótono) | 81,0 s | 99,8 s | 65,4 s, sin productor |
| `bronze_events` | 2 642 → 7 | 2 463 → 7 | 2 303 → 7 |
| `silver_meter_values` | 486 → 2 | 434 → 2 | 390 → 2 |
| `silver_status_notifications` | 486 → 1 | 435 → 1 | 391 → 1 |
| `silver_heartbeats` | 487 → 1 | 434 → 1 | 390 → 1 |
| `silver_session_started` | 485 → 1 | 434 → 1 | 391 → 1 |
| `silver_session_ended` | 487 → 1 | 435 → 1 | 390 → 1 |
| `silver_payment_receipts` | 484 → 1 | 435 → 1 | 390 → 1 |
| `silver_quarantine` | 486 → 1 | 435 → 1 | 390 → 1 |
| `cp_metrics_1m` | 55 → 1 | 65 → 1 | 61 → 1 |
| `site_power_15m` | 11 → 1 | 14 → 1 | 13 → 1 |
| `charging_sessions` | 49 → 2 | 26 → 2 | 19 → 2 |

- **Lo que una pasada junta por encima de 32 MiB no se vuelve a reescribir.** En `silver_meter_values`, la segunda
  pasada dejó fuera 2 de los 436 ficheros que consideró y la tercera, 4 de 394: los que habían dejado las anteriores.
  En Bronze, 4 y 8. Las tablas pequeñas se vuelven a juntar con lo nuevo mientras no llegan al umbral.
- **La única pasada limpia con el streaming en marcha es la primera (81,0 s).** En la segunda, el núcleo mató un
  ejecutor por un OOM a los 14 s ([La memoria en el día simulado](#la-memoria-en-el-día-simulado)): su duración y su
  cola pueden llevar el coste del ejecutor perdido, sin forma de separarlo. La tercera empezó unos 3,5 minutos después
  de que parara el productor ([El reloj](#el-reloj)), con el streaming ocioso.

**Los lotes, dentro y fuera de una pasada.** Un lote cuenta como «dentro» si su intervalo solapa una pasada, en la hora
de pared del log del driver; ningún lote con filas solapó la tercera. Mediana / p95 / máximo, y número de lotes:

| Query | Dentro | Fuera |
|---|---:|---:|
| `bronze` | 9,0 / 13,0 / 16,7 s (21) | 7,4 / 10,7 / 19,1 s (1 457) |
| `silver` | 31,3 / 77,3 / 84,7 s (6) | 7,7 / 12,5 / 27,6 s (1 301) |
| `cp_metrics_1m` | 5,0 / 7,5 / 7,8 s (3) | 0,9 / 2,4 / 14,6 s (1 297) |
| `site_power_15m` | 8,0 s (1) | 4,1 / 9,8 / 31,2 s (178) |
| `charging_sessions` | 12,0 / 40,1 / 46,8 s (6) | 3,1 / 5,9 / 20,8 s (1 800) |

«Dentro» junta las dos primeras pasadas. Solo en la primera (del log del driver, con la misma regla): Silver, 3 lotes
de 32,7 s de mediana y 55,1 s el más largo; `charging_sessions`, 3 de 14,3 y 20,0 s; Bronze, 10 de 8,9 y 10,5 s. Los
máximos de la tabla (84,7 s en Silver, 46,8 en sesiones y 16,7 en Bronze) son de la segunda.

**Extremo a extremo.** En toda la ventana, p50 19,5 s, p95 27,6 s, p99 47,7 s y máximo 123,0 s (de Bronze a Silver,
15,3 y 22,3 s de p50 y p95; de Kafka a Bronze, 3,9 y 8,5 s), con Silver sostenido (29 598 filas escritas por minuto).
La serie por minuto del informe va en minutos de pared, los de `kafka_timestamp`, y las pasadas, en minutos del guion,
que se separaron hasta 13 minutos ([El reloj](#el-reloj)). El guion que midió marcaba los minutos con pasada
(`in_pass`) por la hora monótona de cada una, así que el informe publicado, [`perf/perf-day.json`](perf/perf-day.json),
anterior al arreglo, marca los minutos 60–61, 120–122 y 179–181, que no son los de las pasadas: ese campo no vale. El
guion los marca ahora por la hora de pared de cada pasada (su `started_at` y su duración en el driver), como esta
tabla: las dos primeras solaparon los minutos 64–66 y 128–130 de la serie, y la tercera llegó después del último
evento:

| Minutos de la serie | p50 por minuto | p95 por minuto |
|---|---:|---:|
| Los 184 sin pasada, del 0 al 189 (el 190, parcial, queda fuera) | 19,6 s de mediana (28,9 s el peor) | 25,4 s de mediana (41,2 s el peor) |
| 64, 65 y 66 (primera pasada) | 21,1 · 41,0 · 16,5 s | 83,6 · 63,9 · 26,2 s |
| 128, 129 y 130 (segunda) | 22,9 · 78,3 · 33,4 s | 101,4 · 105,3 · 47,0 s |

El criterio fijado antes de medir, que la mediana de extremo a extremo de los minutos con pasada no pase del doble de
la de los minutos sin ella, se cumple: la mediana de los seis p50 por minuto con pasada es de 28,1 s, frente a 19,6 s
sin ella, 1,44 veces.

Una pasada comparte el worker de dos núcleos con las cinco queries (en el pool FAIR `maintenance`). En la primera, el
lote de Silver pasó de 7,7 a 33 s de mediana y el p95 por minuto de extremo a extremo llegó a 84 s, y la latencia
volvió a su nivel al minuto siguiente de acabar; en la segunda, con el ejecutor perdido, a 105 s, y volvió a los dos
minutos (el 131 aún tiene 23,6 y 29,7 s; el 132, 19,9 y 25,8). El driver retuvo el latido 4 veces durante la primera
pasada y 7 durante la segunda (`heartbeat_withheld`; 34 en toda la ejecución).

**El candado.** Ningún `MERGE` de sesiones esperó a la compactación un segundo o más (ninguna línea
`merge_waited_for_compaction`) ni reintentó por un conflicto (`merge_conflict_retry`): los lotes de sesiones lentos
durante una pasada lo son por el clúster compartido. El más largo, de 46,8 s, es el `MERGE` que Delta tuvo que repetir
al perder el ejecutor que el núcleo mató a los 14 s de la segunda pasada.

**Los lotes de sesiones, por hora** (horas de pared desde el arranque del productor; lotes con filas):

| Hora | Lotes | Mediana | p95 |
|---|---:|---:|---:|
| 1.ª | 618 | 2,9 s | 5,1 s |
| 2.ª | 560 | 3,1 s | 5,7 s |
| 3.ª | 537 | 3,4 s | 6,8 s |
| 4.ª (sus 10 primeros minutos) | 91 | 3,6 s | 6,2 s |

La mediana crece unos 0,3 s por hora. La causa no está medida; la hipótesis es que cada `MERGE` reescribe los
ficheros de las sesiones de hoy que toca, y tras una pasada esos ficheros son uno o pocos con todas las del día
([`charging_sessions`](streaming.md#charging_sessions-una-fila-por-sesión-por-merge)); antes de compactar, las
particiones recientes de la tabla llegaron a tener 62.

### El reloj

El reloj de pared de la máquina saltó hacia delante 321 veces y hacia atrás 2 (+13,1 s y −9,1 s los mayores), con
algún salto en 184 de los 190 minutos; hacia delante, unos 2,7 s cada 30 s (las medianas de los pares guardados en
bruto). Cuando paró el productor, el reloj de pared iba 13,2 minutos por delante del monótono, y al acabar la
ejecución, 14,5. Eso deja tres cosas:

- **El productor contó sus 190 minutos con el reloj de pared** (su log: de las 05:23:46 a las 08:33:46) y el guion, con
  el monótono, así que el productor paró en el minuto 176,9 del guion. La tercera pasada (minuto 180,4) y las muestras
  de los minutos 180, 185 y 190 son de después, con el streaming ya sin datos.
- **A qué cifras afectan los saltos**: a la latencia de extremo a extremo, que resta dos marcas de pared (un salto entre
  la emisión y la escritura en Silver suma su tamaño a la de ese evento, y con un salto cada 30 s y unos 20 s de
  latencia a la mayoría de los eventos les cae uno), y a las duraciones de los lotes, que Spark mide con el reloj de
  pared (un salto dentro de un lote lo alarga). Las medianas no se libran: con un salto de +2,7 s cada 30 s y unos
  20 s de latencia, el p50 de pared del día lleva de media un sesgo de alrededor de +1,8 s (2,7 × 20 / 30, una
  estimación). En la pasada corta, unas horas antes el mismo 13-11, y en la referencia del 8-11 no se muestreó el
  reloj, así que no se sabe qué sesgo llevan ni en qué sentido: los p50 de pared de ejecuciones distintas no se
  comparan cifra a cifra.
- **A qué cifras no afectan**: a los recuentos de ficheros, a los `busy`, a la latencia de la API (`perf_counter`) y a
  la duración de las pasadas (el driver la mide con un reloj monótono). Con lo medido no se sabe cuál de los dos
  relojes se apartó de la hora real: si fue el monótono, que habría ido un 7 % más despacio, esas duraciones se
  quedarían cortas en esa proporción.

### Extrapolación a 24 horas

- **Los ficheros.** Antes de cada pasada, la partición del día de una tabla de Silver tiene lo escrito en la última
  hora (unos 390–485 ficheros) más lo que dejaron las pasadas anteriores, que no se reescribe: 2 por pasada en
  `silver_meter_values`. A las 23:40 serían unos 530 justo antes de la pasada y unos 50 después, frente a unos 10 800 a
  las 23:59 sin compactar (y unos 43 000 con los cuatro ficheros por commit de antes).
- **La API.** La serie de `/me/data` no es una recta: llana hasta el minuto 110, un escalón en el 115 y una subida
  lenta después. Una recta sobre las 35 muestras con productor (mínimos cuadrados) llevaría la mediana a alrededor de
  1 s al final del día y el p95 a 1,3 s, pero se apoya en ese escalón; sobre las 13 muestras de después (minutos 115 a
  175), a 1,5 y 1,9 s. Las dos son extrapolaciones de tres horas con un escalón sin explicar, solo orientativas; lo que
  sí dice el día es que lo que crece no son los ficheros. `/me/sessions` apenas sube (0,13 y 0,22 s con la recta de
  todas las muestras).
- **La memoria de `api`.** Tras su escalón del minuto 115 sube unos 5 MiB por minuto: en línea recta llegaría a su
  límite de 1 536 MiB hacia el minuto 300 ([La memoria en el día simulado](#la-memoria-en-el-día-simulado)).
- **Los lotes de sesiones.** En línea recta sobre las tres horas completas a 500 ev/s, la mediana crece 0,29 s por hora:
  pasaría de los 5 s del disparador hacia la octava hora del día y rondaría 9,5 s en la última. La hipótesis es que la
  compactación horaria deja la partición de hoy en pocos ficheros grandes que cada `MERGE` reescribe enteros. A los
  **50 ev/s** de producción entran unas diez veces menos sesiones al día, así que ese encarecimiento rondaría **+0,03 s
  por hora (~+0,7 s al cabo de 24 horas)**: la métrica
  `streamhouse_query_batch_duration_seconds{query="charging_sessions"}` de `/metrics` lo vigila en vivo
  ([observability.md](observability.md#catálogo-de-métricas-del-driver)); la medida a 50 ev/s sigue pendiente («Qué
  sigue abierto», en [Dimensionamiento para producción](#dimensionamiento-para-producción)).
- **Las pasadas.** Cada una junta sobre todo lo de la última hora, así que su duración no debería crecer con la hora del
  día; tres pasadas, de las que solo la primera es limpia con carga, no bastan para comprobarlo.

### La memoria en el día simulado

**El veredicto es `invalid`, así que la regla de la memoria no se pudo aplicar**: el worker tuvo cuatro OOM del
cgroup. Lo que sigue son las cifras medidas, sin un límite propuesto que valga.

**Cómo se mide.** Solo en el proyecto del día, sin tocar `compose.yaml`:

- `spark-worker` lleva un límite de 4,5 GB (en compose, 3,5), y `spark-master`, `spark-worker`, `streaming` y `api` no
  pueden usar swap (`memswap_limit` igual a su límite);
- cada minuto, además de `docker stats`, el cgroup v2 de cada contenedor: `anon` y `file` de `memory.stat`, el pico
  desde que arrancó (`memory.peak`, también el que cae entre dos muestras), los eventos `max`, `oom` y `oom_kill` de
  `memory.events` y el swap;
- el estado de cada query, de las líneas `query_progress` del driver: `state_memory_bytes` y `state_rows`, la suma de
  `memoryUsedBytes` y `numRowsTotal` de sus operadores de estado.

El límite de medida no cambia lo medido de la API ni del streaming. Los montones de las JVM los fijan sus ajustes, no
el contenedor (`spark.executor.memory` 1 500 MB, `SPARK_WORKER_MEMORY` 2g, `SPARK_DAEMON_MEMORY` 512m y la memoria del
driver); DuckDB tiene su `memory_limit` explícito, y el límite de `api` no cambia. El límite solo decide cuándo el
núcleo recupera caché o mata, con 1 GB más en el worker, y que ningún contenedor con límite tire de swap: uno que se
apoyara en él da un OOM visible en vez de una latencia peor.

Memoria de `docker stats` (MiB) en los minutos del guion; el pico de toda la ejecución, el del cgroup y el de memoria
anónima; la pendiente entre los minutos 90 y 190; los eventos `max`; el límite de compose (— si no lo tiene) y el que
da la fórmula de la regla:

| Servicio | Min. 0 | 15 | 30 | 60 | 90 | 120 | 150 | 190 | Pico | Pico del cgroup | Pico de anónima | Pendiente 90–190 (MiB/min) | Eventos `max` | Límite de compose | Límite propuesto |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `spark-worker` | 1 522 | 2 931 | 3 331 | 4 100 | 4 530 | 4 506 | 4 479 | 2 764 | 4 584 | 4 609 | 4 471 | −4,82 | 31 889 | 3 584 | 5 760 |
| `streaming` | 1 363 | 2 489 | 2 554 | 2 733 | 2 634 | 2 800 | 2 645 | 2 390 | 2 939 | 3 031 | 2 870 | −2,13 | 0 | 3 072 | 3 712 |
| `spark-master` | 265 | 282 | 284 | 289 | 292 | 294 | 296 | 300 | 300 | 311 | 286 | 0,06 | 0 | 768 | 768 |
| `api` | 106 | 204 | 294 | 373 | 414 | 576 | 748 | 964 | 966 | 1 129 | 937 | 6,05 | 0 | 1 536 | 1 536 |
| `kafka` | 358 | 724 | 776 | 1 090 | 1 148 | 1 179 | 1 213 | 1 226 | 1 341 | 1 755 | 747 | 0,78 | 0 | — | 1 728 |
| `objectstore` | 208 | 750 | 1 065 | 1 634 | 2 000 | 2 473 | 2 931 | 3 075 | 4 834 | 6 578 | 1 043 | 15,05 | 0 | — | 4 736 |
| `postgres` | 48 | 56 | 69 | 73 | 76 | 75 | 74 | 74 | 79 | 132 | 19 | −0,02 | 0 | — | 128 |
| `producer` | 158 | 172 | 179 | 205 | 205 | 212 | 212 | — | 217 | 221 | 206 | 0,08 | 0 | — | 320 |

- **`spark-worker` pasó de su límite de compose (3 584 MiB) hacia el minuto 43** (el pico de su cgroup, en el 27).
  El cgroup tocó por primera vez el límite de medida (4 608 MiB) entre las muestras de los minutos 59,6 y 60,7, cuando
  empezaba la primera pasada (60,5), sin matar nada: sus eventos `max` pasaron de 0 a 1 844. Pico de 4 584 MiB en
  `docker stats`, 4 609 en el cgroup y 4 471 de memoria anónima, con 31 889 eventos `max`. **Tuvo cuatro OOM del
  cgroup**, que mataron un ejecutor cada vez (código 137 en el log del driver): a las 07:01:15, 07:33:08, 08:10:40 y
  08:37:47 de pared, los minutos 91, 121, 155 y 181 del guion. **Dos coinciden con el comienzo de una pasada**: 14 s
  después de empezar la del minuto 120 y 12 s después de la del 180, esta con el streaming ya sin datos. Las otras dos
  fueron con el streaming solo. Así, las tres pasadas coinciden con presión de memoria en el worker. Spark relanzó el
  ejecutor cada vez y el streaming siguió: se vació, sin `query_failed` y sin reiniciar el contenedor. En el informe,
  `worker_over_production_limit` es `true`: el streaming del día se midió con más memoria de la que tiene en compose.
  Su límite propuesto, 5 760 MiB, es solo un suelo: el pico está cortado por el límite de medida (4 584 de 4 608).
- **`streaming` (el driver) llegó a 2 939 MiB**, el 96 % de su límite de 3 072, sin ningún evento `max`.
- **`api` no creció en línea recta.** Estuvo casi llana hasta el minuto 114 (unos 1,1 MiB por minuto desde el 40, y
  plana en 416 MiB entre los minutos 96 y 105); en la muestra del 115 dio un escalón de 434 a 575 MiB, a la vez que la
  mediana de `/me/data` pasaba de 52 a 91 ms, y desde ahí subió unos 5,2 MiB por minuto (mínimos cuadrados entre los
  minutos 115 y 190) hasta 964. La pendiente de la tabla, 6,05 MiB por minuto, es la de la regla (minutos 90–190) y
  lleva dentro ese escalón. En línea recta sobre el tramo del 115 al 190 llegaría a su límite de 1 536 MiB hacia el
  minuto 300. El informe no dice qué crece (937 MiB de pico de memoria anónima); desde la PR 17, `GET /metrics` de la
  API expone `process_resident_memory_bytes` y `streamhouse_api_arrow_allocated_bytes` para observarlo en caliente, y la
  medida a 50 ev/s con lectura sostenida sigue pendiente («Qué sigue abierto», en
  [Dimensionamiento para producción](#dimensionamiento-para-producción)).
- **`objectstore`**, sin límite, llegó a 4 834 MiB en `docker stats` y 6 578 en el cgroup, casi todo caché de páginas
  (1 043 de memoria anónima).
- Las pendientes del worker y del driver salen negativas, pero no dicen nada: los minutos 90–190 incluyen los
  ejecutores muertos y los últimos 13 minutos sin productor. Por eso el `plateau: true` del informe no cuenta.

**El estado que declara Spark es pequeño y plano**: un pico de 93 MiB en `silver` (la deduplicación; unos 42 MiB de
mediana desde el minuto 90, con unos 3,6 millones de filas desde el 120), 43 en `cp_metrics_1m` y 33 en
`site_power_15m`, 130 MiB la suma, sin pendiente entre los minutos 90 y 190 (−0,02 MiB por minuto la suma). Lo que
crece el worker, unos 3 GiB desde el arranque, no es ese estado, al menos tal como lo cuenta Spark.

**La regla, tal como está en el guion** (minuto 0, el arranque del productor; W y D, la memoria de `docker stats` de
`spark-worker` y de `streaming`; R, el estado de `silver`, `cp_metrics_1m` y `site_power_15m`):

- hay meseta si la pendiente de mínimos cuadrados de W entre los minutos 90 y 190 no pasa de +1 MiB por minuto, y la de
  D tampoco;
- con meseta, el límite propuesto es el mayor entre el actual y 1,25 veces el pico entre los minutos 60 y 190,
  redondeado hacia arriba a un múltiplo de 64 MiB; se calcula para cada contenedor y se aplica al worker y al driver;
- sin meseta, lo que crece es el estado (`state`) si la pendiente de R llega a la mitad de la de W, y si no, otra cosa
  (`not_state`);
- cualquier `oom_kill`, un reinicio o un pico del cgroup que baje entre dos muestras dejan el veredicto en `invalid`.

Veredicto: **`stop: "invalid"`**, por los cuatro `oom_kill` del worker. Los límites propuestos de la tabla son los que
da la fórmula con esos picos, solo como información.

**La compactación horaria no cambia ningún límite de memoria.** Abajo queda el dimensionamiento de todos los servicios
para la PR 18 ([Dimensionamiento para producción](#dimensionamiento-para-producción)) y la comparación con el código de
la PR 17, que mide también el pico al empezar una pasada y el desglose por proceso del worker
([Esta PR frente al día simulado](#esta-pr-frente-al-día-simulado)). Las cifras son a 500 ev/s, diez veces el volumen
normal de 50 ev/s.

**Las dos pasadas nocturnas**, seguidas y tras la reconciliación: el `OPTIMIZE` de entonces, que hacía Z-order de todas
las particiones, sobre un día con un solo «hoy». Son la línea de base frente a la que la PR 17 limita el Z-order a ayer
([abajo](#esta-pr-frente-al-día-simulado)):

| Tabla | Primera (69,2 s) | Segunda (32,5 s) |
|---|---:|---:|
| `bronze_events` | 12 → 2 | 0 → 0 |
| `silver_meter_values` | 6 → 1 | 1 → 1 |
| `silver_heartbeats` | 2 → 1 | 0 → 0 |
| `silver_session_started` | 1 → 1 | 1 → 1 |
| `silver_session_ended` | 1 → 1 | 1 → 1 |
| `silver_payment_receipts` | 1 → 1 | 1 → 1 |
| `silver_status_notifications`, `silver_quarantine`, `cp_metrics_1m`, `site_power_15m` y `charging_sessions` | 0 → 0 | 0 → 0 |

La segunda no tenía nada nuevo y aun así reescribió la partición de las cuatro tablas de Silver con Z-order: es lo que
costaba ordenar todo cada noche. `charging_sessions` no hace nada en ninguna, porque todas sus sesiones son de hoy y el
`OPTIMIZE` solo compacta las de antes.

### Dimensionamiento para producción

Lectura completa de [`perf/perf-day.json`](perf/perf-day.json) para el dimensionamiento de producción
([ADR-0016](adr/0016-observabilidad-y-memoria-del-worker.md)), aplicando `máx(actual, ceil64(1,25 × pico))` con mínimo
de 128 MiB. En los tres servicios de infraestructura sin límite hoy (`kafka`, `objectstore` y `postgres`, más
`producer`), `docker stats` incluye la caché de páginas que el núcleo retiene porque nadie le fija techo, así que se
calcula también la variante sobre su **pico de memoria anónima**:

| Servicio | Pico `docker stats` [0, 190] (MiB) | Pico [60, 190] (MiB) | Pico cgroup (MiB) | Pico anónima (MiB) | Pendiente 90–190 (MiB/min) | Límite actual (MiB) | Propuesto `docker stats` (MiB) | Propuesto anónima (MiB) | Estado |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `spark-worker` | 4 584,4 | 4 584,4 | 4 608,7 | 4 470,6 | −4,82 | 3 584 | 5 760 | — | suelo (censurado; 4 OOM) |
| `streaming` | 2 938,9 | 2 938,9 | 3 031,2 | 2 870,4 | −2,13 | 3 072 | 3 712 | — | meseta |
| `spark-master` | 300,4 | 300,4 | 310,6 | 286,4 | +0,06 | 768 | 768 | — | meseta |
| `api` | 965,5 | 954,9 | 1 129,3 | 936,9 | +6,05 | 1 536 | 1 536 | — | sin meseta |
| `kafka` | 1 341,4 | 1 341,4 | 1 755,3 | 747,4 | +0,78 | — | 1 728 | 960 | caché |
| `objectstore` | 4 834,3 | 3 767,3 | 6 578,0 | 1 042,8 | +15,05 | — | 4 736 (6 080 en [0, 190]) | 1 344 | caché |
| `postgres` | 78,9 | 78,9 | 132,1 | 18,6 | −0,02 | — | 128 | 128 | meseta |
| `producer` | 216,8 | 216,8 | 220,7 | 205,9 | +0,08 | — | 320 | 320 | meseta |

Servicios de larga duración que `perf.py --day` no levanta (conservan su límite actual de `compose.yaml`, **3 648 MiB**
en total):

| Servicio | Perfil | Límite actual (MiB) |
|---|---|---:|
| `dashboard` | `serving` | 768 |
| `docker-socket-proxy` | `orchestration` | 64 |
| `airflow-apiserver` | `orchestration` | 1 024 |
| `airflow-scheduler` | `orchestration` | 1 024 |
| `airflow-dag-processor` | `orchestration` | 768 |

(Los trabajos puntuales de arranque — `api-migrate` 256 MiB, `airflow-init` 512 MiB, `topics-init` y `objectstore-init`
— terminan antes de que corra el resto, y `kafka-ui`, del perfil `ui`, no se despliega en producción.)

- **Veredicto del día**: `stop: "invalid"` (4 `oom_kill` de ejecutores en `spark-worker`), y
  `worker_over_production_limit: true` (`spark-worker` superó los 3 584 MiB de `compose.yaml` hacia el minuto 43).
- **Comprobación del presupuesto de producción (`≤ 13 GiB = 13 312 MiB`**, sumando todos los servicios de larga
  duración más **1 536 MiB** de una tarea Docker de Airflow, con `memswap_limit` igual al límite):
  - **Variante 1 (`docker stats` en `[60, 190]`)**: `18 688 + 3 648 + 1 536 = 23 872 MiB` (**23,31 GiB**) → **no cabe**,
    se pasa en **+10 560 MiB (+10,31 GiB)** (con el pico de `[0, 190]` de `objectstore`, 6 080 MiB, serían 25 216 MiB /
    24,63 GiB, +11 904 MiB; sin `producer`, 23 552 MiB / 23,00 GiB, +10 240 MiB).
  - **Variante 2 (memoria anónima en los servicios hoy sin límite: `kafka` 960, `objectstore` 1 344, `postgres` 128 y
    `producer` 320 MiB)**: `14 528 + 3 648 + 1 536 = 19 712 MiB` (**19,25 GiB**) → **no cabe**, se pasa en
    **+6 400 MiB (+6,25 GiB)** (sin `producer`, 19 392 MiB / 18,94 GiB, +6 080 MiB).
- **Resolución en el stack de producción** (`compose.prod.yaml` e `infra/terraform/variables.tf`,
  [ADR-0017](adr/0017-infraestructura-de-produccion-en-un-servidor.md)): los límites de `compose.prod.yaml`,
  iniciales de producción y revisables tras la medida de ≥ 4 h que sigue abierta («Qué sigue abierto», más abajo), fijan el suelo de
  `spark-worker` (`5 760 MiB`), `streaming` (`3 712 MiB`), `objectstore` (`4 736 MiB`) y `kafka` (`1 728 MiB`),
  sin swap (`memswap_limit = memory`), y `server_type` pasa por defecto a Hetzner `cx53` (32 GB de RAM; presupuesto de
  29 696 MiB tras reservar 3 GiB al anfitrión). Las medidas reales a 50 ev/s y con 30 y 90 días de historia están
  [más abajo](#producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria).
- **Qué sigue abierto** (la prueba de 60 minutos a 50 ev/s no lo midió): (a) el desglose por proceso
  (`worker_processes`) de `spark-worker` a 50 ev/s y si llega a meseta: en esos 60 minutos su memoria anónima pasó de
  2 004 a 2 997 MiB sin estabilizarse; (b) el escalón y la rampa de `api` bajo lectura sostenida, porque esa prueba no
  leía de la API (169 → 181 MiB en `docker stats`); y (c) el encarecimiento del `MERGE` de sesiones
  (`charging_sessions`), del que no registró la duración de los lotes. Queda pendiente una medida de ≥ 4 h a 50 ev/s
  con lectura sostenida de la API y criterio de pendiente; hasta entonces, hay que vigilar la primera semana
  `memory.events` de `spark-worker` y de `api` ([cómo leerlo](runbook.md#oom-y-memoria-sin-swap)).

### Esta PR frente al día simulado

Verificación aislada con los cambios de observabilidad, el reloj único del guion, el `backfill` en disco y el `OPTIMIZE`
nocturno limitado (`perf-day-20261114T210615Z`, 14-11-2026,
[`perf/perf-verify-observability.json`](perf/perf-verify-observability.json)): 40 minutos monótonos a 500 ev/s con el
mismo override de medida (`spark-worker` a 4,5 GB y sin swap), carga de la API cada 5 minutos, una pasada de
compactación en el minuto 40 (`--compact-every 40`) y `--baseline docs/perf/perf-day.json`.

- **Resultado global (`ok: true`, código de salida 0, `failures: []`):** el productor corrió 2 400 s monótonos exactos
  y entregó 1 244 221 de 1 244 221 eventos (518,4 ev/s, 0 fallos); ningún contenedor se reinició (los siete
  `RestartCount`, a 0); las 8 muestras × 200 peticiones de la API (1 600 lecturas a 10 req/s) dieron **0 `busy`**, con
  `/me/data` en 46–52 ms de p50 (61–90 ms p95) y `/me/sessions` en 56–72 ms de p50 (90–102 ms p95); la pasada del
  minuto 40 tardó **49,4 s** (`0` `tables_skipped`, `0` `merge_conflict_retry`, `0` `merge_waited_for_compaction`;
  `bronze_events` `1 783 → 6`, `silver_meter_values` `327 → 2`, las demás de Silver y la cuarentena `326–328 → 1`,
  `cp_metrics_1m` `32 → 1`, `site_power_15m` `6 → 1` y `charging_sessions` `63 → 2`); el `backfill` final de 4 horas
  leyó **1 244 270 filas en 27,3 s** y respondió **200** (frente al 500 por `OutOfMemoryError` del 13-11), pero empezó
  con el ejecutor muerto por el cgroup (`memory.peak` en 4 608,1 MiB y `oom_kill = 1` a los ~2 s; Spark lo reintentó
  en un ejecutor nuevo), así que esta carga no cumple su propio criterio de parada (que ningún ejecutor muera por
  memoria); y la reconciliación estricta cerró con **0 perdidos, 0 duplicados, 0 `pending_late` y 6 340 / 6 340 en
  cuarentena**.

**Comparación de memoria frente a la base** (`memory_drift`, ventana monótona `[10, 39]` min, margen
`máx(10 %, 64 MiB)`):

| Servicio | Métrica | ¿Juzga? | Mediana base (MiB) | Mediana actual (MiB) | Delta (MiB) | Margen (MiB) | `max` nuevos | OOM nuevos | ¿Deriva? |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| `streaming` | `usage_mib` | sí | 2 488,3 | 2 426,9 | −61,4 | 248,8 | 0 | 0 | no |
| `api` | `usage_mib` | sí | 261,0 | 248,6 | −12,4 | 64,0 | 0 | 0 | no |
| `spark-master` | `usage_mib` | sí | 284,2 | 389,9 | +105,7 | 64,0 | 0 | 0 | sí (caché JAR) |
| `spark-worker` | `usage_mib` | sí | 3 244,0 | 3 596,3 | +352,3 | 324,4 | 0 | 0 | sí (+0,9 puntos) |
| `kafka` | `anon_mib` | informa | 612,5 | 613,0 | +0,5 | 64,0 | 0 | 0 | no |
| `objectstore` | `anon_mib` | informa | 546,0 | 533,5 | −12,5 | 64,0 | 0 | 0 | no |
| `postgres` | `anon_mib` | informa | 14,8 | 12,8 | −2,0 | 64,0 | 0 | 0 | no |
| `producer` | `usage_mib` | informa | 177,4 | 171,2 | −6,2 | 64,0 | 0 | 0 | no |

- **`streaming` (−61,4 MiB) y `api` (−12,4 MiB)**, los dos procesos donde esta PR añade `/metrics`, colectores y logs
  estructurados, consumen ligeramente menos memoria que en la referencia, con 0 eventos `max` y 0 OOM.
- **`spark-master` (+105,7 MiB en `usage_mib`) es caché de páginas de ficheros de la imagen recién construida, no
  proceso:** en el cgroup, su `anon_mib` pasó de **274,7 a 278,2 MiB (+3,5 MiB)**, mientras `file_mib` pasó de 11,3 a
  174,0 MiB (+162,7 MiB) porque `spark-master` fue el primer contenedor en leer `/opt/spark/jars/*` sobre las capas
  nuevas de overlayfs.
- **`spark-worker` (+352,3 MiB, +10,86 % frente al 10,0 % permitido, +27,9 MiB sobre la banda)** no tuvo **ningún
  evento `max` ni `oom_kill`** en `[10, 39]` (`anon_mib` de 3 115,2 a 3 461,1 MiB). La PR no toca el camino de datos
  del ejecutor (solo `log4j2.properties` a nivel `warn` y el filtro del `OPTIMIZE` nocturno, que aún no había corrido):
  la diferencia refleja la varianza de la memoria nativa del ejecutor con un caudal sostenido real ligeramente mayor
  (518,4 ev/s sin saltos de reloj frente a 502,5 ev/s con 321 saltos hacia delante el 13-11).

**Qué ocupa `spark-worker` (`worker_processes`, RSS por árbol de procesos dentro del contenedor):**

| Instante | `daemon_mib` | `executor_mib` | `python_mib` | `other_mib` | Lectura |
|---|---:|---:|---:|---:|---|
| Arranque con lotes (`t = 0,0 min`) | 316,4 | 1 148,2 | 360,2 | 0,0 | Primeros lotes de las cinco queries |
| Inicio de ventana (`t = 10,8 min`) | 324,3 | 2 611,0 | 418,9 | 0,0 | `daemon` y `python` ya estables |
| Fin de ventana (`t = 37,1 min`) | 327,8 | 3 412,3 | 427,1 | 0,0 | Todo el crecimiento está en `executor` |
| Pasada de compactación (`t = 41,6 min`) | 328,3 | 3 797,0 | 431,3 | 0,0 | Contenedor: 4 379,6 MiB en `docker stats` y `memory.peak` en 4 608,1 MiB, el techo (2 180 `max`, aún 0 OOM) |
| `backfill` tras relevar ejecutor (`t = 42,7 min`) | 329,0 | 1 982,8 | 553,1 | 0,0 | Ejecutor 1 fresco tras el `oom_kill` del 0, leyendo y escribiendo en disco |

El desglose despeja dos de los tres sospechosos: el demonio del worker (~328 MiB) y los dos trabajadores Python de
`mapInArrow` (~427 MiB en streaming, 553 MiB durante el `backfill`) permanecen planos; **el 100 % de la subida de
~2,3 GiB vive en `CoarseGrainedExecutorBackend`**, cuyo heap Java está fijado en `-Xmx1500m` mientras el estado
declarado por Spark se queda en ~62 MiB (`34,0 MiB` y `1 232 016` filas en `silver`). Lo que crece es memoria nativa
fuera del heap dentro del proceso ejecutor (instancias nativas de RocksDB, arenas de `glibc` / Netty o búferes directos
de Parquet y S3A). Dos segundos después de arrancar el `backfill` de 4 h sobre ese ejecutor ya en 3 797 MiB, el cgroup
cortó el ejecutor 0 en el techo de 4,5 GB (`oom_kill = 1`); Spark levantó el ejecutor 1 (1 982,8 MiB), reintentó la
etapa y completó las 1 244 270 filas en 27,3 s. A continuación, con ese ejecutor limpio y las cinco queries en marcha,
un segundo `backfill --hours 2` con tres ráfagas tardías sembradas (94 740 eventos descartados por la marca de agua de
Silver) escaneó **1 339 010 filas e insertó 93 312 válidas y 414 en cuarentena en 43,3 s**, con **0 eventos `max`, 0
OOM, 0 `Full GC`** en el `stderr` del ejecutor y `/tmp` de `spark-worker` bajando de 224,3 a 177,2 MB al liberar los
bloques `DISK_ONLY`.

**Las dos pasadas nocturnas con el Z-order limitado a ayer:**

| Escenario | 1.ª pasada | 2.ª pasada seguida | Qué reescribe la 2.ª pasada |
|---|---:|---:|---|
| Día simulado del 13-11 (Z-order sin filtro, solo `hoy`) | 69,2 s | 32,5 s | Reescribe `hoy` (`1 → 1`) en las 4 tablas de Silver con Z-order |
| Esta PR tras los 40 min (solo existe `hoy`) | 13,0 s | **1,8 s** | **`0 → 0` en las 11 tablas** (`bronze_events` `16 → 5` en la 1.ª; `hoy` queda para la compactación horaria) |
| Esta PR tras sembrar `hoy − 3`, `hoy − 2` y `ayer` (4 particiones vivas) | 16,4 s | **7,1 s** | **`1 → 1` solo en `ayer`** en las 5 tablas con Z-order (`silver_meter_values`, `started`, `ended`, `receipts` y `charging_sessions`); `0 → 0` en las otras 6 |

En el ensayo con cuatro fechas vivas (`2026-11-11` a `2026-11-14`), las tablas de Silver tenían `4, 4, 4, 3` ficheros
por partición antes de optimizar (`silver_meter_values`). La primera pasada compactó `hoy − 3` y `hoy − 2` (`4 → 1` sin
Z-order), ordenó `ayer` (`4 → 1` con Z-order) y no tocó `hoy` (`12 → 3` en total por tabla de Silver, `25 → 5` en
Bronze, `5 → 1` en cuarentena y `1 → 1` en `charging_sessions`). La segunda pasada reescribió únicamente el fichero de
`ayer` en las cinco tablas con Z-order (`files_removed: 1, files_added: 1`): `delta_scan(..., filename = true)` en
DuckDB comprobó que los nombres de fichero Parquet de `2026-11-11`, `2026-11-12`, `2026-11-14` y `start_date IS NULL`
fueron idénticos antes y después.

**Espera del cerrojo de auditoría y reloj del anfitrión:**

- **Cerrojo de `audit_log` en `api`:** tras las 1 600 lecturas autenticadas de la carga (1 600 entradas encadenadas en
  Postgres), `streamhouse_api_audit_lock_wait_seconds` midió un **p95 de 2,2 ms** (`0,00219 s`) y
  `streamhouse_api_audit_append_seconds` un **p95 de 4,4 ms** (`0,00438 s`), muy por debajo del umbral de 100 ms a
  partir del cual haría falta desacoplar el bloqueo consultivo.
- **Saltos del reloj (`clock`):** en esta ejecución hubo **0 saltos hacia atrás y 0 hacia delante** (`steps_back: 0`,
  `steps_forward: 0`), frente a los 2 hacia atrás y 321 hacia delante del 13-11. Además, el guion y el productor usan ya
  reloj monótono para sus plazos, igual que `ProgressListener` para `age_s`, `last_input_age_s` y `healthy`
  ([observability.md](observability.md#higiene-de-relojes)).

## Producción en local: 60 minutos a 50 ev/s y presupuesto de memoria

Medición sostenida sobre el stack de producción completo (`compose.yaml` + `compose.prod.yaml`, proyecto aislado
`streamhouse-e2e`, 15-11-2026, [`perf/perf-prod-local.json`](perf/perf-prod-local.json)): 60 minutos monótonos exactos
(`3 602,62 s`, 61 muestras cada 60 s de `docker stats` y cgroup v2) tras completar la batería `make e2e KEEP=1`, con el
productor a `50 ev/s`, los once DAG despausados y `memswap_limit` igual al límite de memoria en los 14 servicios de
larga duración ([ADR-0017](adr/0017-infraestructura-de-produccion-en-un-servidor.md)).

- **Resultado global (`ok: true`):** en los 14 servicios hubo **`0` `max_events`**, **`0` `oom_kills`**, **`0,0 MiB` de
  swap** y **`0` caídas bruscas de `memory.peak`** (`peak_drops = 0`, así que ningún contenedor se recreó ni reinició).

| Servicio | Límite `compose.prod.yaml` (MiB) | Pico `docker stats` (MiB) | Pico cgroup `memory.peak` (MiB) | Pico anónima (MiB) | CPU media (%) | `ceil64(1,25 × pico)` (MiB) | `max` / OOM |
|---|---:|---:|---:|---:|---:|---:|---|
| `spark-worker` | 5 760 | 3 412,0 | 3 435,5 | 3 200,7 | 64,3 | 4 288 | 0 / 0 |
| `objectstore` | 4 736 | 698,3 | 885,5 | 534,1 | 12,1 | 896 | 0 / 0 |
| `streaming` | 3 712 | 2 669,6 | 2 677,6 | 2 636,8 | 46,3 | 3 392 | 0 / 0 |
| `kafka` | 1 728 | 644,3 | 1 225,4 | 577,7 | 18,3 | 832 | 0 / 0 |
| `api` | 1 536 | 180,9 | 196,7 | 177,0 | 2,0 | 256 | 0 / 0 |
| `airflow-apiserver` | 1 024 | 257,7 | 296,3 | 251,4 | 0,4 | 384 | 0 / 0 |
| `airflow-scheduler` | 1 024 | 408,4 | 497,2 | 375,0 | 2,5 | 512 | 0 / 0 |
| `spark-master` | 768 | 314,7 | 334,0 | 295,8 | 0,3 | 448 | 0 / 0 |
| `dashboard` | 768 | 79,0 | 92,5 | 59,4 | 2,6 | 128 | 0 / 0 |
| `airflow-dag-processor` | 768 | 236,4 | 374,7 | 216,5 | 7,5 | 320 | 0 / 0 |
| `postgres` | 512 | 78,3 | 151,8 | 30,2 | 1,9 | 128 | 0 / 0 |
| `producer` | 384 | 145,8 | 152,5 | 139,8 | 0,6 | 192 | 0 / 0 |
| `caddy` | 128 | 16,4 | 25,1 | 19,2 | 0,2 | 128 | 0 / 0 |
| `docker-socket-proxy` | 128 | 29,4 | 36,8 | 26,3 | 0,2 | 128 | 0 / 0 |
| **Suma larga duración** | **22 976** | **9 171,2** | **10 381,6** | **8 539,9** | — | — | **0 / 0** |

- **Por qué no cabe en 16 GiB (`cx43`) ni siquiera recortando:** en un servidor de 16 GiB quedan **13 312 MiB** tras
  reservar 3 GiB al anfitrión. Como `spark-worker` (`5 760 MiB`) y `streaming` (`3 712 MiB`) no pueden bajar del suelo
  medido en el día simulado (`9 472 MiB` entre ambos) y una tarea Docker de Airflow ocupa `1 536 MiB` (y `dashboard` no
  baja de `768 MiB` para sostener seis páginas concurrentes sobre un mes o un trimestre de Gold), incluso recortando los
  demás contenedores a `ceil64(1,25 × pico)` la suma supera los **15,4 GiB** (`> 13 312 MiB`).
- **Presupuesto en `cx53` (32 GiB de RAM, techo de `29 696 MiB`):**
  `22 976 MiB` (14 servicios permanentes) + `1 536 MiB` (un contenedor de tarea en el pool `docker_tasks` de 1 ranura) =
  **`24 512 MiB` (`23,94 GiB`)**, dejando **`5 184 MiB` (`5,06 GiB`)** adicionales de margen además de los 3 GiB
  reservados para el núcleo, systemd, journald y `rclone`. El test unitario
  `test_the_memory_budget_fits_the_default_server_type` blinda esta desigualdad en cada cambio de `compose.prod.yaml` o
  `variables.tf`.

## Historia sembrada (30 y 90 días) y proyección de disco a 90 días

Con el productor y el driver detenidos en `streamhouse-e2e`, `scripts/history_seed.py` sembró sobre las tablas Delta de
`cp_metrics_1m` y `charging_sessions` una cadencia realista de **21 024 sesiones diarias** repartidas en **360 puntos de
carga** (`518 400` filas diarias de `cp_metrics_1m`), primero para **30 días** y después sumando **60 días** hacia atrás
hasta **90 días** (15-11-2026, [`perf/perf-history.json`](perf/perf-history.json)). En cada horizonte se midieron:

1. `streamhouse gold build --target prod` en un contenedor de tarea idéntico a los de Airflow (`1 536 MiB`, sin swap,
   `cap_drop: ALL`, `read_only: true` y `/tmp` para `/tmp/streamhouse_gold.duckdb` y `/tmp/streamhouse_gold_spill`);
2. las seis páginas del cuadro de mando con `AppTest` dentro del contenedor `dashboard` (`768 MiB`, sin swap);
3. 20 peticiones autenticadas seguidas a `GET /me/sessions` **sin `since`** para un titular sembrado, cronometradas con
   `perf_counter` a través de Caddy (`https://api.streamhouse.test`); y
4. los objetos y bytes reales en SeaweedFS por prefijo.

| Métrica | 30 días | 90 días | Umbral / criterio |
|---|---:|---:|---|
| Filas en `cp_metrics_1m` / `fact_meter_reading_1min` | 15 552 000 | 46 656 000 | — |
| Filas en `charging_sessions` / `fact_charging_session` | 630 720 | 1 892 160 | — |
| `gold build --target prod`: duración monótona | **51,07 s** | **163,20 s** | `< 1 800 s` (30 min) |
| `gold build --target prod`: nodos dbt (`PASS / TOTAL`) | 104 / 104 | 104 / 104 | 0 errores |
| `gold build`: pico de memoria anónima (`anon_peak_mib`) | **1 005,4 MiB** | **1 085,6 MiB** | `≤ 1 228,0 MiB` (80 % de 1 536) |
| `gold build`: pico `docker stats` / `cgroup_peak_mib` | 1 347,6 / 1 536,4 MiB | 1 408,0 / 1 536,5 MiB | `oom_kills = 0`, `swap = 0,0` |
| `dashboard` (`AppTest`, 6 páginas): tiempo total | **1 260,8 ms** | **3 153,2 ms** | 6 / 6 sin excepciones |
| `dashboard`: `cgroup_peak_mib` sobre 768 MiB | **480,4 MiB** | **637,5 MiB** | `< 768 MiB` (`oom_kills = 0`) |
| `GET /me/sessions` sin `since`: filas devueltas | 172 | 565 | — |
| `GET /me/sessions` sin `since`: fría / p50 / p95 | 268,3 / **100,9** / **108,1 ms** | 630,9 / **402,8** / **473,2 ms** | 200 OK sin 503 |
| Tamaño `aggregates/cp_metrics_1m` | 134,14 MiB (30 Parquet) | 402,40 MiB (90 Parquet) | — |
| Tamaño `aggregates/charging_sessions` | 79,03 MiB (30 Parquet) | 236,84 MiB (90 Parquet) | — |
| Tamaño `gold/` (8 tablas Parquet) | 955,92 MiB | **2 908,98 MiB** (2,84 GiB) | — |

- **Ajustes de DuckDB en `dbt/profiles.yml` (`prod`) para 90 días:** el test singular de dbt
  `unique_fact_meter_reading_1min_meter_reading_key` agrupa 46,66 millones de claves MD5 distintas. Con `threads: 1` en
  dbt y, en la conexión DuckDB, `memory_limit: '768MB'`, `threads: 2`, `temp_directory: '/tmp/streamhouse_gold_spill'`,
  `preserve_insertion_order: false`, `allocator_background_threads: true`, `s3_uploader_max_filesize: '20GB'` y
  `s3_uploader_thread_limit: 2`, DuckDB vuelca a `/tmp` los bloques intermedios del hash aggregate y sube
  `fact_meter_reading_1min.parquet` sin agotar las 10 000 partes multiparte S3 ni superar `1 085,6 MiB` de memoria
  anónima (`70,7 %` de `1 536 MiB`).
- **Por qué `cgroup_peak_mib` roza `1 536 MiB` sin `oom_kill`:** el contenedor escribe `/tmp/streamhouse_gold.duckdb` y
  su directorio de derrame sobre la capa de escritura del propio cgroup; el núcleo de Linux retiene páginas de fichero
  limpias y sucias (`file_peak_mib = 886,7 MiB`) hasta alcanzar `memory.max` y las reclama en cuanto el proceso pide
  páginas anónimas (`max_events = 163 301`, `oom_kills = 0`).
- **Retención elegida (`STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS = 90`):** como los 90 días cumplen con holgura el
  plazo (`163,2 s << 1 800 s`), el tope de memoria anónima (`1 085,6 <= 1 228,0 MiB`), las seis páginas del cuadro de
  mando (`637,5 / 768 MiB`) y la primera página de sesiones sin `since` (`p95 = 473,2 ms`), la retención de las cinco
  tablas de Silver y los tres agregados queda en **90 días** (con Bronze en 30 días y `VACUUM` en 7 días).

### Proyección de disco a 90 días en el servidor

Estimación del régimen permanente a los 90 días a 50 ev/s frente al NVMe local de Hetzner (`320 GB` en `cx53`; `160 GB`
si algún día se bajara a `cx43`):

| Partida en disco | Estimación a 90 días | De dónde sale |
|---|---:|---|
| Agregados (`cp_metrics_1m`, `charging_sessions`, `site_power_15m`) + `gold/` | **~3,6 GB** | Medido en `perf-history.json`: `0,40 + 0,23 + <0,1 + 2,84 GiB` |
| Cinco tablas tipadas de Silver + cuarentena (90 días a ~0,13 GB/día) | **~12 GB** | Tasa diaria de Parquet compactado ([ADR-0016](adr/0016-observabilidad-y-memoria-del-worker.md)) |
| `bronze_events` (30 días) + margen de 7 días antes de `VACUUM` + `quality/` | **~8–10 GB** | 30 días de Bronze compactado + ficheros obsoletos previos al `VACUUM` semanal |
| Bucket `exports` (TTL de 7 días; alerta en `10 GiB`) | **≤ 10 GB** | Borrado en `portability_sweep` y umbral `MAX_EXPORT_BUCKET_BYTES` |
| Copia nocturna local de 7 días (`/var/backups/streamhouse`, con enlaces duros) | **~27 GB** | 1 copia base de `lakehouse` + `quality` (~23 GB, sin `exports`) + 6 diferenciales diarios (~2,4 GB) + 7 `pg_dump` (~1,5 GB) |
| Kafka (retención 2 / 7 / 30 días por topic) + Postgres en vivo (`audit_log`, Airflow) | **~8–12 GB** | ~6–8 GB de segmentos KRaft + ~2–4 GB en Postgres |
| Imágenes Docker (actual + `.previous-tag` + terceras partes) | **~15 GB** | `2 × (1,85 + 3,3 + 1,1 GB)` propias + Kafka, SeaweedFS, Postgres, Caddy y proxy |
| Volúmenes de derrame (`api-spill` ≤ 8 GB, `dashboard-spill` ≤ 2 GB, `spark-worker-tmp`) + sistema y logs rotados | **~8–10 GB** | `json-file` acotado (`20m × 5`), journald (`500M`) y logs de ejecutores podados a 7 días |
| **Total estimado en régimen permanente** | **~85–95 GB** | **27–30 % de los 320 GB de `cx53`** (53–59 % sobre 160 GB; `disk_high` avisa al 75 % y por encima del 85 % no se hacen copias ni despliegues) |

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
- **RocksDB.** El estado de deduplicación de Silver guarda una clave por evento hasta que la marca de agua pasa la hora
  de ese evento más el retraso de la marca (1 hora); como la marca va a su vez una hora por detrás del evento más
  nuevo, cada clave vive unas dos horas de tiempo de evento. A 500 ev/s, dos horas son 3,6 millones de claves, las
  filas en que se estabilizó el estado en el [día simulado](#la-memoria-en-el-día-simulado) desde el minuto 120; a
  20 000 ev/s (×40) serían unos 140 millones. Lo que declaraba Spark apenas siguió a las filas (37,4 MiB con 0,91
  millones en el minuto 31, 42,1 MiB con 3,57 millones en el 120), así que no da un coste por fila con el que
  extrapolarlo. Y lo declarado tampoco explicó lo que creció el worker en el día (unos 3 GiB), así
  que dimensionar los ejecutores solo por el estado no basta: hay que medir a más tasa qué ocupa el worker. Acotar la
  memoria de RocksDB (`spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage` y `maxMemoryUsageMB` por ejecutor),
  dar disco local rápido a los ejecutores para el estado y, si no basta, acortar la marca de agua de la deduplicación
  (el backfill horario recupera lo que llegue tarde) siguen siendo las palancas del estado. Los agregados guardan
  estado por conector y ventana, que no crece con la tasa sino con la flota.
- **Commits en S3.** El coste fijo de un commit Delta (de 2 a 4 s contra SeaweedFS en local; del orden de 100 a 300 ms
  contra S3 de verdad con pocas peticiones) no crece con las filas, así que más filas por lote abaratan cada fila. Con
  más tasa conviene un trigger algo mayor (10 a 15 s) para Silver y los agregados, que hace lotes más grandes y menos
  commits (y menos ficheros pequeños que compactar), a cambio de 5 a 10 s más de latencia. El `OPTIMIZE` diario y la
  compactación horaria pasan a ser imprescindibles: a 20 000 ev/s Bronze escribe unos 17 000 ficheros al día si cada
  lote deja uno por partición de Kafka con datos.
- **La compactación horaria.** Los ficheros salen de los commits, no de los eventos: a 20 000 ev/s una pasada junta en
  Silver los mismos ficheros por hora, pero unas cuarenta veces más bytes que a 500 ev/s, la tasa a la que se midió. A
  500 ev/s, en un worker de 2 núcleos, la única pasada limpia con carga, la primera, tardó 81 s y alargó el lote de
  Silver de 7,7 a 33 s de mediana mientras duraba (la segunda, 100 s, perdió un ejecutor por un OOM;
  [el día simulado](#lo-que-cuesta-una-pasada)). A 20 000 ev/s necesita capacidad propia en los ejecutores, o los
  lotes que coincidan con ella tardarán todavía más.
- **Un fichero por partición y commit.** Silver y los agregados escriben con una tarea por valor de partición de la
  tabla (antes, cuatro). Con el escritor nuevo solo se ha medido a 500 ev/s; en la matriz, con cuatro tareas, el lote
  mediano de Silver tenía 16 400 filas a 2 000 ev/s y 23 800 a 2 450. A ×10 serían unas 150 000 filas por lote y por
  tarea (una estimación); si escribir pasa a ser lo que más tarda de un lote, más tareas de escritura vuelven a dejar
  más ficheros que compactar.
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
  `check-added-large-files`, a 512 KiB, no admite). Desde que el CI no corre en `main`, la referencia sale del CI de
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

## Tiempos del CI

Medidos el 20-11-2026 sobre las quince ejecuciones exitosas más recientes de `.github/workflows/ci.yml` en `ubuntu-24.04`
(del 08-11-2026 al 20-11-2026, obtenidas con
`gh run list --workflow ci.yml --limit 25 --json databaseId,headBranch,conclusion,createdAt,updatedAt`):

| Métrica | Valor medido | Detalle |
|---|---:|---|
| Duración total del workflow (mediana, 15 runs) | **20 min 39 s** | Rango **14 min 05 s – 32 min 59 s**; p95 **32 min 40 s** |
| Job `Calidad` (ruta crítica) | ~18–22 min típicos | `uv sync`, `ruff`, `mypy` (174 ficheros), `6 204` tests unitarios (`≥ 85 %` exigido, ramas incluidas), `241` tests de DAG de Airflow, `104` nodos de `dbt build`, micro-benchmarks y `pip-audit` |
| Job `Repositorio` (en paralelo) | ~1–3 min | `scripts/check_docs.py` (`< 1 s`), `actionlint`, `shellcheck`, `compose config`, `caddy validate`, `hadolint`, `gitleaks` (y Terraform + `cloud-init` cuando cambian `infra/` o `deploy/`) |
| Suites bajo demanda (`integration`, `e2e`) | `76` integración + `12` e2e | `make test-integration` (Kafka, SeaweedFS y Postgres reales con Testcontainers) y `make e2e` (stack completo tras Caddy y `ssh-gate`) |

El tiempo dominante de `Calidad` son los tests de PySpark con Spark local (`local[2]`) y la compilación de los fixtures
de los benchmarks; `docs-check` añade menos de un segundo al job ligero `Repositorio`. El CI solo corre en pull
requests (y como flujo llamado desde `release.yml`), nunca en `push` a `main`, para contener el gasto de minutos
([ADR-0002](adr/0002-ci-en-un-solo-job-con-uv.md)).
