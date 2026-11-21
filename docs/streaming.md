# Streaming: de Kafka a Bronze, Silver y los agregados

Cómo funciona el job de Spark Structured Streaming que lleva los eventos de Kafka al lakehouse Delta y los agrega, cómo
se mantiene desde su plano de control, cómo se levanta en local y cómo se inspecciona lo que escribe. Las decisiones y
sus motivos están en el [ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md) (un solo escritor y un driver
único), el [ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md) (cómo valida Silver) y el
[ADR-0007](adr/0007-ventanas-sesiones-y-backfill.md) (ventanas, sesiones, mantenimiento y backfill); la plataforma
local, en [local-dev.md](local-dev.md). Qué garantiza y qué no, con las cifras medidas, en
[Garantías y límites](#garantías-y-límites); qué hacer cuando algo falla, en el [runbook](runbook.md).

## Arquitectura

```text
producer ──► Kafka (5 topics) ──► streaming (driver) ──► bronze/events ──► silver/<tipo> (6 tablas) y silver/quarantine
   │             ▲                     │   ▲                                   │
   │             └──── ev.dlq ◄────────┤   │                                   ├──► aggregates/cp_metrics_1m ──► aggregates/site_power_15m
   │                                   ▼   │                                   └──► aggregates/charging_sessions
   │                     spark-master ◄── spark-worker (ofrece 2 núcleos y 2 GB; el ejecutor toma 1 500 MB)
   └──► reference/<tabla> (Parquet: el sitio de cada punto de carga) ──► site_power_15m y charging_sessions

Delta en s3a://lakehouse/, checkpoints en _checkpoints/ y plano de control del driver en el puerto 8090
```

- **Un solo driver** (`streamhouse streaming run`, servicio `streaming`) arranca una sesión de Spark y, en ella, todas
  las queries de streaming de la lista `--queries`. En compose son cinco:
  `bronze,silver,cp_metrics_1m,site_power_15m,charging_sessions`. Cada query corre en su propio *pool* del
  planificador `FAIR` con el nombre de la query, para que una no acapare los núcleos de las demás; el mantenimiento
  del [plano de control](#plano-de-control), en el pool `maintenance`.
- **Clúster standalone**: `spark-master` y `spark-worker` corren en la misma imagen que el driver
  (`streamhouse-spark:local`, [`docker/spark/Dockerfile`](../docker/spark/Dockerfile)). El driver se conecta a
  `spark://spark-master:7077` en modo cliente y anuncia su nombre de servicio
  (`STREAMHOUSE_STREAMING_DRIVER_HOST=streaming`) para que el ejecutor del worker le pueda hablar. Fuera de compose
  (tests, `uv run` en el host) el master por defecto es `local[2]` y no hace falta clúster.
- **La imagen** parte de `apache/spark` (Java 21, sin Python), le añade Python 3.12 y un entorno virtual con el
  proyecto (sin el paquete `pyspark`: PySpark sale de la distribución, así que no puede desviarse de los jars) y
  hornea los jars de Kafka, S3A y Delta al construirla. En ejecución no resuelve nada con Ivy ni necesita red para
  arrancar Spark.

### Un único escritor por tabla

Cada tabla Delta tiene **un solo escritor**: la query que la alimenta, dentro del único driver. El almacén S3 local
(SeaweedFS) no ofrece una escritura condicional en la que Delta pueda confiar para coordinar varios escritores, y Delta
usa por defecto `S3SingleDriverLogStore`, que solo es seguro si todos los commits de una tabla salen de un mismo driver.
Dos drivers escribiendo en la misma tabla podrían pisarse un commit sin enterarse. Por eso no hay un job por query ni
réplicas del servicio `streaming`, y cualquier otro proceso (DuckDB, `lakehouse show`) solo lee.

### Checkpoints y reinicios

Cada query guarda lo que ha leído y su estado en `s3a://lakehouse/_checkpoints/<query>` (bucket y prefijo:
`STREAMHOUSE_STREAMING_BUCKET` y `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX`, común a todas las queries del driver; el
nombre del de Silver, `STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME`, `silver` por defecto): `bronze`, los offsets de
Kafka; `silver`, los ficheros de Bronze leídos y el estado de la deduplicación; `cp_metrics_1m`, los ficheros de
`silver_meter_values` leídos y los cubos abiertos; `site_power_15m`, los commits de `cp_metrics_1m` leídos y las
ventanas abiertas; `charging_sessions`, los ficheros leídos de las tres tablas de sesión (sin estado). Al arrancar,
cada query sigue tras el último lote confirmado; la primera vez, `bronze` lee desde el principio de cada topic
(`earliest`) y las demás, su tabla de origen entera.

Cómo reiniciarlos:

- **`silver`**: con otro `STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME` y sus tablas vacías, y con los agregados
  reiniciados, porque leen las tablas de Silver
  ([Idempotencia y reinicio del checkpoint](#idempotencia-y-reinicio-del-checkpoint)).
- **`cp_metrics_1m` arrastra a `site_power_15m`.** `site_power_15m` lee la tabla de `cp_metrics_1m`: una tabla
  recreada rompe su fuente Delta, y un checkpoint nuevo de `cp_metrics_1m` volvería a emitir ventanas que la query de
  sitio ya contó. Se reinician juntas ([Reiniciar los agregados](#reiniciar-los-agregados)).
- **`site_power_15m`** sola: su checkpoint y su tabla, juntos; nadie la lee.
- **`charging_sessions`**: su checkpoint y su tabla, juntos. Sus `MERGE` llevan `txnAppId =
  charging_sessions@<checkpoint>`, en las confs de sesión: un checkpoint borrado en su sitio repite el mismo
  `txnAppId` con los lotes desde 0, y Delta se saltaría en silencio cada `MERGE` hasta superar el último lote
  confirmado. Nadie más lee esta tabla. Si se recrean las tablas de sesión de Silver, también hay que reiniciarla.
- **Todo**: con otro `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX` y las once tablas vacías.

`docker compose stop streaming` envía SIGTERM: el driver detiene cada query y sale con 0
(medido: 5 s, dentro de los 60 s de `stop_grace_period`). El micro-lote que estaba en curso se interrumpe; al volver a
arrancar se repite desde el checkpoint, y el sink de Delta reconoce el número de lote, así que no deja filas repetidas
(comprobado: tras parar a mitad de un lote y arrancar de nuevo, `count(*)` y `count(DISTINCT (topic, partition,
offset))` coinciden). Silver lo consigue con `txnAppId`/`txnVersion` (ver
[Idempotencia](#idempotencia-y-reinicio-del-checkpoint)). Si una query falla, el driver sale con 1 y compose lo reinicia
(`restart: unless-stopped`); si el fallo y la parada llegan a la vez, también sale con 1.

SIGTERM también se atiende durante el arranque, mientras el driver reintenta crear la sesión o comprobar las tablas
(seis intentos con esperas de 5, 10, 20, 40 y 60 s): las esperas se duermen en tramos de 1 s, y una parada en medio
registra `stop_requested_during_startup` y sale con 0 sin hacer el intento siguiente.

La fuente de Kafka usa `failOnDataLoss=true` (`STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS`): si la retención de Kafka
borra offsets que la query aún no había leído, la query se para en vez de saltárselos. Kafka se lee una sola vez; las
capas siguientes leen Bronze, que hace de búfer de reproceso. Qué hacer si el driver estuvo parado más tiempo que la
retención del topic más corto (2 días el de latidos), en el
[runbook](runbook.md#el-driver-estuvo-parado-más-que-la-retención-del-topic).

### Caos

`make chaos` ([Caos reproducible](runbook.md#caos-reproducible) en el runbook) lo comprueba con cifras. Levanta un
proyecto de compose aislado, produce 6 minutos a 200 eventos/s con carga sostenida (`config/faults-steady.yaml`: los
defectos de siempre, sin ráfagas) y mata con `SIGKILL` el worker, el driver y el broker en instantes fijados por la
semilla. Después espera a que cada uno vuelva, drena, lanza el backfill y hace una reconciliación estricta, sin margen
de tardíos: sin `--late-cutoff`, todo evento esperado que falte en Silver cuenta como perdido. Ejecución de referencia
(semilla 42, 8 de noviembre de 2026, `chaos-20261108T030314Z`):

| Servicio | Caída (s desde el inicio) | De `SIGKILL` a `healthy` | Entregados por el productor antes / después | Filas del último lote de Bronze / Silver antes de la caída |
|---|---|---|---|---|
| `spark-worker` | 96,0 | 6,0 s | 19 039 / 21 060 | 2 016 / 2 107 |
| `streaming` | 163,9 | 41,9 s | 32 704 / 42 145 | 3 572 / 16 396 |
| `kafka` | 265,3 | 24,0 s | 55 762 / 59 549 | 1 733 / 7 951 |

El productor emitió unos 193 eventos/s sin pausa durante los 6 minutos y entregó los 69 232 registros (0 fallidos).
Mientras Kafka estuvo caído, unos 1 300 registros se quedaron esperando confirmación y se entregaron al volver. El
drenaje acabó 95 s después de que terminara el productor. El backfill leyó las 69 232 filas de Bronze en 5,6 s y no
insertó ninguna. La reconciliación estricta salió `ok`: los 68 220 eventos esperados están en Silver exactamente una
vez (0 perdidos, 0 duplicados, 0 `pending_late`) y los 311 malformados están en la cuarentena. Picos de memoria:
worker 2,6 GiB, driver 1,9 GiB, Kafka 528 MiB, SeaweedFS 467 MiB y master 268 MiB.

Por qué sin ráfagas: la de `config/faults.yaml` va alineada con el reloj y deja 270 s sin emitir antes de cada una.
En una ejecución anterior con ese fichero, el productor entró en el hueco a los 113 s: el driver y el broker cayeron
con Kafka quieto y solo salieron 21 379 registros. Qué hacer cuando cae cada pieza, y en el caso de la retención,
está en el [runbook](runbook.md#recuperación).

## Garantías y límites

Qué promete el pipeline, qué no promete y con qué se ha comprobado. Las cifras salen de [Caos](#caos), de
[Rendimiento](#rendimiento) y de [performance.md](performance.md); qué hacer cuando algo falla, en el
[runbook](runbook.md).

### Exactamente una vez

Aquí «exactamente una vez» quiere decir que cada registro de Kafka queda una sola vez en Bronze, cada evento válido una
sola vez en su tabla de Silver y cada rechazado una sola vez en la cuarentena, aunque un micro-lote se repita tras una
caída. Cada escritor lo consigue a su manera:

| Escritor | Por qué un lote repetido no duplica |
|---|---|
| `bronze` | Sink nativo de Delta: el checkpoint guarda los offsets de Kafka de cada lote y el sink reconoce el número de lote que ya confirmó |
| `silver` (seis tablas y cuarentena), `cp_metrics_1m` y `site_power_15m` | `append` dentro de `foreachBatch` con `txnAppId = <query>@<checkpoint>` y `txnVersion` = número de lote: Delta se salta el `append` que ya había confirmado ([Idempotencia](#idempotencia-y-reinicio-del-checkpoint)) |
| `charging_sessions` | `MERGE` con las confs de sesión `spark.databricks.delta.write.txnAppId` y `...txnVersion` (las opciones del escritor no valen para un `MERGE`); además solo rellena, así que un evento repetido no cambia nada ([`charging_sessions`](#charging_sessions-una-fila-por-sesión-por-merge)) |
| Backfill | Anti-join: inserta solo los `event_id` que la tabla no tiene (en la cuarentena, las coordenadas de Kafka que no tiene), con `txnAppId=backfill` y `txnVersion` en milisegundos; una segunda ejecución inserta 0 ([El backfill](#el-backfill)) |

Con dos condiciones:

- **Un solo driver.** Delta sobre SeaweedFS usa `S3SingleDriverLogStore`, que solo es seguro con un único escritor por
  tabla ([Un único escritor por tabla](#un-único-escritor-por-tabla)). El `MERGE` de sesiones detecta a otro escritor
  con su mismo `txnAppId` (`ConcurrentTransactionException`): lo registra como `merge_duplicate_writer` (error) y la
  query falla sin reintentar, porque el reintento encontraría el lote ya confirmado, se lo saltaría en silencio y sus
  filas se perderían. Los `append` no tienen una detección así: los protege que no haya réplicas del servicio
  `streaming`.
- **Nunca se borra un checkpoint en su sitio.** El `txnAppId` seguiría siendo el mismo, los lotes volverían a empezar
  en 0 y Delta se saltaría en silencio cada escritura hasta superar el último lote confirmado. Un checkpoint se reinicia
  con otra ubicación y con sus tablas vacías ([Reinicios](#reinicios)).

### Al menos una vez

**La DLQ.** `ev.dlq` se publica con una escritura por lotes de Kafka, que no tiene `txnAppId`: un lote repetido tras
una caída vuelve a publicar sus rechazados, y reiniciar Silver vuelve a publicar todos los que Bronze conserva. Un
consumidor que necesite exactamente una vez deduplica por `x-dlq-source` (`topic/partition/offset` del original) o lee
`silver_quarantine`, que no se repite ([La DLQ](#la-dlq)).

### Lo que se descarta y cómo se recupera

- **Silver descarta lo que llega más tarde que su marca de agua.** Un evento cuyo `min(event_time, kafka_timestamp)` va
  más de `STREAMHOUSE_STREAMING_WATERMARK` (1 hora) por detrás de la marca se descarta (Spark filtra con la marca del
  micro-lote anterior). Sigue en Bronze, que guarda 30 días. El backfill (cada hora en la
  [cadencia de Airflow](#cadencia-y-airflow), `POST /backfill?hours=2`) inserta los válidos con `event_time < W`, la
  marca de agua del último lote confirmado de Silver, que la tabla aún no tiene, y los rechazados en la cuarentena,
  pero no en `ev.dlq`. Lo que queda por encima de W espera a una ejecución posterior: una fila tardía tarda más o menos
  una marca de agua (1 hora) en poder entrar.
- **Los agregados en streaming no recalculan.** Lo que llega más tarde que la marca de agua de su ventana (10 minutos
  en `cp_metrics_1m`, 1 minuto en `site_power_15m`) no entra, tampoco si el backfill lo mete después en Silver, y
  Gold tampoco lo recupera: `fact_meter_reading_1min` lee `cp_metrics_1m` ([límites](data-model.md#límites)). Silver
  sí lo tiene. `charging_sessions` no tiene marca de agua y funde lo tardío,
  también lo que trae el backfill (solo rellena).
- **Lo que la retención de Kafka borra antes de leerlo** no llega a Bronze y no se recupera
  ([`failOnDataLoss`](#failondataloss-y-una-parada-más-larga-que-la-retención)).

### El hueco acotado de la energía de `cp_metrics_1m`

La energía de los cubos de 1 minuto es exacta (doble asignación: cada lectura cuenta en su minuto y como lectura
anterior del minuto siguiente) salvo en dos casos:

- **Una lectura tardía en una banda concreta.** Con W = `STREAMHOUSE_STREAMING_WINDOW_WATERMARK` (10 minutos), pierde
  energía la lectura que llega cuando la marca de agua está en [final de su minuto, final + 1 minuto) **y** es
  posterior a todas las lecturas de su minuto que entraron en el cubo cerrado. Su copia propia ya no entra en su
  minuto, que está escrito; la «anterior» sí entra en el minuto siguiente, que cuenta desde ella. Se pierde un
  intervalo de muestreo: lo que subió el contador entre la última lectura del cubo escrito y la tardía, unos 10 s de
  carga. Medido desde la propia lectura, ese retraso está en algún punto de [W, W + 2 minutos). Fuera de la banda, o si
  una lectura posterior del mismo minuto entró en el cubo, no se pierde nada. Medido en compose: 6 de 489 series con
  unos 50 Wh de menos, todas por este caso.
- **Un minuto sin ninguna lectura dentro de una sesión** pierde el incremento a través de él.

Silver tiene todas las lecturas, y la energía de cada sesión en Gold (`meter_energy_kwh` de `fact_charging_session`)
sale de los contadores de inicio y fin de la sesión, no de los cubos ([detalle](#una-lectura-tardía-y-la-energía-cuenta-el-final-de-su-minuto)).

### `failOnDataLoss` y una parada más larga que la retención

La fuente de Kafka de `bronze` usa `failOnDataLoss=true` (`STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS`). Si el driver pasa
parado más tiempo que la retención del topic más corto (2 días `ev.telemetry.heartbeat`; 7 la telemetría y 30 las
transacciones), su checkpoint apunta a offsets que Kafka ya borró: la query `bronze` se para al arrancar, el driver
sale con 1 y compose lo reinicia en bucle, en vez de saltarse el hueco en silencio. La salida es arrancar una vez con
`false`, volver a `true` y anotar la ventana: lo borrado no se recupera, y `lakehouse reconcile` sobre esa ventana lo
contará como perdido ([procedimiento en el runbook](runbook.md#el-driver-estuvo-parado-más-que-la-retención-del-topic)).
El caos no lo ensaya: hacen falta días de parada.

### Reinicios

Siempre con el driver parado (`docker compose stop streaming`) y vaciando a la vez lo que el checkpoint alimentaba:

| Qué | Cómo | Detalle |
|---|---|---|
| Un agregado | Su checkpoint y su tabla, juntos; `cp_metrics_1m` arrastra a `site_power_15m` | [Reiniciar los agregados](#reiniciar-los-agregados) |
| Solo Silver | Vaciar `silver/`, `aggregates/` y los checkpoints de los tres agregados, y otro `STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME`; Silver relee Bronze y la DLQ vuelve a publicar los rechazados | [Reiniciar solo Silver](#idempotencia-y-reinicio-del-checkpoint) |
| Todo | Vaciar las once tablas y otro `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX`; Bronze relee Kafka desde `earliest` y solo recupera lo que la retención de cada topic conserva | [Reiniciar todo](#idempotencia-y-reinicio-del-checkpoint) |

### Lo medido

En local: WSL 2 con 12 núcleos lógicos, un worker de Spark de 2 núcleos y SeaweedFS como almacén S3
([condiciones](performance.md#condiciones)).

- **Caos** (`make chaos`, semilla 42, 200 eventos/s durante 6 minutos con carga sostenida y `SIGKILL` de
  `spark-worker`, `streaming` y `kafka`): el productor entregó los 69 232 registros, sin fallos. Tras el drenaje y el
  backfill, la reconciliación estricta encontró los 68 220 eventos esperados exactamente una vez en Silver (0 perdidos,
  0 duplicados, 0 `pending_late`) y los 311 malformados en la cuarentena (311 de 311); el resto de lo entregado son los
  duplicados que inyecta el simulador. De `SIGKILL` a `healthy`: worker 6,0 s, driver 41,9 s y Kafka 24,0 s
  ([Caos](#caos)).
- **Rendimiento** (`make perf`, 6 minutos por tasa con la misma semilla y carga sostenida): latencia de Kafka a Silver
  de 16,5 a 17,9 s de p50 y de 23,5 a 24,4 s de p95 entre 500 y 2 450 ev/s pedidos (2 390 entregados, el techo del
  simulador), todas sostenidas. El lote de Silver, de 6,8 a 8,5 s de mediana (a 1 000 ev/s, 7,2 s frente a 42,7 s
  antes de las optimizaciones de la PR 9). En la prueba de resistencia (45 minutos a 500 ev/s) la latencia se mantuvo
  plana (p50 19,3 s, p95 25,8 s), sin reinicios ni OOM; el driver se quedó entre 2,1 y 2,65 GiB, y el worker llegó a
  3,45 GiB de un límite de 3,5 GB, todavía subiendo ([performance.md](performance.md)).

### Criterios de aceptación de la fase 2

Los del diseño ([§14](design/2026-11-02-streamhouse-design.md#14-criterios-de-aceptación)) y los del plan de la fase
que tocan al streaming, cada uno con su comando, su resultado medido y dónde está la evidencia:

| Criterio | Comando | Resultado medido | Evidencia |
|---|---|---|---|
| `make chaos` termina con cero pérdidas y cero duplicados | `make chaos` | `ok`: 68 220 eventos esperados, 0 perdidos, 0 duplicados y 0 `pending_late`; 311 de 311 malformados en la cuarentena; worker, driver y Kafka de vuelta en 6,0, 41,9 y 24,0 s | [Caos](#caos), [runbook](runbook.md#caos-reproducible) |
| `make perf` publica p50 y p95 a 500, 1 000 y 2 000 eventos/s | `make perf` | p50 16,5 / 16,8 / 17,9 s y p95 24,1 / 24,1 / 24,4 s, las tres sostenidas (y 17,2 / 23,5 s a 2 450 ev/s) | [performance.md](performance.md#la-matriz-500-1-000-y-2-000-evs-y-2-450-el-techo-del-simulador), [informes](perf/README.md) |
| La memoria aguanta una ejecución larga | `make perf PERF_RATES= SOAK=45` | Driver estable (2,1–2,65 GiB en 45 minutos); worker a 3,45 de 3,5 GB y todavía subiendo: **abierto** | [performance.md](performance.md#prueba-de-resistencia-45-minutos-a-500-evs), [informe](perf/perf-soak.json) |
| Silver cuadra con el manifiesto contra servicios reales | `make test-integration` | El test de Silver produce en Kafka, pasa por Bronze y Silver y exige a `reconcile` 0 perdidos, 0 duplicados y la cuarentena completa, y que `ev.dlq` tenga los mismos registros que la cuarentena; lo repite el workflow Integración | [`test_silver_stream.py`](../tests/integration/test_silver_stream.py) |
| Las once tablas, con el protocolo (1, 2) y sin claves repetidas | `make lakehouse-show` y las consultas de recuento | 11 tablas en 1/2; tras reiniciar el driver con el productor en marcha, la clave de cada tabla seguía siendo única | [Inspeccionar el lakehouse](#inspeccionar-el-lakehouse) |
| El CI en verde | `make ci` | Lint, tipos, tests con cobertura, auditoría y comprobaciones del repositorio; en el CI, además, los micro-benchmarks contra la referencia: falla si una media pasa de 3 veces la de la referencia medida en la misma arquitectura y el mismo sistema operativo (el modelo de CPU puede cambiar entre runners de GitHub y el umbral lo absorbe) | [CONTRIBUTING](../CONTRIBUTING.md#micro-benchmarks-y-su-referencia), [performance.md](performance.md#micro-benchmarks-make-bench) |

Queda abierto:

- **La memoria del worker en ejecuciones largas.** 3,45 GiB de pico de 3,5 GB en la prueba de 45 minutos, todavía
  subiendo despacio. Se atribuía al estado de deduplicación de RocksDB, y el día simulado (190 minutos a 500 ev/s, con
  el estado de cada query registrado) lo desmiente: con 4,5 GB solo para medir, el worker llegó a ese límite y tuvo
  cuatro OOM de ejecutores (veredicto `invalid`), mientras lo que declara Spark del estado no pasó de 129,5 MiB (unos
  42 MiB en Silver, con 93 de pico) y no crecía. En la verificación de la PR 17, el desglose `worker_processes` aisló el
  crecimiento dentro del contenedor: el demonio (~328 MiB) y los trabajadores Python (~427 MiB) permanecen planos, y
  toda la subida (~2,3 GiB en 40 min, de 1 148 a 3 412 MiB, y 3 797 MiB durante la compactación) es memoria nativa fuera
  del heap en `CoarseGrainedExecutorBackend` (`-Xmx1500m`). Qué subsistema nativo la retiene y el ajuste de límites a
  50 ev/s siguen abiertos («Qué sigue abierto», en
  [Dimensionamiento para producción](performance.md#dimensionamiento-para-producción);
  [Esta PR frente al día simulado](performance.md#esta-pr-frente-al-día-simulado), [Memoria](#memoria)).
- **El retraso de Kafka en offsets (cerrado en la PR 17).** Además de `max_offsets_behind_latest`, `bronze` expone ahora
  en `query_progress`, `/queries` y `/health` el desglose exacto por topic (`offsets_behind_by_topic`, suma por
  partición de `latestOffset − endOffset`), y `/metrics` lo sirve como `streamhouse_kafka_offsets_behind{topic}` para
  los cinco topics ([observability.md](observability.md#catálogo-de-métricas-del-driver)). Los informes anteriores de
  `make perf` siguen usando el retraso en tiempo (`ingested_at − kafka_timestamp`).
- **Qué significa `pending_late` para un operador.** `lakehouse reconcile --late-cutoff <corte>` cuenta como
  `pending_late` (aviso, no fallo) los eventos esperados que faltan con hora real (la del UUIDv7) igual o posterior al
  corte; sin corte, cuentan como perdidos. El caos usa el modo estricto, sin corte. Falta fijar cómo lo usa un operador
  contra el stack vivo, donde la marca de agua de Silver va una hora por detrás: qué corte darle y cuándo un
  `pending_late` pasa a ser una pérdida.
- **La cuarentena por ejecución.** Con `--producer-id`, `lakehouse reconcile` cuenta solo las filas de ese productor
  cuyo `kafka_timestamp` (la hora de emisión que pone el productor, también en un backfill) cae entre la primera y la
  última emisión del manifiesto, así que varias ejecuciones del simulador sobre el mismo stack se reconcilian cada una
  con lo suyo. No separa dos ejecuciones del mismo productor cuyas emisiones se solapan en el tiempo: cada una cuenta
  también los rechazos de la otra.
- **La parada más larga que la retención** tiene procedimiento, pero no ensayo.

## La tabla Bronze

`bronze_events`, en `s3a://lakehouse/bronze/events`, guarda cada registro de Kafka tal cual, con sus metadatos:

| Columna | Tipo | Qué es |
|---|---|---|
| `topic` | `STRING` | Topic de Kafka |
| `partition` | `INT` | Partición del topic |
| `offset` | `BIGINT` | Offset en la partición; `(topic, partition, offset)` identifica el registro |
| `kafka_timestamp` | `TIMESTAMP` | Marca de tiempo del registro en Kafka |
| `timestamp_type` | `INT` | `0` = la puso el productor, `1` = el broker |
| `key` | `STRING` | Clave del registro (UTF-8) |
| `value` | `BINARY` | El evento tal como llegó, sin decodificar: un mensaje mal formado también se guarda |
| `headers` | `ARRAY<STRUCT<key: STRING, value: STRING>>` | Cabeceras (`event_type`, `schema_version`…), valores en UTF-8 |
| `ingested_at` | `TIMESTAMP` | Hora de proceso del micro-lote |
| `ingest_date` | `DATE` | Fecha de `ingested_at` |

Está particionada por `ingest_date` y `topic`, y conserva el protocolo Delta (1, 2), sin *deletion vectors*, *column
mapping*, checkpoints v2 ni *in-commit timestamps*, para que DuckDB la pueda leer: el driver lo comprueba al arrancar y
se niega a seguir si la tabla pide más, al primer intento y con un error que nombra la tabla (no es una caída de S3:
reintentar no lo arreglaría). No es `appendOnly` porque la retención (30 días,
`STREAMHOUSE_STREAMING_BRONZE_RETENTION_DAYS`) borra particiones enteras.

### Ficheros pequeños y compactación

Un micro-lote cada 5 s, leído con una tarea por partición de Kafka (33 entre los cinco topics), escribiría un fichero
Parquet pequeño por tarea y partición de la tabla: unos 30 por lote, medio millón al día, y cada checkpoint del log
Delta (cada 10 commits) crece con el número de ficheros vivos. Para evitarlo:

- `start_bronze` reparte cada lote por `(ingest_date, topic)` antes de escribir: un fichero por topic y lote.
- La tabla lleva `delta.autoOptimize.optimizeWrite=true`: cada escritura se agrupa en un fichero por partición.
- `delta.logRetentionDuration=interval 7 days`: el log guarda una semana en vez de 30 días. Solo limita el viaje en el
  tiempo (`VERSION AS OF`); los datos siguen 30 días.
- **Sin compactación automática** (`delta.autoOptimize.autoCompact`): probada en local, se disparaba tras casi cada
  lote y reescribía entera la partición del día de cada topic, una reescritura que crece durante todo el día y ya
  llevaba los lotes a 7–13 s con un disparador de 5 s. La compactación es la del plano de control, Bronze incluida: la
  [horaria](#compactación-horaria) de las particiones recientes y el [`OPTIMIZE`](#optimize) de cada noche.

Ninguna de las dos propiedades es una *table feature*: el protocolo sigue en (1, 2), también después de un `OPTIMIZE`
(un test lo comprueba). En `DESCRIBE HISTORY` cada lote aparece como `STREAMING UPDATE`, y cada compactación como un
`OPTIMIZE`. Los ficheros que la compactación sustituye dejan de estar vivos, pero siguen en el almacén hasta un
`VACUUM`.

Sin el perfil `orchestration` (o con sus DAG en pausa, como nacen en local), nada compacta Bronze si no lanzas
`make compact` o `make optimize`: cada lote añade unos 5 ficheros (uno por topic), unos 3 600 por hora a un lote cada
5 s. No afecta a lo que se lee, pero un stack local que lleve días en marcha acumula ficheros y un log más pesado.
`make optimize` los compacta (medido: los 272 ficheros de Bronze tras 19 minutos de stack quedaron en 5, uno por
topic).

Medido en local (compose, unos 50 eventos por segundo): antes de este cambio cada lote añadía unos 20 ficheros vivos
(≈ 200 por minuto); ahora añade unos 5 y no hay ningún `OPTIMIZE` entre lotes. Los lotes con datos tardan unos 6 s
(mediana 5,8 s, p90 8,5 s), algo más que el disparador de 5 s, igual con `optimizeWrite` que sin él: es el coste de
escribir cinco particiones y confirmar el commit en el almacén local, no de la compactación.

Una tabla creada antes de este cambio no recibe las propiedades nuevas (`ensure_table` no toca una tabla que ya
existe). En desarrollo basta `make down-volumes`, que lo borra todo; para conservarla, con el driver parado (un solo
escritor) se añaden con un `ALTER TABLE` desde un contenedor de usar y tirar. Solo las nuevas: volver a fijar
`delta.columnMapping.mode=none` en una tabla que ya lo tiene hace que Delta la reescriba entera (`REMOVE COLUMN
MAPPING` en el historial). El `UNSET` quita la compactación automática a una tabla creada con una versión intermedia de
esta rama; en las demás no hace nada.

```bash
export COMPOSE_PROFILES=core,streaming
docker compose stop streaming
docker compose run --rm --no-deps -T -e 'STREAMHOUSE_STREAMING_MASTER=local[1]' --entrypoint bash streaming \
  -c 'PYTHONPATH=/opt/spark/python/lib/pyspark.zip:$(echo /opt/spark/python/lib/py4j-*-src.zip) exec /app/.venv/bin/python -' <<'EOF'
from streamhouse.config import S3Settings, StreamingSettings
from streamhouse.lakehouse.specs import BRONZE_EVENTS, COMPAT_PROPERTIES, table_uri
from streamhouse.streaming.session import build_spark_session

settings = StreamingSettings()
spark = build_spark_session(settings, S3Settings(), "alter-bronze")
new = {k: v for k, v in BRONZE_EVENTS.properties.items() if k not in COMPAT_PROPERTIES}
properties = ", ".join(f"'{key}' = '{value}'" for key, value in new.items())
table = f"delta.`{table_uri(settings, BRONZE_EVENTS)}`"
spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({properties})")
spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES IF EXISTS ('delta.autoOptimize.autoCompact')")
EOF
docker compose up -d streaming
```

## La capa Silver

La query `silver` (`streamhouse.streaming.silver.query`) lee Bronze y escribe los eventos validados, sin duplicados y
con sus tipos, en una tabla Delta por tipo de evento, y lo que incumple el contrato, en la cuarentena y en `ev.dlq`. Por
qué valida con el decodificador del contrato y no con `from_json`, en el
[ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md).

### Una sola rama, de Bronze a las tablas

1. **Fuente.** Bronze como fuente Delta, con `ignoreDeletes` (la retención borra particiones enteras de `ingest_date`
   sin parar el flujo; un borrado que no siga las particiones sí lo para) y como mucho
   `STREAMHOUSE_STREAMING_SILVER_MAX_FILES_PER_TRIGGER` ficheros por lote (200).
2. **Decodificación en los ejecutores.** `mapInArrow` pasa cada lote Arrow de Bronze por el decodificador del contrato
   (`decode_arrow_batches`): a cada fila le añade el sobre tipado y `payload_json` (el `payload` validado,
   re-serializado de forma canónica por Pydantic: claves en el orden del modelo, sin espacios y horas en UTC con `Z`;
   justo lo que espera `from_json`, no los bytes que viajaron) o, si la rechaza, `reason` y `detail`. Nunca lanza,
   lleguen los bytes que lleguen.
3. **Deduplicación.** Una sola rama para válidos y rechazados: `dedup_key` es el `event_id`, o `topic/partition/offset`
   en un rechazado (que puede no tener `event_id`, y dos rechazados distintos no deben colapsar), y `watermark_ts` es
   el menor de `event_time` y la marca de tiempo de Kafka (en un rechazado, sin `event_time`, la de Kafka): un evento
   nunca es más nuevo que su ingesta. Después, `withWatermark("watermark_ts",
   STREAMHOUSE_STREAMING_WATERMARK)` y `dropDuplicatesWithinWatermark(["dedup_key"])`. El estado vive en RocksDB, en los
   ejecutores, con su copia en el checkpoint, y guarda cada clave más o menos una marca de agua (1 hora).
4. **Escritura.** `foreachBatch` reparte cada micro-lote: un `append` por tipo de evento presente en su tabla, los
   rechazados a `silver_quarantine` y, después, a `ev.dlq`. Un tipo ausente o un lote sin rechazados no añaden un
   commit vacío. Cada `append` deja **un fichero por partición de la tabla**: es una escritura optimizada (la opción
   de escritor `optimizeWrite`), en la que Delta reparte las filas por partición antes de escribir, en vez de dejar un
   fichero por cada partición de Spark (cuatro, `STREAMHOUSE_STREAMING_SHUFFLE_PARTITIONS`) y de la tabla. Cuesta un
   barajado más por `append`, que relee el micro-lote en caché. A diferencia de la propiedad
   `delta.autoOptimize.optimizeWrite` de Bronze, la opción no se guarda en la tabla ni cambia su protocolo.

Las seis tablas tipadas, en `s3a://lakehouse/silver/<tipo>`: `silver_meter_values`, `silver_status_notifications`,
`silver_heartbeats`, `silver_session_started`, `silver_session_ended` y `silver_payment_receipts`. Todas empiezan por el
sobre (`event_id`, `event_type`, `schema_version`, `event_time`, `produced_at`, `charge_point_id`, `region`,
`connector_id`, las coordenadas de Kafka, `kafka_timestamp`, `ingested_at`, `processed_at` y `event_date`) y siguen con
el `payload` en columnas con su tipo del lakehouse (`TIMESTAMP`, `DECIMAL(12,2)` en los importes…). Están particionadas
por `event_date` (la fecha UTC de `event_time`); las que tienen `driver_pseudo_id` lo llevan como columna de Z-order
para el [`OPTIMIZE`](#optimize). `silver_quarantine` (`s3a://lakehouse/silver/quarantine`) guarda el registro rechazado
entero (coordenadas, `key`, `value`, `headers`), `reason`, `detail` y `quarantined_at`, particionada por la
`ingest_date` de Bronze. Las siete conservan el protocolo Delta (1, 2) que DuckDB lee.

Todas las conversiones son `try_*` (`try_cast`, `try_to_timestamp`): en modo ANSI un `CAST` o un `to_timestamp`
inválidos lanzan y tumbarían el lote entero. El decodificador ya ha validado la fila, así que solo cuentan para una que
se lo hubiera saltado.

### Lo que tienes que saber como operador

- **Los tardíos se pierden en Silver, no en Bronze.** Una fila cuyo `watermark_ts` es más antiguo que la marca de agua
  (el `watermark_ts` más reciente visto menos `STREAMHOUSE_STREAMING_WATERMARK`) se descarta. Spark filtra con la
  marca de agua del micro-lote **anterior**, así que el corte va un lote por detrás: un tardío puede entrar si llega en
  el mismo lote que el evento que movió la marca. Lo descartado sigue en Bronze, y el [backfill](#el-backfill) lo
  recupera.
- **Un reloj adelantado no mueve la marca de agua.** La columna de la marca de agua es
  `min(event_time, kafka_timestamp)`: un punto de carga con la hora en el futuro (aunque sea 2099) ni adelanta la marca
  ni hace descartar nada, y su evento entra con su `event_time` tal cual. Un reloj atrasado más de una marca de agua
  (1 hora), en cambio, sí cuenta como tardío: se descarta y lo recupera el [backfill](#el-backfill).
- **Los duplicados colapsan dentro de la marca de agua.** Dos filas con el mismo `event_id` a menos de una marca de
  agua de distancia dejan una sola; una repetición que llega más tarde ya es tardía y no entra.
- **Motivos de la cuarentena.** Los de `ContractErrorReason`: `INVALID_JSON`, `UNSUPPORTED_SCHEMA_VERSION`,
  `UNKNOWN_EVENT_TYPE` y `VALIDATION_FAILED` ([contracts.md](contracts.md#mensajes-rechazados-y-dlq)). `detail` nombra
  los campos, nunca sus valores.
- **La marca de tiempo de Kafka.** El productor la fija a `min(emit_at, ahora)` en milisegundos: en tiempo real es la
  hora de emisión y en un backfill, tiempo virtual como `event_time`. Un backfill tiene dos límites en el broker: por
  abajo, lo que es más antiguo que la retención del topic más corto (2 días el de `Heartbeat`) lo borra el broker; por
  arriba, Kafka 4 rechaza lo que va más de 1 hora por delante (`message.timestamp.after.max.ms`), y el `min` lo evita:
  la cola de un backfill que llega al presente se sella «ahora», con un `kafka_timestamp` distinto de su `emit_at`.
- **Cómo saber que Silver va al día.** En `make streaming-logs`, las líneas `query_progress` de `silver` pasan a tener
  `num_input_rows=0` o dejan de salir (una query que espera datos emite eventos de inactividad, que cuentan para el
  latido pero no se escriben en el log); mientras se pone al día, cada lote trae cientos o miles de filas. Para
  comprobarlo sin logs, compara la última versión de Bronze (`make lakehouse-show`) con el último fichero de
  `_checkpoints/silver/offsets/` (el de número más alto): su última línea es el offset de la fuente Delta, y Silver ha
  leído todo cuando su `reservoirVersion` es la versión de Bronze o la siguiente (Delta apunta a la versión siguiente
  cuando ha leído entera la anterior).
- **Cuándo preocuparse por la cuarentena.** El simulador inyecta a propósito alrededor de un 0,5 % de mensajes
  malformados (`malformed_rate`), así que la cuarentena crece siempre a ese ritmo: unos 5 de cada 1 000 registros de
  Bronze. Un salto sobre ese ritmo es un dispositivo que envía mal o un productor con otra versión del contrato. Para
  encontrarlo, agrupa la cuarentena por `key` (el id del punto de carga; en un recibo de pago, el de la sesión),
  `reason` y `detail` (DuckDB sobre `delta_scan`, como en [Inspeccionar el lakehouse](#inspeccionar-el-lakehouse)): un
  solo `key` con muchas filas es un dispositivo; muchos con el mismo `UNSUPPORTED_SCHEMA_VERSION`, una versión nueva del
  contrato.
- **Un rechazado tardío solo vuelve a la cuarentena.** Un rechazado que llega más tarde que la marca de agua (por su
  `kafka_timestamp`) se descarta como cualquier tardío. El [backfill](#el-backfill) lo añade a la cuarentena, cruzando
  por sus coordenadas de Kafka (no tiene `event_id`), pero no lo publica en `ev.dlq`: un consumidor de la DLQ no lo
  verá.
- **Reprocesar la DLQ.** Para volver a tratar los rechazados (tras arreglar un dispositivo o el contrato), lee
  `silver_quarantine`, que tiene cada uno una sola vez con sus coordenadas, o consume `ev.dlq` deduplicando por
  `x-dlq-source`: la DLQ es al menos una vez y un mismo registro puede llegar más de una vez.

### Idempotencia y reinicio del checkpoint

Cada `append` de Silver (las seis tablas y la cuarentena) lleva `txnAppId = silver@<checkpoint>` (por ejemplo
`silver@s3a://lakehouse/_checkpoints/silver`) y `txnVersion` = número de lote. Si el driver cae a mitad de un lote, al
volver lo repite entero, y Delta se salta las escrituras que ya había confirmado: ninguna fila se repite (comprobado con
un reinicio en marcha, abajo).

**Nunca borres un checkpoint en su sitio.** Si borras `_checkpoints/silver` y arrancas, el `txnAppId` es el mismo y los
números de lote empiezan de nuevo en 0: Delta se salta **en silencio** cada escritura hasta que el número de lote supera
el último confirmado, y esos lotes se pierden sin un error. Un checkpoint se reinicia dándole otra ubicación, que trae
también otro `txnAppId`. Y como entonces la query vuelve a leer su fuente desde el principio, con un estado de
deduplicación vacío, añadiría otra vez lo que sus tablas ya tienen: hay que vaciarlas antes. Compose pasa al servicio
las dos variables de abajo desde el shell o desde `.env`.

**Reiniciar solo Silver** (por ejemplo, para reprocesar Bronze con reglas nuevas). Bronze conserva 30 días y Kafka
menos o igual (2 días los latidos, 7 la telemetría y 30 las transacciones, como Bronze), así que no hay que tocar
Bronze:

1. Para el driver: `docker compose stop streaming` (un solo escritor: nada más escribe en las tablas).
2. Vacía las siete tablas de Silver borrando su prefijo `silver/` del bucket. Los tres agregados leen Silver como
   fuente Delta, y una tabla recreada rompe esas fuentes: vacía también `aggregates/` y borra sus tres checkpoints
   ([Reiniciar los agregados](#reiniciar-los-agregados)). `ensure_table` vuelve a crear las tablas al arrancar:

   ```bash
   uv run python - <<'EOF'
   from streamhouse.config import S3Settings
   from streamhouse.storage.s3 import make_s3_client

   s3 = make_s3_client(S3Settings())
   prefixes = ["silver/", "aggregates/"] + [
       f"_checkpoints/{name}/" for name in ("cp_metrics_1m", "site_power_15m", "charging_sessions")
   ]
   for prefix in prefixes:
       pages = s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=prefix)
       for page in pages:
           keys = [{"Key": item["Key"]} for item in page.get("Contents", [])]
           if keys:
               s3.delete_objects(Bucket="lakehouse", Delete={"Objects": keys})
   EOF
   ```

3. Pon `STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME=silver-2` en `.env` (o el siguiente nombre libre; letras, dígitos,
   `.`, `_` y `-`) y arranca: `COMPOSE_PROFILES=core,streaming docker compose up -d streaming`. Silver relee Bronze
   entera, 200 ficheros por lote, en `_checkpoints/silver-2`; el checkpoint de Bronze no cambia. El viejo
   `_checkpoints/silver` se puede borrar después: ya nadie lo usa.

Este mismo procedimiento sirve tras un cambio de esquema de Silver: `silver_session_started.pepper_version` pasó de
`INT` a `BIGINT` y la ampliación de tipo de Delta está desactivada (compatibilidad con DuckDB), así que una tabla local
creada por una ejecución anterior de esta rama debe recrearse borrando los prefijos `silver/`. No hay datos de
producción. El síntoma: Silver falla en su primer lote con `DELTA_FAILED_TO_MERGE_FIELDS` (`Failed to merge fields
'pepper_version' and 'pepper_version'`), el driver sale con 1 y compose lo reinicia en bucle.

Al releer Bronze, Silver vuelve a publicar en `ev.dlq` cada rechazado que Bronze conserva (la cuarentena, vacía, los
recibe una sola vez): la DLQ es al menos una vez, y un consumidor que ya los había leído los verá de nuevo, con el mismo
`x-dlq-source`.

Si no vacías las tablas, el nombre nuevo trae un `txnAppId` nuevo y Silver vuelve a añadir todo lo que Bronze tiene:
cada evento quedaría dos veces.

**Reiniciar todo.** Con el driver parado, vacía las once tablas (los prefijos `bronze/`, `silver/` y `aggregates/`),
cambia `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX` (por ejemplo, `_checkpoints-2`) y arranca. Bronze vuelve a leer Kafka
desde `earliest`: solo recupera lo que la retención de cada topic conserva (2 días los latidos, 7 la telemetría, 30 las
transacciones), y lo anterior se pierde. En local, `make down-volumes` es más sencillo: lo borra todo, Kafka incluido.

### La DLQ

Los rechazados se publican en `ev.dlq` con una escritura por lotes de Kafka, **al menos una vez**: un lote repetido
tras una caída los vuelve a publicar (la cuarentena, en cambio, no se repite). Cada registro lleva la clave y el valor
originales, las cabeceras originales (valores en bytes UTF-8) y, al final, `x-dlq-reason` con el motivo y
`x-dlq-source` con las coordenadas del registro original, `topic/partition/offset`; su marca de tiempo es la de la
escritura de Spark. Las coordenadas son únicas por registro, así que un consumidor que necesite exactamente una vez
quita las copias del reenvío deduplicando por `x-dlq-source` (o lee `silver_quarantine`, que tiene las mismas
coordenadas y no se repite).

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic ev.dlq --from-beginning --max-messages 5 --property print.headers=true --property print.key=true
```

```text
schema_version:9.0,event_type:MeterValues,content_type:application/json,producer_id:streamhouse-simulator,x-dlq-reason:UNSUPPORTED_SCHEMA_VERSION,x-dlq-source:ev.telemetry.meter_values/<partition>/<offset>	CP-ES-BCN-0139	{"event_id":"01a1a65b-…
```

### Variables

| Variable | Por defecto | Para qué |
|---|---|---|
| `STREAMHOUSE_STREAMING_SILVER_MAX_FILES_PER_TRIGGER` | `200` | Ficheros de Bronze por micro-lote, como mucho; acota el primer lote tras una parada larga |
| `STREAMHOUSE_STREAMING_WATERMARK` | `1 hour` | Retraso tolerado (deduplicación y descarte de tardíos) y vida del estado de cada clave; de la forma `<n> <second\|minute\|hour\|day>[s]` (`30 minutes`), y otra cosa (`1h`) se rechaza al arrancar |
| `STREAMHOUSE_STREAMING_TRIGGER_SECONDS` | `5` | Disparador, común a Bronze y Silver |
| `STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME` | `silver` | Nombre del checkpoint de Silver bajo el prefijo; otro nombre reinicia solo Silver (con sus tablas vacías). `bronze`, el de Bronze, se rechaza al arrancar |

### Rendimiento

Medido con `make perf` en local (compose, un worker de 2 núcleos; condiciones y método en
[performance.md](performance.md)). Un lote de Silver cuenta el lote con un solo `groupBy` y hace los commits Delta de
los tipos presentes y de la cuarentena a la vez (hasta 4 hilos, en el pool `silver` del planificador FAIR), y la sesión
reconstruye los snapshots de Delta con `shuffle_partitions` particiones en vez de 50. Con eso, a 1 000 ev/s el lote de
Silver pasó de 42,7 s de mediana a 7,2 s y la latencia de Kafka a Silver, de 59 a 17 s de mediana (de 86 a 24 s de
p95).

| ev/s | Latencia Kafka → Silver p50 / p95 / p99 | Lote de Bronze (mediana) | Lote de Silver (mediana / p95) | Filas por lote de Silver |
|---:|---:|---:|---:|---:|
| 500 | 16,5 / 24,1 / 26,8 s | 7,0 s | 6,8 / 12,5 s | 3 609 |
| 1 000 | 16,8 / 24,1 / 27,3 s | 6,8 s | 7,2 / 12,4 s | 7 055 |
| 2 000 | 17,9 / 24,4 / 26,3 s | 5,5 s | 8,4 / 11,9 s | 16 448 |
| 2 450 | 17,2 / 23,5 / 24,9 s | 5,5 s | 8,5 / 13,6 s | 23 796 |

La latencia la marca el ciclo de los lotes (Kafka → Bronze unos 8 s de p95; Bronze → Silver un lote de Silver más),
no el volumen: duplicar la tasa apenas alarga los lotes. Todas son sostenidas (la latencia por minuto no crece).
El contenedor del worker no tiene límite de CPU; sus dos ranuras de tarea (`SPARK_WORKER_CORES: 2`) son el 200 %.
Hasta 2 000 ev/s usa 149 % de media y a 2 450 (unos 2 400 entregados, el máximo que genera el simulador por defecto)
189 %: cerca de saturar sus dos ranuras. Su memoria llegó a 3,38 GiB de pico a 2 000 ev/s (3,11 a 2 450) y a 3,45 GiB
en la prueba de resistencia, con un límite de 3,5 GB: el worker es lo primero que hay que ampliar con más carga.
`spark.databricks.delta.snapshotPartitions` vale `shuffle_partitions` (4): basta para los logs de Delta de hoy (un
checkpoint cada 10 commits, así que cada reconstrucción lee un checkpoint y pocos JSON); con mucha más carga, tablas
mucho más grandes o más ejecutores, súbelo con `STREAMHOUSE_STREAMING_SHUFFLE_PARTITIONS` (16 a 32 para ×10).
`cp_metrics_1m` sigue barata (0,8 a 1,4 s de mediana) y `charging_sessions` hace su `MERGE` en 2,4 a 2,7 s. La
decodificación no es el cuello de botella: unos 50 000 mensajes por segundo y núcleo (`make bench`).

## Agregados y sesiones

Tres queries más del mismo driver leen Silver y escriben en `s3a://lakehouse/aggregates/`: los cubos de 1 minuto por
conector, la potencia de 15 minutos por sitio y una fila por sesión de carga. Por qué así y qué se descartó, en el
[ADR-0007](adr/0007-ventanas-sesiones-y-backfill.md).

```text
silver_meter_values ──► cp_metrics_1m ──► site_power_15m
                                              ▲
                     reference/charge_points ─┤ (sitio y región de cada punto de carga)
                                              ▼
silver_session_started ─┐
silver_session_ended ───┼──► charging_sessions (MERGE por session_id)
silver_payment_receipts ┘
```

Las tres tablas conservan el protocolo Delta (1, 2), como Bronze y Silver, y DuckDB las lee. Cada query tiene su
checkpoint (`_checkpoints/cp_metrics_1m`, `_checkpoints/site_power_15m` y `_checkpoints/charging_sessions`) y su pool
del planificador. `cp_metrics_1m` y `site_power_15m` añaden las ventanas que cierra cada lote con el mismo `append` que
Silver, que deja un fichero por partición y commit ([`optimizeWrite`](#una-sola-rama-de-bronze-a-las-tablas));
`charging_sessions` hace un `MERGE`, que ya escribe por su cuenta un fichero por partición que toca.

### Las tablas de referencia

Los eventos no llevan el sitio ni el modelo del punto de carga; los conoce el simulador, que genera la red. Al
arrancar, y antes de producir, el productor escribe `charge_points`, `sites` y `tariffs` en
`s3a://lakehouse/reference/<tabla>/part-00000.parquet` (prefijo: `STREAMHOUSE_STREAMING_REFERENCE_PREFIX`,
`reference`). Son Parquet plano, sin log de Delta: el productor es otro proceso, y una tabla Delta escrita por él sería
un segundo escritor ([Un único escritor por tabla](#un-único-escritor-por-tabla)). Cada ejecución las sobrescribe sin
dejar la tabla sin fichero: escribe la parte nueva y después borra las viejas. Con la misma semilla y la misma tasa
salen los mismos bytes. Detalles del productor, en [local-dev.md](local-dev.md#las-tablas-de-referencia).

`site_power_15m` y `charging_sessions` leen `charge_points` de nuevo en cada micro-lote que escribe: reiniciar el
productor con otra `--rate` (que cambia la red, y con ella la referencia, bajo el mismo nombre de fichero) no exige
reiniciar el driver. Un punto de carga nuevo cuenta desde el primer lote que lee la referencia que lo tiene; mientras
falte, `site_power_15m` no lo cuenta para ningún sitio y `charging_sessions` deja su `site_id` a NULL. La referencia no
es un DataFrame estático dentro del plan del stream a propósito: Spark guardaría el listado de ficheros (ruta y
tamaño) del arranque, y un fichero reexportado más grande con el mismo nombre dejaría de unir nada, en silencio.

Si la referencia aún no existe (el productor no ha arrancado nunca contra este bucket), el driver lo trata como una
dependencia caída al arrancar: registra `startup_retry` con `dependency="Reference data"` y el error
`MissingReferenceError: the reference table s3a://lakehouse/reference/charge_points does not exist: the producer writes
it when it starts (streamhouse produce)` durante unos 2 minutos (seis intentos), y después sale con
`StartupError: Reference data is not available after 6 attempts`, con código 1. Compose lo vuelve a arrancar
(`restart: unless-stopped`): en cuanto el productor exporte la referencia, el siguiente arranque la encuentra. Una
referencia a la que le falta una de las columnas del join (`charge_point_id`, `site_id`, `region`) falla al primer
intento: esperar no la arreglaría. Si la referencia desaparece con el driver en marcha, falla el primer lote que la
lee; con él, la query y el driver, que sale con código 1. Compose lo vuelve a arrancar y la comprobación del arranque
espera a la referencia como arriba.

### `cp_metrics_1m`: un cubo por conector y minuto

`aggregates/cp_metrics_1m`, particionada por `event_date`, lee `silver_meter_values` como fuente Delta (como mucho
`STREAMHOUSE_STREAMING_SILVER_MAX_FILES_PER_TRIGGER` ficheros por lote, `ignoreDeletes`) y escribe una fila por
conector y minuto cerrado:

| Columna | Tipo | Qué es |
|---|---|---|
| `charge_point_id`, `connector_id` | `STRING`, `INT` | El conector |
| `window_start`, `window_end` | `TIMESTAMP` | El minuto, `[start, end)` |
| `samples` | `INT` | Lecturas del minuto |
| `meter_start_wh`, `meter_end_wh` | `BIGINT` | Primera y última lectura del contador en el minuto |
| `energy_wh` | `BIGINT` | Energía del minuto: lo que subió el contador desde el final del minuto anterior |
| `avg_power_w`, `max_power_w` | `DOUBLE` | Potencia media y máxima de las lecturas del minuto |
| `last_soc_pct` | `DOUBLE` | El estado de carga de la última lectura que lo trae (el simulador manda lecturas sin él); NULL si ninguna |
| `event_date` | `DATE` | Fecha UTC de `window_start` |

El minuto y la marca de agua van sobre `min(event_time, kafka_timestamp)`, como en Silver: un punto de carga con el
reloj adelantado no cierra ventanas antes de tiempo ni cae en un minuto futuro; cuenta en el minuto en que se ingirió.

**La energía es exacta, con doble asignación, salvo un caso de lectura tardía.** El contador es acumulado y se lee cada
10 s, así que la energía de un minuto es su última lectura menos la última del minuto anterior. Restar solo las lecturas
de dentro del minuto (máximo menos mínimo) perdería el tramo entre la última lectura de un minuto y la primera del
siguiente: alrededor de una sexta parte. Por eso cada lectura se asigna dos veces antes de agrupar: a su propio minuto
y, como lectura anterior, al minuto siguiente. `energy_wh` es la última lectura propia del cubo menos la última lectura
«anterior» que recibió. Si cada minuto de una sesión tiene al menos una lectura, la suma de sus cubos es la última
lectura menos la primera: nada se cuenta dos veces y nada se pierde, salvo en el caso de [una lectura
tardía](#una-lectura-tardía-y-la-energía-cuenta-el-final-de-su-minuto) que se describe más abajo. Los casos de reserva:

- **El primer minuto de una sesión** no tiene lectura anterior: cuenta dentro del minuto, de su primera lectura a la
  última.
- **Un contador reiniciado** (la lectura anterior es mayor que la última del minuto) también cuenta dentro del minuto;
  si se reinició a mitad del minuto, desde la lectura más baja. Nunca da un valor negativo.
- **Un minuto sin lecturas dentro de una sesión** pierde el incremento a través de él: el minuto siguiente cuenta
  desde su propia primera lectura.
- **Un minuto que solo recibe la lectura anterior** (el conector dejó de cargar) no tiene fila.

**Cuándo aparece un cubo.** Cada minuto se escribe una vez, cuando la marca de agua pasa su final:
`STREAMHOUSE_STREAMING_WINDOW_WATERMARK` (10 minutos) más un disparador después. Medido en compose: en régimen, cada
cubo apareció entre 11,5 y 12,5 minutos después del final de su minuto: los 10 de la marca de agua y de 1,5 a 2,5
minutos más, el retraso de Silver y los disparadores (y la medida, que se tomaba cada 33 s). La query suma un minuto a
la marca de agua de `withWatermark` porque las copias «anteriores» van un minuto por delante: así la tolerancia es
exactamente la del ajuste, y ese minuto no retrasa nada. El primero de un stack nuevo apareció a los 15,5 minutos de
arrancar el productor, porque el corte del productor retrasó las lecturas que mueven la marca de agua. Los cortes del
simulador (`burst` de `config/faults.yaml`: 4,5 minutos sin emitir cada 10, y después la ráfaga) caben de sobra en esos
10 minutos.

#### Una lectura tardía y la energía: cuenta el final de su minuto

Con W = `STREAMHOUSE_STREAMING_WINDOW_WATERMARK` (10 minutos), una lectura con un retraso de hasta W aún entra en su
minuto, y la energía es exacta. Spark decide si una copia llega tarde por el **final de su cubo** frente a la marca de
agua del lote anterior, no por el retraso de la propia lectura; las dos copias de una lectura van a cubos que acaban
con 60 s de diferencia, así que sus umbrales también: es inherente a la doble asignación.

- **La marca de agua, al llegar la lectura, está en [final de su minuto, final + 1 minuto), y la lectura es posterior a
  todas las de su minuto que entraron en el cubo cerrado:** su copia propia ya no entra en su minuto, que está escrito,
  pero su copia «anterior» todavía entra en el minuto siguiente, que sigue abierto, y ese cubo cuenta desde ella. Se
  pierde un intervalo de muestreo de energía: lo que subió el contador entre la última lectura del cubo ya escrito y la
  tardía, unos 10 s de carga. Medido desde la propia lectura, su retraso puede estar en cualquier punto de
  [W, W + 2 minutos), según el segundo del minuto en que se tomó: una lectura de las 10:00:08 que llega W + 87 s tarde
  también pierde su intervalo.
- **En esa banda, pero anterior a alguna lectura de su minuto que entró en el cubo:** no se pierde nada, porque el cubo
  siguiente cuenta desde esa lectura posterior.
- **Fuera de esa banda no se pierde nada.** Antes, las dos copias entran; después (la marca de agua ya pasó el final del
  minuto siguiente), las dos se descartan y el cubo siguiente resta la última lectura vista.

Silver sí tiene la lectura; Gold no recalcula los minutos desde ella (`fact_meter_reading_1min` lee `cp_metrics_1m`),
pero la energía de cada sesión sale de sus contadores de inicio y fin ([límites](data-model.md#límites)).

**Medido en compose.** De las 489 series de al menos 5 cubos seguidos por conector, en 483 la suma de `energy_wh` era
exactamente la última lectura menos la primera, y coincidía con Silver. En las 6 restantes faltaban unos 50 Wh, siempre
por una lectura tardía de las que inyecta el simulador (`late_rate`), que llegó cuando la marca de agua ya había cerrado
su minuto pero no el siguiente: el caso del apartado anterior. Restar solo dentro de cada minuto habría dado un 16–17 %
menos (5 658 Wh frente a 6 774 en una serie de 15 minutos).

**Estado.** RocksDB, en los ejecutores, guarda los cubos abiertos de cada conector activo mientras dura la marca de
agua: unos once o doce por conector. Cada lectura alimenta dos de ellos.

### `site_power_15m`: potencia por sitio en ventanas deslizantes

`aggregates/site_power_15m`, particionada por `event_date`, escribe por sitio ventanas de 15 minutos que se deslizan
cada 5 (cada cubo de 1 minuto cae en tres):

| Columna | Tipo | Qué es |
|---|---|---|
| `site_id`, `region` | `STRING` | El sitio, de la referencia `charge_points` |
| `window_start`, `window_end` | `TIMESTAMP` | La ventana de 15 minutos |
| `active_connectors` | `INT` | Conectores distintos con lecturas en la ventana (cuenta exacta) |
| `avg_power_w` | `DOUBLE` | Potencia media de sus lecturas, cada cubo ponderado por sus `samples` |
| `energy_wh` | `BIGINT` | Suma de la `energy_wh` de sus cubos |
| `event_date` | `DATE` | Fecha UTC de `window_start` |

Lee `cp_metrics_1m` como fuente Delta, no Silver: la energía de un sitio es la suma de la energía exacta de sus cubos,
que ya incluye el tramo entre minutos, y dos agregaciones con estado encadenadas en una sola query serían más difíciles
de razonar y de reiniciar.

**Dos etapas.** El stream agrega las ventanas **por punto de carga**: la suma de `energy_wh`, la de
`avg_power_w × samples`, la de `samples` y el conjunto de sus conectores con lecturas. Cada lote que cierra ventanas,
en `foreachBatch`, lee `charge_points` tal como está ahora, la une y suma por sitio: `avg_power_w` es la suma de
potencia por muestras entre las muestras, y `active_connectors`, la suma de los tamaños de esos conjuntos, que es
exacta porque un conector pertenece a un solo punto de carga. El join es interno: un punto de carga que no está en la
referencia no cuenta para ningún sitio en ese lote, y cuenta desde el primero que lee una referencia que lo tiene.

Los cubos se escriben cuando se cierra su minuto, en orden, así que la marca de agua de esta query es corta:
`STREAMHOUSE_STREAMING_AGGREGATION_WATERMARK`, 1 minuto. Para que valga, cada micro-lote lee commits **enteros** de
`cp_metrics_1m`, de hasta 10 000 ficheros (y no los 200 de `SILVER_MAX_FILES_PER_TRIGGER`). Un commit partido en dos
lotes dejaría que su primera mitad moviera la marca de agua y la segunda se descartaría por tardía. Delta parte un
commit de más de 10 000 ficheros, muy por encima de los pocos ficheros de un minuto cerrado.

**Cuándo aparece una ventana.** De uno a dos minutos (la marca de agua y los disparadores) después de su último cubo,
es decir, unos 13 minutos después de su final con el retraso que añade Silver. Medido en compose: la primera ventana
apareció 13 minutos después de su final, 1,6 minutos después de su último cubo, a los 18 minutos de arrancar el
productor; un corte del productor retrasa la siguiente, porque sin lecturas nuevas la marca de agua no avanza. El estado
son las tres ventanas abiertas de cada punto de carga, con el conjunto de sus conectores (unos pocos enteros).

### Las tres marcas de agua

| Variable | Por defecto | Query | Qué tolera y qué retrasa |
|---|---|---|---|
| `STREAMHOUSE_STREAMING_WATERMARK` | `1 hour` | `silver` | La deduplicación por `event_id`: lo más tardío no entra en Silver y lo recupera el [backfill](#el-backfill) |
| `STREAMHOUSE_STREAMING_WINDOW_WATERMARK` | `10 minutes` | `cp_metrics_1m` | Retraso de una lectura que aún entra en su minuto; cada cubo sale unos 10 minutos después de su final |
| `STREAMHOUSE_STREAMING_AGGREGATION_WATERMARK` | `1 minute` | `site_power_15m` | Dispersión de los cubos entre micro-lotes; cada ventana sale 1–2 minutos después de su último cubo |

Las tres tienen la forma `<n> <second|minute|hour|day>[s]` y se validan al arrancar. **Lo que llega más tarde que la
marca de agua de una ventana no entra en los agregados en streaming**, tampoco si lo trae el backfill a Silver, y Gold
lee los agregados, así que tampoco lo recupera ([límites](data-model.md#límites)). Silver sí lo tiene.

### `charging_sessions`: una fila por sesión, por `MERGE`

`aggregates/charging_sessions`, particionada por `start_date` (Z-order por `driver_pseudo_id` en el `OPTIMIZE`). La
query une como flujos `silver_session_started`, `silver_session_ended` y `silver_payment_receipts`, sin estado ni marca
de agua. Reduce cada micro-lote a una fila por `session_id` y la funde con la tabla por `session_id`:

| Columnas | De dónde salen |
|---|---|
| `session_id`, `charge_point_id`, `connector_id`, `region` | De cualquiera de los tres eventos |
| `site_id` | De la referencia `charge_points`; NULL si no tiene el punto de carga (lo rellena un evento posterior cuando la referencia lo tenga) |
| `driver_pseudo_id` | Dentro de un lote, el seudónimo del inicio; si no llegó, el del final y después el del recibo. Entre lotes se queda el primero que llegó (solo rellena): tras una rotación de la pimienta, un recibo que llega en un lote anterior al inicio deja su seudónimo, aunque `pepper_version` sea la del inicio |
| `pepper_version`, `id_tag_type`, `meter_start_wh` | Del inicio |
| `tariff_id` | Del inicio o del recibo |
| `started_at` | El `event_time` del inicio o, sin él, el `started_at` que trae el final |
| `ended_at`, `stop_reason`, `meter_stop_wh` | Del final (`ended_at` es su `event_time`) |
| `energy_kwh`, `price_energy`, `price_time`, `price_total`, `vat_rate`, `payment_method`, `payment_status`, `receipt_id` | Del recibo (`payment_status` es su `status`) |
| `updated_at` | El último `MERGE` que tocó la fila |
| `start_date` | Fecha UTC de `started_at`; NULL mientras no se conozca |

**Solo rellena.** Una sesión nueva se inserta; en una que ya existe, cada columna toma `coalesce(actual, nueva)`: un
valor, una vez conocido, no cambia, y un evento repetido o tardío nunca lo pisa. Solo `updated_at` cambia en cada
`MERGE`. Una fila aparece un disparador después de que Silver escriba el primer evento de su sesión, sin esperar a
ninguna marca de agua (medido en compose: la primera fila, unos 10 s después del primer lote de Bronze, y lotes de 5 s
de mediana (p90 9,5 s)), con el final y el recibo a NULL hasta que llegan.

**Filas parciales**, que se completan cuando llega lo que falta:

- **Un final antes que su inicio**, o un final cuyo inicio no llegará nunca (es anterior a un arranque en caliente del
  stack): la fila toma `started_at` del propio final, y `pepper_version`, `id_tag_type` y `meter_start_wh` quedan a
  NULL.
- **Un recibo que llega el primero** (las tres tablas son flujos distintos): la fila lleva el punto de carga, el
  conector, la región, el sitio y el pago, pero no `started_at`, y vive en la partición `start_date` NULL
  (`__HIVE_DEFAULT_PARTITION__`, que DuckDB lee como NULL). Cuando llega el inicio o el final, `start_date` se rellena
  una vez y el `MERGE` mueve la fila a la partición de su fecha. Un recibo huérfano se queda en la partición NULL.

**Idempotencia.** Las opciones `txnAppId`/`txnVersion` del escritor solo valen para un `append`; un `MERGE` respeta las
confs de sesión `spark.databricks.delta.write.txnAppId` y `...txnVersion`. La query las fija justo antes del `MERGE`
(`charging_sessions@<checkpoint>` y el número de lote) y las limpia después, también si falla, para que ninguna otra
escritura de la sesión las herede: un lote repetido tras una caída se funde una vez como mucho.

**Conflictos.** Un `OPTIMIZE` concurrente puede reescribir ficheros que el `MERGE` leyó. Delta rechaza entonces el
commit con un conflicto, y la query lo reintenta hasta tres veces (esperas de 1 y 2 s), con un aviso
`merge_conflict_retry` (query, lote, intento, clase del error); cualquier otro error falla al momento. La
[compactación horaria](#compactación-horaria) no llega a cruzarse con él: los dos toman el mismo candado. La excepción
es `ConcurrentTransactionException`: otro escritor con el mismo `txnAppId` (una segunda instancia de la query, o una
escritura que heredó las confs). Se registra como `merge_duplicate_writer` (error) y la query falla sin reintentar,
porque el reintento encontraría ese lote ya confirmado, se lo saltaría en silencio y sus filas se perderían. Para el
duplicado y vuelve a arrancar.

### Reiniciar los agregados

Un agregado se reinicia borrando **a la vez** su checkpoint y su tabla, con el driver parado: la tabla se vuelve a
calcular desde Silver, que no tiene retención. Nunca borres solo el checkpoint: el `txnAppId` (`<query>@<checkpoint>`)
sería el mismo, los lotes volverían a empezar en 0 y Delta se saltaría en silencio las escrituras hasta superar el
último lote confirmado.

1. Para el driver: `docker compose stop streaming`.
2. Borra del bucket `lakehouse`, con el script de [Reiniciar solo Silver](#idempotencia-y-reinicio-del-checkpoint) y
   estos prefijos, el checkpoint y la tabla:
   - `charging_sessions`: `_checkpoints/charging_sessions/` y `aggregates/charging_sessions/`;
   - `site_power_15m`: `_checkpoints/site_power_15m/` y `aggregates/site_power_15m/`;
   - `cp_metrics_1m`: los dos de `site_power_15m` y, después, `_checkpoints/cp_metrics_1m/` y
     `aggregates/cp_metrics_1m/`.
3. Arranca: `COMPOSE_PROFILES=core,streaming docker compose up -d streaming`.

## Plano de control

El mantenimiento de las tablas y el backfill corren **dentro del driver**, que es el único escritor Delta
([ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md), [ADR-0007](adr/0007-ventanas-sesiones-y-backfill.md)).
Un proceso aparte que compactara o rellenara tablas sería un segundo escritor. El driver sirve una API HTTP pequeña
(biblioteca estándar, en un hilo propio) en el puerto `STREAMHOUSE_STREAMING_CONTROL_PORT` (8090) de todas sus
interfaces. Compose solo la publica en el host, en `127.0.0.1:8090` (`compose.override.yaml`); dentro de la red de
compose es `streaming:8090`. `STREAMHOUSE_STREAMING_CONTROL_PORT=0` la apaga. Quien la llama a su hora es Airflow
(perfil `orchestration`, [Cadencia y Airflow](#cadencia-y-airflow), [orchestration.md](orchestration.md)); a mano,
los objetivos de `make` de abajo.

Toda petición lleva `Authorization: Bearer <STREAMHOUSE_STREAMING_CONTROL_TOKEN>`, que se compara en tiempo constante
(el esquema `Bearer` no distingue mayúsculas). Sin él, o con otro, la respuesta es 401. Las lecturas admiten también
el [token de solo lectura](#el-token-de-solo-lectura). Las respuestas son JSON salvo `GET /metrics` (formato de texto
Prometheus `version=0.0.4`), también los errores, y el driver registra una línea `control_request` por petición
(método, ruta, estado y duración), nunca una cabecera.

| Petición | Qué hace | Respuestas |
|---|---|---|
| `GET /health` | Salud de cada query pedida en `--queries`, montón JVM del driver y el mantenimiento en curso y por operación (`last_by_op`) | 200 si todas han arrancado y están sanas; 503 si no |
| `GET /queries` | El último progreso de cada query arrancada, con su `status` | 200 |
| `GET /metrics` | Exposición Prometheus de las queries, del retraso de Kafka por topic, del estado, del mantenimiento y del montón JVM ([observability.md](observability.md#catálogo-de-métricas-del-driver)) | 200 (también si `/health` da 503) |
| `POST /maintenance/optimize` | Compacta las once tablas (Z-order solo de ayer donde la tabla lo declara y compactación de lo anterior) | 200, 409, 500 |
| `POST /maintenance/compact` | Junta sin Z-order los ficheros pequeños de las particiones de ayer y de hoy de las once tablas, y de la `start_date` NULL de `charging_sessions` ([Compactación horaria](#compactación-horaria)) | 200, 409, 500 |
| `POST /maintenance/vacuum[?retain_hours=168]` | Borra los ficheros que ninguna versión de los últimos `retain_hours` necesita | 200, 400, 409, 500 |
| `POST /maintenance/retention` | Borra las particiones caducadas de Bronze y de la cuarentena | 200, 409, 500 |
| `POST /backfill[?hours=24]` | Inserta en Silver los tardíos de las últimas `hours` de Bronze | 200, 400, 409, 500 |

- **Una operación a la vez.** Una segunda operación mientras corre otra responde al momento 409
  `{"error": "busy", "running": "<operación>"}`. Una lectura de salud nunca espera.
- **Síncronas.** La respuesta llega al terminar la operación, con `op`, `result` y `duration_ms`, y en las que trabajan
  sobre tablas también `tables_skipped`, las que se saltaron; la CLI espera hasta una hora. Cada operación corre en el
  pool FAIR `maintenance`, que comparte el clúster con las queries sin hacer cola detrás de ellas.
- **Errores.** 400 con un parámetro desconocido o fuera de rango (`retain_hours` de 168 a 8 760; `hours` de 1 a 24 ×
  `BRONZE_RETENTION_DAYS`, 720), 404 con una ruta desconocida, 405 con otro método (también HEAD y OPTIONS) y 500 con
  la clase y la primera línea del error si la operación falla, hasta 1 000 caracteres. De un `Py4JJavaError` (así llega
  a Python, por ejemplo, un trabajo de Spark abortado) es la segunda línea, la del error de la JVM, porque la primera
  solo nombra la llamada (`An error occurred while calling o2297451.count.`). Ese texto es también el `error` de la
  operación en su registro (`maintenance.last`, `maintenance.last_by_op`) y en `maintenance_failed` y
  `control_operation_failed` del log, y el mismo límite tienen `query_terminated` y `query_failed`: en todos ellos la
  causa raíz de un error de Spark suele quedar más allá de los 300 caracteres de los textos públicos.
- **Conflictos.** Un conflicto de commit de Delta en una tabla se reintenta una vez, pasado 1 s; si se repite, esa tabla
  sale como `{"skipped": "<clase>"}` y la operación sigue con la siguiente. Una tabla que aún no existe sale como
  `"missing"`.
- **Duración por tabla.** El resultado de cada tabla lleva su `duration_ms`, medido con el reloj monótono (los saltos
  del reloj de pared no lo mueven), con el reintento y su espera dentro.

Desde el host, con el `.env` (la CLI toma el token de `STREAMHOUSE_STREAMING_CONTROL_TOKEN` y la URL de
`STREAMHOUSE_STREAMING_CONTROL_PORT`; `--url` la cambia):

| Objetivo | CLI | Petición |
|---|---|---|
| `make streaming-health` | `streamhouse streaming control health` | `GET /health` |
| — | `streamhouse streaming control queries` | `GET /queries` |
| `make streaming-metrics` | `streamhouse streaming control metrics` | `GET /metrics` |
| `make optimize` | `streamhouse streaming control optimize` | `POST /maintenance/optimize` |
| `make compact` | `streamhouse streaming control compact` | `POST /maintenance/compact` |
| `make vacuum` | `streamhouse streaming control vacuum [--retain-hours 168]` | `POST /maintenance/vacuum` |
| `make retention` | `streamhouse streaming control retention` | `POST /maintenance/retention` |
| `make backfill HOURS=2` | `streamhouse streaming control backfill --hours 2` | `POST /backfill?hours=2` |

La CLI imprime el JSON y sale con 0 si la respuesta es 2xx, y con 1 si no: otra operación en curso, una query que no
está sana, un token incorrecto o un driver al que no llega. No sigue redirecciones, así que nunca reenvía el token a
otra dirección.

### El token de solo lectura

`STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN` es un segundo token, opcional, para quien solo mira: el
[cuadro de mando](dashboard.md) lo usa en su página Salud y nunca recibe el completo, que puede lanzar el
mantenimiento. Airflow (el scheduler) conserva el completo; el driver recibe los dos.

| Petición | Con el token de solo lectura |
|---|---|
| `GET /health`, `GET /queries`, `GET /metrics` | Como con el completo: 200 (o 503 en `/health` si alguna query no está sana; `/metrics` responde 200 igualmente) |
| Cualquier método en `/maintenance/optimize`, `/maintenance/compact`, `/maintenance/vacuum`, `/maintenance/retention` o `/backfill` | 403 `{"error": "forbidden", "detail": "read-only token"}`, sin ejecutar nada |
| Otro método en `/health`, `/queries` o `/metrics` | 405, como con el completo |
| Una ruta desconocida | 404 |

- **Sin token, o con uno que no es ninguno de los dos**, 401 como siempre. El servidor compara el recibido con los dos,
  siempre con ambos y en tiempo constante, sin que el resultado del primero acorte el segundo.
- **Sin él configurado**, el plano de control se comporta exactamente como antes.
- **Tiene que ser distinto del completo**: si es igual, el driver no arranca y el error nombra la variable, sin enseñar
  ningún valor.
- **La forma de los dos tokens se valida al cargar los ajustes**: ASCII imprimible, sin espacios ni saltos de línea
  alrededor (los hexadecimales de `make env` valen). Uno mal formado (por ejemplo, con el salto de línea final de un
  fichero, que nunca casaría porque el servidor recorta la cabecera) no deja arrancar el driver ni usar
  `streamhouse streaming control` ni `streamhouse lakehouse show`, que cargan los mismos ajustes: dan el error de
  configuración (`Valor no válido en STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN: …`), sin el valor. Afecta también al
  de lectura aunque solo lo use el cuadro de mando.
- **Un `.env` nuevo lo trae**: `make env` lo genera. A uno anterior hay que añadirlo y recrear `streaming` y
  `dashboard` para que lo tomen, con imágenes de esta PR o posteriores (el driver de una imagen de Spark anterior no
  lo entiende y le responde 401):

  ```bash
  printf '\nSTREAMHOUSE_STREAMING_CONTROL_READ_TOKEN=%s\n' "$(openssl rand -hex 24)" >> .env
  make docker-build docker-build-spark   # si las imágenes son de antes de esta PR
  docker compose up -d streaming dashboard
  ```

  Compose lo pasa como opcional (`:-`): sin él, los dos servicios arrancan y la página Salud dice «Plano de control sin
  configurar.».
- **El cliente** es `ControlClient.read_only_from_env`, hermano de `from_env`: lee el token de lectura y la misma
  variable de la URL (`STREAMHOUSE_ORCHESTRATION_CONTROL_URL`).

Comprobado contra el driver real en el stack de verificación del cuadro de mando: con el de lectura, `GET /health` y
`GET /queries` dieron 200; `POST` a las cuatro rutas de operación y un `GET /maintenance/optimize`, 403 con 0 ms en
el log del driver (nada se ejecutó); `POST /health`, 405; sin token o con uno inventado, 401.

### `/health` y el latido

Hay dos señales de salud. El latido (`/tmp/heartbeat`, ver [Salud: el latido](#salud-el-latido)) es lo que mira el
healthcheck de compose. `/health` es lo que mira un orquestador. Las dos usan la misma ventana por query (tres
disparadores, o tres veces su último lote con filas, con un tope de 10 minutos), pero `/health` dice además qué query
falla y lo que hace el mantenimiento:

```json
{
  "status": "ok",
  "queries": {
    "bronze": {
      "healthy": true,
      "active": true,
      "last_progress": {
        "at": "2026-11-07T21:32:44.175881+00:00",
        "batch_id": 73,
        "input_rows": 401,
        "batch_duration_ms": 10559,
        "healthy": true
      }
    },
    "charging_sessions": {
      "healthy": true,
      "active": true,
      "last_progress": {
        "at": "2026-11-07T21:32:35.425607+00:00",
        "batch_id": 65,
        "input_rows": 5,
        "batch_duration_ms": 5301,
        "healthy": true
      }
    }
  },
  "maintenance": {
    "running": null,
    "last": null
  }
}
```

Cada query de `--queries` aparece desde el arranque. Una que aún no ha arrancado tiene `active: false` y
`last_progress: null`, y la respuesta es 503 hasta que **todas** han arrancado y están sanas. También es 503 si una
query arrancada se ha parado o lleva más que su ventana sin progresar. `batch_id`, `input_rows` y `batch_duration_ms`
son `null` hasta el primer lote. La ventana de salud (`healthy`), `age_s` (segundos desde el último evento de progreso o
inactividad) y `last_input_age_s` (segundos desde el último lote con filas o, hasta el primero, desde el arranque de la
query: nunca es `null` en una query arrancada) se miden con reloj monótono (`time.monotonic`), inmunes a saltos del
reloj de pared. `last_progress` lleva también `max_offsets_behind_latest` y
`offsets_behind_by_topic` (`{topic: offsets}` en `bronze`; `null` en las queries que leen tablas Delta), y en las tres
queries con estado (`silver`, `cp_metrics_1m` y `site_power_15m`), `state_memory_bytes`, `state_rows` y
`rows_dropped_by_watermark_total` (`null` en las demás; el ejemplo de arriba es anterior a estos campos). La raíz de
`/health` añade `driver: {"jvm_heap_used_bytes": …, "jvm_heap_max_bytes": …}` (o `null` si la JVM no responde) y
`host: {"disk": {"total_bytes": …, "available_bytes": …, "used_percent": …}, "backup": {"last_success_age_s": …}}`,
solo cifras. `disk` es el uso, como lo da `df`, del sistema de ficheros del directorio del latido (en los contenedores,
el volumen `/tmp` del driver, en el disco del anfitrión: el de los volúmenes de Docker, que en un servidor de un disco
es también el de las copias), o `null` si no se puede leer. `backup` es `null` donde no se vigilan copias, como en
local; en producción `compose.prod.yaml` monta de solo lectura en `/host-state` el directorio de estado de la copia
nocturna del anfitrión (`STREAMHOUSE_STREAMING_BACKUP_STATE_DIR`), y `last_success_age_s` son los segundos desde la
última copia completada (la fecha de modificación de su marcador `backup.json`) o, hasta la primera, desde la fecha de
modificación del propio directorio (su `mtime`); `null` si no se puede leer, también si el driver no puede consultar el
marcador. Esa fecha es la de su creación solo mientras nada se crea, se borra o se renombra dentro: cualquier cambio la
rejuvenece y retrasaría la alerta, así que en ese directorio solo escribe la copia que termina bien. Ninguno de los dos
cambia el 200 o el 503: los vigilan las reglas `disk_high` y `backup_stale`
([observability.md](observability.md#reglas-de-alerta)).
`maintenance.last` guarda la última operación (`op`, `started_at`, `duration_ms` y `result` o `error`), y vuelve a
`null` al reiniciar el driver, como en el ejemplo (tomado tras un reinicio y recortado a dos de las cinco queries).
`maintenance.last_by_op` guarda lo
mismo para la última vez que corrió cada operación, por su nombre (`{}` tras un reinicio; el ejemplo es anterior a este
campo): un relleno fallido a las :10 sigue ahí aunque la compactación corra a las :40. Una operación sobre tablas que
termina cuenta además en `tables_skipped` las que se saltó. Durante una operación, `running`
la nombra: en la verificación, `"vacuum"` mientras corría el `VACUUM`, y un `make optimize` lanzado entonces respondió
`409 busy {"running": "vacuum"}`.

Cada query lleva también `status`, en `/health` junto a `active` y en `/queries` dentro de su progreso: el
`StreamingQuery.status` de Spark leído en el momento de la petición (el ejemplo es anterior a este campo):

```json
"status": {"is_trigger_active": false, "is_data_available": false, "message": "Waiting for data to arrive"}
```

`last_progress` solo cambia cuando un lote termina, así que un `batch_id` quieto no distingue una query parada de una
con un lote largo en curso; `status` sí: `is_trigger_active` es `true` mientras corre un disparador e
`is_data_available`, mientras la fuente tiene datos sin procesar. Es `null` para una query que aún no ha arrancado o
cuyo estado no se puede leer (el driver está parando). El drenaje de `make chaos` y `make perf` lo usa
([Método de las pruebas](runbook.md#método-de-las-pruebas)).

### OPTIMIZE

En las tablas sin columnas de Z-order (Bronze, `silver_status_notifications`, `silver_heartbeats`, la cuarentena,
`cp_metrics_1m` y `site_power_15m`), junta los ficheros pequeños de todas las particiones (`executeCompaction`; Delta
no reescribe las particiones que ya están en un solo fichero). En las que declaran Z-order (las cuatro de Silver con
`driver_pseudo_id` y `charging_sessions`), hace dos pasadas sobre cada tabla:

1. **Z-order solo de ayer** (`<columna> >= DATE'<ayer>' AND <columna> < DATE'<hoy>'`, por la primera columna de
   partición, con `executeZOrderBy`). La partición de hoy queda para la [compactación horaria](#compactación-horaria)
   (un fichero pequeño ordenado a las 02:30 lo volvería a juntar la pasada de las 02:40), y en `charging_sessions`
   tampoco se toca la partición `start_date` NULL.
2. **Compactación sin Z-order de lo anterior a ayer** (`<columna> < DATE'<ayer>'`), con los umbrales de la compactación
   horaria (`minFileSize` = 32 MiB y `maxFileSize` = 128 MiB, puestos en la sesión solo mientras dura ese paso): junta
   los ficheros pequeños que haya dejado algún [backfill](#el-backfill) tardío y salta sin reescribir las particiones
   que ya quedaron en un fichero.

Así ni la reescritura nocturna ni las copias pendientes de `VACUUM` crecen con la historia de Silver (sin retención en
local y con 90 días en producción; reordenar toda la tabla cada noche reescribiría un día más cada día y dejaría siete
copias en el almacén hasta el `VACUUM` semanal). El resultado suma los dos commits de la
tabla en `files_added` y `files_removed`. Sus commits llevan `dataChange=false`: las fuentes Delta de las queries no los
releen. Los ficheros sustituidos dejan de estar vivos, pero siguen en el almacén hasta un `VACUUM`.

**`OPTIMIZE` frente al `MERGE`.** El `MERGE` de `charging_sessions` sigue actualizando sesiones empezadas ayer (finales
y recibos que llegan tras la medianoche, o tardíos recuperados), así que el `OPTIMIZE` de `charging_sessions` toma
`SESSIONS_MERGE_LOCK` dentro de cada intento, igual que la [compactación horaria](#compactación-horaria): nunca
confirman a la vez, la espera de 1 s antes de un reintento no retiene el candado, y un `MERGE` que espere 1 s o más al
`OPTIMIZE` nocturno queda registrado también bajo el evento `merge_waited_for_compaction`. Lánzalo como mucho una vez al
día, nunca en bucle.

Medido en compose, sobre un stack recién creado: 55 s para las once tablas. Bronze pasó de 272 ficheros a 5, cada
tabla de Silver sin Z-order y la cuarentena de 54–68 a 1, `cp_metrics_1m` de 20 a 1 y `site_power_15m` de 4 a 1; en un
stack sin partición de ayer aún, las tablas con Z-order salen a 0 y 0 porque hoy queda para la compactación horaria.
En la verificación de la PR 17 ([performance.md](performance.md#esta-pr-frente-al-día-simulado)): con solo `hoy` tras
40 min a 500 ev/s, la primera pasada tardó **13,0 s** (`bronze_events` `16 → 5`, resto `0 → 0`) y la segunda seguida
**1,8 s** (`0 → 0` en las once tablas, frente a 69,2 s y 32,5 s antes de limitar el Z-order). Sembrando tres días
anteriores (`hoy − 3`, `hoy − 2` y `ayer`, cuatro ficheros por fecha en Silver), la primera tardó **16,4 s** (compactó
`hoy − 3` y `hoy − 2` de 4 a 1 sin Z-order, ordenó `ayer` de 4 a 1 con Z-order y no tocó `hoy`) y la segunda seguida
**7,1 s**, reescribiendo `1 → 1` únicamente en `ayer` en las cinco tablas con Z-order y dejando intactos los ficheros
Parquet de `hoy − 3`, `hoy − 2`, `hoy` y `start_date IS NULL`.

### Compactación horaria

Junta, sin Z-order, los ficheros pequeños de las particiones que los streams siguen llenando durante el día, en las once
tablas. La lanza Airflow cada hora a los :40 (`lakehouse_compaction_hourly`, [Cadencia y Airflow](#cadencia-y-airflow))
y, a mano, `make compact`. El resultado da, por tabla, `files_added`, `files_removed` y `files_considered`: los
ficheros que tenían las particiones elegidas antes de la pasada (después tienen `files_considered − files_removed +
files_added`). Una partición con un solo fichero pequeño no se reescribe, y una tabla sin nada que juntar sale con
`files_added` y `files_removed` a 0 y no añade commit. Como los del `OPTIMIZE`, sus commits llevan `dataChange=false`:
las queries que leen estas tablas como flujo no releen nada.

- **Qué particiones.** Las de ayer en adelante, por la primera columna de partición de cada tabla: un
  `OPTIMIZE … WHERE <columna> >= DATE'<ayer>'` con `executeCompaction`, donde ayer es la fecha UTC del reloj del driver
  menos un día. La columna es `ingest_date` en Bronze y en la cuarentena, `event_date` en las tablas tipadas de Silver,
  `cp_metrics_1m` y `site_power_15m`, y `start_date` en `charging_sessions`, que suma su partición NULL (las sesiones
  de las que aún no se conoce el inicio, que el `OPTIMIZE` no compacta nunca):
  `(start_date >= DATE'<ayer>' OR start_date IS NULL)`.
- **Por qué también ayer.** Tras la medianoche le siguen llegando los tardíos dentro de la marca de agua (1 hora), las
  ventanas de los agregados, que se escriben más de 10 minutos después de su final, y los finales y recibos de las
  sesiones empezadas ayer: la pasada de las 00:40 junta la última hora de ayer antes de que la ordene el `OPTIMIZE` de
  las 02:30. Las particiones más viejas solo reciben los pocos ficheros del [backfill](#el-backfill) y siguen siendo del
  `OPTIMIZE`.
- **Por qué las once.** La API lee todo el día cuatro tablas tipadas de Silver y `charging_sessions`; dbt lee
  `charging_sessions` y `cp_metrics_1m` tras cada backfill; el backfill relee las últimas horas de Bronze. Y en todas,
  cada checkpoint del log Delta (cada 10 commits) lista los ficheros vivos de la tabla.
- **Los umbrales.** Mientras dura la pasada, y solo entonces, la sesión del driver lleva
  `spark.databricks.delta.optimize.minFileSize` = 32 MiB y `spark.databricks.delta.optimize.maxFileSize` = 128 MiB
  (1 GiB las dos por defecto; Delta no tiene una opción por comando), y al acabar, también si falla, vuelven a lo que
  eran. Delta solo reescribe los ficheros de menos de 32 MiB, agrupados en ficheros de hasta 128 MiB: cada pasada junta
  lo escrito desde la anterior y lo que las anteriores dejaron por debajo del umbral, y no vuelve a tocar lo que ya lo
  pasó. Con los valores por defecto, cada pasada reescribiría todo lo que lleva el día. Con estos, una hora de
  `silver_meter_values`, la tabla de Silver más grande, a 500 ev/s (unos 55 MB compactados, estimados en local con filas
  como las del simulador) pasa el umbral y no se vuelve a escribir, y las tablas pequeñas se juntan cada hora con lo
  nuevo mientras no lleguen a 32 MiB. En el [día simulado](performance.md#lo-que-cuesta-una-pasada), lo que cada pasada
  juntó de `silver_meter_values` no se volvió a reescribir; el informe no da tamaños, así que los 55 MB siguen siendo
  una estimación. El Z-order y el tamaño final siguen siendo del `OPTIMIZE` de las 02:30.
- **Cuántos ficheros quedan.** Con un fichero por partición y commit
  ([Silver](#una-sola-rama-de-bronze-a-las-tablas) y los agregados), la partición del día de una tabla tiene lo escrito
  desde la última pasada, un fichero por cada hora ya compactada que pasó el umbral y uno más. En una tabla de Silver
  se escriben de 180 a 450 ficheros por hora (unos 3 commits por minuto con el tráfico del simulador, 7,5 a 500 ev/s):
  como mucho unos 205–475 justo antes de una pasada y unos h + 1 justo después, a la hora h del día, frente a los
  4 300–10 800 de las 23:59 sin compactar (y 17 000–43 000 con los cuatro ficheros por commit de antes). Son cotas
  estimadas. `cp_metrics_1m` deja un fichero por minuto, `site_power_15m` unos 12 por hora y Bronze uno por topic y
  lote; la partición de hoy de `charging_sessions` se queda en uno o pocos, porque cada `MERGE` que actualiza una
  sesión de hoy reescribe el fichero que la tiene (al empezar el día, mientras solo llegan altas, deja uno por lote).
  Medido en el [día simulado](performance.md#los-ficheros-y-la-api-muestra-a-muestra), a 500 ev/s:
  `silver_meter_values` llegó a 483, 433 y 394 ficheros justo antes de las pasadas (en la primera hora, algo más que la
  cota) y tenía 29, 26 y 6 cinco minutos después; cada pasada le dejó 2, y 1 a las otras tablas de Silver. Las
  particiones recientes de `charging_sessions` (ayer, hoy y `start_date` NULL, contadas juntas) llegaron a 62 ficheros
  en el minuto 30, tenían 48, 24 y 19 justo antes de las pasadas y 16, 6 y 2 cinco minutos después.
- **Cuánto tarda.** En el [día simulado](performance.md#lo-que-cuesta-una-pasada) (500 ev/s, un worker de 2 núcleos),
  la única pasada limpia con el streaming en marcha, la primera, tardó 81,0 s, juntando 2 642 ficheros de Bronze y unos
  486 por tabla de Silver. La segunda, 99,8 s, perdió un ejecutor por un OOM a los 14 s, y la tercera, 65,4 s, corrió
  sin productor. Mientras dura comparte el worker con las queries: en la primera, los tres lotes de Silver que la
  solaparon tuvieron 33 s de mediana (7,7 fuera de las pasadas), y en ninguna esperó un `MERGE` al candado un segundo o
  más.
- **Más disco hasta el `VACUUM`.** Cada pasada reescribe lo nuevo del día (y en las tablas pequeñas, todo lo que llevan
  de ayer y de hoy), y lo que sustituye sigue en el almacén hasta el [`VACUUM`](#vacuum) semanal, que lo borra de 7 a
  14 días después: es más disco que con solo el `OPTIMIZE` nocturno.
- **El candado con el `MERGE`.** `charging_sessions` se compacta (y se optimiza de noche) con `SESSIONS_MERGE_LOCK`
  tomado, el mismo candado que toma cada `MERGE` de la query de sesiones mientras se funde y se reintenta: nunca se
  solapan, así que ni el `MERGE` reintenta (`merge_conflict_retry`) ni el mantenimiento de la tabla queda `skipped` por
  él. Solo lo toma para esa tabla y dentro de cada intento, así que la espera de 1 s antes de un reintento no lo
  retiene. Un lote de sesiones que llega mientras se compacta o se optimiza su tabla espera, y si espera un segundo o
  más el driver lo registra:
  `merge_waited_for_compaction` (INFO, con `query`, `batch_id` y `waited_ms`). Las otras diez tablas solo reciben
  `append` de las queries, que no chocan con un `OPTIMIZE`, y no necesitan candado. Por qué así y no con reintentos o
  dentro del escritor, en el [ADR-0015](adr/0015-compactacion-horaria-de-las-particiones-recientes.md).

Como las demás operaciones, una pasada lanzada mientras corre otra operación responde 409, y en Airflow espera su turno
en el pool `control_plane`: a las 02:40, si aún corre el mantenimiento diario, y el domingo a las 03:40, si aún corre el
`VACUUM` (cuándo recibe 409 aun así, en [orchestration.md](orchestration.md#pools-reintentos-y-el-409)).

### VACUUM

Borra los ficheros que ninguna versión de los últimos `retain_hours` necesita: los que un `OPTIMIZE` o un `MERGE`
sustituyeron hace más de 7 días. 168 horas es el valor por defecto y el mínimo que acepta la API: Delta rechaza menos
que la retención de la tabla, y no hay que bajar esa comprobación. **Acota el viaje en el tiempo**: tras un `VACUUM`, un
`VERSION AS OF` de más de 7 días puede pedir ficheros que ya no existen. Una query que vaya más de 7 días por detrás de
una tabla compactada también podría perder ficheros. Una vez por semana basta. Es la operación más lenta: 224 s para las
once tablas en compose, sobre un stack recién creado.

### Retención

Borra las particiones `ingest_date` más antiguas que `STREAMHOUSE_STREAMING_BRONZE_RETENTION_DAYS` (30) en Bronze y que
`STREAMHOUSE_STREAMING_QUARANTINE_RETENTION_DAYS` (90) en la cuarentena, y devuelve `rows_deleted` por tabla. Si además
`STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS` es mayor que `0` (`0` por defecto en local, sin retención; `90` en
`compose.prod.yaml`, y siempre `0` o mayor que `STREAMHOUSE_STREAMING_BRONZE_RETENTION_DAYS` para que Bronze nunca
sobreviva a las particiones de Silver que alimenta), borra en la misma pasada las particiones `event_date < hoy − N` en
las seis tablas tipadas de Silver, en `cp_metrics_1m` y en `site_power_15m`, y `start_date < hoy − N` en
`charging_sessions` con `SESSIONS_MERGE_LOCK` tomado (la partición `start_date IS NULL`, sesiones cuyo inicio aún no se
conoce, nunca se toca). El predicado va siempre sobre la columna de partición, así que es un borrado de metadatos: quita
ficheros enteros, sin reescribir nada ni dejar *deletion vectors*. Las queries que leen Bronze, Silver o `cp_metrics_1m`
como flujo lo ignoran (`ignoreDeletes`). Una ejecución sin nada que borrar no añade commit. Lánzala a diario. El espacio
se recupera con el `VACUUM` de 7 días después. En compose, sobre datos recién creados: `rows_deleted` 0, en 8 s.

### El backfill

Silver descarta lo que llega más tarde que su marca de agua (1 hora). El backfill lo recupera de Bronze, de forma
idempotente.

1. **Hasta dónde.** Lee el checkpoint de Silver (`_checkpoints/<SILVER_CHECKPOINT_NAME>`): el último `commits/N`, y en
   `offsets/N` la versión de Bronze V que alcanzó ese lote y su marca de agua W (`batchWatermarkMs`). Toda versión
   anterior a V está consumida.
2. **Qué lee.** Bronze en la versión V − 1 (`versionAsOf`), lo ingerido en las últimas `hours`, y lo valida con el
   decodificador del contrato, como Silver.
3. **Qué inserta.** En cada tabla tipada, los eventos válidos con `event_time < W` cuyo `event_id` no tiene; en la
   cuarentena, los rechazados cuyas coordenadas de Kafka no tiene. Los `append` llevan `txnAppId=backfill` y
   `txnVersion` en milisegundos, siempre creciente.

Solo relee lo que Silver ya ha consumido, y solo por debajo de su marca de agua, que solo crece. Silver ya descartó
cualquier copia de esos eventos, o la descartará, así que el stream no puede volver a insertar lo que el backfill
añade. Lo que está por encima de W, o en versiones de Bronze que Silver aún no ha leído, lo recoge una ejecución
posterior. Una fila espera más o menos una marca de agua (1 hora) antes de poder entrar. Es idempotente: una segunda
ejecución inserta 0. En compose, `make backfill HOURS=1`, sobre un stack recién creado, leyó 54 091 filas de
Bronze en 14,5 s y no insertó ninguna (nada llevaba aún una hora de retraso); la segunda ejecución, igual, en 7,5 s:

```json
{
  "op": "backfill",
  "result": {
    "scanned": 54091,
    "inserted_by_type": {},
    "quarantined": 0,
    "duration_ms": 7506,
    "skipped_by_txn": {},
    "note": null
  },
  "duration_ms": 7507
}
```

- **Sin nada que hacer.** Antes del primer lote de Silver, o mientras aún lee la instantánea inicial de Bronze,
  responde `scanned` 0 con una `note` que lo explica.
- **Demasiado atrás.** Si Silver va por detrás más que el log de Bronze o que la retención del `VACUUM` (7 días), la
  versión V − 1 ya no se puede leer: 500 con `BackfillPositionError`, que nombra la versión.
- **`skipped_by_txn`.** Filas que Delta no añadió porque su `txnVersion` no superaba la última (un reloj atrasado entre
  dos arranques). También se registran como error `backfill_skipped_by_txn`.
- **La memoria.** La lectura decodificada y cada `append` se cachean en el disco local de los ejecutores
  (`StorageLevel.DISK_ONLY`), en lotes de 1 000 filas (`spark.sql.inMemoryColumnarStorage.batchSize`, puesto solo
  mientras corre; las queries de streaming ya arrancadas no lo ven, porque cada una corre sobre la copia de la sesión
  que tomó al arrancar. Una que se construyera durante un backfill lo copiaría, y solo puede pasar en los primeros
  segundos del driver, mientras cada query arranca en su hilo y el plano de control ya responde: sus micro-lotes
  cachearían en lotes más pequeños en su `batch.persist()`, lo que toca al rendimiento y no a los resultados). Con la
  caché por defecto de `persist()` (`MEMORY_AND_DISK_DESER`), la ventana decodificada llenaba el heap
  del ejecutor: en el [día simulado](performance.md#el-resultado-salida-1) un backfill de 4 horas (5,7 millones de
  registros) murió por `OutOfMemoryError` al construir esa caché. Reproducido en local, con el mismo Spark en
  `local[2]` y una Bronze del simulador de 190 minutos a 500 ev/s: con 1 500 MB de heap moría con Bronze compactada o
  sin compactar, con una ventana de 1 hora y con particiones de lectura de 16 MiB; con 3 GB pasaba, con 2,9 GB vivos
  en el pico. En disco, pero con los lotes de 10 000 filas por defecto, aún moría con 1 GB sobre la Bronze compactada:
  el flujo de serialización de Java que lleva cada partición al disco, y la trae de vuelta, retiene los lotes que maneja
  hasta reiniciarse, cada 100. Con lotes de 1 000 termina con 768 MB, también entero sobre una Silver vacía (5,6
  millones de inserciones, en 6 minutos y muy justo: 158 GC completos). Lo que queda en el heap ya no crece con la
  ventana: lo piden las escrituras en Silver, lo más justo de ese caso, y lo que lee cada tarea a la vez, un grupo de
  filas de Parquet. Los ficheros compactados de Bronze
  tienen grupos de filas de unos 126 MiB, el tamaño por defecto de Parquet: uno por fichero los de la
  [compactación horaria](#compactación-horaria), varios por fichero los del [`OPTIMIZE`](#optimize) nocturno. Leerlos
  con dos tareas a la vez pide unos 500 MB más de heap que los ficheros pequeños de los micro-lotes (medido sin caché:
  708 MiB frente a 197). El precio es disco: unos 350 bytes por registro leído (1,9 GB para los 5,7 millones) en el
  directorio local del ejecutor.
- **El disco.** El directorio local del ejecutor es el `/tmp` de `spark-worker`, que no es un volumen ni un `tmpfs`: es
  la capa de escritura del contenedor, en el disco del anfitrión, el mismo que usan Kafka, el almacén, Postgres y el
  estado de RocksDB. `hours` admite hasta 24 × `BRONZE_RETENTION_DAYS` (720): a 50 ev/s son unos 130 millones de
  registros y, a unos 350 bytes cada uno, del orden de 45 GB (una estimación, no una medida). El backfill horario
  (2 horas a 50 ev/s, unos 360 000 registros) pide unos 126 MB. Antes de un backfill largo a mano, mira el disco libre
  del anfitrión. Al terminar, bien o con un error, el backfill libera su caché en los ejecutores vivos. Uno que muere
  borra la suya (`blockmgr-*`, sin servicio externo de shuffle, como en compose) en un gancho de apagado de la JVM, que
  corre si sale con el código 52 (el `OutOfMemoryError` de la JVM) y no si lo mata el límite de memoria del contenedor
  (código 137, un `SIGKILL`: cuatro veces en el [día simulado](performance.md#la-memoria-en-el-día-simulado)). Entonces
  queda en el directorio de la aplicación hasta que el driver termina o se recrea `spark-worker`. Si muere el
  contenedor entero y Docker lo reinicia, la capa de escritura se conserva, y lo que hubiera ahí queda huérfano hasta
  recrearlo. Esas escrituras pasan además por la caché de páginas, que cuenta en el límite de 3,5 GB de
  `spark-worker`: el núcleo la recupera, pero hay que vigilarla cuando se repita la medición en el stack. En la
  verificación aislada de 40 minutos a 500 ev/s ([performance.md](performance.md#esta-pr-frente-al-día-simulado)), el
  `backfill` de 4 horas terminó en **27,3 s** sobre 1 244 270 filas, y un segundo `backfill --hours 2` con las cinco
  queries en marcha escaneó 1 339 010 filas e insertó 93 312 válidas y 414 en cuarentena en **43,3 s**, sin eventos
  `max`, sin OOM, sin `Full GC` en el ejecutor y con `/tmp` bajando de 224,3 a 177,2 MB al terminar.
- **Lo que no hace.** Nunca lee Kafka ni publica en él (un rechazado recuperado va a la cuarentena, no a `ev.dlq`),
  nunca escribe en los checkpoints y nunca toca los agregados. `charging_sessions` funde las sesiones recuperadas como
  cualquier evento tardío (solo rellena), pero `cp_metrics_1m` y `site_power_15m` descartan lo que llega más tarde que
  su marca de agua ([Las tres marcas de agua](#las-tres-marcas-de-agua)): Gold lo recalcula desde Silver.

### Cadencia y Airflow

Desde la PR 10 lo programa Airflow (perfil `orchestration`), contra `http://streaming:8090` dentro de la red de
compose y con el token en el entorno del scheduler, nunca en una Variable ni en una Connection
([orchestration.md](orchestration.md), [ADR-0008](adr/0008-airflow-por-componentes-y-proxy-del-socket.md)):

| Cada (UTC) | DAG | Petición |
|---|---|---|
| 15 minutos | `streaming_health` | `GET /health` |
| hora, a las :10 | `streaming_backfill` | `POST /backfill?hours=2` |
| hora, a las :40 | `lakehouse_compaction_hourly` | `POST /maintenance/compact` |
| día, a las 02:30 | `lakehouse_maintenance_daily` | `POST /maintenance/retention` y después `POST /maintenance/optimize` |
| domingo, a las 03:30 | `lakehouse_vacuum_weekly` | `POST /maintenance/vacuum?retain_hours=168` |

Antes de cada operación, el sensor `wait_for_driver` espera a que `GET /health` responda 200. Las operaciones pasan
de una en una por el pool `control_plane`, así que un 409 solo llega de fuera (un `make optimize` a mano) o de una
operación que sigue en el driver cuando su tarea ya agotó el plazo HTTP
([Un backfill que no termina](runbook.md#un-backfill-que-no-termina)): la tarea falla ese intento y lo repite a los 10
minutos. Un 5xx o un 503 son un fallo. Las operaciones son síncronas, así que cada tarea tiene un plazo HTTP largo
(5 minutos por debajo de su `execution_timeout`). Sin el perfil, o con los DAG en pausa (como nacen en local), los
objetivos de `make` siguen igual: [runbook](runbook.md#mantenimiento).

## Levantarlo en local

```bash
COMPOSE_PROFILES=core,streaming make up    # primera vez: construye las imágenes (unos 2 minutos la de Spark)
make ps                                    # spark-master, spark-worker, producer y streaming en healthy
make streaming-logs                        # o make logs SERVICE=streaming
make streaming-health                      # GET /health: las cinco queries sanas (sale con 1 si alguna no lo está)
make lakehouse-show                        # las once tablas con sus filas
```

El servicio `streaming` ejecuta `streamhouse streaming run --queries
bronze,silver,cp_metrics_1m,site_power_15m,charging_sessions`: las cinco queries en el mismo driver, con el plano de
control en `127.0.0.1:8090`. Cada query arranca aunque la anterior aún no haya escrito nada (el driver crea antes las
once tablas), y el primer lote tras una parada se lleva lo que su origen acumuló mientras tanto, 200 ficheros como
mucho (`site_power_15m`, commits enteros de `cp_metrics_1m`). `site_power_15m` y `charging_sessions` necesitan además
la [referencia](#las-tablas-de-referencia), que el productor exporta al arrancar: en compose arrancan a la vez y el
driver la espera.

`make docker-build-spark` reconstruye la imagen de Spark (`streamhouse-spark:local`) tras cambiar el código o las
versiones; `compose up` solo la construye si no existe. Las versiones salen de `docker/versions.env`.

PySpark sale de la distribución de Spark de la imagen, y el `PYTHONPATH` que lo encuentra lo pone el entrypoint (papel
`driver`). `docker compose exec streaming python` no pasa por él y no puede importar `pyspark`; hay que pasárselo, como
en el `ALTER TABLE` de [Ficheros pequeños y compactación](#ficheros-pequeños-y-compactación):
`PYTHONPATH=/opt/spark/python/lib/pyspark.zip:$(echo /opt/spark/python/lib/py4j-*-src.zip)`.

El driver registra en JSON una línea `query_progress` por micro-lote con datos, sin contenidos de los mensajes:

```json
{"query": "bronze", "batch_id": 2, "num_input_rows": 193, "input_rows_per_second": 16.813311264047393, "batch_duration_ms": 4782, "sink_rows": null, "max_offsets_behind_latest": null, "event": "query_progress", "logger": "streamhouse.streaming.driver", "level": "info", "timestamp": "2026-11-06T11:15:42.365116Z"}
```

Variables del servicio `streaming` (compose las fija; las demás `STREAMHOUSE_STREAMING_*` de `.env.example` tienen
valores por defecto que sirven en local):

| Variable | Valor en compose | Para qué |
|---|---|---|
| `STREAMHOUSE_STREAMING_CONTROL_TOKEN` | de `.env`, **obligatoria** | Token del [plano de control](#plano-de-control); sin ella el driver no arranca |
| `STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN` | `${…:-}`, opcional | El [token de solo lectura](#el-token-de-solo-lectura), el del cuadro de mando |
| `STREAMHOUSE_STREAMING_MASTER` | `spark://spark-master:7077` | Master de Spark |
| `STREAMHOUSE_STREAMING_DRIVER_HOST` | `streaming` | Nombre con el que los ejecutores llegan al driver |
| `STREAMHOUSE_STREAMING_UI` | `${STREAMHOUSE_STREAMING_UI:-false}` | UI del driver en `127.0.0.1:4040` |
| `STREAMHOUSE_STREAMING_EXECUTOR_MEMORY`, `_EXECUTOR_CORES`, `_CORES_MAX` | por defecto `1500m`, `2`, `2` | Tamaño de los ejecutores (heap de la JVM) (solo con un master `spark://`) |
| `STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS` | por defecto `0` (`90` en `compose.prod.yaml`) | Días que se conservan en Silver, los agregados y `charging_sessions` (`0` = sin retención; si no es `0`, mayor que `BRONZE_RETENTION_DAYS`) |
| `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX`, `_SILVER_CHECKPOINT_NAME` | `${…:-_checkpoints}`, `${…:-silver}` | Ubicación de los checkpoints; cambiarla los reinicia ([cómo](#idempotencia-y-reinicio-del-checkpoint)) |
| `SPARK_LOCAL_DIRS` | `/tmp/spark` | Derrames de shuffle y bloques, en el volumen `streaming-tmp` |

### Las UIs

| UI | Dirección | Qué enseña |
|---|---|---|
| Master | <http://127.0.0.1:8080> | El worker, sus núcleos y memoria, y la aplicación `streamhouse-streaming` |
| Worker | <http://127.0.0.1:8081> | El ejecutor de la aplicación y sus logs |
| Driver | <http://127.0.0.1:4040> | Jobs, etapas y queries de streaming; solo con `STREAMHOUSE_STREAMING_UI=true` |
| Plano de control | <http://127.0.0.1:8090> | API JSON con token, no una UI: `make streaming-health` y los demás objetivos ([Plano de control](#plano-de-control)) |

La UI del driver va apagada por defecto (el job corre sin nadie mirando). Para verla, recrea el servicio con la
variable:

```bash
STREAMHOUSE_STREAMING_UI=true COMPOSE_PROFILES=core,streaming docker compose up -d streaming
```

En *Stages* aparece la tabla *Fair Scheduler Pools* con el pool `default` (la preparación de la tabla al arrancar) y
uno por query (`bronze`, `silver`, `cp_metrics_1m`, `site_power_15m` y `charging_sessions`), más `maintenance` en
cuanto corre una operación del plano de control, y la columna *Pool Name* de cada etapa dice a qué query pertenece.

## Salud: el latido

Cada 10 s el driver escribe la hora en `/tmp/heartbeat`, pero solo si **cada** query activa ha emitido progreso en los
últimos `3 × STREAMHOUSE_STREAMING_TRIGGER_SECONDS` (15 s por defecto). Un lote vacío también cuenta como progreso, así
que un Kafka sin mensajes nuevos es sano: Spark emite un evento de inactividad cada
`spark.sql.streaming.noDataProgressEventInterval` (10 s por defecto), y la sesión lo fija en `TRIGGER_SECONDS × 1000` ms
para que siga el ritmo del disparador y la ventana de `3 ×` no dé por atascada una query ociosa con disparadores de 1 a
3 s;
una query atascada o caída deja el fichero sin tocar (y el log avisa con `heartbeat_withheld`). El healthcheck exige que
el latido tenga menos de 60 s, cada 15 s, con tres fallos seguidos para dar el servicio por `unhealthy` y un
`start_period` de 120 s (arranque de la JVM, registro en el master y primer latido). `/tmp` es un volumen que sobrevive
a los reinicios, así que el driver borra el latido anterior antes de arrancar: tras un reinicio el servicio no vuelve a
`healthy` hasta el primer latido de la ejecución nueva. `make up` espera a que `streaming` esté `healthy`.

La ventana crece con los lotes lentos: para cada query es la de arriba o tres veces lo que tardó su último lote con
filas, lo que sea mayor, con un tope de 10 minutos para lo aprendido (un lote de puesta al día de 10 minutos no deja una
query atascada media hora sin detectar). Un lote de Silver hace hasta siete commits Delta y en local ha tardado de 10 a
42 s según la carga ([Rendimiento](#rendimiento)), más que tres disparadores: con una ventana fija de 15 s el latido se
paraba con la query sana (medido: `heartbeat_withheld` cada 10 a 20 s mientras Silver escribía; con la ventana por
query, ninguno en 6 minutos con una ráfaga, salvo durante el primer lote). Un lote sin filas (el que Spark lanza solo
para mover la marca de agua) no cambia esa duración: tarda medio segundo y no dice nada del siguiente lote con datos. Si
contara, tras cada corte del productor la ventana volvería a 15 s justo antes de la ráfaga, y el lote de la ráfaga
retendría el latido (se vio así con la primera versión). Hasta el primer lote con filas de cada ejecución la ventana es
la de 15 s, así que el primer lote tras arrancar, que se lleva el atraso, retiene el latido mientras dura, dentro del
`start_period`.

El latido solo dice «todas sanas o no», y es lo que mira el healthcheck de compose. Para saber cuál falla, o desde un
orquestador, está `GET /health` del plano de control (`make streaming-health`): misma ventana por query, el estado de
cada una y el mantenimiento en curso ([`/health` y el latido](#health-y-el-latido)). Con las cinco queries,
el latido se retuvo de vez en cuando sin que el servicio dejara de estar `healthy`. En los 27 minutos de la
verificación de la PR 8 hubo ocho avisos `heartbeat_withheld`: los dos de los arranques, uno en el primer lote tras el
reinicio, y los demás en el primer lote de una ráfaga del productor y durante el `OPTIMIZE` y el `VACUUM`. `/health`
respondió 200 cada vez que se le preguntó.

## Memoria

| Servicio | Límite | Medido con las cinco queries | Qué hay dentro |
|---|---|---|---|
| `spark-master` | 768 MB | 250–280 MiB | El demonio del master (heap de 512 MB, `SPARK_DAEMON_MEMORY`) |
| `spark-worker` | 3,5 GB | 1,5–2,6 GiB; 2,9–3,0 GiB solo durante el `OPTIMIZE` y el `VACUUM` | El demonio (512 MB), un ejecutor de 1 500 MB de heap con su memoria fuera del heap, el estado de RocksDB de las queries con estado y los trabajadores Python de `mapInArrow` (uno por núcleo), sin límite propio |
| `streaming` | 3 GB | de 1,3–1,4 GiB al arrancar a 2,36 GiB a los 24 minutos | El driver (heap de 1 500 MB, `STREAMHOUSE_STREAMING_DRIVER_MEMORY`), el proceso Python y el plano de control |

Los trabajadores Python no llevan `spark.executor.pyspark.memory`, a propósito. PySpark lo convierte en un `RLIMIT_AS`
(espacio de direcciones virtual, no memoria residente) de valor ÷ núcleos del ejecutor en cada trabajador, y solo
importar pyarrow, pandas y pydantic_core ocupa unos 805 MB de espacio de direcciones (117 MB residentes). Con `512m`
(256 MB por trabajador) cada tarea de Silver fallaba en el clúster al cargar `pydantic_core` (`failed to map segment
from shared object`); con `local[2]`, el de los tests, la opción no se aplica y no se veía. Un valor que sirva (4 GB o
más con 2 núcleos) ya pasa del límite del contenedor, así que no protege nada: lo que acota a los trabajadores es el
límite de `spark-worker`. Más en el [ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md).

Los tres servicios de Spark suman 7,25 GB de límites (0,75 + 3,5 + 3). Medido en la verificación de la PR 8, con las
cinco queries a 50 eventos por segundo (`docker stats --no-stream` cada 100 s durante 25 minutos, con las ráfagas del
productor y las cuatro operaciones del plano de control). Con Bronze y Silver solas (PR 7) eran 270–380 MiB, 2,0–2,4 GiB
y 1,5–1,6 GiB. **El driver crece despacio:** llegó a 2,36 GiB a los 24 minutos, casi todo memoria anónima y sin ningún
OOM. Eso era el 94 % del límite de entonces, 2,5 GB, así que el límite pasó a 3 GB, donde es un 79 %. Tras el reinicio
volvió a 1,6 GiB. La prueba de resistencia de la PR 9 (`make perf`, 45 minutos a 500 eventos por segundo;
[performance.md](performance.md#prueba-de-resistencia-45-minutos-a-500-evs)) lo acota: el driver sube a unos 2,3 GiB
en los primeros minutos y se queda entre 2,1 y 2,65 GiB sin tendencia (86 % del límite en el pico). El que se acerca a
su límite es el worker: 3,45 GiB de pico de 3,5 GB, todavía subiendo despacio a los 40 minutos. En el día simulado (190
minutos a 500 ev/s, con 4,5 GB solo para medir) el worker pasó de 3,5 GB hacia el minuto 43 y tuvo cuatro OOM que
mataron ejecutores, y lo que declara Spark del estado (el de deduplicación de RocksDB incluido) no pasó de 130 MiB ni
crecía: no explica ese crecimiento
([La memoria en el día simulado](performance.md#la-memoria-en-el-día-simulado)). Con el veredicto `invalid` del día
simulado a 500 ev/s (4 584 MiB en `docker stats` y 4 609 MiB en el cgroup, censurados por el tope de 4,5 GB), los
límites de `compose.yaml` no se tocan en la PR 17: el dimensionamiento completo del stack y su cruce con el presupuesto
de 13 GiB quedan documentados en [Dimensionamiento para producción](performance.md#dimensionamiento-para-producción) y
en el [ADR-0016](adr/0016-observabilidad-y-memoria-del-worker.md). El muestreador `worker_processes` comprobó en la
carga de 40 minutos ([Esta PR frente al día simulado](performance.md#esta-pr-frente-al-día-simulado)) que el demonio
(~328 MiB) y los trabajadores Python (~427 MiB; 553 MiB durante el `backfill`) permanecen planos y que todo el
crecimiento (~2,3 GiB, hasta 3 412 MiB en streaming y 3 797 MiB en la compactación) es memoria nativa fuera del heap en
`CoarseGrainedExecutorBackend`. Los límites de producción
([ADR-0017](adr/0017-infraestructura-de-produccion-en-un-servidor.md)) son iniciales de producción y su ajuste fino a 50 ev/s sigue
abierto («Qué sigue abierto», en [Dimensionamiento para producción](performance.md#dimensionamiento-para-producción)).
Vigílalo con `docker stats` y `make streaming-metrics`.

El driver es de solo lectura salvo `/tmp`, que es un volumen con nombre (`streaming-tmp`) y no un `tmpfs`: ahí van el
latido, los directorios locales del driver y, solo con un master `local[*]`, el estado de RocksDB, y un `tmpfs` contaría
contra el límite de memoria. Con el clúster de compose, el estado de RocksDB de las queries con estado vive en los
ejecutores (el `/tmp` del worker) y se reconstruye desde el checkpoint si el worker se recrea. El volumen sobrevive a
los reinicios y acumula algún directorio temporal de Spark de arranques anteriores; `make down-volumes` lo vacía. El
worker no es de solo lectura: escribe los directorios de cada aplicación en `/opt/spark/work` (volumen `spark-work`).

## Inspeccionar el lakehouse

`streamhouse lakehouse show` (o `make lakehouse-show`) lista desde el host cada tabla conocida con sus filas, su
versión y su protocolo, leyendo con DuckDB (`--json` para una salida legible por máquina). Necesita `make up` y el
`.env` (endpoint S3 del host y `STREAMHOUSE_STREAMING_CONTROL_TOKEN`); la primera vez DuckDB descarga sus extensiones
`delta` y `httpfs`. Son once tablas: Bronze, las seis de Silver, la cuarentena y los tres agregados (cifras de
la verificación de compose de la PR 8, a los 27 minutos de arrancar un stack vacío y tras un reinicio del driver):

```text
name                         rows   version  protocol  uri
bronze_events                83910  74       1/2       s3a://lakehouse/bronze/events
silver_meter_values          60809  23       1/2       s3a://lakehouse/silver/meter_values
silver_status_notifications  1273   23       1/2       s3a://lakehouse/silver/status_notifications
silver_heartbeats            17121  23       1/2       s3a://lakehouse/silver/heartbeats
silver_session_started       312    22       1/2       s3a://lakehouse/silver/session_started
silver_session_ended         326    23       1/2       s3a://lakehouse/silver/session_ended
silver_payment_receipts      319    22       1/2       s3a://lakehouse/silver/payment_receipts
silver_quarantine            363    22       1/2       s3a://lakehouse/silver/quarantine
cp_metrics_1m                6502   10       1/2       s3a://lakehouse/aggregates/cp_metrics_1m
site_power_15m               322    3        1/2       s3a://lakehouse/aggregates/site_power_15m
charging_sessions            568    63       1/2       s3a://lakehouse/aggregates/charging_sessions
```

Bronze tiene más filas que Silver y la cuarentena juntas: los duplicados y los tardíos se quedan en Bronze, y Silver va
uno o dos lotes por detrás. `charging_sessions` tiene más versiones que filas nuevas: cada micro-lote con eventos de
sesión es un `MERGE`.

Para consultas propias, `streamhouse.lakehouse.duck.connect` abre una conexión de DuckDB ya configurada contra el
almacén de `.env`:

```bash
uv run python - <<'EOF'
from streamhouse.config import S3Settings
from streamhouse.lakehouse import duck

con = duck.connect(S3Settings())
uri = duck.delta_uri("s3a://lakehouse/bronze/events")
print(con.execute(
    'SELECT count(*), count(DISTINCT (topic, "partition", "offset")) FROM delta_scan(?)', [uri]
).fetchone())
print(con.execute(
    "SELECT topic, count(*) FROM delta_scan(?) GROUP BY topic ORDER BY topic", [uri]
).fetchall())
EOF
```

Las dos cifras de la primera consulta tienen que coincidir: si no, hay registros de Kafka repetidos en Bronze. En
Silver, lo mismo con `count(*)` y `count(DISTINCT event_id)` en cada tabla tipada:

```bash
uv run python - <<'EOF'
from streamhouse.config import S3Settings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import SILVER_QUARANTINE, SILVER_TABLES

con = duck.connect(S3Settings())
for spec in SILVER_TABLES:
    uri = duck.delta_uri(f"s3a://lakehouse/{spec.path}")
    print(spec.name, con.execute(
        "SELECT count(*), count(DISTINCT event_id) FROM delta_scan(?)", [uri]
    ).fetchone())
uri = duck.delta_uri(f"s3a://lakehouse/{SILVER_QUARANTINE.path}")
print(con.execute(
    "SELECT reason, count(*) FROM delta_scan(?) GROUP BY reason ORDER BY reason", [uri]
).fetchall())
EOF
```

En los agregados, la clave de cada tabla tiene que ser única: `session_id` en `charging_sessions`,
`(charge_point_id, connector_id, window_start)` en `cp_metrics_1m` y `(site_id, window_start)` en `site_power_15m`:

```bash
uv run python - <<'EOF'
from streamhouse.config import S3Settings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS, CP_METRICS_1M, SITE_POWER_15M

con = duck.connect(S3Settings())
for spec, key in (
    (CHARGING_SESSIONS, "session_id"),
    (CP_METRICS_1M, "(charge_point_id, connector_id, window_start)"),
    (SITE_POWER_15M, "(site_id, window_start)"),
):
    uri = duck.delta_uri(f"s3a://lakehouse/{spec.path}")
    print(spec.name, con.execute(f"SELECT count(*), count(DISTINCT {key}) FROM delta_scan(?)", [uri]).fetchone())
EOF
```

Comprobado en compose con las cinco queries (PR 8): `docker compose restart streaming` con el productor en marcha
volvió en unos 2 s, a mitad de un lote de Silver, y 37 s después de lanzarlo `make streaming-health` volvía a dar
200. Cada query siguió desde su checkpoint: Bronze en su lote 64, Silver repitió el 23 (el interrumpido, 628 filas),
`cp_metrics_1m` en el 40 y `charging_sessions` en el 58, y `site_power_15m` escribió su siguiente ventana. Después, la
clave de cada tabla seguía siendo única: 83 910 registros en Bronze, 60 809 en `silver_meter_values`, 363 en la
cuarentena, 6 502 cubos en `cp_metrics_1m`, 322 ventanas en `site_power_15m` y 568 sesiones en `charging_sessions`,
cada una con su recuento distinto igual. La energía de cada ventana de sitio era exactamente la suma de sus cubos (322
de 322).

Comprobado en local con el productor en marcha (con Bronze y Silver, en la PR 7): tras `docker compose restart
streaming` a mitad de un lote de Silver
(y dos recreaciones más del servicio), Bronze siguió en su lote 269 y Silver repitió el 15 desde su checkpoint, con las
mismas 2 408 filas; al final, en las ocho tablas `count(*)` coincidía con el recuento distinto (229 454 en Bronze,
169 739 en `silver_meter_values`, 1 036 en la cuarentena, por coordenadas), y `ev.dlq` tenía los mismos 1 036
registros que la cuarentena. Repetido con los valores por defecto, otro reinicio a mitad de lote: Silver repitió el
lote interrumpido (2 520 filas) y al final `count(*)` volvió a coincidir con el recuento distinto en las ocho tablas
(248 562 en Bronze, 177 836 en `silver_meter_values`, 1 087 en la cuarentena y los mismos 1 087 en `ev.dlq`).
