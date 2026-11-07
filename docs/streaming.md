# Streaming: de Kafka a Bronze y Silver

Cómo funciona el job de Spark Structured Streaming que lleva los eventos de Kafka al lakehouse Delta, cómo se levanta
en local y cómo se inspecciona lo que escribe. Las decisiones y sus motivos están en el
[ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md) (un solo escritor y un driver único) y el
[ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md) (cómo valida Silver); la plataforma local, en
[local-dev.md](local-dev.md).

## Arquitectura

```text
producer ──► Kafka (5 topics) ──► streaming (driver) ──► bronze/events ──► silver/<tipo> (6 tablas) y silver/quarantine
                 ▲                     │   ▲              (Delta en s3a://lakehouse/, checkpoints en _checkpoints/)
                 └──── ev.dlq ◄────────┤   │
                                       ▼   │
                         spark-master ◄── spark-worker (ofrece 2 núcleos y 2 GB; el ejecutor toma 1 500 MB)
```

- **Un solo driver** (`streamhouse streaming run`, servicio `streaming`) arranca una sesión de Spark y, en ella, todas
  las queries de streaming de la lista `--queries` (en compose, `bronze,silver`; las agregaciones se suman en la
  PR 8). Cada query corre en su propio *pool* del planificador `FAIR` con el nombre de la query, para que
  una no acapare los núcleos de las demás.
- **Clúster standalone**: `spark-master` y `spark-worker` corren en la misma imagen que el driver
  (`streamhouse-spark:local`, [`docker/spark/Dockerfile`](../docker/spark/Dockerfile)). El driver se conecta a
  `spark://spark-master:7077` en modo cliente y anuncia su nombre de servicio (`STREAMHOUSE_STREAMING_DRIVER_HOST=streaming`)
  para que el ejecutor del worker le pueda hablar. Fuera de compose (tests, `uv run` en el host) el master por defecto
  es `local[2]` y no hace falta clúster.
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
Kafka; `silver`, los ficheros de Bronze leídos y el estado de la deduplicación. Cómo reiniciarlos, en
[Idempotencia y reinicio del checkpoint](#idempotencia-y-reinicio-del-checkpoint). Al arrancar,
cada query sigue tras el último lote confirmado; la primera vez, `bronze` lee desde el principio de cada topic
(`earliest`) y `silver`, Bronze entera.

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
capas siguientes leen Bronze, que hace de búfer de reproceso.

### Runbook: el driver estuvo parado más que la retención del topic

Síntoma: la query `bronze` termina nada más arrancar con un error de Kafka que habla de datos perdidos (offsets que ya
no están disponibles), el driver sale con 1 y compose lo reinicia en bucle. Ocurre cuando el driver estuvo parado más
tiempo que la retención del topic más corto (7 días los de telemetría): el checkpoint apunta a offsets que Kafka ya
borró.

1. Arranca **una vez** saltándote el hueco:

   ```bash
   STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS=false COMPOSE_PROFILES=core,streaming docker compose up -d streaming
   ```

   La query sigue en el offset más antiguo que Kafka conserva. Espera a que el servicio esté `healthy` y a la primera
   línea `query_progress` (`make streaming-logs`).
2. Vuelve a dejarlo en `true` recreando el servicio sin la variable (y quítala de `.env` si la pusiste ahí):

   ```bash
   COMPOSE_PROFILES=core,streaming docker compose up -d streaming
   ```

   Con `false` permanente, una caída larga futura perdería datos sin que nadie se enterase.
3. Anota la ventana (cuándo se paró y cuándo volvió). Los registros que la retención borró no están en Bronze ni se
   pueden recuperar de Kafka: hay un hueco de offsets por `(topic, partition)`. El reconciliador (PR 9), que compara el
   manifiesto del simulador con Silver y exige cero pérdidas, los contará como perdidos: es correcto, y la ventana
   anotada es lo que explica ese fallo.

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
  llevaba los lotes a 7–13 s con un disparador de 5 s. La compactación es el `OPTIMIZE` programado del plano de
  control de la PR 8 (cada hora, Bronze incluida).

Ninguna de las dos propiedades es una *table feature*: el protocolo sigue en (1, 2), también después de un `OPTIMIZE`
(un test lo comprueba). En `DESCRIBE HISTORY` cada lote aparece como `STREAMING UPDATE`; cuando llegue la PR 8, cada
hora habrá además un `OPTIMIZE`. Los ficheros que la compactación sustituye dejan de estar vivos, pero siguen en el
almacén hasta un `VACUUM`.

Hasta que llegue la PR 8, en local nada compacta Bronze: cada lote añade unos 5 ficheros (uno por topic), unos 3 600
por hora a un lote cada 5 s. No afecta a lo que se lee, pero un stack local que lleve días en marcha acumula ficheros y
un log más pesado; `make down-volumes` lo deja a cero (borra también Kafka, S3 y Postgres).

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
   commit vacío.

Las seis tablas tipadas, en `s3a://lakehouse/silver/<tipo>`: `silver_meter_values`, `silver_status_notifications`,
`silver_heartbeats`, `silver_session_started`, `silver_session_ended` y `silver_payment_receipts`. Todas empiezan por el
sobre (`event_id`, `event_type`, `schema_version`, `event_time`, `produced_at`, `charge_point_id`, `region`,
`connector_id`, las coordenadas de Kafka, `kafka_timestamp`, `ingested_at`, `processed_at` y `event_date`) y siguen con
el `payload` en columnas con su tipo del lakehouse (`TIMESTAMP`, `DECIMAL(12,2)` en los importes…). Están particionadas
por `event_date` (la fecha UTC de `event_time`); las que tienen `driver_pseudo_id` lo llevan como columna de Z-order
para el `OPTIMIZE` de la PR 8. `silver_quarantine` (`s3a://lakehouse/silver/quarantine`) guarda el registro rechazado
entero (coordenadas, `key`, `value`, `headers`), `reason`, `detail` y `quarantined_at`, particionada por la
`ingest_date` de Bronze. Las siete conservan el protocolo Delta (1, 2) que DuckDB lee.

Todas las conversiones son `try_*` (`try_cast`, `try_to_timestamp`): en modo ANSI un `CAST` o un `to_timestamp`
inválidos lanzan y tumbarían el lote entero. El decodificador ya ha validado la fila, así que solo cuentan para una que
se lo hubiera saltado.

### Lo que tienes que saber como operador

- **Los tardíos se pierden en Silver, no en Bronze.** Una fila cuyo `watermark_ts` es más antiguo que la marca de agua
  (el `watermark_ts` más reciente visto menos `STREAMHOUSE_STREAMING_WATERMARK`) se descarta. Spark filtra con la
  marca de agua del micro-lote **anterior**, así que el corte va un lote por detrás: un tardío puede entrar si llega en
  el mismo lote que el evento que movió la marca. Lo descartado sigue en Bronze, y el backfill horario de la PR 8 lo
  recupera.
- **Un reloj adelantado no mueve la marca de agua.** La columna de la marca de agua es
  `min(event_time, kafka_timestamp)`: un punto de carga con la hora en el futuro (aunque sea 2099) ni adelanta la marca
  ni hace descartar nada, y su evento entra con su `event_time` tal cual. Un reloj atrasado más de una marca de agua
  (1 hora), en cambio, sí cuenta como tardío: se descarta y lo recupera el backfill de la PR 8.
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
- **Un rechazado tardío no lo recupera nadie.** Un rechazado que llega más tarde que la marca de agua (por su
  `kafka_timestamp`) se descarta como cualquier tardío, y el backfill de la PR 8 no lo trae de vuelta: cruza Bronze con
  Silver por `event_id`, y un rechazado no lo tiene. Sigue en Bronze, pero ni en la cuarentena ni en `ev.dlq`.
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
2. Vacía las siete tablas de Silver borrando su prefijo `silver/` del bucket. `ensure_table` las vuelve a crear al
   arrancar:

   ```bash
   uv run python - <<'EOF'
   from streamhouse.config import S3Settings
   from streamhouse.storage.s3 import make_s3_client

   s3 = make_s3_client(S3Settings())
   pages = s3.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix="silver/")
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

Este mismo procedimiento sirve tras un cambio de esquema de Silver: `silver_session_started.pepper_version` pasó de `INT` a
`BIGINT` y la ampliación de tipo de Delta está desactivada (compatibilidad con DuckDB), así que una tabla local creada por
una ejecución anterior de esta rama debe recrearse borrando los prefijos `silver/`. No hay datos de producción.

Al releer Bronze, Silver vuelve a publicar en `ev.dlq` cada rechazado que Bronze conserva (la cuarentena, vacía, los
recibe una sola vez): la DLQ es al menos una vez, y un consumidor que ya los había leído los verá de nuevo, con el mismo
`x-dlq-source`.

Si no vacías las tablas, el nombre nuevo trae un `txnAppId` nuevo y Silver vuelve a añadir todo lo que Bronze tiene:
cada evento quedaría dos veces.

**Reiniciar todo.** Con el driver parado, vacía las ocho tablas (los prefijos `bronze/` y `silver/`), cambia
`STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX` (por ejemplo, `_checkpoints-2`) y arranca. Bronze vuelve a leer Kafka desde
`earliest`: solo recupera lo que la retención de cada topic conserva (2 días los latidos, 7 la telemetría, 30 las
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

Un lote de Silver hace hasta siete commits Delta seguidos (los tipos presentes y la cuarentena), además de la
decodificación y de un par de acciones sobre el lote en caché, y cada commit contra SeaweedFS en local cuesta segundos.
El tiempo del lote apenas depende de cuántas filas trae. Medido en local (compose, el productor a 50 eventos por
segundo con sus ráfagas): el primer lote, que se llevó 115 021 filas atrasadas de Bronze, tardó 25 s; los 17 lotes
con datos siguientes, de 11 a 42 s (mediana 29 s) con entre 65 y 17 547 filas, y uno de 13 347 filas tardó 31 s y uno
de 1 273, 32 s. En una segunda medición, con los valores por defecto y la carga de entonces, los lotes de 1 071 a 1 866
filas tardaron de 10 a 19 s: el rango depende de la carga del worker y del almacén, no es fijo.
Silver sigue el ritmo porque cada lote recoge todo lo que Bronze escribió mientras tanto, a costa de una latencia de
Bronze a Silver de medio minuto a un minuto, y le quita núcleos a Bronze: con las dos queries en los 2 núcleos del
worker, los lotes de Bronze pasaron de unos 6 s a entre 8 y 16 s (de 3 a 22 s en los extremos). La decodificación no
es el cuello de botella: unos 60 000 mensajes por segundo y núcleo (`make bench`). La PR 9 hace en paralelo los commits
por tipo y mide la latencia de Kafka a Silver.

## Levantarlo en local

```bash
COMPOSE_PROFILES=core,streaming make up    # primera vez: construye las imágenes (unos 2 minutos la de Spark)
make ps                                    # spark-master, spark-worker, producer y streaming en healthy
make streaming-logs                        # o make logs SERVICE=streaming
make lakehouse-show                        # las ocho tablas con sus filas
```

El servicio `streaming` ejecuta `streamhouse streaming run --queries bronze,silver`: las dos queries en el mismo
driver. Silver arranca aunque Bronze aún no haya escrito nada (el driver crea las tablas antes), y su primer lote tras
una parada se lleva lo que Bronze acumuló mientras tanto, 200 ficheros como mucho.

`make docker-build-spark` reconstruye la imagen de Spark (`streamhouse-spark:local`) tras cambiar el código o las
versiones; `compose up` solo la construye si no existe. Las versiones salen de `docker/versions.env`.

PySpark sale de la distribución de Spark de la imagen, y el `PYTHONPATH` que lo encuentra lo pone el entrypoint (papel
`driver`). `docker compose exec streaming python` no pasa por él y no puede importar `pyspark`; hay que pasárselo, como
en el `ALTER TABLE` de [Ficheros pequeños y compactación](#ficheros-pequeños-y-compactación):
`PYTHONPATH=/opt/spark/python/lib/pyspark.zip:$(echo /opt/spark/python/lib/py4j-*-src.zip)`.

El driver registra en JSON una línea `query_progress` por micro-lote con datos, sin contenidos de los mensajes:

```json
{"query": "bronze", "batch_id": 2, "num_input_rows": 193, "input_rows_per_second": 16.813311264047393, "batch_duration_ms": 4782, "sink_rows": null, "event": "query_progress", "logger": "streamhouse.streaming.driver", "level": "info", "timestamp": "2026-11-06T11:15:42.365116Z"}
```

Variables del servicio `streaming` (compose las fija; las demás `STREAMHOUSE_STREAMING_*` de `.env.example` tienen
valores por defecto que sirven en local):

| Variable | Valor en compose | Para qué |
|---|---|---|
| `STREAMHOUSE_STREAMING_CONTROL_TOKEN` | de `.env`, **obligatoria** | Token del plano de control del job (llega en una fase posterior); sin ella el driver no arranca |
| `STREAMHOUSE_STREAMING_MASTER` | `spark://spark-master:7077` | Master de Spark |
| `STREAMHOUSE_STREAMING_DRIVER_HOST` | `streaming` | Nombre con el que los ejecutores llegan al driver |
| `STREAMHOUSE_STREAMING_UI` | `${STREAMHOUSE_STREAMING_UI:-false}` | UI del driver en `127.0.0.1:4040` |
| `STREAMHOUSE_STREAMING_EXECUTOR_MEMORY`, `_EXECUTOR_CORES`, `_CORES_MAX` | por defecto `1500m`, `2`, `2` | Tamaño de los ejecutores (heap de la JVM) (solo con un master `spark://`) |
| `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX`, `_SILVER_CHECKPOINT_NAME` | `${…:-_checkpoints}`, `${…:-silver}` | Ubicación de los checkpoints; cambiarla los reinicia ([cómo](#idempotencia-y-reinicio-del-checkpoint)) |
| `SPARK_LOCAL_DIRS` | `/tmp/spark` | Derrames de shuffle y bloques, en el volumen `streaming-tmp` |

### Las UIs

| UI | Dirección | Qué enseña |
|---|---|---|
| Master | <http://127.0.0.1:8080> | El worker, sus núcleos y memoria, y la aplicación `streamhouse-streaming` |
| Worker | <http://127.0.0.1:8081> | El ejecutor de la aplicación y sus logs |
| Driver | <http://127.0.0.1:4040> | Jobs, etapas y queries de streaming; solo con `STREAMHOUSE_STREAMING_UI=true` |

La UI del driver va apagada por defecto (el job corre sin nadie mirando). Para verla, recrea el servicio con la
variable:

```bash
STREAMHOUSE_STREAMING_UI=true COMPOSE_PROFILES=core,streaming docker compose up -d streaming
```

En *Stages* aparece la tabla *Fair Scheduler Pools* con el pool `default` (la preparación de la tabla al arrancar) y
uno por query (`bronze` y `silver`), y la columna *Pool Name* de cada etapa dice a qué query pertenece.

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

## Memoria

| Servicio | Límite | Medido en marcha | Qué hay dentro |
|---|---|---|---|
| `spark-master` | 768 MB | 270–380 MiB | El demonio del master (heap de 512 MB, `SPARK_DAEMON_MEMORY`) |
| `spark-worker` | 3,5 GB | 2,0–2,4 GiB | El demonio (512 MB), un ejecutor de 1 500 MB de heap con su memoria fuera del heap y los trabajadores Python de `mapInArrow` (uno por núcleo), sin límite propio |
| `streaming` | 2,5 GB | 1,5–1,6 GiB | El driver (heap de 1 500 MB, `STREAMHOUSE_STREAMING_DRIVER_MEMORY`) y el proceso Python |

Los trabajadores Python no llevan `spark.executor.pyspark.memory`, a propósito. PySpark lo convierte en un `RLIMIT_AS`
(espacio de direcciones virtual, no memoria residente) de valor ÷ núcleos del ejecutor en cada trabajador, y solo
importar pyarrow, pandas y pydantic_core ocupa unos 805 MB de espacio de direcciones (117 MB residentes). Con `512m`
(256 MB por trabajador) cada tarea de Silver fallaba en el clúster al cargar `pydantic_core` (`failed to map segment
from shared object`); con `local[2]`, el de los tests, la opción no se aplica y no se veía. Un valor que sirva (4 GB o
más con 2 núcleos) ya pasa del límite del contenedor, así que no protege nada: lo que acota a los trabajadores es el
límite de `spark-worker`. Más en el [ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md).

Los tres servicios de Spark suman 6,75 GB de límites. Medido con Bronze y Silver en marcha a 50 eventos por segundo
(`docker stats --no-stream`, en la ráfaga y fuera de ella); con el perfil `core` y el `producer`, todo junto ocupó unos
5,2 GiB (unos 3,8 GiB solo con Bronze).

El driver es de solo lectura salvo `/tmp`, que es un volumen con nombre (`streaming-tmp`) y no un `tmpfs`: ahí van el
latido, los directorios locales del driver y, solo con un master `local[*]`, el estado de RocksDB, y un `tmpfs`
contaría contra el límite de memoria. Con el clúster de compose, el estado de RocksDB de las queries con estado vive en
los ejecutores (el `/tmp` del worker) y se reconstruye desde el checkpoint si el worker se recrea. El volumen sobrevive a los reinicios y acumula algún directorio temporal de Spark de arranques anteriores;
`make down-volumes` lo vacía. El worker no es de solo lectura: escribe los directorios de cada aplicación en
`/opt/spark/work` (volumen `spark-work`).

## Inspeccionar el lakehouse

`streamhouse lakehouse show` (o `make lakehouse-show`) lista desde el host cada tabla conocida con sus filas, su
versión y su protocolo, leyendo con DuckDB (`--json` para una salida legible por máquina). Necesita `make up` y el
`.env` (endpoint S3 del host y `STREAMHOUSE_STREAMING_CONTROL_TOKEN`); la primera vez DuckDB descarga sus extensiones
`delta` y `httpfs`. Son ocho tablas, Bronze, las seis de Silver y la cuarentena (cifras de una sesión local):

```text
name                         rows    version  protocol  uri
bronze_events                230065  334      1/2       s3a://lakehouse/bronze/events
silver_meter_values          169739  22       1/2       s3a://lakehouse/silver/meter_values
silver_status_notifications  3557    23       1/2       s3a://lakehouse/silver/status_notifications
silver_heartbeats            48274   23       1/2       s3a://lakehouse/silver/heartbeats
silver_session_started       831     22       1/2       s3a://lakehouse/silver/session_started
silver_session_ended         968     23       1/2       s3a://lakehouse/silver/session_ended
silver_payment_receipts      855     22       1/2       s3a://lakehouse/silver/payment_receipts
silver_quarantine            1036    21       1/2       s3a://lakehouse/silver/quarantine
```

Bronze tiene más filas que Silver y la cuarentena juntas: los duplicados y los tardíos se quedan en Bronze, y Silver va
uno o dos lotes por detrás.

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

Comprobado en local con el productor en marcha: tras `docker compose restart streaming` a mitad de un lote de Silver
(y dos recreaciones más del servicio), Bronze siguió en su lote 269 y Silver repitió el 15 desde su checkpoint, con las
mismas 2 408 filas; al final, en las ocho tablas `count(*)` coincidía con el recuento distinto (229 454 en Bronze,
169 739 en `silver_meter_values`, 1 036 en la cuarentena, por coordenadas), y `ev.dlq` tenía los mismos 1 036
registros que la cuarentena. Repetido con los valores por defecto, otro reinicio a mitad de lote: Silver repitió el
lote interrumpido (2 520 filas) y al final `count(*)` volvió a coincidir con el recuento distinto en las ocho tablas
(248 562 en Bronze, 177 836 en `silver_meter_values`, 1 087 en la cuarentena y los mismos 1 087 en `ev.dlq`).
