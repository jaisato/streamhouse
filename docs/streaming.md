# Streaming: de Kafka a Bronze

Cómo funciona el job de Spark Structured Streaming que lleva los eventos de Kafka al lakehouse Delta, cómo se levanta
en local y cómo se inspecciona lo que escribe. Las decisiones y sus motivos están en el
[ADR-0005](adr/0005-un-solo-escritor-delta-y-driver-unico.md); la plataforma local, en [local-dev.md](local-dev.md).

## Arquitectura

```text
producer ──► Kafka (5 topics) ──► streaming (driver) ──► s3a://lakehouse/bronze/events   (Delta)
                                       │   ▲                s3a://lakehouse/_checkpoints/bronze
                                       ▼   │
                         spark-master ◄── spark-worker (ejecutor: 2 núcleos, 2 GB)
```

- **Un solo driver** (`streamhouse streaming run`, servicio `streaming`) arranca una sesión de Spark y, en ella, todas
  las queries de streaming de la lista `--queries` (hoy solo `bronze`; Silver y las agregaciones se suman en las
  siguientes fases). Cada query corre en su propio *pool* del planificador `FAIR` con el nombre de la query, para que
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

Cada query guarda sus offsets de Kafka y su estado en `s3a://lakehouse/_checkpoints/<query>` (bucket y prefijo:
`STREAMHOUSE_STREAMING_BUCKET` y `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX`). Al arrancar, la query sigue en el offset
siguiente al último lote confirmado; la primera vez lee desde el principio de cada topic (`earliest`).

`docker compose stop streaming` envía SIGTERM: el driver detiene cada query y sale con 0
(medido: 5 s, dentro de los 60 s de `stop_grace_period`). El micro-lote que estaba en curso se interrumpe; al volver a
arrancar se repite desde el checkpoint, y el sink de Delta reconoce el número de lote, así que no deja filas repetidas
(comprobado: tras parar a mitad de un lote y arrancar de nuevo, `count(*)` y `count(DISTINCT (topic, partition,
offset))` coinciden). Si una query falla, el driver sale con 1 y compose lo reinicia (`restart: unless-stopped`); si el
fallo y la parada llegan a la vez, también sale con 1.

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

## Levantarlo en local

```bash
COMPOSE_PROFILES=core,streaming make up    # primera vez: construye las imágenes (unos 2 minutos la de Spark)
make ps                                    # spark-master, spark-worker, producer y streaming en healthy
make streaming-logs                        # o make logs SERVICE=streaming
```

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
| `STREAMHOUSE_STREAMING_EXECUTOR_MEMORY`, `_EXECUTOR_PYSPARK_MEMORY`, `_EXECUTOR_CORES`, `_CORES_MAX` | por defecto `1500m`, `512m`, `2`, `2` | Tamaño de los ejecutores (heap de la JVM y trabajadores Python) (solo con un master `spark://`) |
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
uno por query (`bronze`), y la columna *Pool Name* de cada etapa dice a qué query pertenece.

## Salud: el latido

Cada 10 s el driver escribe la hora en `/tmp/heartbeat`, pero solo si **cada** query activa ha emitido progreso en los
últimos `3 × STREAMHOUSE_STREAMING_TRIGGER_SECONDS` (15 s por defecto). Un lote vacío también cuenta como progreso, así
que un Kafka sin mensajes nuevos es sano: Spark emite un evento de inactividad cada
`spark.sql.streaming.noDataProgressEventInterval` (10 s por defecto), y la sesión lo fija en `TRIGGER_SECONDS × 1000` ms
para que siga el ritmo del trigger y la ventana de `3 ×` no dé por atascada una query ociosa con triggers de 1 a 3 s; una query atascada o caída deja el fichero sin tocar (y el log avisa con
`heartbeat_withheld`). El healthcheck exige que el latido tenga menos de 60 s, cada 15 s, con tres fallos seguidos para
dar el servicio por `unhealthy` y un `start_period` de 120 s (arranque de la JVM, registro en el master y primer
latido). `/tmp` es un volumen que sobrevive a los reinicios, así que el driver borra el latido anterior antes de
arrancar: tras un reinicio el servicio no vuelve a `healthy` hasta el primer latido de la ejecución nueva. `make up`
espera a que `streaming` esté `healthy`.

## Memoria

| Servicio | Límite | Medido en marcha | Qué hay dentro |
|---|---|---|---|
| `spark-master` | 768 MB | ~290 MiB | El demonio del master (heap de 512 MB, `SPARK_DAEMON_MEMORY`) |
| `spark-worker` | 3,5 GB | ~1,4 GiB (antes de la decodificación) | El demonio (512 MB), un ejecutor de 1 500 MB de heap con su memoria fuera del heap y 512 MB para los trabajadores Python de `mapInArrow` (`STREAMHOUSE_STREAMING_EXECUTOR_PYSPARK_MEMORY`) |
| `streaming` | 2,5 GB | ~1 GiB | El driver (heap de 1 500 MB, `STREAMHOUSE_STREAMING_DRIVER_MEMORY`) y el proceso Python |

Los tres servicios de Spark suman 6,75 GB de límites. Con el perfil `core` y el `producer`, todo junto ocupó unos
3,8 GiB en marcha a 50 eventos por segundo.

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
`delta` y `httpfs`.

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

Las dos cifras de la primera consulta tienen que coincidir: si no, hay registros de Kafka repetidos en Bronze.
