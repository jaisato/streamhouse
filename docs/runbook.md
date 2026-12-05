# Runbook

El punto de entrada del operador del streaming (fase 2): cómo se arranca y se para, cómo se sabe que está sano, qué
hacer cuando cae cada pieza, los tardíos y el backfill, los reinicios, el mantenimiento y las pruebas de caos y de
rendimiento. Qué garantiza el pipeline y qué no, en [Garantías y límites](streaming.md#garantías-y-límites); cómo
funciona por dentro, en [streaming.md](streaming.md); la plataforma local, en [local-dev.md](local-dev.md).

## Arrancar y parar

```bash
COMPOSE_PROFILES=core,streaming make up    # infraestructura, productor, Spark y driver; espera a que estén healthy
make ps                                    # estado de cada servicio, también de los parados
docker compose stop streaming              # para el driver (SIGTERM): detiene cada query y sale con 0
COMPOSE_PROFILES=core,streaming docker compose up -d streaming    # lo vuelve a arrancar
make down                                  # para todo y conserva los datos
make down-volumes                          # para todo y lo borra: Kafka, el almacén y Postgres vuelven vacíos
```

- **Parada limpia.** `docker compose stop streaming` sale con 0 (medido: 5 s, dentro de los 60 s de
  `stop_grace_period`). El micro-lote en curso se interrumpe y, al volver a arrancar, se repite desde el checkpoint sin
  dejar filas repetidas ([Checkpoints y reinicios](streaming.md#checkpoints-y-reinicios)).
- **Lo que paras tú se queda parado.** `restart: unless-stopped` solo levanta lo que muere solo; lo que paras con
  `docker stop`, `docker kill` o `docker compose stop` espera a que lo arranques.
- **Un solo driver.** No escales el servicio `streaming` ni arranques otro driver contra el mismo bucket: cada tabla
  Delta tiene un único escritor ([Un único escritor por tabla](streaming.md#un-único-escritor-por-tabla)).
- **El token.** El perfil `streaming` no arranca sin `STREAMHOUSE_STREAMING_CONTROL_TOKEN` en `.env` (`make env` la
  genera; en un `.env` anterior, `openssl rand -hex 24`).

## Salud

| Señal | Comando | Qué dice |
|---|---|---|
| Healthcheck de compose | `make ps` | `healthy` si el latido (`/tmp/heartbeat`) tiene menos de 60 s; el driver solo lo escribe si cada query progresó dentro de su ventana monótona |
| `GET /health` | `make streaming-health` | 200 si las cinco queries han arrancado y progresan, y 503 con la que falla si no; también edad monótona, estado de operadores, retraso por topic, montón JVM del driver, mantenimiento en curso y `last_by_op`. La CLI sale con 1 si no es 200 |
| `GET /metrics` (driver) | `make streaming-metrics` | Las 17 familias Prometheus del driver (200 incluso si `/health` da 503), sin pasar el token en `argv` ([observability.md](observability.md#catálogo-de-métricas-del-driver)) |
| `GET /metrics` (API) | `curl -sS -H @- http://127.0.0.1:8000/metrics <<< "Authorization: Bearer $STREAMHOUSE_API_METRICS_TOKEN"` | Peticiones, errores, rechazos 401, latencias y cerrojo de auditoría, `DuckPool`, Arrow, cola de exportaciones, ancla y memoria RSS del proceso ([observability.md](observability.md#catálogo-de-métricas-de-la-api)) |
| Logs JSON | `make streaming-logs` / `docker compose logs --no-log-prefix <servicio>` | Una línea JSON con `timestamp`, `level`, `service`, `logger` y `event` en todos los procesos propios; `query_progress` por micro-lote con datos, `heartbeat_withheld` si una query no progresa y `query_terminated` si ha fallado |
| Las tablas | `make lakehouse-show` | Las once tablas con sus filas, su versión y su protocolo |
| El cuadro de mando | <http://localhost:8501/salud> (perfil `serving`) | El plano de control, el retraso de Kafka por topic, el montón del driver, el resumen de la API y las alertas activas (refresco automático cada 10 s), más la antigüedad de Gold ([dashboard.md](dashboard.md)) |

Un `heartbeat_withheld` suelto durante el primer lote tras arrancar, una ráfaga del productor, un `OPTIMIZE` o una
compactación horaria es normal y no tumba el healthcheck ([Salud: el latido](streaming.md#salud-el-latido)). En el día
simulado se midieron como mucho 7 latidos retenidos seguidos durante una pasada (~60 s), por debajo de los 2 minutos
entre reintentos de `check_health` en el DAG `streaming_health` (también en la ejecución de las `02:30` que coincide
con `lakehouse_maintenance_daily`). Cómo saber si Silver va al día, en
[Lo que tienes que saber como operador](streaming.md#lo-que-tienes-que-saber-como-operador).

### Alertas y cómo silenciar el webhook

Tanto el DAG `streaming_health` (cada 15 minutos) como la página Salud evalúan las mismas reglas
([observability.md](observability.md#reglas-de-alerta)). Qué mirar cuando salta cada una:

| Alerta | Gravedad | Qué mirar |
|---|---|---|
| `driver_unreachable` | `critical` | `make ps` sobre `streaming` y `docker compose logs --no-log-prefix streaming`. Si está reiniciándose, busca `StartupError` o `query_terminated` ([Muere el driver](#muere-el-driver-de-streaming)). Verifica también `STREAMHOUSE_STREAMING_CONTROL_TOKEN` / `_READ_TOKEN`. |
| `query_unhealthy` | `critical` | `make streaming-health` para ver qué query está fuera de ventana y si `maintenance` indica una pasada en curso (`durante <op>`). Si corre `compact`, `optimize` o `vacuum`, espera a que termine; si la query está `active: false` o parada sin mantenimiento, revisa `query_terminated` en `streaming` y errores de ejecutores en `/opt/spark/work/app-*/*/stderr` de `spark-worker`. |
| `kafka_lag_high` | `warning` | `make streaming-metrics` (`streamhouse_kafka_offsets_behind{topic}`) y la duración de lote de `bronze` y `silver`. Comprueba si hubo una ráfaga o parada previa y si el retraso baja entre lotes; si no baja, revisa CPU/memoria de `spark-worker` y latencia de `objectstore`. |
| `ingest_idle` | `warning` | `bronze` lleva más de `STREAMHOUSE_ALERTS_MAX_IDLE_S` (30 min por defecto) sin lotes con filas; si desde que arrancó la query no ha llegado ninguno, cuenta desde ese arranque, así que también salta un driver recién levantado al que nunca llega nada: mira `make ps` y `docker compose logs --no-log-prefix producer kafka`. En un entorno sin tráfico esperado, pon `STREAMHOUSE_ALERTS_MAX_IDLE_S=0` para apagar esta regla. |
| `maintenance_failed` | `warning` | `make streaming-health` enseña en `maintenance.last_by_op.<op>.error` la clase y la primera línea del fallo (la alerta nunca expone ese texto). Revisa el intento fallido del DAG correspondiente en Airflow y relanza la operación (`make <op>`) cuando la causa esté resuelta: la alerta se limpia en cuanto `<op>` termina bien. |
| `disk_high` | `warning`; `critical` por encima del 85 % | El sistema de ficheros de los volúmenes de Docker pasa de `STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT` (75 % por defecto; con un umbral por encima de 85, la alerta es crítica por encima del 85 % y su resumen cita ese nivel). Por encima del 85 %, `deploy.sh` y `backup.sh` se niegan a correr: haz sitio antes de la copia de las `04:50 UTC`. Mira `df -h /` y `du -xh --max-depth=2 /var/lib/docker /var/backups/streamhouse`; se pueden borrar las imágenes que no son de `.deployed-tag` ni de `.previous-tag` (`docker image ls`, `docker image rm`), y los DAG que podan los datos (`lakehouse_maintenance_daily`, `lakehouse_vacuum_weekly` y `portability_sweep`) no deberían estar en rojo ni pausados ([Disco lleno](#disco-lleno-umbral-del-85-)). En local la regla mira tu propio disco: `STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT=0` la apaga. |
| `backup_stale` | `warning` | Solo en producción: la última copia nocturna completada tiene más de `STREAMHOUSE_ALERTS_MAX_BACKUP_AGE_S` (26 h por defecto) o el driver no puede leer cuándo fue. Mira por qué no terminó con `ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> 'journalctl -u streamhouse-backup.service -n 100'` (salida `5`: disco; `6`: cerrojo ocupado) y, resuelta la causa, relánzala a mano: `ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> /opt/streamhouse/current/deploy/scripts/backup.sh` ([Copia nocturna y restauración](#copia-nocturna-y-restauración)). La alerta se va en cuanto una copia termina bien. |
| `api_not_ready` | `critical` | `curl -i http://127.0.0.1:8000/ready` y `docker compose logs --no-log-prefix api postgres objectstore`. Si el stack acaba de arrancar sin sesiones aún, `lakehouse: no Delta table` desaparece tras el primer minuto de `streaming`; si falla `postgres`, comprueba `make api-migrate`. |
| `api_metrics_unreadable` | `warning` | Comprueba que `STREAMHOUSE_API_METRICS_TOKEN` coincide en `api`, `dashboard` y `airflow-scheduler` (`docker compose up -d api dashboard airflow-scheduler` tras editar `.env`) y que `api` responde en `/health`. |
| `export_queue_stalled` | `warning` | Con `cause=worker`, el hilo `ExportWorker` murió: revisa `export_worker_*` en `docker compose logs --no-log-prefix api` y reinicia `api`. Con `cause=wait`, hay trabajos `pending` de más de 30 min: comprueba si `objectstore` responde (`export_store_unavailable` en el log) o drena a mano con `make export-run` ([api.md](api.md#las-exportaciones)). |
| `sweep_stale` | `warning` | El ancla de auditoría tiene más de `STREAMHOUSE_ALERTS_MAX_ANCHOR_AGE_S` (2 h por defecto): mira en Airflow si `portability_sweep` está en pausa, esperando hueco en `docker_tasks` detrás de `dbt`/`GX`, o en rojo ([api.md](api.md#el-barrido-no-escribe-el-ancla)). A mano, `make api-sweep`. |
| `audit_anchor_unreadable` | `critical` | La API no pudo leer o validar el objeto de ancla más reciente en `s3://quality/audit/anchors/`: comprueba `objectstore` y ejecuta `make api-audit-verify` ([api.md](api.md#la-verificación-no-consulta-el-ancla)). |

**Cómo silenciar el webhook sin apagar la vigilancia.** Deja `STREAMHOUSE_ALERTS_WEBHOOK_URL=` vacía en `.env` (o
quítala) y recrea el scheduler para que tome el entorno nuevo:

```bash
COMPOSE_PROFILES=core,streaming,orchestration docker compose up -d airflow-scheduler
```

Con la URL vacía, `streaming_health` y la página Salud siguen evaluando todas las reglas y `notify_if_unhealthy` sigue
dejando constancia en `alerts_evaluated`, pero no sale ninguna petición HTTP externa.

## Recuperación

Todos los servicios de larga duración de compose llevan `restart: unless-stopped` y un healthcheck. Si un proceso muere
(un `OOMKilled`, un fallo de la JVM, un `SIGKILL`), Docker lo vuelve a arrancar solo. Las cifras de recuperación son
las del guion de caos ([Caos reproducible](#caos-reproducible)), medidas en local a 200 eventos/s.

### Muere el worker de Spark

**Qué pasa.** El driver pierde su ejecutor. Las tareas del micro-lote en curso fallan y Spark las reintenta. El
worker vuelve a arrancar, se registra en el master y el master le da a la aplicación un ejecutor nuevo. El estado de
RocksDB de las queries con estado vivía en el `/tmp` del worker y se reconstruye desde el checkpoint. Ningún lote se
confirma a medias: el que se interrumpió se repite entero.

**Qué ves.** `spark-worker` pasa por `health: starting` y vuelve a `healthy` en unos segundos (medido: 6,0 s). El
driver sigue `healthy`, salvo que el hueco dure más que su ventana de latido. En `make streaming-logs` vuelven las
líneas `query_progress` en cuanto el ejecutor nuevo coge el lote.

**Qué haces.** Nada. Si el worker no vuelve, mira `docker compose logs spark-worker`: casi siempre es memoria (el
límite de 3,5 GB cubre el demonio, el ejecutor y los trabajadores Python). Si una query agota sus reintentos, el driver
sale con 1 y compose lo reinicia: es el caso siguiente.

### Muere el driver de streaming

**Qué pasa.** Mueren las cinco queries y el plano de control. Compose arranca otro driver, que borra el latido viejo,
crea la sesión y arranca cada query tras su último lote confirmado. El micro-lote interrumpido se repite, y nada se
duplica: Bronze usa el número de lote del sink de Delta; Silver y los agregados de ventana, `txnAppId`/`txnVersion` en
sus `append`, y las sesiones, en su `MERGE` ([Exactamente una vez](streaming.md#exactamente-una-vez)). La DLQ es al
menos una vez: un rechazado puede salir dos veces en `ev.dlq`, pero nunca dos veces en la cuarentena.

**Qué ves.** `streaming` pasa por `health: starting` hasta el primer latido de la nueva ejecución (medido: 41,9 s
desde el `SIGKILL` hasta `healthy`). Mientras tanto, `make streaming-health` no llega al plano de control. Kafka y
Bronze absorben lo que se produce en ese rato, y el driver lo lee al volver.

**Qué haces.** Nada, salvo que entre en bucle. Si sale con 1 una y otra vez, busca el primer `query_terminated` en
`make streaming-logs`. Si habla de offsets perdidos, es el caso de la retención (más abajo).

### Muere el broker de Kafka

**Qué pasa.** Kafka vuelve a arrancar sobre su volumen y recupera sus logs. El productor no pierde nada: guarda lo
que no se confirma y lo reintenta (`acks=all`, idempotente, con un `delivery.timeout.ms` de 10 minutos). La query
`bronze` del driver reintenta la conexión y sigue en sus offsets.

**Qué ves.** `kafka` vuelve a `healthy` en unos 25 s (medido: 24,0 s). El latido del productor envejece mientras no
se confirma nada, y su healthcheck puede pasar a `unhealthy` si el broker tarda más de un minuto. El driver puede
seguir `healthy`: un lote vacío también cuenta como progreso.

**Qué haces.** Nada si vuelve antes de 10 minutos. Si tarda más, el productor da por fallidos los registros que no
pudo entregar: salen en su resumen (`failed`) y en el manifiesto como no entregados, así que el reconciliador no los
espera. Un broker que no arranca suele ser disco lleno o un volumen dañado: mira `docker compose logs kafka`.

### Se cae el almacén S3

Verificado y medido con `make chaos-store` (`scripts/chaos.py --scenario store`, 8 min a 200 ev/s en el proyecto aislado
`streamhouse-chaos-store`, deteniendo `objectstore` durante `60 s` en el segundo `199,4`):

- **Cifras medidas**: `92 502` eventos producidos y `92 502` entregados sin fallos (`exit_code: 0`), `objectstore`
  vuelve a `healthy` en **`46,5 s`** tras arrancarlo de nuevo, `streaming` se reinicia **1 vez** (`driver_restarts = 1`)
  y recupera sus cinco queries desde sus checkpoints, y tras el drenaje y `backfill --hours 1` la reconciliación
  estricta termina en **`ok: true`** con **`0` perdidos, `0` duplicados y `0` pendientes tardíos** (`23 069` eventos
  emitidos durante la ventana sin almacén absorbidos por Kafka y por los reintentos del manifiesto).

**Qué pasa.** Sin almacén no hay commits de Delta ni checkpoints. Agotados los reintentos de S3A, el lote que no puede
escribir falla, y con él la query y el driver, que sale con 1; compose lo reinicia. Al arrancar, el driver comprueba las
tablas: mientras el almacén no responde registra `startup_retry` con `dependency="S3"` (seis intentos, con esperas de 5
a 60 s) y después sale con `StartupError: S3 is not available after 6 attempts`, y compose vuelve a empezar. Kafka
guarda mientras tanto lo que se produce, y el productor sostiene en memoria la parte en curso del manifiesto combinando
`AwsStandardS3RetryStrategy(max_attempts=10)` en el cliente S3 con tres reintentos adicionales por parte en
`ManifestWriter` (`5`, `15` y `30` s, aviso `manifest_part_retry` ante `OSError`).

**Qué ves.** `objectstore` parado o `unhealthy`, `streaming` reiniciándose sin llegar a `healthy`, y `make smoke` y
`make lakehouse-show` fallando contra el almacén; el productor sigue entregando a Kafka sin caerse mientras el corte no
agote ambas capas de reintentos.

**Qué haces.** Arregla el almacén (`docker compose logs objectstore`; casi siempre es disco). En cuanto responde, el
siguiente arranque del driver sigue cada query tras su último lote confirmado y repite el interrumpido sin duplicar. Si
el corte supera varios minutos y agota también los reintentos de `ManifestWriter`, el productor sale con error y compose
lo reinicia (`docker compose logs producer`). Si duró más que la retención del topic más corto, es el caso siguiente.

### El driver estuvo parado más que la retención del topic

Esto no se reproduce en minutos: hace falta que el driver pase parado más tiempo que la retención del topic más corto
(2 días `ev.telemetry.heartbeat`; 7 la telemetría y 30 las transacciones). Lo provoca un driver apagado durante unas
vacaciones, o un stack que se queda sin arrancar tras un fallo.

**Qué pasa.** La fuente de Kafka usa `failOnDataLoss=true` (`STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS`). El checkpoint
de `bronze` apunta a offsets que Kafka ya borró, y la query se para en vez de saltarse el hueco en silencio.

**Qué ves.** La query `bronze` termina nada más arrancar con un error de Kafka que habla de datos perdidos (offsets que
ya no están disponibles), el driver sale con 1 y compose lo reinicia en bucle. `streaming` no llega nunca a `healthy`.

**Qué haces.**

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

   Con `false` para siempre, una caída larga futura perdería datos sin que nadie se enterase.
3. Anota la ventana (cuándo se paró y cuándo volvió). Lo que la retención borró no está en Bronze ni se puede
   recuperar de Kafka: hay un hueco de offsets por `(topic, partition)`.
4. Lanza `make backfill HOURS=<horas desde la parada>` (720 como mucho) para meter en Silver los tardíos que sí
   llegaron a Bronze.
5. Si guardas el manifiesto del productor de esa ventana, `streamhouse lakehouse reconcile --run-id <id>` contará como
   perdidos los eventos borrados. Es correcto: la ventana anotada es lo que explica ese fallo.
   El reconciliador acota la cuarentena a la ejecución: con `--producer-id` (por defecto, el del simulador) cuenta
   solo las filas de ese productor cuyo `kafka_timestamp`, la hora de emisión que pone el productor (también en un
   backfill), cae entre la primera y la última emisión del manifiesto, así que sirve contra el stack vivo aunque haya
   habido otras ejecuciones. Su límite: dos ejecuciones del mismo productor cuyas emisiones se solapan en el tiempo se
   cuentan las filas una a otra.
   El reconciliador corre donde haya DuckDB; en las tres imágenes propias (`app`, `spark` y `airflow`) las extensiones
   `delta` y `httpfs` van preinstaladas en `/opt/duckdb/extensions` (`DUCKDB_EXTENSION_DIRECTORY`), por lo que en un
   contenedor puntual de la imagen de Spark solo necesita `-e HOME=/tmp` y acceso a la red interna del proyecto (sin
   salida a Internet).

Si el checkpoint está dañado, o quieres empezar de cero tras el hueco, reinicia los checkpoints
([Reinicios](#reinicios)).

## Tardíos y backfill

Silver descarta lo que llega más tarde que su marca de agua (1 hora); queda en Bronze, que guarda 30 días. El backfill
lo inserta en Silver de forma idempotente, solo por debajo de la marca de agua de Silver, así que una segunda
ejecución inserta 0 ([El backfill](streaming.md#el-backfill)):

```bash
make backfill HOURS=2    # lo que Bronze ingirió en las últimas 2 horas; HOURS de 1 a 720
```

Su caché va al `/tmp` de `spark-worker`, la capa de escritura del contenedor, en el disco del anfitrión que comparten
Kafka, el almacén y Postgres: unos 350 bytes por registro de la ventana, unos 126 MB el horario (2 horas a 50 ev/s) y
del orden de 45 GB con `HOURS=720` a ese ritmo (una estimación). Antes de un backfill largo a mano, mira el disco libre
del anfitrión ([El backfill](streaming.md#el-backfill), «El disco»).

| En la respuesta | Qué significa | Qué haces |
|---|---|---|
| `inserted_by_type`, `quarantined` | Lo insertado por tabla y los rechazados añadidos a la cuarentena (no a `ev.dlq`) | Nada |
| `note` | Silver aún no ha confirmado un lote, o sigue leyendo la instantánea inicial de Bronze | Repetirlo más tarde |
| `skipped_by_txn` no vacío | Delta no añadió filas porque su `txnVersion` no superaba la última: un reloj atrasado entre dos arranques (también el error `backfill_skipped_by_txn`) | Revisar el reloj y repetirlo |
| 500 `BackfillPositionError` | Silver va por detrás más que el log de Bronze o que el `VACUUM` de 7 días | Reiniciar Silver ([Reinicios](#reinicios)) |
| 500 con `Py4JJavaError: org.apache.spark.SparkException: Job aborted due to stage failure`, que acaba con el fallo del último intento de la tarea (el `OutOfMemoryError` o una secuela de la muerte del ejecutor, como `RejectedExecutionException`), y en el log del driver `Lost task` con `OutOfMemoryError: Java heap space` y `Lost executor` con el código 52 | El ejecutor se quedó sin heap. El backfill cachea en el disco local, no en el heap: su lectura pide lo que lee cada tarea a la vez (un grupo de filas de Bronze, de hasta 128 MiB en los ficheros compactados), y lo que más aprieta son sus escrituras en Silver (insertar 5,6 millones de registros en una Silver vacía con 768 MB de heap costó 158 GC completos). Un OOM puede salir, por tanto, en una escritura (`oNNN.save`) y no solo en un `count` ([La memoria](streaming.md#el-backfill)) | Mirar qué más ocupaba el ejecutor (las queries de streaming), repetirlo y, si vuelve a morir, darle más heap (`STREAMHOUSE_STREAMING_EXECUTOR_MEMORY`, con el límite de `spark-worker`) |
| 500 con `Py4JJavaError: org.apache.spark.SparkException: Job aborted due to stage failure`, y en el log del driver `Lost task` con `No space left on device` | En el disco local del ejecutor (el `/tmp` de `spark-worker`, en el disco del anfitrión) no cabe la caché del backfill: unos 350 bytes por registro de la ventana (1,9 GB para 5,7 millones). El 500 trae el fallo del último intento de la tarea, que puede ser ese u otro | Hacerle sitio o repetirlo con menos `HOURS`. Recrear `spark-worker` vacía su `/tmp`, también los bloques que deja un ejecutor matado con `SIGKILL` o un contenedor que Docker reinicia a medias: un reinicio conserva la capa de escritura ([El disco](streaming.md#el-backfill)). El estado de RocksDB se reconstruye desde el checkpoint |
| 409 `busy` | Otra operación del plano de control en curso | Repetirlo cuando acabe. Si lo que corre es un `backfill` que no acaba: [Un backfill que no termina](#un-backfill-que-no-termina) |

Lo que el backfill mete en Silver no llega a `cp_metrics_1m` ni a `site_power_15m` (su marca de agua ya pasó), ni por
tanto a `fact_meter_reading_1min` de Gold, que lee `cp_metrics_1m` ([data-model.md](data-model.md#límites)).
`charging_sessions` sí lo funde, y Gold lo recoge en la siguiente reconstrucción.

### Un backfill que no termina

**Qué pasa.** Se vio una vez en las 30 ejecuciones de la reproducción local del arreglo de la memoria, con la caché en
disco y en lotes de 1 000 como ahora, y no se repitió: la tarea, que escribía la caché en el disco, esperaba el
siguiente lote Arrow del trabajador de Python, y el trabajador esperaba su entrada. Sin `OutOfMemoryError`, sin GC
completos y sin perder el ejecutor. Si pasa en el stack, el hilo de la petición se queda en el driver con el candado de
las operaciones tomado hasta que se reinicia el driver.

**Qué ves.**

- `make streaming-health` sigue en 200 si las queries están sanas, con `maintenance.running` en `"backfill"`, sin hora
  de inicio: la da la línea `maintenance_started` del driver.
- Cualquier otra operación responde 409 `busy` con `"running": "backfill"`. En Airflow, `backfill_late_events` agota
  su plazo HTTP (25 minutos) y sus cuatro reintentos, cada 10 minutos, reciben 409; también las tareas de `compact`,
  `optimize`, `vacuum` y `retention`.
- En el log del driver (`make streaming-logs`), desde la línea `maintenance_started` del backfill no llega nada más
  suyo: ni `backfill_appended`, ni `maintenance_finished` o `maintenance_failed`, ni un `Lost task` o un
  `OutOfMemoryError` de Spark.

**Qué haces.** Si `maintenance.running` dice `backfill` durante más que su plazo (30 minutos el horario, el
`execution_timeout` de su tarea; uno a mano, la hora que espera la CLI) y todo lo demás responde 409, reinicia el
driver: `docker compose restart streaming`. El backfill es idempotente y la siguiente pasada horaria lo repite; al
terminar la aplicación de Spark, el reinicio libera también su caché en el disco de `spark-worker`.

## Reinicios

Siempre con el driver parado y vaciando a la vez lo que el checkpoint alimentaba. **Nunca borres un checkpoint en su
sitio**: con el mismo `txnAppId` y los lotes desde 0, Delta se saltaría en silencio cada escritura hasta superar el
último lote confirmado.

| Qué | Cuándo | Procedimiento |
|---|---|---|
| Un agregado | Una tabla de agregados mal calculada; `cp_metrics_1m` arrastra a `site_power_15m` | [Reiniciar los agregados](streaming.md#reiniciar-los-agregados) |
| Solo Silver | Reprocesar Bronze con reglas nuevas, un cambio de esquema de Silver o un `BackfillPositionError` | [Reiniciar solo Silver](streaming.md#idempotencia-y-reinicio-del-checkpoint) |
| Todo | Un checkpoint dañado o empezar de cero; Bronze solo recupera lo que conserva la retención de Kafka | [Reiniciar todo](streaming.md#idempotencia-y-reinicio-del-checkpoint) |

En local, `make down-volumes` es lo más sencillo: lo borra todo, Kafka incluido.

## Mantenimiento

Con el perfil `orchestration` y los DAG despausados lo programa Airflow, que llama al plano de control dentro de la
red de compose (`http://streaming:8090`, con el token en el entorno del scheduler) y usa `GET /health` como sensor
antes de lanzar nada ([Cadencia y Airflow](streaming.md#cadencia-y-airflow), [orchestration.md](orchestration.md)).
Sin el perfil, o con los DAG en pausa (como nacen en local), se lanza a mano:

| Cada | A mano | En Airflow |
|---|---|---|
| hora | `make backfill HOURS=2` | `streaming_backfill` (`POST /backfill?hours=2`, a las :10) |
| hora | `make compact` | `lakehouse_compaction_hourly` (`POST /maintenance/compact`, a las :40) |
| día | `make retention` y después `make optimize` | `lakehouse_maintenance_daily` (02:30 UTC) |
| semana | `make vacuum` | `lakehouse_vacuum_weekly` (domingo, 03:30 UTC) |

Un objetivo de `make` lanzado mientras corre una tarea de Airflow, o al revés, recibe 409: la tarea de Airflow lo
reintenta a los 10 minutos; el objetivo de `make` sale con 1 y hay que repetirlo.

- **Una operación a la vez.** Una segunda responde 409 `busy` al momento: es «reintenta más tarde». Un 5xx o un 503
  son un fallo. Las operaciones son síncronas: la CLI espera hasta una hora.
- **Primero la retención** y después el `OPTIMIZE`, para no compactar particiones que se van a borrar.
- **El `OPTIMIZE`, una vez al día como mucho.** El `OPTIMIZE` solo compacta `charging_sessions` antes de hoy; si aun
  así se cruza con su `MERGE`, los avisos `merge_conflict_retry` son normales ([OPTIMIZE](streaming.md#optimize)).
- **El `VACUUM` acota el viaje en el tiempo a 7 días** y es la operación más lenta ([VACUUM](streaming.md#vacuum)).
- Sin la compactación horaria ni el `OPTIMIZE`, Bronze acumula unos 5 ficheros por lote en local
  ([Ficheros pequeños y compactación](streaming.md#ficheros-pequeños-y-compactación)).

**La compactación horaria** junta cada hora los ficheros pequeños de las particiones de ayer y de hoy
([Compactación horaria](streaming.md#compactación-horaria)). Su resultado, por tabla y con la duración de cada una
(`duration_ms`), está en la respuesta (el XCom de la tarea en Airflow) y en `maintenance.last_by_op.compact` de
`make streaming-health` hasta la pasada siguiente, con las tablas saltadas en `tables_skipped`; las líneas del driver,
en `make streaming-logs`:

| Si ves | Qué significa | Qué haces |
|---|---|---|
| `{"skipped": "missing"}` | La tabla aún no existe: el driver corre sin la query que la escribe | Nada |
| `{"skipped": "<clase>"}` | La tabla perdió un conflicto de commit dos veces seguidas (con 1 s entre ellas); el driver registra `maintenance_conflict_retry` y `maintenance_table_skipped` con la tabla y la clase. Ni el `MERGE` de sesiones, que se excluye con la compactación por un candado, ni los `append` de las demás tablas chocan con ella, así que no se espera | Mirar qué más escribía en la tabla en ese momento. La pasada siguiente la vuelve a intentar |
| `merge_conflict_retry` mientras corre una pasada | No debería pasar: algo que no es la compactación reescribió `charging_sessions` (la compactación nunca se cruza con el `MERGE`) | Lo mismo que arriba |
| `merge_waited_for_compaction` | Un lote de sesiones esperó al candado un segundo o más (`waited_ms`) mientras se compactaba su tabla | Nada, si son segundos. Una espera que se acerque a la ventana de salud de la query (15 s como mínimo: tres disparadores) puede dejar `/health` en 503 un momento |

**Si una pasada tarda** (su `duration_ms`: en la respuesta, en `maintenance.last_by_op.compact` y en las líneas
`maintenance_finished` y `control_request` del driver; el de cada tabla, en su resultado):

- Lo medido a 500 ev/s, en un worker de 2 núcleos ([el día simulado](performance.md#lo-que-cuesta-una-pasada)): la
  única pasada limpia con el streaming en marcha tardó 81 s; mientras duró, el lote de Silver pasó a 33 s de mediana y
  el p95 por minuto de extremo a extremo a 84 s, y al minuto siguiente de acabar volvió a su nivel. Otra, que perdió un
  ejecutor por un OOM a los 14 s, tardó 100 s, y la latencia tardó dos minutos en volver.
- Una pasada puede retener el latido del driver: en la de 81 s, 4 `heartbeat_withheld` (como mucho 3 seguidos); en la
  de 100 s, 7 seguidos, con lo que el latido llegó a tener unos 80 s. Con una sonda cada 15 s, una o dos lo vieron
  pasar de 60 s; el healthcheck da el contenedor por `unhealthy` a la tercera sonda fallida seguida.
- Si las pasadas pesan demasiado para el clúster, pausar el DAG `lakehouse_compaction_hourly` deja solo el `OPTIMIZE`
  de cada noche (`lakehouse_maintenance_daily`), como antes de la compactación horaria; y con el escritor de ahora la
  partición del día crece cuatro veces más despacio que entonces: Silver y los agregados escriben un fichero por
  partición y commit, no cuatro.
- Lo normal es que tarde más la primera tras una parada de Airflow o un stack sin él: junta todo lo que se acumuló de
  ayer y de hoy. Las siguientes juntan sobre todo lo escrito en la última hora.
- Mientras corre, cualquier otra operación responde 409 (en Airflow, espera su turno en `control_plane`), y la pasada
  comparte el clúster con las queries en el pool FAIR `maintenance`.
- Si pasa de 25 minutos, el plazo HTTP de la tarea de Airflow, la tarea falla aunque el driver siga y termine la
  pasada; su reintento, 10 minutos después, recibe 409 mientras siga en marcha.

## Caos reproducible

`make chaos` comprueba la recuperación del worker, del driver y del broker de una vez y sin tocar tu stack local; `make
chaos-store` (`--scenario store`) ensaya una caída controlada de `60 s` del almacén S3 (`objectstore`). La ejecución de
referencia de `make chaos` (semilla 42: `0` perdidos y `0` duplicados de `68 220` eventos; en la verificación de cierre
de fase, `69 232` eventos con recuperaciones en `8,3`, `30,7` y `23,4 s` y reconciliación estricta `0/0/0`) está en
[streaming.md](streaming.md#caos); la de `make chaos-store` (semilla 42, 8 min: `92 502` eventos entregados sin fallos,
parada de `60 s` de `objectstore`, `recovery_s = 46,5 s`, `driver_restarts = 1` y reconciliación estricta `0/0/0`), en
[Se cae el almacén S3](#se-cae-el-almacén-s3); y por qué el guion está hecho así, en
[Método de las pruebas](#método-de-las-pruebas).

```bash
make chaos-plan                  # imprime los instantes de cada caída y los comandos, sin ejecutar nada
make chaos                       # unos 12 minutos: imágenes, stack, 6 minutos de caos, drenaje, backfill y reconciliación
make chaos-store                 # unos 10 minutos: para objectstore 60 s, comprueba reintentos y reconcilia
make chaos SEED=7 MINUTES=10     # otra semilla, otra duración
make chaos ENV_FILE=../../.env   # desde un worktree: el .env del clon principal
```

Qué hace `scripts/chaos.py`:

1. **Aísla.** Usa otro proyecto de compose (`-p streamhouse-chaos`), con volúmenes nuevos y solo `compose.yaml`, sin
   `compose.override.yaml`: no publica puertos en el host. La red se llama como el proyecto (un fichero de compose que
   el guion escribe en un directorio temporal y borra al acabar), porque `compose.yaml` la llama `streamhouse`. Lee los
   secretos de `.env` solo a través de compose (`--env-file`). El guion nunca abre ese fichero ni imprime sus valores.
2. **Produce.** Arranca la infraestructura, después el productor como contenedor puntual (`--run-id chaos-<fecha>`,
   200 eventos/s, `--minutes`, con los mismos destinos que compose) y después el driver. El productor usa
   `config/faults-steady.yaml` (`--faults /app/config/faults-steady.yaml`, cambiable con `--faults`): los mismos
   defectos que `config/faults.yaml` pero sin ráfagas. La ráfaga de `config/faults.yaml` va alineada con el reloj:
   cada 10 minutos los dispositivos pasan 270 s sin emitir y después vacían su cola a 10×. Una caída que cae en ese
   hueco encuentra Kafka quieto, y lo que sigue en cola al final de la ejecución se descarta. El caos tiene que tumbar
   piezas con carga sostenida.
3. **Tumba.** En tres instantes fijados por la semilla (hacia el 25 %, el 50 % y el 75 % de la duración) mata
   `spark-worker`, `streaming` y `kafka`, por ese orden. Antes de cada caída espera a que todo esté `healthy`. Cada
   caída es un `SIGKILL` del proceso principal del contenedor desde otro contenedor en el espacio de PID del host.
   `docker kill` no sirve aquí: marca el contenedor como parado a mano y `unless-stopped` no lo levantaría. Justo
   antes de matar vuelve a inspeccionar el contenedor y, si cambió su PID o se reinició entretanto, no mata nada y la
   caída cuenta como fallida. Matar PID del host es una herramienta para la máquina de desarrollo, no para un host
   compartido ni de producción. Después espera, con un límite de 5 minutos, a que Docker lo reinicie y vuelva a estar
   `healthy`.
   Si una caída o su recuperación cae después del final previsto del productor, el evento lleva `late_event` y el
   guion lo avisa (no es un fallo por sí solo: esa caída ya no pilla al productor en marcha).
4. **Comprueba.** El productor tiene que salir con 0 y sin registros fallidos. Después el guion espera a que Bronze y
   Silver se queden quietos: tres lecturas seguidas de `streaming control queries` (cada 15 s) con el mismo último
   lote (una query que no ha hecho ningún lote desde que volvió el driver también cuenta como quieta). Luego lanza
   `streaming control backfill --hours 1` y una reconciliación estricta, sin margen de tardíos:
   `lakehouse reconcile` sin `--late-cutoff`, así que todo evento esperado que no está en Silver cuenta como perdido.
   El `silver_watermark_ms` del backfill solo queda en el informe como dato: con él, en una ejecución de minutos,
   un evento perdido saldría como `pending_late` (un aviso), porque la marca de Silver va una hora por detrás. El
   reconciliador corre en un contenedor puntual de la imagen de Spark, que trae DuckDB, con `HOME=/tmp` y red para
   descargar las extensiones de DuckDB (ver el paso 5 de
   [`failOnDataLoss`](#el-driver-estuvo-parado-más-que-la-retención-del-topic)).
5. **Limpia.** Borra el proyecto y sus volúmenes (`down -v`), salvo con `--keep`.

Sale con 0 si cada servicio volvió, el productor lo entregó todo y la reconciliación estricta es `ok` con
`pending_late` 0, y con 1 si no. Imprime una línea por paso. El informe
`chaos-report.json` tiene siempre las mismas claves:

| Clave | Qué es |
|---|---|
| `run_id`, `seed`, `rate`, `minutes`, `project` | La ejecución |
| `started_at`, `finished_at`, `drained_at` | Inicio del productor, fin del guion y fin del drenaje (UTC) |
| `events` | Una entrada por caída: `service`, `status` (`recovered`, `failed` o, si una caída anterior falló, `not_executed`), `planned_s` y `killed_s` (segundos desde el inicio del productor), `killed_at`, `healthy_at`, `recovery_s` y `late_event` |
| `producer` | Código de salida, resumen JSON del productor (`produced`, `delivered`, `failed`, `by_fault`) y su log (`chaos-report.producer.log`, con su salida estándar y de errores) |
| `backfill` | La respuesta del plano de control; su `silver_watermark_ms` es solo informativo |
| `reconciliation` | El JSON de `lakehouse reconcile`, sin `--late-cutoff` |
| `memory_peaks_mib` | El pico de memoria de cada servicio, muestreado cada 20 s con `docker stats` |
| `failures` | Lo que impidió terminar: un servicio que no volvió, un productor que no lo entregó todo, un drenaje que no acabó o un backfill que falló |
| `ok` | Todo volvió, nada falló y la reconciliación es `ok` con `pending_late` 0 |

Si la reconciliación falla, el informe lista los `event_id` perdidos o duplicados y, por tipo de
evento, cuántos esperaba y cuántos encontró en Silver. Ese es el
dato que hay que investigar: no lo arregles relanzando el guion hasta que salga verde.

## Rendimiento

`make perf` mide el pipeline, también en un proyecto de compose aislado (`streamhouse-perf`, uno nuevo por tasa, sin
puertos en el host). Las cifras y su lectura están en [performance.md](performance.md).

```bash
make perf                         # 500, 1 000 y 2 000 ev/s, 6 minutos cada una (unos 12 minutos por tasa)
make perf PERF_RATES=2450         # otra tasa (o varias, separadas por comas)
make perf PERF_RATES= SOAK=45     # solo la prueba de resistencia: 45 minutos a 500 ev/s
make perf ENV_FILE=../../.env     # desde un worktree: el .env del clon principal
make bench                        # micro-benchmarks de Silver en Spark local (unos 2 minutos)
make perf-day                     # el día simulado de la compactación horaria: unas 3 h 30 min
```

`make perf-day` levanta su propio proyecto aislado (`streamhouse-perf-day`, con la API) y no construye nada: usa las
imágenes de `IMAGE_TAG`, así que constrúyelas antes. Tiene que empezar antes de las 19:50 UTC (si no, sale con 2 sin
medir) y pide la máquina sin otra suite ni otro stack. Con `--baseline docs/perf/perf-day.json` compara además la
memoria de cada contenedor frente al informe de referencia (`memory_drift`) sin alterar su código de salida. La medición
de 190 minutos del 13-11 salió con 1 porque el backfill de 4 horas murió por heap en el ejecutor
([El resultado: salida 1](performance.md#el-resultado-salida-1)); con el backfill cacheado en disco y el Z-order
nocturno limitado, la carga de verificación de 40 minutos terminó con salida 0 y sin fallos registrados, aunque su
`backfill` de 4 horas empezó con un ejecutor muerto por el cgroup, que Spark reintentó en otro
([Esta PR frente al día simulado](performance.md#esta-pr-frente-al-día-simulado)). Qué mide y lo medido, en
[performance.md](performance.md#la-compactación-horaria-un-día-simulado).

Cada tasa escribe `perf/perf-<tasa>.json` (fuera de git) e imprime una fila Markdown; los informes de las cifras
publicadas están versionados en [`docs/perf/`](perf/README.md). El análisis con DuckDB corre en un contenedor puntual de la imagen de Spark con `HOME=/tmp` (las extensiones `delta` y
`httpfs` ya están horneadas en `/opt/duckdb/extensions`), como el reconciliador. El guion sale con
1 si el productor no lo entregó todo o el pipeline no se vació. Una ejecución es **sostenida** si la latencia p95 por minuto no
crece ([Cómo se mide](performance.md#cómo-se-mide)); una que deja de serlo es la primera señal de que Silver no da
abasto. Para comparar un antes y un después, mide los dos en la misma máquina y con la misma semilla.

## Método de las pruebas

Por qué el caos y el rendimiento se miden así (no hay un ADR para esto; las decisiones viven aquí):

- **Un proyecto de compose aislado.** `streamhouse-chaos` y `streamhouse-perf` usan volúmenes nuevos, solo
  `compose.yaml` y ningún puerto en el host: no tocan el stack local, y cada ejecución empieza vacía. Los secretos
  llegan solo a través de compose (`--env-file`); los guiones nunca abren `.env`.
- **Carga sostenida.** El productor usa `config/faults-steady.yaml`: los defectos de `config/faults.yaml` sin la
  ráfaga, que va alineada con el reloj y deja 270 s sin emitir. Una caída o una medida en ese hueco encuentra Kafka
  quieto y no dice nada.
- **Reconciliación estricta.** «Cero pérdidas» quiere decir que, después del backfill, cada `event_id` entregado y
  válido del manifiesto está exactamente una vez en su tabla de Silver y cada malformado, en la cuarentena. El caos
  reconcilia sin `--late-cutoff`: lo que falta cuenta como perdido, nunca como `pending_late`. Un fallo se investiga;
  no se relanza el guion hasta que salga verde.
- **Semilla fija.** Con la misma semilla salen los mismos instantes de caída y los mismos eventos (42 en las
  ejecuciones publicadas).
- **Drenaje.** El pipeline está vaciado cuando, en tres sondeos seguidos de `/queries`, Bronze y Silver no tienen
  disparador activo ni datos pendientes (`status`), siguen en el mismo `batch_id` y Bronze tiene
  `max_offsets_behind_latest` 0. Un `batch_id` quieto no basta: solo cambia al terminar un lote, y un lote de Silver
  de 44 s dura más que tres sondeos (30 s). Las ejecuciones publicadas en `docs/perf/` usaron solo el `batch_id`, lo que
  pudo cortar el último lote de "antes" ([performance](performance.md#las-optimizaciones-de-silver-antes-y-después)).
  Sin `status` (un driver anterior) o sin el retraso de Bronze, el guion lo avisa en una línea y prescinde de esa
  condición.
- **Latencia en tiempo real.** `processed_at − kafka_timestamp` en Silver, descartando los 2 primeros minutos; en un
  backfill la marca de Kafka es la de la reproducción y no sirve.
- **La referencia de los micro-benchmarks nace en el runner.** El CI compara runner con runner y falla solo por encima
  de 3 veces la media, por la variabilidad del runner compartido. Compara si la arquitectura y el sistema operativo
  coinciden, aunque cambie el modelo de CPU (los runners de GitHub alternan EPYC y Xeon: el umbral lo absorbe); sin
  referencia, o con una de otra arquitectura u otro sistema, solo avisa
  ([CONTRIBUTING](../CONTRIBUTING.md#micro-benchmarks-y-su-referencia)).

## Producción

Operación diaria del servidor único en Hetzner (`compose.yaml` + `compose.prod.yaml` bajo `/opt/streamhouse`; topología
en [architecture.md](architecture.md) y provisión inicial en [deploy.md](deploy.md)).

### Acceso de administración (sin puertos publicados)

En producción solo Caddy publica `80/tcp` y `443/tcp`; Kafka, SeaweedFS, Postgres, Spark, el plano de control del driver
(`8090`), la API (`8000`), el cuadro de mando (`8501`) y Airflow (`8080`) viven únicamente en la red interna
`streamhouse` (`internal: true`). Toda inspección o acción administrativa entra por SSH con la clave de administrador y
usa el envoltorio `/opt/streamhouse/current/deploy/scripts/compose.sh`, que carga las variables de versiones y pasa `-p
streamhouse --env-file /opt/streamhouse/.env -f compose.yaml -f compose.prod.yaml`:

```bash
ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4>
/opt/streamhouse/current/deploy/scripts/compose.sh ps
/opt/streamhouse/current/deploy/scripts/compose.sh exec -T api streamhouse api audit verify
/opt/streamhouse/current/deploy/scripts/compose.sh exec -T streaming streamhouse streaming control health
/opt/streamhouse/current/deploy/scripts/compose.sh logs --tail=100 --no-log-prefix api
```

Para comprobar `/ready` de la API (que Caddy bloquea con `404` desde fuera):

```bash
/opt/streamhouse/current/deploy/scripts/compose.sh exec -T api python -c \
  "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8000/ready', timeout=5).read().decode())"
```

### Desplegar y volver atrás

Tanto la automatización de CI como los despliegues desde la máquina del propietario entran por el guardián
`/usr/local/lib/streamhouse/ssh-gate`, que solo admite cuatro órdenes sobre etiquetas `vMAJOR.MINOR.PATCH`:

- `sync vX.Y.Z`: recibe por `stdin` el archivo tar de la versión (`compose.yaml`, `compose.prod.yaml`, `deploy/`,
  `scripts/wait-for-stack.sh` y el fichero regular obligatorio `deploy/images.env`, rechazando con salida `2` si falta)
  y lo deja de forma atómica e idempotente en `/opt/streamhouse/releases/vX.Y.Z` (si ya existía con el mismo árbol,
  informa `ya estaba`; si difiere, rechaza con código `2`).
- `deploy vX.Y.Z`: valida sin `source` las cuatro líneas de `deploy/images.env` (salida `4` si no casan con `vX.Y.Z`),
  se desacopla de la sesión SSH con `setsid --fork` escribiendo en `/opt/streamhouse/logs/deploy-<UTC>-vX.Y.Z.log`
  (mientras el padre sigue el fichero con `tail --pid`), toma `/opt/streamhouse/.lock`, comprueba disco
  (`disk-check.sh`) y el directorio de estado `/opt/streamhouse/state` (lo crea si falta; si no es un directorio, no
  es de `deploy` o `deploy` no puede escribir en él, sale con **`4`**) y descarga por digest las imágenes de la versión
  pedida **antes de parar nada**: si la descarga falla (registro caído, sin red, token de GHCR caducado), sale con
  **`4`** sin haber tocado la versión en marcha. La descarga solo pide a GHCR las imágenes propias que aún no están en
  disco (llevan digest y `pull_policy: missing`), pero consulta Docker Hub en cada `deploy` por las cinco imágenes de
  terceros: con Docker Hub inaccesible, también redesplegar una versión que ya está en disco sale con `4`.
  Después para `streaming` antes de recrear para respetar el escritor único de Delta, ejecuta `api-migrate` (solo hacia
  delante) y levanta la pila completa esperando a `healthy`, `/health = 200` y `/ready = 200`. Si algo falla tras haber
  tocado contenedores y existía `.deployed-tag`, vuelve sola a la última versión verificada (la de `.deployed-tag`)
  con las imágenes que ya tiene en disco, sin contactar con el registro, y sale con **`1`** (para que el flujo de
  despliegue marque fallo aunque el servicio haya recuperado la versión previa). Redesplegar la misma etiqueta activa
  no pisa `.previous-tag`. Al cerrar en verde, poda por ID las imágenes propias que no referencian ni `.deployed-tag`
  ni `.previous-tag`.
- `rollback`: invoca `deploy/scripts/deploy.sh rollback` para activar la etiqueta guardada en
  `/opt/streamhouse/.previous-tag` sin bajar la base de datos ni contactar con el registro (las imágenes de
  `.previous-tag` se conservan en disco). Como las migraciones son aditivas (`0001` → `0002` → `0003`), el código
  anterior arranca con la base por delante y `/ready` responde `200` con `revision 0003 ahead of code 0002`. Antes de
  parar nada comprueba el directorio de estado igual que `deploy`. Si la versión anterior no pasa las comprobaciones,
  vuelve a la última versión verificada (`.deployed-tag`) y sale con **`1`** (con `3` si tampoco esa vuelve).
- `status`: ejecuta `deploy/scripts/status.sh` (muestra `.deployed-tag`, `.previous-tag`, `compose.sh ps`, `docker stats
  --no-stream`, el uso de disco y la última línea de `backup.jsonl`). Si `current` apunta a otra versión que
  `.deployed-tag` (un despliegue en curso o cortado a medias), lo avisa y enseña los servicios de la de `current`;
  `compose.sh`, `restore.sh` y la copia nocturna también siguen a `current` y solo lo avisan.
- **Tiempos medidos en el ensayo local por el guardián y con digests** (productor continuo en marcha, cero
  perdidos/duplicados, nunca dos `start` de `streaming` seguidos y los doce contenedores verificados con su
  `@sha256:…`): rechazo `2` de un paquete sin `images.env`, despliegue inicial `v0.0.1` (`59,3 s`), subida a `v0.0.2`
  matando el proceso padre SSH a mitad y terminando limpia en sesión desacoplada (`51,6 s`), `rollback` manual a
  `v0.0.1` con **`0` descargas del registro** (`50,5 s`), avance a `v0.0.2` (`50,5 s`), redespliegue idempotente
  (`36,0 s` en la ronda previa) y despliegue roto `v0.0.3` con salida `1` y vuelta atrás automática a `v0.0.2`
  (`72,4 s`), más `lakehouse_reconcile` por `StreamhouseDockerOperator` sobre `4 566` eventos (`0/0/0`).

Códigos de salida de `deploy/scripts/deploy.sh` (`<vX.Y.Z>` o `rollback`):

| Código | Significado | Qué hacer |
|---:|---|---|
| `0` | Despliegue o vuelta atrás completados y `/ready` en `200` | Nada |
| `1` | Falló la versión pedida (la nueva, o la anterior en un `rollback`) y el servidor volvió a la última versión verificada (`.deployed-tag`), que tras un despliegue cortado puede no ser la que corría | Confirmar con `status` que sigue sana y revisar en `/opt/streamhouse/logs/` el registro del intento fallido antes de publicar otra etiqueta |
| `2` | Orden rechazada por `ssh-gate` o uso/etiqueta no válidos | Revisar la sintaxis de la orden y `vMAJOR.MINOR.PATCH` |
| `3` | Falló la versión pedida **y también** la vuelta a la última versión verificada (`.deployed-tag`) | Entrar por SSH, inspeccionar `compose.sh ps` y logs de `postgres` / `objectstore` / `api` y restaurar si procede |
| `4` | No existe `releases/<tag>`, falta `/opt/streamhouse/.env`, se pidió `rollback` sin `.previous-tag` o sin `.deployed-tag`, el directorio de estado `/opt/streamhouse/state` no sirve (no es un directorio, no es de `deploy` o `deploy` no puede escribir en él), no se pudieron descargar las imágenes de la versión pedida o falló el primer despliegue. Salvo en el primer despliegue fallido no se ha parado nada (como mucho, se ha creado el directorio de estado), y la salida `4` nunca toca la última versión verificada | Verificar `sync`, `make deploy-bootstrap`, `ls -ld /opt/streamhouse/state`, credenciales de GHCR y el acceso a GHCR y a Docker Hub; resuelto, relanzar la misma etiqueta |
| `5` | Disco por encima del **85 %** de uso (`deploy/scripts/disk-check.sh`) | Liberar espacio (ver [Disco lleno](#disco-lleno-umbral-del-85-)) |
| `6` | Cerrojo `/opt/streamhouse/.lock` ocupado por otra operación en curso | Esperar a que termine la copia o el despliegue (ver [Salida 6: cerrojo ocupado](#salida-6-cerrojo-ocupado)) |

### Copia nocturna y restauración

El temporizador `streamhouse-backup.timer` lanza `/opt/streamhouse/current/deploy/scripts/backup.sh` cada noche a las
**`04:50 UTC`** (fuera de `:10` backfill, `:40` compactación, `02:30` mantenimiento diario y `03:30` `VACUUM`
dominical), con `TimeoutStartSec=40min` y hasta 600 s de espera sobre `/opt/streamhouse/.lock`.

- **Qué guarda `/var/backups/streamhouse/` (retención de 7 días con enlaces duros de la copia previa):**
  1. Sincroniza primero `s3://quality` contra `current/quality` (para que las anclas de auditoría nunca vayan por
     delante del volcado de la base).
  2. Vuelca Postgres con `pg_dump -Fc` en `postgres/<AAAA-MM-DD>/{streamhouse,airflow}.dump`.
  3. Para únicamente `streaming`, sincroniza `s3://lakehouse` contra `current/lakehouse`, vuelve a arrancar `streaming`
     de inmediato (garantizado por `trap`), congela la instantánea diaria por enlaces duros en `snapshots/<AAAA-MM-DD>/`
     (`cp -al`) y purga las fechas de más de 7 días.
- **Qué NO entra en la copia:** el bucket `exports` (artefactos efímeros regenerables por el titular), los segmentos de
  `kafka`, los volúmenes temporales de derrame (`api-spill`, `dashboard-spill`, `spark-worker-tmp`) y `caddy-data` (si
  se recrea el servidor desde cero, Caddy solicita certificados nuevos).
- **Qué deja en `/opt/streamhouse/state/backup.json`:** solo si todo fue bien, el mismo resumen JSON que acaba de
  añadir a `/var/backups/streamhouse/logs/backup.jsonl` (`started_at`, `duration_s`, `driver_stopped_s`, `bytes` y
  `snapshot`). Lo prepara en el directorio padre (`/opt/streamhouse`) y lo mete con un único `mv`, así que una copia
  fallida o cortada no toca nada ahí. `streaming` monta el directorio de solo lectura en `/host-state` y `/health`
  enseña en `host.backup.last_success_age_s` los segundos desde la fecha de modificación de `backup.json` (hasta la
  primera copia, desde la del propio directorio), que es lo que vigila `backup_stale`. Lo crean, si falta, `deploy.sh`
  (antes de descargar nada), `backup.sh` (antes de parar `streaming`, que sin él no volvería a arrancar) y
  `restore.sh` (antes de parar o levantar nada), del usuario `deploy` y con permisos `0755` (el driver lo lee con otro
  usuario); si no es un directorio, no es de `deploy` o no admite escritura, los tres salen con `4` sin parar nada.
  No lo crees como root, no lo borres y no escribas ni borres nada dentro, porque cualquier cambio reinicia esa edad.
- **Cómo restaurar una copia (`restore.sh`):**

  ```bash
  # Con el stack desplegado (por ejemplo, tras levantar un servidor limpio y hacer sync + deploy):
  /opt/streamhouse/current/deploy/scripts/restore.sh 2026-11-15 --yes --fresh-kafka
  ```

  1. Si Kafka está vacío o procede de otro volumen (como al reconstruir el servidor), pasa **`--fresh-kafka`**:
     `restore.sh` arranca una sola vez `streaming` con `STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS=false` para saltar los
     offsets antiguos del checkpoint restaurado y enseguida recrea `streaming` con `true`. Sin `--fresh-kafka`, exige
     los segmentos originales de Kafka.
  2. **Anclas posteriores a la copia:** si entre la copia y el fallo el barrido horario escribió en
     `s3://quality/audit/anchors/` algún ancla con más filas que el `postgres.dump` restaurado (o si se restaura sobre
     el mismo almacén S3), `restore.sh` mueve esas anclas posteriores a
     `s3://quality/audit/anchors-set-aside/restore-<UTC>/` antes de levantar `api` para que `AnchorWatch` no dispare
     `audit_anchor_unreadable` por una cabeza menor que el ancla, sin destruir la prueba forense de que aquellas filas
     existieron. Tras restaurar, ejecuta `api audit verify` y comprueba `/ready = 200`.
- **Cifras medidas en el ensayo de copia y restauración:** sobre `19 221` eventos en Bronze y las once tablas pobladas,
  `backup.sh` completó en **`4,2 s`** monótonos (`duration_s = 5 s`, **`driver_stopped_s = 4 s`**, `8,59 MiB`; incluso
  con los 600 s máximos de espera al cerrojo queda muy por debajo de `TimeoutStartSec=40min`), y tras `down -v` y un
  despliegue vacío (`55,4 s`), `restore.sh <fecha> --yes --fresh-kafka` tardó **`88,3 s`**, apartó el ancla posterior en
  `audit/anchors-set-aside/restore-20261115T235737Z/2026-11-15.json`, restauró exactamente los mismos recuentos en las
  once tablas y el mismo hash de cabeza de `audit_log` (`audit verify` `0`), reconcilió sin pérdidas y dejó `streaming`
  con `FAIL_ON_DATA_LOSS=true`.

#### Si la copia falla

- **La unidad queda en `failed` y el fallo deja una línea de error en el journal.** `systemctl status
  streamhouse-backup.service` enseña el estado y el código de salida (`status=<n>`). Su `OnFailure=` lanza
  `streamhouse-backup-failed.service`, que escribe una línea fija de prioridad `daemon.err` con la etiqueta
  `streamhouse-backup` (sin datos del entorno) que remite a la salida del intento:

  ```bash
  ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> 'journalctl -t streamhouse-backup -p err -n 5; journalctl -u streamhouse-backup.service -n 100'
  ```

- **La alerta llega después:** `backup_stale` salta en el DAG `streaming_health` y en la página Salud cuando la última
  copia completada pasa de 26 h (`STREAMHOUSE_ALERTS_MAX_BACKUP_AGE_S`), unas dos horas después de la hora a la que
  falló la primera copia. Como un intento fallido no toca `/opt/streamhouse/state/`, no la retrasa. La excepción es
  un `state/` borrado: la copia lo vuelve a crear antes de parar `streaming`, y si después falla, la edad cuenta desde
  esa creación y la alerta tarda unas 26 h más en saltar. Al revés, hasta la primera copia la edad cuenta desde la
  última modificación de `state/`, y un primer intento de despliegue ya lo crea aunque falle: si falló días antes del
  bueno, `backup_stale` puede saltar en el servidor recién desplegado hasta que llegue la primera copia nocturna. Se
  apaga sola con esa copia o lanzando `backup.sh` a mano (abajo).
- **Qué mirar según la salida:** `5`, el disco de `/var/backups/streamhouse` pasa del 85 % ([Disco
  lleno](#disco-lleno-umbral-del-85-)); `6`, el cerrojo seguía ocupado tras 600 s por un despliegue o una restauración
  ([Salida 6](#salida-6-cerrojo-ocupado)); `4`, `current` o su `images.env` no son válidos (`status`), o el directorio
  de estado no sirve (no es un directorio, no es de `deploy` o no admite escritura: `ls -ld /opt/streamhouse/state`);
  cualquier otra, el paso que falló (`rclone`, `pg_dump` o `docker compose`) está en el journal de la unidad. Si dice
  «La copia se completó, pero no se pudo dejar constancia en /opt/streamhouse/state/backup.json», la copia está hecha
  y falló el `mv` del marcador (permisos de `/opt/streamhouse` o de `state/`), y `backup_stale` seguirá contando. Si el
  fallo llegó con `streaming` parado, el `trap` de `backup.sh` lo vuelve a arrancar: confírmalo con `status`.
- **Resuelta la causa, relánzala a mano** (`ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4>
  /opt/streamhouse/current/deploy/scripts/backup.sh`): al terminar bien reescribe `backup.json` y `backup_stale` se va
  en la siguiente evaluación.

### Salida 6: cerrojo ocupado

Tanto `deploy/scripts/deploy.sh` y `deploy/scripts/restore.sh` (comprobación inmediata) como `deploy/scripts/backup.sh`
(espera de 600 s) adquieren con `flock` el descriptor `/opt/streamhouse/.lock`. Si un comando termina con código
**`6`**, otro proceso mantiene el cerrojo:

```bash
ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> 'systemctl status streamhouse-backup.service; fuser -v /opt/streamhouse/.lock'
```

Espera a que acabe la copia o el despliegue en curso y relanza la orden; nunca borres `.lock` a mano con un proceso vivo
dentro.

### Certificados TLS que no salen o caducan

Caddy obtiene y renueva certificados ACME (Let's Encrypt / ZeroSSL) automáticamente y los persiste en el volumen Docker
`caddy-data` (`streamhouse_caddy-data`).

- **No borres `caddy-data` para depurar:** Let's Encrypt limita a 5 certificados duplicados por conjunto exacto de
  nombres cada 7 días; recrear el volumen varias veces seguidas bloquea la emisión.
- **Si un subdominio no obtiene certificado:** comprueba desde fuera que solo hay registros `A` de `streamhouse.`,
  `api.streamhouse.`, `airflow.streamhouse.` y `files.streamhouse.`, que resuelven a la `ipv4` de `make tf-output`,
  que el cortafuegos de Hetzner tiene abiertos `80/tcp` y `443/tcp` y revisa:
  `/opt/streamhouse/current/deploy/scripts/compose.sh logs --tail=200 caddy`.

### Disco lleno (umbral del 85 %)

Tanto `deploy/scripts/deploy.sh` como `deploy/scripts/backup.sh` (y `deploy/scripts/status.sh` en modo informativo)
ejecutan `/opt/streamhouse/current/deploy/scripts/disk-check.sh` sobre `/opt/streamhouse` y `/var/backups/streamhouse` y
abortan con código **`5`** si el uso supera el **85 %**. La alerta `disk_high` avisa antes: `warning` por encima del
**75 %** (`STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT`) y `critical` por encima de ese 85 %, en el DAG `streaming_health` y
en la página Salud.

- En régimen permanente a 90 días a 50 ev/s, el uso previsto ronda **85–95 GB** (el 27–30 % de los 320 GB de `cx53`;
  desglose en [Proyección de disco a 90 días](performance.md#proyección-de-disco-a-90-días-en-el-servidor)).
- Qué mirar si sube del 85 %: `df -h /`, `du -xh --max-depth=2 /var/lib/docker /var/backups/streamhouse`, que los DAG
  `lakehouse_maintenance_daily` (`retention`: 30 días Bronze, 90 días Silver/agregados), `lakehouse_vacuum_weekly` (7
  días) y `portability_sweep` (`exports` > 7 días) no estén en rojo ni pausados, y que solo queden las imágenes de
  `.deployed-tag` y `.previous-tag` (`docker image ls`).

### OOM y memoria sin swap

En producción el anfitrión reserva 2 GB de swap para el sistema (`vm.swappiness=10`), mientras que cada contenedor y
tarea efímera lleva `memswap_limit` igual a su `memory` (cero swap para contenedores).

- Para distinguir presión benigna de caché de páginas frente a muertes por memoria, inspecciona el cgroup v2 del
  contenedor (`/sys/fs/cgroup/system.slice/docker-<id>.scope/memory.events` y `memory.stat`):
  - **`max` sube pero `oom_kill` sigue en `0`:** el núcleo reclamó páginas de fichero (`file`, como ocurre durante
    `gold build` o en `kafka` y `objectstore`) sin matar ningún proceso.
  - **`oom_kill > 0` o `OOMKilled=true` en `docker inspect`:** la memoria anónima superó el tope del contenedor. Revisa
    `docker stats --no-stream` y compáralo con la tabla de
    [60 minutos a 50 ev/s](performance.md#producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria).

### Rotación de secretos

Todos los secretos de aplicación viven únicamente en `/opt/streamhouse/.env` (`0600`, nunca en git ni en `cloud-init`).
Tras editar la copia local (`~/.config/streamhouse/prod.env`), súbela con **`make deploy-env DEPLOY_HOST=<ipv4>
PROD_ENV=~/.config/streamhouse/prod.env`** (`bootstrap.sh --env-only`) y recrea los servicios afectados:

| Secreto en `.env` | Qué invalida o exige al rotarlo | Servicios a recrear |
|---|---|---|
| `STREAMHOUSE_API_KEY_PEPPER` | **Invalida todas las claves de API emitidas y los cursores de paginación en vuelo** (los hashes HMAC dejan de coincidir; hay que emitir claves nuevas). No rompe `audit_log`. | `api` |
| `STREAMHOUSE_PRODUCER_PEPPER` | **Cambia hacia delante todos los `driver_pseudo_id`** (un mismo conductor pasa a tener otro seudónimo; incrementa la versión de pepper si necesitas distinguir etapas). | `producer` |
| `POSTGRES_PASSWORD`, `STREAMHOUSE_DB_PASSWORD`, `STREAMHOUSE_DB_APP_PASSWORD`, `AIRFLOW_DB_PASSWORD` | El volumen `postgres-data` no relee las contraseñas de inicialización: ejecuta antes `ALTER ROLE <rol> PASSWORD '...'` con `psql -U postgres` dentro de `postgres`. | `postgres`, `api`, `airflow-*` |
| Las 6 parejas `STREAMHOUSE_S3_*_{ACCESS_KEY,SECRET_KEY}` (`S3_`, `S3_LAKEHOUSE_`, `S3_API_`, `S3_SIGNER_`, `S3_DASHBOARD_`, `S3_TASKS_`) | `objectstore` regenera `/tmp/s3.json` al arrancar; al rotar `S3_SIGNER_*`, los enlaces firmados `https://files.<dominio>/exports/...` ya entregados caducan en el acto. | `objectstore`, `streaming`, `producer`, `api`, `dashboard`, `airflow-scheduler` |
| `STREAMHOUSE_STREAMING_CONTROL_TOKEN` / `_READ_TOKEN` y `STREAMHOUSE_API_METRICS_TOKEN` | Ningún dato persistido; deben coincidir entre emisor y lector para no disparar `driver_unreachable` ni `api_metrics_unreadable`. | `streaming`, `api`, `dashboard`, `airflow-scheduler` |
| `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_DEMO_PASSWORD`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET_KEY`, `AIRFLOW_FERNET_KEY` | Sesiones web activas de Airflow (y variables cifradas con Fernet si las hubiera; los DAG de este repositorio no guardan secretos en Airflow). Para cambiar contraseñas de `SimpleAuthManager`, ejecuta `airflow-init` de nuevo (`compose.sh run --rm airflow-init`). | `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor` |
| `STREAMHOUSE_ALERTS_WEBHOOK_SECRET` / `STREAMHOUSE_ALERTS_WEBHOOK_URL` | Solo la firma HMAC-SHA256 y el origen HTTPS del relé interno `caddy:8099` para entregas futuras al receptor del webhook. | `airflow-scheduler`, `caddy` |
| Token PAT de GHCR (`/home/deploy/.docker/config.json`) | Solo futuras descargas `docker compose pull`: caducado, impide desplegar versiones cuyas imágenes propias aún no están en disco (salida `4`, sin tocar la que está en marcha), pero no la vuelta atrás, que no descarga, ni el servicio en caliente. Las imágenes de terceros se consultan en Docker Hub en cada `deploy`, con o sin token: si Docker Hub no responde, `deploy` también sale con `4`. Renuévalo antes de los 90 días con `make deploy-bootstrap`. | Ninguno en caliente |

### Reinicio automático tras actualizaciones de seguridad (`05:45 UTC`)

`unattended-upgrades` instala parches de seguridad de Ubuntu y Docker CE y, cuando el núcleo pide reinicio
(`/var/run/reboot-required`), reinicia el anfitrión a las **`05:45 UTC`** (después de la ventana `04:50–05:30 UTC` de la
copia nocturna y antes del backfill de las `06:10`). Todos los contenedores llevan `restart: unless-stopped`, por lo que
Docker levanta la pila sola al arrancar; si una consulta de `airflow` coincidió con el apagado, su reintento de 10 min
la completa.

### Escalar `api` a varias réplicas (límites por proceso)

En `compose.prod.yaml` corre una sola instancia de `api`. Sus tres cortafuegos en memoria — el cubo de peticiones por
clave (`RATE_LIMIT_PER_MINUTE`), el semáforo de 2 peticiones en vuelo por clave (`MAX_INFLIGHT_PER_KEY`) y la ventana de
rechazos `401` por IP (`AUTH_FAILURES_PER_MINUTE`) — viven en el espacio de memoria del proceso Python (igual que el
hilo `ExportWorker`, aunque este coordina trabajos en Postgres con `FOR UPDATE SKIP LOCKED`). Si algún día se escalara
`api` a *N* réplicas o a `--workers N`, cada réplica aplicaría su propio tope (*N* × el límite configurado). Las cuotas
diarias de bytes y de trabajos de exportación se consultan sobre Postgres y sí son globales.

### Sin disponibilidad del tipo o ubicación en Hetzner

Si `terraform apply` devuelve falta de stock para `cx53` en `nbg1`, prueba en `infra/terraform/terraform.tfvars` las
otras dos ubicaciones europeas admitidas por la validación (`location = "hel1"` o `"fsn1"`). Si cambias `server_type`,
mantén al menos 32 GB de RAM (`cx53`, `cpx51` o `ccx33` en x86_64) para respetar el presupuesto sin swap de
`compose.prod.yaml` (`24 512 MiB` frente a 3 GiB de reserva del anfitrión).

### Release fallido, registros de despliegue y `.trivyignore.yaml`

Procedimiento completo de publicación y tabla por job en [release.md](release.md#qué-hacer-si-falla-un-release-por-job):

- **Registros de cada despliegue en el servidor**: `deploy/scripts/deploy.sh` corre desacoplado de la sesión SSH con
  `setsid --fork` y escribe toda su salida en `/opt/streamhouse/logs/deploy-<UTC>-<tag>.log` (conservando los 20
  ficheros más recientes). Si el job `deploy` de Actions agota su plazo o pierde la conexión, comprueba por SSH el
  último registro y `make deploy-status DEPLOY_HOST=<ipv4>`.
- **Qué hacer cuando falla un release**:
  - Si falló en `verify`, `quality`, `integration` o en `images` **antes** de publicar ninguna etiqueta en GHCR: corrige
    en una PR, borra la etiqueta (`git push --delete origin vX.Y.Z && git tag -d vX.Y.Z`) y vuelve a etiquetar el nuevo
    commit en `main`.
  - Si alguna imagen llegó a publicarse en GHCR y otra leg falló, o el código desplegado tenía un defecto (salida `1` de
    `deploy.sh`, con vuelta atrás automática aplicada): **no reutilices ese número de versión**; prepara y etiqueta la
    versión siguiente (`vX.Y.(Z+1)`).
  - Si las tres imágenes ya están publicadas pero `deploy` falló por cerrojo ocupado (salida `6`), disco (salida `5`) o
    red/entorno (salidas `4` o `255`): una vez resuelta la causa en el servidor, relanza el despliegue sin recompilar
    con `gh workflow run release.yml --repo jaisato/streamhouse --ref vX.Y.Z`.
- **Excepciones caducadas en `.trivyignore.yaml` bloquean el release**: cada entrada lleva `expired_at` a ≤ 90 días; al
  vencer, `make image-scan` vuelve a fallar en el job `images` de `release.yml` (y en el ensayo `rehearsal=true`),
  obligando a subir la imagen base o renovar motivadamente la excepción en una PR antes de etiquetar.
- **Parches de Debian fijados en los `Dockerfile`**: mientras una imagen base no traiga un arreglo que Debian ya
  publicó, `Dockerfile` (`apt-get install --only-upgrade`) y la etapa `debs` de `docker/airflow/Dockerfile` lo instalan
  a versión exacta. Si la construcción falla con `E: Version '…' for '…' was not found`, Debian publicó una versión
  posterior: mira con `make image-digests` si hay un digest nuevo de la base que ya la traiga (súbelo y borra el paso);
  si no, cambia la versión en los dos ficheros (un test exige que coincidan) y repite `make image-scan`.

### Volver a una versión anterior

- **Por GitHub Actions (recomendado)**: `gh workflow run release.yml --repo jaisato/streamhouse --ref v<anterior>`
  resuelve los digests publicados en GHCR y despliega esa versión reutilizando las capas locales de `.previous-tag`.
  Es una orden `deploy`, que descarga antes de parar nada: con el registro inaccesible sale con `4` sin tocar la
  versión en marcha.
  La vía que no contacta con ningún registro es `rollback` (abajo).
- **Sin GitHub Actions (con la clave SSH del propietario)**:
  1. Para volver a la versión guardada en `.previous-tag`:
     `ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4> /opt/streamhouse/current/deploy/scripts/deploy.sh rollback`.
  2. Para desplegar otra versión cuyo `images.env` descargaste del Release de GitHub:
     `SSH_OPTS="-i ~/.ssh/streamhouse_admin" make deploy-sync DEPLOY_HOST=<ipv4> DEPLOY_TAG=vX.Y.Z IMAGES=images.env`
     seguido de `SSH_OPTS="-i ~/.ssh/streamhouse_admin" make deploy-run DEPLOY_HOST=<ipv4> DEPLOY_TAG=vX.Y.Z`.

### Rotar la clave SSH de CI y límite del guardián

- **Rotar la clave SSH de CI (`DEPLOY_SSH_KEY`)**:
  1. Genera un par nuevo sin frase: `ssh-keygen -t ed25519 -N '' -f ~/.ssh/streamhouse_ci_new -C streamhouse-ci`.
  2. Entra al servidor con la clave de administración (`ssh -i ~/.ssh/streamhouse_admin deploy@<ipv4>`) y sustituye en
     `~/.ssh/authorized_keys` la línea con `restrict,command="/usr/local/lib/streamhouse/ssh-gate"` por la nueva clave
     pública, manteniendo intactas esas opciones `restrict,command=...` y permisos `600`.
  3. Actualiza el secreto del entorno en GitHub:
     `gh secret set DEPLOY_SSH_KEY --env production --repo jaisato/streamhouse < ~/.ssh/streamhouse_ci_new`, sustituye
     el fichero local (`mv ~/.ssh/streamhouse_ci_new ~/.ssh/streamhouse_ci` y `.pub`) y verifica con un redespliegue
     `gh workflow run release.yml --ref v<actual>`.
- **El guardián `/usr/local/lib/streamhouse/ssh-gate` no se actualiza en caliente**: lo escribe `cloud-init` con
  propietario `root:root` (`0755`) fuera de `/opt/streamhouse`, y `deploy` no tiene `sudo`. Un cambio en
  `deploy/ssh/ssh-gate.sh` requiere aplicarlo como `root` desde la consola de Hetzner o recrear el servidor con
  Terraform.
- **Las unidades de systemd tampoco**: `cloud-init` escribe `streamhouse-backup.service`,
  `streamhouse-backup.timer` y `streamhouse-backup-failed.service` en `/etc/systemd/system/` solo al crear el
  servidor, y Terraform ignora después los cambios de `user_data`. Un cambio en `deploy/systemd/` se aplica igual que el
  del guardián: como `root` desde la consola de Hetzner (copiar las unidades y `systemctl daemon-reload`) o recreando
  el servidor con Terraform.
