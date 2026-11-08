# Runbook

Qué hacer cuando algo del stack se cae. La arquitectura del streaming está en [streaming.md](streaming.md) y la
plataforma local en [local-dev.md](local-dev.md).

## Recuperación

Todos los servicios de larga duración de compose llevan `restart: unless-stopped` y un healthcheck. Si un proceso muere
(un `OOMKilled`, un fallo de la JVM, un `SIGKILL`), Docker lo vuelve a arrancar solo. Ojo con una excepción: lo que
paras tú (`docker stop`, `docker kill`, `docker compose stop`) se queda parado hasta que lo arrancas tú, porque
Docker lo marca como parado a mano. Las cifras de recuperación son las del guion de caos
([Caos reproducible](#caos-reproducible)), medidas en local a 200 eventos/s.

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
duplica: Bronze y los agregados usan el número de lote del sink de Delta, y Silver y las sesiones, su
`txnAppId`/`txnVersion` ([Idempotencia](streaming.md#idempotencia-y-reinicio-del-checkpoint)). La DLQ es al menos una
vez: un rechazado puede salir dos veces en `ev.dlq`, pero nunca dos veces en la cuarentena.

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

### El driver estuvo parado más que la retención del topic

Esto no se reproduce en minutos: hace falta que el driver pase parado más tiempo que la retención del topic más corto
(7 días los de telemetría). Lo reproduce un driver apagado durante unas vacaciones, o un stack que se queda sin
arrancar tras un fallo.

**Qué pasa.** La fuente de Kafka usa `failOnDataLoss=true` (`STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS`). El checkpoint
de `bronze` apunta a offsets que Kafka ya borró. La query se para en vez de saltarse el hueco en silencio.

**Qué ves.** La query `bronze` termina nada más arrancar con un error de Kafka que habla de datos perdidos, el driver
sale con 1 y compose lo reinicia en bucle. `streaming` no llega nunca a `healthy`.

**Qué haces.** Sigue el procedimiento de [streaming.md](streaming.md#runbook-el-driver-estuvo-parado-más-que-la-retención-del-topic):

1. Arranca una sola vez con `STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS=false`. La query sigue en el offset más antiguo
   que Kafka conserva.
2. Vuelve a dejarlo en `true` recreando el servicio sin la variable. Con `false` para siempre, una caída larga futura
   perdería datos sin que nadie se enterase.
3. Anota la ventana (cuándo se paró y cuándo volvió). Lo que la retención borró no está en Bronze ni se puede
   recuperar de Kafka.
4. Lanza `make backfill HOURS=<horas desde la parada>` para meter en Silver los tardíos que sí llegaron a Bronze.
5. Si guardas el manifiesto del productor de esa ventana, `streamhouse lakehouse reconcile --run-id <id>` contará como
   perdidos los eventos borrados. Es correcto: la ventana anotada es lo que explica ese fallo.

Si el checkpoint está dañado, o quieres empezar de cero tras el hueco, reinicia los checkpoints como explica
[Checkpoints y reinicios](streaming.md#checkpoints-y-reinicios): un `STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX` nuevo con
las tablas vacías, o solo el de Silver con otro `STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME`.

## Caos reproducible

`make chaos` comprueba todo lo anterior de una vez y sin tocar tu stack local:

```bash
make chaos-plan                  # imprime los instantes de cada caída y los comandos, sin ejecutar nada
make chaos                       # unos 12 minutos: imágenes, stack, 6 minutos de caos, drenaje, backfill y reconciliación
make chaos SEED=7 MINUTES=10     # otra semilla, otra duración
make chaos ENV_FILE=../../.env   # desde un worktree: el .env del clon principal
```

Qué hace `scripts/chaos.py`:

1. **Aísla.** Usa otro proyecto de compose (`-p streamhouse-chaos`), con volúmenes nuevos y solo `compose.yaml`, sin
   `compose.override.yaml`: no publica puertos en el host. La red se llama como el proyecto (un fichero
   de compose que el guion escribe en un directorio temporal y borra al acabar), porque `compose.yaml` la llama `streamhouse`. Lee los secretos de
   `.env` solo a través de compose (`--env-file`). El guion nunca abre ese fichero ni imprime sus valores.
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
   `docker kill` no sirve aquí: marca el contenedor como parado a mano y `unless-stopped` no lo levantaría. Después
   espera, con un límite de 5 minutos, a que Docker lo reinicie y vuelva a estar `healthy`.
   Si una caída o su recuperación cae después del final previsto del productor, el evento lleva `late_event` y el
   guion lo avisa (no es un fallo por sí solo: esa caída ya no pilla al productor en marcha).
4. **Comprueba.** El productor tiene que salir con 0 y sin registros fallidos. Después el guion espera a que Bronze y
   Silver se queden quietos: tres lecturas seguidas de `streaming control queries` (cada 15 s) con el mismo último
   lote (una query que no ha hecho ningún lote desde que volvió el driver también cuenta como quieta). Luego lanza `streaming control backfill --hours 1` y una reconciliación estricta, sin margen de tardíos:
   `lakehouse reconcile` sin `--late-cutoff`, así que todo evento esperado que no está en Silver cuenta como perdido.
   El `silver_watermark_ms` del backfill solo queda en el informe como dato: con él, en una ejecución de minutos,
   un evento perdido saldría como `pending_late` (un aviso), porque la marca de Silver va una hora por detrás. El
   reconciliador corre en un contenedor puntual de la imagen de Spark, que trae DuckDB.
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
