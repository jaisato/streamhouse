# 0006. Silver valida con el decodificador del contrato

- Estado: aceptado
- Fecha: 2026-11-07

## Contexto

Silver convierte los registros crudos de Bronze en eventos tipados, sin duplicados, y aparta lo que incumple el
contrato. El contrato vive en Python: los modelos Pydantic de `streamhouse.contracts` y el decodificador
`decode_event`, del que salen el JSON Schema publicado y el DDL de Spark (`wire_ddl`, `payload_ddl`). Varias reglas solo
las comprueba el decodificador: que `price_total` sea `price_energy + price_time`, que `started_at` no pase de
`event_time`, los dígitos de los decimales, que una fecha exista o que un entero no llegue como `5.0`
([contracts.md](../contracts.md#esquemas-json)).

Lo nativo de Spark no basta para eso, y además es frágil:

- `from_json` con el DDL solo comprueba tipos, y cuando un miembro no encaja (un `BIGINT` que llega como texto) da
  `NULL` para **todo** el `STRUCT`, no solo para ese campo. Ni dice por qué ni aplica ninguna de las reglas de arriba.
- Spark 4 corre en modo ANSI: un `to_timestamp` o un `CAST(... AS DECIMAL)` sobre un valor inválido **lanzan**, y un
  solo mensaje malo haría fallar el micro-lote una y otra vez, con la query parada.

Había además que decidir cómo deduplicar válidos y rechazados, que no tienen la misma clave (un rechazado puede no traer
`event_id`) ni el mismo reloj.

## Decisión

**Silver decodifica con el contrato dentro de los ejecutores.** `decoded_stream` aplica `mapInArrow` con
`decode_arrow_batches` sobre los lotes Arrow de Bronze: cada `value` pasa por `decode_event_result` (Pydantic), que
nunca lanza, y la fila sale con el sobre tipado y `payload_json` (el `payload` validado, re-serializado de forma
canónica por Pydantic: claves en el orden del modelo, sin espacios y horas en UTC con `Z`; la entrada exacta que espera
`from_json`, no los bytes que viajaron) o con `reason` (un `ContractErrorReason`) y `detail`. La JVM no analiza el
JSON para validar.

**Las columnas tipadas salen de `payload_json` con `from_json` y conversiones `try_*`.** `typed_payload` lee
`payload_json` con `payload_ddl(modelo)`, derivado del mismo JSON Schema, y convierte cada columna a su tipo del
lakehouse con `try_cast` y `try_to_timestamp`. Como la fila ya está validada, no deberían fallar; si alguna lo hiciera,
da `NULL` en vez de tumbar el lote.

**Los rechazados llevan el motivo a la cuarentena y a la DLQ.** `silver_quarantine` guarda el registro entero con
`reason` y `detail`, de forma idempotente, y `ev.dlq` recibe la clave, el valor y las cabeceras originales con
`x-dlq-reason` y `x-dlq-source` (`topic/partition/offset` del original, para deduplicar el reenvío), al menos una vez.

**Una sola rama con claves de reserva.** Válidos y rechazados siguen juntos: `dedup_key` es el `event_id` o, en un
rechazado, `topic/partition/offset`; `watermark_ts` es `min(event_time, kafka_timestamp)` (en un rechazado, sin
`event_time`, la marca de tiempo de Kafka, que el productor sella con la hora de emisión). Así la ingesta acota la marca
de agua: un reloj de dispositivo adelantado nunca la adelanta ni hace descartar nada (con `event_time` solo, un único
evento fechado en 2099 la llevaba a 2099 y Silver descartaba en silencio todo lo que llegaba después), y un reloj
atrasado más de una marca de agua (1 hora) sigue contando como tardío, que recupera el backfill de la PR 8. Encima,
`withWatermark` y `dropDuplicatesWithinWatermark`, y `foreachBatch` reparte cada lote entre las seis tablas tipadas y la
cuarentena con `txnAppId = silver@<checkpoint>` y `txnVersion` = número de lote.

## Alternativas consideradas

- **`from_json` nativo y la validación escrita a mano en Spark.** Más rápido sobre el papel, pero duplica el contrato
  en un segundo lenguaje (la suma del recibo, los dígitos, las fechas imposibles, la versión de esquema) que puede
  desviarse del decodificador sin que nadie lo note, y pierde el motivo y el detalle de cada rechazo. Hay que
  esquivar a mano el `NULL` del `STRUCT` entero y las excepciones de ANSI.
- **Dos ramas (válidos y rechazados) unidas o escritas por separado.** Cada rama lee Bronze y decodifica por su cuenta:
  Bronze se lee dos veces, la decodificación se paga dos veces y hay dos checkpoints que mantener alineados. Con las
  claves de reserva, una rama basta.
- **Validar solo en el productor.** El simulador ya escribe eventos válidos, pero un dispositivo real (u otro productor)
  no está obligado; y los defectos que el simulador inyecta a propósito (JSON roto, versiones o tipos desconocidos)
  tienen que llegar a la cuarentena para poder contarlos.

## Consecuencias

- Una sola fuente de verdad: cambiar el contrato cambia a la vez lo que valida el productor, lo que publica el esquema y
  lo que acepta Silver.
- El decodificador da unos 60 000 mensajes por segundo y núcleo (`make bench`, 10 000 mensajes mezclados con un 2 % de
  malformados): no es el cuello de botella de Silver, que son los commits Delta (ver
  [streaming.md](../streaming.md#rendimiento)).
- La imagen de Spark lleva pandas (PySpark lo exige para `mapInArrow`) y pyarrow en el extra `streaming`: unos 70 MB
  más.
- Los trabajadores Python de los ejecutores (uno por núcleo) usan memoria fuera del heap de la JVM, y **no** llevan
  `spark.executor.pyspark.memory`. PySpark convierte esa opción en un `RLIMIT_AS` (espacio de direcciones virtual) de
  valor ÷ núcleos del ejecutor en cada trabajador, y solo importar pyarrow, pandas y pydantic_core ocupa unos 805 MB de
  espacio de direcciones. Con `512m` (256 MB por trabajador) cada tarea de Silver fallaba en el clúster
  (`pydantic_core ... failed to map segment from shared object`), y con `local[2]`, donde la opción no se aplica, los
  tests no lo veían. Un valor que sirva (4 GB o más con 2 núcleos) pasa del límite del contenedor, así que la opción no
  protege nada: los acota el límite de memoria de `spark-worker` (3,5 GB; medido 2,0–2,4 GiB con Bronze y Silver). Un
  test de la sesión comprueba que no vuelve.
- La marca de agua va un micro-lote por detrás: Spark filtra los tardíos con la del lote anterior. Lo que se descarta
  por tardío sigue en Bronze y lo recupera el backfill de la PR 8.
- Los rechazados no colapsan entre sí (cada uno tiene sus coordenadas), pero sí un mismo registro de Bronze leído dos
  veces.
