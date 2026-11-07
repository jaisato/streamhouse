# Contratos de eventos

Qué viaja por Kafka y cómo se comprueba. El paquete `streamhouse.contracts` es la única fuente de verdad: de sus
modelos Pydantic salen el serializador (`encode_event`), el decodificador (`decode_event`), los esquemas JSON que
valida cualquier productor y el DDL de Spark con el que los jobs de streaming leen los mensajes. La arquitectura y sus
motivos están en la [especificación de diseño](design/2026-11-02-streamhouse-design.md) (sección 5).

## Sobre común

Todo mensaje es un objeto JSON en UTF-8 con estos campos, más el `payload` propio de su tipo.

| Campo | Tipo | Regla |
|---|---|---|
| `event_id` | UUID | Identifica el evento y es la clave de deduplicación. Los productores generan un UUIDv7 (`new_event_id()`). |
| `event_type` | texto | Uno de los seis tipos de abajo. |
| `schema_version` | texto | `<mayor>.<menor>`; hoy `1.<n>`, y los productores escriben `1.0`. Ver [Versionado](#versionado). |
| `event_time` | fecha y hora | Cuándo ocurrió. Lleva siempre zona horaria; se lee normalizada a UTC. |
| `produced_at` | fecha y hora | Cuándo se produjo el mensaje, con las mismas reglas. |
| `charge_point_id` | texto | `CP-ES-MAD-0001`: `CP-`, país (2 mayúsculas), ciudad (3 mayúsculas) y número (4 dígitos). |
| `connector_id` | entero o `null` | De 1 a 8; 0 a 8 en `StatusNotification` (0 es el punto de carga entero); `null` en `Heartbeat`. |
| `payload` | objeto | Los campos del tipo de evento. |

Los campos que no se conocen se ignoran, y los marcados como opcionales pueden faltar o valer `null`.

## Los seis tipos de evento

| Evento | Qué cuenta |
|---|---|
| `MeterValues` | Una lectura de un conector: energía acumulada, potencia, tensión y corriente. |
| `StatusNotification` | El estado de un conector (o del punto de carga entero) y su código de error, de OCPP 1.6. |
| `Heartbeat` | Que un punto de carga sigue vivo: firmware, tiempo encendido y señal. No pertenece a ningún conector. |
| `SessionStarted` | Un conductor empezó a cargar. |
| `SessionEnded` | La sesión terminó. No puede haber empezado después del propio evento. |
| `PaymentReceipt` | El recibo de una sesión: energía, tarifa, importes con IVA, método y estado del pago. |

Campos del `payload` de cada uno. Los que no llevan «opcional» son obligatorios.

**`MeterValues`**

| Campo | Tipo | Regla |
|---|---|---|
| `session_id` | UUID | Opcional. |
| `driver_pseudo_id` | texto | Opcional. 64 dígitos hexadecimales en minúsculas: el HMAC-SHA256 del conductor. |
| `meter_wh` | entero | Contador acumulado de energía en Wh, de 0 a 2^63 − 1. |
| `power_w` | número | De 0 a 400 000 W. |
| `voltage_v` | número | De 0 a 1 000 V. |
| `current_a` | número | De 0 a 600 A. |
| `soc_pct` | número | Opcional. Estado de carga del vehículo, de 0 a 100. |
| `temperature_c` | número | Opcional. Finito. |

**`StatusNotification`**

| Campo | Tipo | Regla |
|---|---|---|
| `status` | texto | `ChargePointStatus` de OCPP 1.6: 9 valores, de `Available` a `Faulted`. |
| `error_code` | texto | `ChargePointErrorCode` de OCPP 1.6: 16 valores; `NoError` si no hay fallo. |
| `info` | texto | Opcional. De 1 a 50 caracteres. |

**`Heartbeat`**

| Campo | Tipo | Regla |
|---|---|---|
| `firmware_version` | texto | De 1 a 50 caracteres (el `CiString50Type` de OCPP). |
| `uptime_s` | entero | De 0 a 2^63 − 1. |
| `signal_dbm` | entero | Opcional. De −120 a 0. |

**`SessionStarted`**

| Campo | Tipo | Regla |
|---|---|---|
| `session_id` | UUID | |
| `driver_pseudo_id` | texto | 64 dígitos hexadecimales en minúsculas. |
| `pepper_version` | entero | De 1 a 2^63 − 1: qué versión del secreto *pepper* seudonimizó al conductor. |
| `id_tag_type` | texto | `RFID`, `APP` o `PLUG_AND_CHARGE`. |
| `meter_start_wh` | entero | De 0 a 2^63 − 1. |
| `tariff_id` | texto | De 1 a 36 caracteres: la clave de unión con `dim_tariff`. |

**`SessionEnded`**

| Campo | Tipo | Regla |
|---|---|---|
| `session_id` | UUID | |
| `driver_pseudo_id` | texto | 64 dígitos hexadecimales en minúsculas. |
| `meter_stop_wh` | entero | De 0 a 2^63 − 1. |
| `stop_reason` | texto | `Reason` de `StopTransaction` en OCPP 1.6: 11 valores. |
| `started_at` | fecha y hora | Cuándo empezó la sesión; nunca después de `event_time`. |

**`PaymentReceipt`**

| Campo | Tipo | Regla |
|---|---|---|
| `receipt_id` | UUID | |
| `session_id` | UUID | |
| `driver_pseudo_id` | texto | 64 dígitos hexadecimales en minúsculas. |
| `energy_kwh` | decimal | Hasta 12 dígitos, 3 de ellos decimales. |
| `tariff_id` | texto | Igual que en `SessionStarted`. |
| `price_energy` | decimal | En euros: hasta 12 dígitos, 2 de ellos decimales. |
| `price_time` | decimal | Igual que `price_energy`. |
| `price_total` | decimal | Igual que `price_energy`, y exactamente `price_energy + price_time`. |
| `currency` | texto | Siempre `EUR`. |
| `vat_rate` | decimal | De 0 a 1, hasta 5 dígitos y 4 decimales (`0.21` es el 21 %). |
| `payment_method` | texto | `CARD`, `APP_WALLET` o `RFID_CONTRACT`. |
| `status` | texto | `CAPTURED`, `FAILED` o `REFUNDED`. |

## Versionado

`schema_version` es `<mayor>.<menor>`.

- **Menor: solo añade y se tolera.** Un cambio menor añade campos opcionales; no quita, no renombra ni cambia el tipo o
  el sentido de ninguno. El lector ignora los campos que no conoce (los esquemas no llevan
  `additionalProperties: false`), así que el código que entiende `1.0` lee también `1.1` o `1.7`.
- **Lo que no cabe en un menor.** Un lector `1.0` rechaza lo que su contrato no prevé, así que tres cambios que parecen
  inocentes requieren una versión mayor: añadir un valor a una enumeración (`StopReason`, `ChargePointErrorCode`,
  `ChargePointStatus`, `IdTagType`, `PaymentMethod` o `PaymentStatus`), que rechaza con `VALIDATION_FAILED`; añadir un
  tipo de evento, que rechaza con `UNKNOWN_EVENT_TYPE`; y ampliar un rango o una longitud (los 8 conectores, los 50
  caracteres de `info`, los dígitos de un decimal), que también rechaza con `VALIDATION_FAILED`.
- **Otro mayor se rechaza.** Un mayor nuevo puede renombrar campos y añadir tipos de evento, así que el lector lo
  rechaza con `UNSUPPORTED_SCHEMA_VERSION` antes de mirar nada más. Los ficheros de esquema llevan el mayor en el
  nombre (`<EventType>.v1.json`), de modo que cada mayor tiene los suyos.
- **El mayor se compara como texto.** Por eso `01.0` cuenta como *otro* mayor (y es `UNSUPPORTED_SCHEMA_VERSION`) aunque
  numéricamente sea 1. También lo son `2.0`, `10.0` y `0.9`.
- Una versión que no tiene la forma `<mayor>.<menor>` con el mayor 1 y un menor numérico (`1`, `1.x`, `1.0.0`, vacía o
  un número JSON) no es de otro mayor sino un campo mal formado: `VALIDATION_FAILED`.

## Decimales, enteros y fechas en el cable

El decodificador no convierte tipos: un texto no es un entero, un número no es un texto y `true` no es un número.

- **Los decimales viajan como texto canónico**: `energy_kwh`, `price_energy`, `price_time`, `price_total` y `vat_rate`
  se escriben `"19.44"`, con dígitos y una fracción opcional (`^[0-9]+(\.[0-9]+)?$`), sin signo, exponente ni espacios.
  Nunca son un número JSON: un número pasaría antes por un `float` y perdería la escala y los dígitos del texto
  (`31.250` llegaría como `31.25`, y `123456789012345678.123456789` como `123456789012345680`). Los ceros finales se
  conservan pero no cuentan para los límites de dígitos (`19.440` vale como importe).
- **Los límites de dígitos** son los de la tabla de arriba: importes 12 dígitos con 2 decimales (hasta
  9 999 999 999,99), energía 12 con 3 (un contador en Wh dividido entre 1 000 es exacto) e IVA 5 con 4 entre 0 y 1. Se
  describen en el esquema JSON, y solo el decodificador los comprueba.
- **Los enteros caben en un `BIGINT`**: ninguno pasa de 2^63 − 1 (y cada campo tiene además el mínimo y el máximo de las
  tablas). Se escriben sin parte decimal ni exponente (`5`, no `5.0` ni `5e0`) y nunca como texto o booleano. Un campo
  `float` sí acepta un entero (`7360`).
- **Los textos libres tienen una longitud mínima y una máxima**: `firmware_version` e `info` de 1 a 50 caracteres y
  `tariff_id` de 1 a 36. Se cuentan caracteres y no bytes, igual que hacen `minLength` y `maxLength` en el esquema, y
  un texto vacío no se acepta (`info` sí puede faltar o valer `null`).
- **Las fechas tienen una sola forma**, la de RFC 3339: `2026-11-03T10:15:30.250Z` o `2026-11-03T12:15:30+02:00`, con la
  `T` y la `Z` en mayúsculas, segundos obligatorios, fracción opcional y una zona horaria obligatoria, que es `Z` o
  `±hh:mm` hasta `±18:00`: el límite de `java.time` y de Spark, que no acepta un offset mayor (los reales van de
  −12:00 a +14:00). Una fecha sin zona es ambigua y se rechaza, y también cualquier otra grafía que un analizador sí
  leería: los segundos desde la época (`1700000000`), un espacio en lugar de la `T`, sin segundos
  (`2026-11-03T10:15Z`), `+0200`, una coma para la fracción, un offset de más de 18 horas (`+23:59`) o de 60 minutos
  o más (`+02:60`, que Python leería como `+03:00`). El esquema las rechaza (y Spark no lee algunas, como la época, una
  fecha sin segundos o un offset de más de 18 horas: ver [DDL de Spark](#ddl-de-spark)), así que el decodificador las
  rechaza también. La
  fracción puede tener los dígitos que se quiera, pero el lector conserva los microsegundos y trunca el resto, igual que
  Spark. `encode_event` las escribe en UTC con `Z` y `decode_event` las normaliza a UTC; un objeto `datetime` de Python
  puede llevar cualquier offset, porque se convierte a UTC al construir el evento.
- **Los UUID** tienen una sola forma: 8-4-4-4-12 dígitos hexadecimales con guiones, en mayúsculas o minúsculas. Sin
  guiones, entre llaves o con el prefijo `urn:uuid:` no se aceptan.

## Topics, claves y cabeceras

`streamhouse.contracts.topics` es el registro de topics. El broker no crea topics por su cuenta (en el entorno local
`KAFKA_AUTO_CREATE_TOPICS_ENABLE` está en `false`), así que `ALL_TOPICS`, que suma la DLQ a los cinco de eventos, es lo
que hay que crear.

| Evento | Topic | Particiones | Retención | Clave |
|---|---|---|---|---|
| `MeterValues` | `ev.telemetry.meter_values` | 12 | 7 días | `charge_point_id` |
| `StatusNotification` | `ev.telemetry.status` | 6 | 7 días | `charge_point_id` |
| `Heartbeat` | `ev.telemetry.heartbeat` | 3 | 2 días | `charge_point_id` |
| `SessionStarted`, `SessionEnded` | `ev.transactions.sessions` | 6 | 30 días | `charge_point_id` |
| `PaymentReceipt` | `ev.transactions.payments` | 6 | 30 días | `payload.session_id` |
| (mensajes rechazados) | `ev.dlq` | 3 | 14 días | |

`topic_for(event_type)` y `key_for(event)` dan el topic y la clave. La clave es el texto UTF-8 del identificador, y se
lee con `key.decode()`.

**El orden solo está garantizado dentro de una partición de un topic.** Kafka ordena los mensajes de una partición, y
los que tienen la misma clave van a la misma partición. Por eso el inicio y el fin de una sesión, que comparten topic y
clave (el punto de carga), se leen en el orden en que se produjeron; y los recibos de una misma sesión (una captura y un
reembolso posterior) también, porque se reparten por sesión. No hay ningún orden entre topics distintos (una lectura de
`MeterValues` y el `SessionStarted` del mismo punto de carga pueden llegar al revés), ni entre claves distintas del
mismo topic. Además, el simulador inyectará a propósito eventos tardíos, desordenados y duplicados (sección 3 de la
especificación).

`build_headers(event, producer_id, trace_id=None)` devuelve las cabeceras del mensaje, con los valores en bytes UTF-8 y
en este orden:

| Cabecera | Valor |
|---|---|
| `schema_version` | La versión que lleva el evento. |
| `event_type` | El tipo del evento. Las dos primeras repiten lo que dice el valor, para enrutar o rechazar sin parsearlo. |
| `content_type` | `application/json`. |
| `producer_id` | Quién lo envía. |
| `trace_id` | Solo si se da: `None` omite la cabecera y cualquier texto, aunque esté vacío, la escribe. |

## Mensajes rechazados y DLQ

Un consumidor sobrevive a lo que envíe un dispositivo: `decode_event` solo lanza `ContractError`, con un motivo
tipificado (`decode_event_result` devuelve el mismo resultado sin lanzar). Los mensajes que incumplen el contrato no se
descartan: la query Silver los guarda en la tabla `silver_quarantine` (el registro de Kafka entero, con sus
coordenadas, `reason`, `detail` y `quarantined_at`; una sola vez, aunque un lote se repita) y los publica en `ev.dlq`
con su clave, su valor y sus cabeceras originales más `x-dlq-reason` con el motivo y `x-dlq-source` con las
coordenadas del original (`topic/partition/offset`), **al menos una vez**: un lote repetido tras una caída los vuelve
a publicar, y un consumidor quita esas copias deduplicando por `x-dlq-source` ([streaming.md](streaming.md#la-dlq)).

| Motivo | Cuándo |
|---|---|
| `INVALID_JSON` | El mensaje no es un objeto JSON. |
| `UNSUPPORTED_SCHEMA_VERSION` | El mayor de `schema_version` no es el 1. |
| `UNKNOWN_EVENT_TYPE` | Falta `event_type` o no es uno de los seis. |
| `VALIDATION_FAILED` | Falta un campo, tiene el tipo equivocado o incumple una regla. |

Se comprueban en este orden y el primero que falla decide el motivo. El `detail` lista la ruta y el problema de cada
campo (`payload.meter_wh: Input should be a valid integer`) y nunca repite un valor recibido: los mensajes llevan datos
personales seudonimizados y el `detail` se escribe en los logs y en la cuarentena. La DLQ no lleva el `detail`, solo el
motivo.

## Esquemas JSON

`schemas/<EventType>.v1.json` es el esquema (JSON Schema, Draft 2020-12) de cada uno de los seis tipos: lo que valida
cualquier productor, en cualquier lenguaje. Describen el cable, es decir, lo que escribe `encode_event` y lee
`decode_event`: los decimales son `string` con el patrón de arriba (y no el `number` o `string` que sacaría Pydantic por
defecto), los enteros llevan su `minimum` y su `maximum` de 64 bits, las fechas son `date-time` con zona y los UUID
`uuid`. Cada `format` lleva además un `pattern`, porque la mayoría de los validadores solo lo toman como anotación.

```python
import json
from jsonschema import Draft202012Validator

with open("schemas/MeterValues.v1.json", encoding="utf-8") as file:
    schema = json.load(file)

Draft202012Validator(schema).validate(json.loads(message))  # raises ValidationError
```

Se generan desde los modelos, no se editan a mano:

```bash
make schemas    # uv run streamhouse contracts export-schemas --out schemas
```

El contenido es determinista (claves ordenadas, sangría de dos espacios y un salto de línea final). Un test exporta los
esquemas a un directorio temporal y los compara byte a byte con `schemas/`, así que `make ci` falla si un modelo cambia
sin regenerarlos. Hay que regenerar tras tocar un campo, el docstring de un modelo (es la `description` del esquema) o
la versión de Pydantic.

**Lo que un esquema no puede decir.** Estas reglas solo las comprueba `decode_event`:

- `price_total` es exactamente `price_energy + price_time`, y `started_at` no es posterior a `event_time`.
- Cuántos dígitos tiene un decimal: el esquema da la sintaxis y su `description` los límites.
- Que la fecha exista, si el validador no comprueba `format`: el mes 13, la hora 24 y el segundo intercalar `23:59:60`
  tienen la forma de una fecha y el patrón los acepta. Tampoco dice que el instante exista en UTC:
  `0001-01-01T00:00:00+02:00` cae antes del año 1 al convertirlo. El decodificador rechaza todo eso. (El offset sí lo
  acota el patrón, hasta `±18:00` y con minutos por debajo de 60.)
- Que un entero no se escriba como `5.0`: para JSON Schema `5.0` es un entero.
- El límite de 64 bits en un validador que lee los números como `double` (JavaScript, por ejemplo): para él 2^63 y
  2^63 − 1 son el mismo número.

**Spark tampoco las comprueba.** `from_json` con el DDL solo comprueba tipos (y un miembro que no encaja deja a `NULL`
el `STRUCT` entero, ver [DDL de Spark](#ddl-de-spark)), y ninguna de las reglas de arriba se aplica. Por eso Silver no
valida con Spark: pasa cada mensaje por el decodificador
([ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md)).

No hay ninguna regla `produced_at ≥ event_time`, a propósito: los relojes de los puntos de carga se desvían, y esos
desfases son válidos por contrato.

Un detalle del validador `jsonschema` de Python, que vale para cualquier `pattern` (decimales, fechas, UUID, puntos de
carga, seudónimos y versiones): lee `$` también antes de un salto de línea final, así que `"19.44\n"` pasa el patrón
de un decimal, y un UUID seguido de `\n` el de un UUID, mientras que el decodificador los rechaza.

## DDL de Spark

`wire_ddl(model)` devuelve el esquema de Spark en DDL de un evento, con las columnas en el orden de los campos del
modelo. Es el que usan los jobs de streaming con `from_json`:

```python
from pyspark.sql import functions as F
from streamhouse.contracts import MeterValues, wire_ddl

events = kafka.select(
    F.from_json(F.col("value").cast("string"), wire_ddl(MeterValues)).alias("e")
).select("e.*")
```

Para `MeterValues` es esta cadena (aquí en varias líneas; la real es una sola):

```text
event_id STRING, event_type STRING, schema_version STRING, event_time STRING, produced_at STRING,
charge_point_id STRING, connector_id BIGINT,
payload STRUCT<session_id: STRING, driver_pseudo_id: STRING, meter_wh: BIGINT, power_w: DOUBLE,
               voltage_v: DOUBLE, current_a: DOUBLE, soc_pct: DOUBLE, temperature_c: DOUBLE>
```

Tipa el JSON tal como se escribe, no como lo guardará el lakehouse:

| En el contrato | En Spark |
|---|---|
| UUID, fecha y hora, decimal, enumeración y texto | `STRING` (Silver los convierte con `try_to_timestamp` o `try_cast(... AS DECIMAL(12,2))`) |
| Entero | `BIGINT` (el contrato lo acota a 64 bits) |
| Número de medida | `DOUBLE` |
| Booleano | `BOOLEAN` (hoy no hay ninguno) |
| `payload` | `STRUCT<campo: TIPO, ...>` |

**Un valor que no encaja no da un `NULL` limpio.** Con `from_json`, basta un miembro del `payload` que no case con su
tipo (un `BIGINT` que llega como texto) para que todo el `STRUCT` salga `NULL`, sin decir qué campo ni por qué. Y Spark
4 corre en modo ANSI, donde `to_timestamp` y `CAST` sobre un valor inválido no devuelven `NULL`: lanzan, y un solo
mensaje malo haría fallar el micro-lote una y otra vez. Por eso Silver valida con el decodificador del contrato y usa
siempre `try_to_timestamp` y `try_cast` ([ADR-0006](adr/0006-silver-valida-con-el-decodificador-del-contrato.md)).

El DDL no declara `NOT NULL`: todas las columnas aceptan `null`. `connector_id` es `BIGINT` también en
`Heartbeat`, donde siempre vale `null`, para que las siete columnas del sobre sean iguales en los seis tipos. El DDL
sale del mismo esquema JSON que se publica, así que los dos no pueden describir mensajes distintos.

`payload_ddl(model)` devuelve solo los campos del `payload`, escritos como columnas y salidos del mismo esquema JSON que
`wire_ddl` (no hay una segunda fuente de verdad). La capa Silver lo usa con `from_json` sobre `payload_json`, el
`payload` tal como viajó. Para `MeterValues`:

```text
session_id STRING, driver_pseudo_id STRING, meter_wh BIGINT, power_w DOUBLE, voltage_v DOUBLE, current_a DOUBLE,
soc_pct DOUBLE, temperature_c DOUBLE
```

Un test comprueba que `payload_ddl` coincide con el `STRUCT` de `wire_ddl` en los seis tipos y con este ejemplo.

Los tests del contrato fijan la cadena exacta de cada tipo sin Spark. Que Spark 4.1.4 la acepta lo comprueban los tests
de Silver (`tests/unit/streaming/silver/test_tables.py`, con el extra `streaming`), que leen con `payload_ddl` un evento
de cada uno de los seis tipos y comprueban sus valores.
