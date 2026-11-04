# 0004. Defectos por defecto del simulador

- Estado: aceptado
- Fecha: 2026-11-04

## Contexto

Los eventos de una red de carga real llegan tarde, repetidos, desordenados, con el reloj del cargador desviado o
directamente rotos. El pipeline (validación contra el contrato, cuarentena en `ev.dlq`, deduplicación por `event_id`,
marcas de agua del streaming, informes de calidad) solo se puede demostrar si el simulador produce esos defectos, y la
demostración solo vale si se sabe cuántos defectos se inyectaron y de qué tipo: el manifiesto del productor guarda, por
cada mensaje, el `event_id`, el tipo de evento y el defecto, y el reconciliador lo cuadra con lo que llega a las tablas
y a la DLQ.

Hacían falta dos cosas: unos valores por defecto razonables, que no sean un número elegido al azar en el código, y una
semántica de los defectos que no dependa de la suerte (varios defectos sobre un mismo mensaje harían imposible saber
qué se midió). La inyección vive entre el simulador y el sink de Kafka (`streamhouse.producer.faults`): el simulador
no sabe nada de defectos.

## Decisión

**Un defecto por registro.** Cada evento recibe como mucho un `FaultKind`. Si varios pudieran aplicarse, gana el primero
de este orden de precedencia: `MALFORMED > DUPLICATE > VERY_LATE > LATE > OUT_OF_ORDER > CLOCK_SKEW > POWER_OUTLIER >
SOC_NULL > NONE`. Se implementa con un único sorteo uniforme por evento repartido en intervalos consecutivos, uno por
defecto y tan ancho como su tasa, en ese orden. Los defectos son así excluyentes y cada tasa se reproduce tal como se
configura sobre la población a la que se aplica: `SOC_NULL` y `POWER_OUTLIER` solo existen en `MeterValues` y su tasa se
mide sobre ellos; los demás se aplican a todos los tipos de evento. Con `FaultConfig` las tasas de un `MeterValues` no
pueden sumar más de 1.

| Defecto | Por defecto | Qué hace |
|---|---|---|
| `NONE` | el resto | `emit_at = event_time`; el registro es el evento codificado sin tocar. |
| `LATE` | 2 % | `emit_at = event_time + U(1, 30) min` y `produced_at = emit_at`: el dispositivo envía al reconectarse. |
| `VERY_LATE` | 0,3 % | Igual que `LATE`, con `U(1, 3) h`. |
| `OUT_OF_ORDER` | 5 % | `emit_at = event_time + U(0, 60) s`; `produced_at` no cambia (reordenación en el transporte). |
| `DUPLICATE` | 1 % | El original sale como `NONE` y se añade una copia byte a byte idéntica (mismo `event_id`, valor y cabeceras) con `emit_at = original + U(0, 5) s`. La copia lleva `DUPLICATE`. |
| `MALFORMED` | 0,5 % | El valor se rompe de una de cinco formas, a partes iguales, de modo que la DLQ recibe todos los motivos de `ContractErrorReason`: JSON truncado (`INVALID_JSON`), campo obligatorio ausente (`VALIDATION_FAILED`), tipo JSON erróneo en `event_time`, `charge_point_id` o `meter_wh` (`VALIDATION_FAILED`), `schema_version` `"9.0"` (`UNSUPPORTED_SCHEMA_VERSION`) y `event_type` `"BootNotification"`, un mensaje real de OCPP que el contrato no recoge (`UNKNOWN_EVENT_TYPE`); las cabeceras `schema_version` y `event_type` repiten lo que dice el cuerpo. El registro conserva el `event_id` y el `event_type` del evento origen aunque el valor ya no los lleve. |
| `CLOCK_SKEW` | N(0, 2 s) a todos; 0,5 % de dispositivos a +5 min | Ver abajo. |
| `SOC_NULL` | 30 % de los `MeterValues` | `soc_pct = None`. Si ya era `None` el valor no cambia, pero el registro cuenta como `SOC_NULL`. |
| `POWER_OUTLIER` | 0,1 % de los `MeterValues` | `power_w` se multiplica por `U(1,5; 3)` y se acota a 400 000 W. El original ya cumple el límite del modelo de cargador, así que el resultado es como mucho 3 veces ese límite y sigue pasando el contrato. |

Los tiempos son relativos al instante en que el evento ocurrió de verdad, no al reloj del dispositivo: un registro `NONE`
sale a su `event_time` original.

**Reloj del dispositivo.** A `event_time` de todos los registros, sea cual sea su etiqueta, se le suma un desfase
gaussiano `N(0, 2 s)`, y a `payload.started_at` de un `SessionEnded` el mismo desfase, de modo que `started_at ≤
event_time` se mantiene aunque el desfase sea negativo. Además, el 0,5 % de los puntos de carga lleva un desfase
constante de +5 min: se decide con el RNG la primera vez que se ve su `charge_point_id` y se recuerda, y los registros
de esos dispositivos que ningún defecto de mayor precedencia haya reclamado llevan la etiqueta `CLOCK_SKEW` (y ocupan
el sitio de `POWER_OUTLIER` y `SOC_NULL`). `produced_at` no se desplaza nunca. Por eso la tasa de registros con
etiqueta `CLOCK_SKEW` es la proporción de dispositivos afectados, no un parámetro del sorteo.

**Ráfaga como reconexión.** La ráfaga es otro defecto más y se configura en la sección `burst` (`BurstSchedule(every_s=600,
duration_s=30, multiplier=10)`). Modela un corte seguido de una reconexión: durante los `duration_s × (multiplier − 1)`
segundos previos a cada ventana los dispositivos retienen sus registros (`multiplier_at` vale `0.0`, y el runner no emite
nada), en la ventana de `duration_s` segundos sueltan lo retenido y lo nuevo a `multiplier` veces la tasa
(`multiplier_at` vale `multiplier`) y el resto del tiempo todo fluye con normalidad (`1.0`). Lo retenido es justo lo
que la ráfaga emite de más, así que la tasa media no cambia. Las fases se alinean al epoch Unix (`t.timestamp() %
every_s`), con lo que son deterministas y estables entre reinicios, y `every_s` debe ser al menos `duration_s ×
multiplier`. A diferencia de una ráfaga que adelantara eventos futuros, aquí un `event_time` nunca queda por delante
del momento de emisión: el pico es de llegada, no de generación, y los datos retenidos aparecen como tardíos de unos
segundos o minutos.

## Alternativas consideradas

- **Defectos independientes que se acumulan en un mismo mensaje.** Es lo más realista, pero un mensaje podría ser
  duplicado, tardío y con el reloj desviado a la vez, y entonces el manifiesto no diría qué esperar de cada uno ni se
  podría comprobar cada tasa por separado. Con un defecto por registro, cada tasa se mide sobre su población y los
  contadores del reconciliador cuadran.
- **Sorteos independientes en cascada** (primero `MALFORMED`, luego `DUPLICATE` sobre el resto...). Cada defecto de menor
  precedencia saldría por debajo de su tasa, en proporción a lo que los anteriores se hayan quedado. Un solo sorteo
  repartido en intervalos evita ese sesgo.
- **Ráfaga que adelanta eventos** (generar `multiplier` veces la tasa durante la ventana). Obligaría a emitir eventos
  con `event_time` futuro o a cambiar la tasa media del simulador, y el resto del pipeline (marcas de agua, informes de
  frescura) leería esos eventos como defectos que no son.
- **Desfase solo en los dispositivos afectados.** Un reloj perfecto en el 99,5 % restante no es realista y deja sin
  probar la tolerancia de ±2 s habitual.

## Consecuencias

- Cada mensaje del manifiesto lleva uno de nueve valores de `FaultKind`. `tests/unit/producer/test_faults.py` comprueba,
  con 100 000 eventos, que el número de registros de cada defecto está a menos de
  `max(15 % de lo esperado, 4 × √(n·p·(1−p)))` de la tasa configurada, donde `n` es la población a la que se aplica
  (todos los eventos, o los `MeterValues` en `SOC_NULL` y `POWER_OUTLIER`): el 15 % del plan vale para los defectos
  frecuentes, y las cuatro desviaciones típicas binomiales evitan que un defecto raro, como el 0,1 % de `POWER_OUTLIER`,
  falle por ruido de muestreo con cualquier semilla.
- Los registros `DUPLICATE` son registros adicionales: con `duplicate_rate = 0,01` se emite aproximadamente un 1 % más
  de mensajes que eventos simulados.
- Un `LATE` o `VERY_LATE` lleva `produced_at` igual a su `emit_at`, de modo que el retraso se ve en
  `produced_at − event_time` y no hay que mirar el manifiesto para detectarlo; `OUT_OF_ORDER` conserva el
  `produced_at` original y solo se nota en el orden de llegada.
- Un `CLOCK_SKEW` de +5 min deja `event_time` hasta 5 minutos por delante de `produced_at` y de la hora de emisión:
  es el defecto, y el streaming tiene que tolerarlo o llevarlo a calidad, no descartarlo en silencio.
- La semántica de la ráfaga es una convención del simulador, no un comportamiento de Kafka: el runner decide qué hace
  con `multiplier_at` (retener con `0.0`, emitir todo lo vencido con `1.0` y vaciar la cola a `tasa × multiplier` en la
  ventana).

## Cómo cambiar los valores

Los valores de arriba son los de `FaultConfig` y también los de `config/faults.yaml`, que los repite con comentarios. Para
cambiarlos se copia ese fichero, se editan solo las claves que interesen (las ausentes mantienen el valor por defecto) y
se pasa con `streamhouse produce --faults mi-faults.yaml`. Una clave desconocida, una tasa fuera de `[0, 1]` o una
ráfaga con `duration_s × multiplier > every_s` hacen fallar la carga con un mensaje que nombra el problema. `burst:
{enabled: false}` desactiva la ráfaga, y poner a `0` todas las tasas (con `skew_sigma_s` y `skew_device_share` también a
`0`) deja un flujo sin defectos. Cambiar un valor por defecto del código exige actualizar este ADR en el mismo cambio.
