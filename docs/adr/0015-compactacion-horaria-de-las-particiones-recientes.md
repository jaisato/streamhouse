# 0015. Compactación horaria de las particiones recientes

- Estado: aceptado
- Fecha: 2026-11-13

## Contexto

Las queries de streaming escriben un commit por micro-lote en cada tabla, y hasta ahora la única compactación era el
`OPTIMIZE` de las 02:30 ([ADR-0008](0008-airflow-por-componentes-y-proxy-del-socket.md)). La partición del día crecía
sin parar hasta la noche: el `append` de Silver y el de los agregados de ventana dejaban un fichero por partición de
Spark (cuatro, `shuffle_partitions`) y de la tabla, y Bronze, uno por topic y lote. La API lee todo el día los ficheros
de la partición de hoy que no puede podar, a unos 0,7 ms por fichero (medido: 280 ms de mediana con 688 y 516 ms con
1 020); al final de un día serían unos 17 000 ficheros en una tabla de Silver, varios segundos por consulta
([api.md](../api.md#memoria-y-rendimiento-del-acceso-a-los-datos-pr-14)). Además, cada checkpoint del log Delta (cada
10 commits) lista todos los ficheros vivos de la tabla. Este ADR sustituye la previsión del
[ADR-0012](0012-acceso-del-titular-fuentes-frescura-y-formatos.md), que dejaba compactar cada hora para la fase
siguiente.

Las restricciones de siempre: un solo escritor Delta, así que la compactación corre dentro del driver como una
operación más del plano de control ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)); ninguna característica
de tabla nueva, para que DuckDB siga leyendo; y el streaming no se cae, no pierde ni duplica por una compactación. Las
queries solo hacen `append` en diez de las once tablas, pero en `charging_sessions` hacen un `MERGE` por lote (cada
5–6 s a 500 ev/s), que reescribe los ficheros de las sesiones que toca, también los de ayer tras la medianoche.

## Decisión

**Una operación `compact` del plano de control** (`POST /maintenance/compact`, `make compact`): un `OPTIMIZE` sin
Z-order (`executeCompaction`) de cada una de las once tablas, restringido a las particiones de ayer en adelante por su
primera columna de partición, y en `charging_sessions`, también a la partición `start_date` NULL, que crece como la de
hoy y que el `OPTIMIZE` nocturno no toca. Ayer, porque tras la medianoche aún le llegan los tardíos dentro de la marca
de agua (1 hora), las ventanas de los agregados, que se escriben más de 10 minutos después de su final, y las sesiones
empezadas ayer; las particiones más viejas solo reciben los pocos ficheros del backfill y siguen siendo del `OPTIMIZE`
de la noche.

**Solo los ficheros pequeños.** Mientras dura la pasada, y solo entonces, la sesión lleva
`spark.databricks.delta.optimize.minFileSize` = 32 MiB y `…maxFileSize` = 128 MiB (1 GiB los dos por defecto; no hay
opción por comando). Delta reescribe solo los ficheros de menos de 32 MiB, juntados en ficheros de hasta 128 MiB: lo que
una pasada junta por encima del umbral no se vuelve a reescribir. Con los valores por defecto, cada pasada reescribiría
todo lo que lleva el día, el fichero compactado de la hora anterior incluido. El Z-order y el tamaño final siguen siendo
del `OPTIMIZE` de las 02:30, que no cambia.

**Exclusión mutua con el `MERGE` de sesiones.** Cada `MERGE` de la query de sesiones toma `SESSIONS_MERGE_LOCK`, un
candado del proceso de Python del driver (el `foreachBatch` vuelve a él), durante el `MERGE` y sus reintentos; la
compactación de `charging_sessions`, y solo la de esa tabla, toma el mismo. Nunca se solapan. Un `MERGE` que espera al
candado un segundo o más lo registra (`merge_waited_for_compaction`).

**Un DAG propio a los :40**, `lakehouse_compaction_hourly`: el sensor del driver y después la operación, en el pool
`control_plane` y con 30 minutos de plazo. No es una tarea más tras el backfill de los :10: un backfill que falla y se
reintenta no debe parar la compactación ni al revés, y encadenarlas no ordena nada respecto a dbt, al que dispara el
asset del backfill. A los :40 queda a media hora del backfill, cuyos ficheros de hoy y de ayer junta, y lejos del
barrido de portabilidad de los :15. A las 02:40 y el domingo a las 03:40 puede esperar su turno detrás del `OPTIMIZE` o
del `VACUUM`.

**Un fichero por partición y commit en Silver y en los agregados.** `append_idempotent`, el `append` de cada tabla de
Silver, de la cuarentena, de `cp_metrics_1m` y de `site_power_15m`, escribe con la opción `optimizeWrite`: Delta reparte
las filas por partición antes de escribir. Bronze ya escribe así (propiedad de tabla), el `MERGE` también lo hace por su
cuenta, y el backfill deja sus ficheros a la compactación (los de hoy y ayer) o a la noche.

## Alternativas consideradas

- **Dejar que decidan las comprobaciones de conflictos de Delta**, con reintentos solo del lado del mantenimiento.
  Reproducido en local (Delta 4.4.1, 8 pruebas con `MERGE` seguidos): el `MERGE` perdió 3 veces y ganó al reintentar;
  la compactación ganó las 3 primeras (1,3–1,6 s) y, en cuanto tardó más que el intervalo entre dos `MERGE`, perdió las
  5 restantes en sus dos intentos (`ConcurrentDeleteReadException`) y quedó `skipped`. Pierde justo cuando hay algo que
  juntar, y ningún número de reintentos gana a un `MERGE` cada 5–6 s. Con el candado: 8 de 8 al primer intento, 0
  conflictos y una espera máxima del `MERGE` de 2,37 s. Las otras diez tablas no chocan con un `OPTIMIZE`: en otras dos
  pruebas, 59 `append` como los de Silver y 27 `OPTIMIZE` en 75 s, y 81 lotes del sumidero de Bronze con 26 `OPTIMIZE`,
  todo sin una excepción.
- **Compactar dentro del escritor, entre dos micro-lotes.** Sin eventos de sesiones no hay lotes (la query no tiene
  estado ni marca de agua) y la petición esperaría sin fin; el `OPTIMIZE` alargaría el lote dentro de la ventana de
  salud y correría en el pool de la query; y haría falta un canal de peticiones y respuestas entre el plano de control
  y la query.
- **La compactación automática de Delta** (`delta.autoOptimize.autoCompact`): ya descartada en Bronze, se disparaba tras
  casi cada lote y reescribía entera la partición del día
  ([streaming.md](../streaming.md#ficheros-pequeños-y-compactación)).
- **Z-order cada hora.** Un Z-order sin nada nuevo reescribe otra vez la partición entera; se queda en la noche.
- **Para el escritor, la propiedad de tabla o la conf de sesión.** La propiedad `delta.autoOptimize.optimizeWrite` solo
  llega a las tablas nuevas (`ensure_table` no toca una existente) y queda en el log; la conf
  `spark.databricks.delta.optimizeWrite.enabled` alcanzaría a todas las escrituras de la sesión. La opción vale para ese
  `append` y no se guarda.

## Consecuencias

- La partición del día de cada tabla tiene lo escrito desde la última pasada, más un fichero por hora ya compactada que
  pasó el umbral y uno más, en vez de crecer todo el día. Con un fichero por commit, una tabla de Silver recibe de 180
  a 450 ficheros por hora (3 commits por minuto con el tráfico del simulador, 7,5 a 500 ev/s): son estimaciones. En
  el día simulado a 500 ev/s, `silver_meter_values` llegó a 483, 433 y 394 ficheros antes de cada pasada y a 29, 26 y
  6 después, y ninguna de 7 600 lecturas de la API recibió `busy`
  ([performance.md](../performance.md#la-compactación-horaria-un-día-simulado)).
- Cada `append` de Silver y de los agregados cuesta un barajado más, que relee el micro-lote en caché, y escribe con una
  tarea por partición de la tabla en vez de cuatro.
- Más disco: cada pasada reescribe lo nuevo del día (y en las tablas pequeñas, todo lo que llevan de ayer y de hoy), y
  lo sustituido sigue en el almacén hasta el `VACUUM` semanal, de 7 a 14 días después. Es más disco que con solo el
  `OPTIMIZE` nocturno.
- Un lote de sesiones puede esperar a que acabe la compactación de su tabla (segundos); la línea
  `merge_waited_for_compaction` lo dice. Una pasada que coincide con otra operación da 409 a mano y espera turno en
  Airflow.
- `optimize` no toma el candado: solo reescribe sesiones de antes de hoy, y con el `MERGE` sigue como hasta ahora
  (reintentos `merge_conflict_retry`).
- Ni la opción ni una pasada escriben `metaData` ni `protocol` en el log: el protocolo sigue en (1, 2) y DuckDB lee las
  tablas igual.
- Sin Airflow, o con los DAG en pausa como en local, la partición del día vuelve a crecer hasta un `make compact`.
