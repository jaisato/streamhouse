# 0007. Ventanas, sesiones y backfill dentro del driver único

- Estado: aceptado
- Fecha: 2026-11-07

## Contexto

Sobre Silver hacen falta tres agregados que leerán Gold y la API: la energía y la potencia de cada conector minuto a
minuto, la potencia de cada sitio en ventanas de 15 minutos y una fila por sesión de carga. También hace falta
mantener las tablas (compactar, limpiar ficheros, aplicar la retención) y recuperar lo que Silver descarta por tardío.
Varias restricciones condicionan cómo:

- **Los eventos no llevan el sitio ni el modelo.** Un `MeterValues` trae el punto de carga y el conector, no el sitio
  al que pertenece. Esa relación solo la conoce el simulador, que genera la red.
- **Un solo escritor Delta** ([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)). Toda escritura en una tabla
  Delta sale del driver de streaming: ni el productor ni un proceso de mantenimiento aparte pueden hacer commits.
- **Tardíos y deduplicación.** Silver descarta lo que llega más tarde que su marca de agua de 1 hora
  ([ADR-0006](0006-silver-valida-con-el-decodificador-del-contrato.md)). Lo descartado sigue en Bronze, y algo tiene
  que volver a meterlo en Silver sin duplicar nada.
- **La energía sale de un contador muestreado.** `meter_wh` es un contador que el punto de carga lee cada 10 s. La
  energía de un minuto es su última lectura menos la última del minuto anterior. Si solo se restan las lecturas de
  dentro del minuto (máximo menos mínimo), se pierde el tramo entre la última lectura de un minuto y la primera del
  siguiente: con una lectura cada 10 s, alrededor de una sexta parte (un 17 %) de la energía.
- **La idempotencia de un `MERGE`.** Las opciones `txnAppId`/`txnVersion` del escritor que hacen idempotentes los
  `append` de Bronze y Silver no se aplican a un `MERGE`, y una sesión se completa con eventos que llegan en momentos
  distintos (inicio, final y recibo de pago), a veces en otro orden.

## Decisión

**La referencia de la red es Parquet plano que exporta el productor.** Al arrancar, y antes de producir,
`streamhouse produce` escribe `charge_points`, `sites` y `tariffs` en `s3://lakehouse/reference/<tabla>/`, sin log de
Delta. Escribe la parte nueva y después borra las viejas, así que la tabla nunca queda sin fichero. Las dos queries que
la usan la vuelven a leer en cada micro-lote que escribe; si aún no existe, el driver lo reintenta al arrancar como
cualquier otra dependencia caída. No es un DataFrame estático dentro del plan del stream: Spark guardaría el listado
de ficheros (ruta y tamaño) del arranque, y una referencia reexportada más grande con el mismo nombre de fichero (el
productor reiniciado con otra `--rate`) dejaría de unir nada, en silencio, desde ese momento.

**Cubos de 1 minuto con doble asignación** (`cp_metrics_1m`). Cada lectura se asigna dos veces antes de la ventana: a
su propio minuto y, como lectura anterior, al minuto siguiente (con un `explode` sobre un array de dos elementos, en
una sola pasada por la fuente). La energía de un cubo es su última lectura menos la última del minuto previo. Sin
lectura previa (el primer minuto de una sesión), o con una mayor que la última del minuto (el contador se ha
reiniciado), el cubo cuenta dentro de sí mismo, y nunca da un valor negativo. La ventana y la marca de agua van sobre
`min(event_time, kafka_timestamp)`, como en Silver. La marca de agua propia es de 10 minutos
(`STREAMHOUSE_STREAMING_WINDOW_WATERMARK`).

**Ventanas de sitio a partir de los cubos** (`site_power_15m`). Una segunda query lee `cp_metrics_1m` como fuente Delta
y agrega, en el stream, ventanas de 15 minutos que se deslizan cada 5 **por punto de carga**, con una marca de agua de
1 minuto (`STREAMHOUSE_STREAMING_AGGREGATION_WATERMARK`): la energía, la suma de potencia por muestras, las muestras y
el conjunto de sus conectores. En `foreachBatch`, cada lote que cierra ventanas lee `charge_points` tal como está, la
une y suma por sitio. Cada micro-lote lee commits enteros de `cp_metrics_1m`, de hasta 10 000 ficheros. Desviación del
plan: el plan unía la referencia dentro del stream y contaba `active_connectors` con `approx_count_distinct`; unirla
por lote corrige la referencia congelada del arranque, y la cuenta pasa a ser exacta (los conectores son de un solo
punto de carga, así que la suma de los conjuntos por punto de carga es la cuenta de conectores distintos del sitio).

**Sesiones por `MERGE` que solo rellena** (`charging_sessions`). Una query sin estado ni marca de agua une como flujos
las tres tablas de sesión de Silver. Reduce cada micro-lote a una fila por `session_id` y la funde con la tabla:
una fila nueva se inserta, y una existente solo rellena lo que aún es NULL, así que gana el primer valor conocido. La
idempotencia viene de las confs de sesión `spark.databricks.delta.write.txnAppId` y `...txnVersion`, que el `MERGE` sí
respeta. Se fijan solo durante el merge y se limpian después, también si falla. Un conflicto de commit se reintenta,
salvo `ConcurrentTransactionException`, que significa otro escritor con el mismo `txnAppId`.

**El plano de control vive dentro del driver.** Un servidor HTTP de la biblioteca estándar, en un hilo del driver,
expone la salud de las queries y cuatro operaciones: `OPTIMIZE`, `VACUUM`, la retención y el backfill. Todas las
peticiones llevan un token. Las operaciones corren de una en una, en el pool FAIR `maintenance`, sobre la misma sesión
de Spark que las queries: siguen siendo el único escritor.

**El backfill solo relee lo que Silver ya ha consumido.** El backfill no espera un tiempo fijo antes de leer. Lee el
checkpoint de Silver: la versión de Bronze de su último lote confirmado (V) y la marca de agua de ese lote (W). Toma de
Bronze, en la versión V − 1, lo ingerido en las últimas horas, lo valida con el contrato y añade a cada tabla de Silver
los eventos con `event_time < W` que le faltan. Los rechazados que faltan van a la cuarentena. Cualquier copia
posterior de esos eventos ya está por debajo de la marca de agua de Silver, que solo crece, así que el stream nunca la
volverá a insertar.

## Alternativas consideradas

- **La referencia como tabla Delta.** El productor sería un segundo escritor Delta, lo que rompe el ADR-0005. Escribirla
  desde el driver le obligaría a conocer la red del simulador.
- **La energía como máximo menos mínimo dentro del minuto.** Es lo más sencillo, pero pierde el tramo entre minutos:
  alrededor de un 17 % con lecturas cada 10 s (en un test, 38 de 347 Wh, un 11 %, con incrementos irregulares).
- **`transformWithState` o un self-join stream-stream** para llevar la última lectura de cada conector. Es exacto, pero
  añade un segundo operador con estado (o un join con estado en los dos lados) y su vida útil. La doble asignación
  consigue lo mismo dentro de la agregación de ventana que ya existe.
- **Las dos agregaciones encadenadas en una sola query.** Dos operadores con estado seguidos, con marcas de agua que se
  propagan entre ellos, son más difíciles de razonar y de reiniciar. Leer los cubos como Silver lee Bronze deja cada
  query con un solo operador y su propio checkpoint.
- **Las sesiones con un operador con estado** que espere el inicio, el final y el recibo. Haría falta un plazo para las
  sesiones incompletas, y un recibo que llegara después del plazo se perdería. El `MERGE` sin estado no expira nada: la
  fila se completa cuando llega lo que falte.
- **Un proceso de mantenimiento aparte** (un job de Spark lanzado por Airflow). Sería un segundo escritor Delta mientras
  el driver escribe: el ADR-0005 lo descarta.
- **Un backfill con un periodo de espera fijo** (releer lo que lleva más de una marca de agua en Bronze). Compite con el
  stream: si Silver va con retraso, el backfill inserta un evento que Silver aún no ha leído y que después Silver vuelve
  a insertar. Tomar la posición del checkpoint de Silver elimina esa carrera.

## Consecuencias

- **Latencias.** Un cubo de 1 minuto se escribe una vez, cuando la marca de agua pasa su final: unos 10 minutos
  después (la marca de agua más un disparador). Una ventana de sitio sale de uno a dos minutos después de su último
  cubo, unos 13 minutos después de su final. Una sesión aparece un disparador después de que Silver escriba su
  primer evento. Medido en compose: los cubos, 11,5–12,5 minutos después de su minuto; las sesiones, un lote de unos
  5 s después de Silver ([streaming.md](../streaming.md#agregados-y-sesiones)).
- **Estado.** `cp_metrics_1m` guarda en RocksDB los cubos abiertos de cada conector activo durante la marca de agua,
  unos once o doce por conector (cada lectura alimenta dos). `site_power_15m` guarda las tres ventanas abiertas de cada
  punto de carga, con el conjunto de sus conectores (unos pocos enteros). `charging_sessions` no guarda estado: el
  estado es la propia tabla.
- **Once tablas.** Bronze, las seis de Silver, la cuarentena y los tres agregados (`cp_metrics_1m`, `site_power_15m` y
  `charging_sessions`), todas con el protocolo Delta (1, 2) que lee DuckDB. Cinco queries en un driver.
- **Procedimientos.** Hay que ejecutar el mantenimiento: `OPTIMIZE` y la retención a diario, `VACUUM` cada semana y el
  backfill cada hora. Hasta la PR 10 se lanzan a mano (`make optimize`, `make backfill`…); después, desde Airflow,
  contra el plano de control. Reiniciar `cp_metrics_1m` obliga a reiniciar `site_power_15m`, que lee su tabla
  ([streaming.md](../streaming.md#checkpoints-y-reinicios)).
- **Límites.** Un evento que llega más tarde que la marca de agua de una ventana (10 minutos los cubos, 1 minuto los
  sitios) no entra en los agregados en streaming, tampoco si lo trae el backfill. Gold (dbt, PR 10) recalcula desde
  Silver en batch. La energía de un cubo es exacta sobre las lecturas recibidas si cada minuto tiene al menos una: un
  minuto sin lecturas dentro de una sesión pierde el incremento a través de él. Spark decide si algo llega tarde por el
  **final de su ventana** frente a la marca de agua del lote anterior, no por el retraso de la propia lectura. Con W la
  marca de agua de los cubos, una lectura se pierde de la energía cuando, al llegar, la marca de agua está en
  [final de su minuto, final + 1 minuto) (su propio retraso, entonces, en cualquier punto de [W, W + 2 minutos), según
  el segundo del minuto en que se tomó) y es posterior a todas las lecturas de su minuto que entraron en el cubo
  cerrado: su copia propia ya no entra en su cubo, pero su copia «anterior», cuyo cubo acaba un minuto después, sí
  entra en el siguiente, que cuenta desde ella. Se pierde un intervalo de muestreo de energía. Fuera de esa banda no se
  pierde nada: antes entran las dos copias, después se descartan las dos. Es inherente a la doble asignación, y Gold
  recalcula la energía exacta desde Silver. En compose, 6 de 489 series de 15 minutos, unos 50 Wh cada una; las otras
  483 cuadraban al vatio-hora con Silver. Un punto de carga que falta en la referencia no cuenta para ningún sitio en
  los lotes que se escriben mientras falte; cuenta desde el primer lote que lee una referencia que lo tiene.
- **Sesiones parciales.** Un final sin inicio (el inicio llegó después o es anterior a un arranque en caliente) deja una
  fila con `started_at` del propio final. Un recibo que llega el primero deja una fila sin `started_at`, en la
  partición `start_date` NULL, que DuckDB lee. Las dos se completan cuando llega lo que falta.
