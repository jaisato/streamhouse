# 0016. Observabilidad y memoria del worker

- Estado: aceptado
- Fecha: 2026-11-14

## Contexto

Con el streaming, Airflow, Gold, la calidad, la API de portabilidad, el cuadro de mando y la compactación horaria en
marcha, faltaban cuatro piezas antes de preparar el despliegue de producción en un único servidor de 16 GB
([ADR-0001](0001-stack-y-alcance.md)):

1. **Visibilidad sin entrar a los contenedores ni añadir demonios.** Diagnosticar un retraso de Kafka por topic, el
   crecimiento del estado de RocksDB, una operación de mantenimiento fallida horas antes, la espera del cerrojo de la
   cadena de auditoría, el atasco del trabajador de exportaciones o el envejecimiento del ancla exigía ejecutar órdenes
   dentro de los contenedores o cruzar logs con formatos distintos (JSON de `structlog` en Python frente a texto plano
   en la JVM de Spark y en Streamlit). A la vez, desplegar Prometheus, Alertmanager y Grafana añadiría varios procesos
   de larga duración que no caben en el presupuesto de memoria de `v0.1.0`.
2. **Saltos del reloj de pared.** En el entorno de referencia (WSL 2), el reloj de pared dio 321 saltos hacia delante
   (hasta +13,1 s, unos +2,7 s cada 30 s) y 2 hacia atrás (hasta −9,1 s) durante el día simulado
   ([performance.md](../performance.md#el-reloj)). Cualquier ventana de salud o de inactividad calculada restando marcas
   de pared puede dar edades negativas o declarar caída una query sana.
3. **Reescritura nocturna creciente en Silver.** En Delta OSS, un `OPTIMIZE … ZORDER BY` reescribe todos los ficheros de
   cada partición seleccionada aunque no haya entrado nada nuevo. Cuatro tablas de Silver (`silver_meter_values`,
   `silver_session_started`, `silver_session_ended` y `silver_payment_receipts`) declaraban Z-order sin filtro de
   partición y sin retención por antigüedad: cada noche se reescribía un día más (unos 0,13 GB/día a 50 ev/s, ~12 GB
   cada noche al día 90) y, con el `VACUUM` semanal de 168 h, el almacén retenía unas ocho copias de lo vivo (~95 GB de
   un disco de 160 GB). Además, optimizar ayer en `charging_sessions` sin tomar `SESSIONS_MERGE_LOCK` chocaba con los
   `MERGE` continuos cuando tardaba más de 5–6 s
   ([ADR-0015](0015-compactacion-horaria-de-las-particiones-recientes.md)).
4. **La memoria del worker y el presupuesto de producción.** La prueba de resistencia de 45 minutos dejó abierta por qué
   `spark-worker` subía hasta 3,45 GiB de 3,5 GB. El día simulado de la compactación (190 minutos a 500 ev/s, con el
   worker medido a 4,5 GB y sin swap en los servicios con límite; `docs/perf/perf-day.json`) midió minuto a minuto
   `docker stats`, el cgroup v2 (`anon`, `file`, `memory.peak`, `max`, `oom_kill`) y el estado declarado por Spark.

## Decisión

**1. `/metrics` en el driver y en la API, sin procesos nuevos, y una sola fuente por servicio.**

- El plano de control del driver expone `GET /metrics` con los tokens existentes (completo y de solo lectura),
  renderizado con un módulo propio de la biblioteca estándar (`streamhouse.observability.exposition`) para no añadir
  dependencias a la imagen de Spark. Sirve el estado y la edad monótona de cada query, la memoria y las filas de los
  operadores de estado, las filas descartadas por la marca de agua, el retraso de Kafka por topic en `bronze`, las
  operaciones en curso y el último resultado por operación (`maintenance.last_by_op`), los latidos retenidos, las
  esperas ≥ 1 s de `SESSIONS_MERGE_LOCK` y el montón de la JVM del driver leído por Py4J (`Runtime.getRuntime()`).
  Responde 200 con lo que tenga incluso mientras `/health` devuelve 503.
- La API expone `GET /metrics` con `prometheus-client` en un `CollectorRegistry` aislado por aplicación (sin
  `_created`),
  incluyendo `ProcessCollector` (memoria residente y descriptores del proceso uvicorn, sin tocar el pool de DuckDB),
  peticiones y latencias por plantilla de ruta, errores por código, rechazos 401 por causa (`KeyStore.check`), tiempos
  de `AuditLog.append` y de espera de su bloqueo consultivo, verificaciones de auditoría, ocupación y rechazos `busy` de
  ambos `DuckPool` (`queries` y `exports`), bytes de PyArrow, cola y trabajador de exportaciones (caché de 15 s) y el
  estado/edad del ancla de auditoría refrescado en un hilo demonio cada 5 minutos (`AnchorWatch`) para no bloquear en
  S3. Se protege con un token Bearer propio opcional (`STREAMHOUSE_API_METRICS_TOKEN`, fuera de OpenAPI y del limitador
  de claves; sin él devuelve 404).
- Para no leer dos veces el mismo servicio ni exigir `prometheus-client` en Airflow ni en el extra `dashboard`, tanto el
  DAG `streaming_health` como la página Salud consultan solo `GET /health` del driver (ampliado con los mismos datos) y
  `GET /ready` + `GET /metrics` de la API, analizando el texto con `exposition.parse` (biblioteca estándar).

**2. Un formato de log JSON con cinco claves y un texto de error común.**

- Todos los procesos propios emiten una línea JSON con `timestamp` (UTC con `Z`), `level`, `service`, `logger` y
  `event`: `configure_logging` impone `service` (`STREAMHOUSE_SERVICE`), captura `warnings` y limpia
  `usuario:contraseña@` de toda cadena y traza; la imagen de Spark hornea `log4j2.properties` con `JsonTemplateLayout` y
  la misma plantilla;
  el lanzador `streamhouse.dashboard.launch` redirige los loggers de Streamlit al manejador del proyecto; y las tareas
  Docker de Airflow fijan `STREAMHOUSE_SERVICE=airflow-task`. Kafka, SeaweedFS, Postgres, `docker-socket-proxy`,
  `kafka-ui` y los demonios de Airflow conservan su formato nativo documentado.
- `streamhouse.error_text` (biblioteca estándar) unifica el recorte de errores sin credenciales y sustituye las
  ubicaciones internas en el texto completo antes de quedarse con la primera línea.

**3. Reloj monótono para toda edad y duración interna.**

- `ProgressListener` mide `age_s`, `last_input_age_s` y la ventana `healthy` con `time.monotonic` (inyectable en tests).
  La API mide latencias y esperas con `time.perf_counter`, y el guion del día simulado mide sus ventanas y el productor
  con reloj monótono. Solo se usa reloj de pared donde se resta una marca persistida en Postgres o en S3 (`created_at`
  de exportaciones, `written_at` del ancla) o donde Spark entrega `batchDuration`.

**4. Alertas compartidas en `streaming_health` y en Salud, con webhook firmado opcional.**

- Una función pura (`alerts.evaluate`, 10 reglas con resúmenes fijos en castellano y etiquetas saneadas) gobierna tanto
  `streaming_health` (`check_health` con 2 reintentos a 2 min → `[notify_if_unhealthy, health_ok]`, donde
  `notify_if_unhealthy` usa `trigger_rule="one_failed"` y `health_ok` preserva el fallo del DAG) como la página Salud
  (que se refresca sola cada 10 s con `st.fragment` y no guarda errores en caché), leyendo los mismos umbrales de
  `x-alert-thresholds`.
- `WebhookNotifier` envía `POST` HTTPS sin redirecciones con `X-Streamhouse-Timestamp` y
  `X-Streamhouse-Signature: sha256=<HMAC-SHA256(secreto, timestamp + "." + cuerpo)>`. En `v0.1.0` queda apagado por
  defecto mientras el operador no defina una URL y un secreto de al menos 32 caracteres: el scheduler tiene acceso al
  token completo, la base, S3 y el proxy del socket, así que no se le abre salida a Internet sin necesidad.

**5. Z-order nocturno limitado a ayer y compactación sin Z-order de lo anterior.**

- En las cinco tablas que declaran `z_order` (las cuatro de Silver con `driver_pseudo_id` y `charging_sessions`),
  `POST /maintenance/optimize` hace dos pasos: (a) `executeZOrderBy` solo sobre **ayer** (`<col> >= DATE'<ayer>' AND
  <col> < DATE'<hoy>'`), dejando **hoy** para la compactación horaria (un fichero pequeño ordenado a las 02:30 lo
  volvería a juntar la pasada de las 02:40), y tomando `SESSIONS_MERGE_LOCK` en `charging_sessions`; y (b)
  `executeCompaction` sin Z-order sobre `< DATE'<ayer>'` con los umbrales de 32 MiB / 128 MiB, que junta los ficheros
  pequeños de rellenos tardíos y salta las particiones ya compactadas.

**6. Regla de dimensionamiento de memoria y lectura del día simulado (sin tocar `compose.yaml` en esta PR).**

- La regla escrita en `scripts/perf.py --day` toma minuto a minuto `W` (`docker stats` de `spark-worker`), `D`
  (`streaming`) y `R` (suma del estado de `silver`, `cp_metrics_1m` y `site_power_15m`): exige pendiente en `[90, 190]`
  ≤ +1 MiB/min en `W` y `D`, ningún `oom_kill`, reinicio ni bajada de `memory.peak`, y propone por contenedor
  `máx(actual, ceil64(1,25 × pico en [60, 190]))` con suelo de 128 MiB. Para el servidor de 16 GB, el presupuesto de la
  PR 18 exige `Σ límites de larga duración + 1 536 MiB (una tarea Docker de Airflow) ≤ 13 312 MiB (13 GiB)`, con
  `memswap_limit` igual al límite.
- En el día simulado a 500 ev/s (`docs/perf/perf-day.json`), el veredicto fue **`stop: "invalid"`**: `spark-worker`
  superó los 3 584 MiB de compose hacia el minuto 43, llegó al tope de medida de 4,5 GB (4 584 MiB en `docker stats`,
  4 609 MiB en el cgroup, 4 471 MiB anónimos) y sufrió **cuatro `oom_kill` de ejecutores** (dos al arrancar pasadas de
  compactación), mientras `R` se quedó plano en **129,5 MiB de pico** (−0,02 MiB/min). Además, `api` dio un escalón en
  el minuto 115 y subió a +6,05 MiB/min hasta 966 MiB (sin meseta), y `objectstore` (4 834 MiB, 1 043 MiB anónimos) y
  `kafka` (1 341 MiB, 747 MiB anónimos) acumularon caché de páginas al no tener límite.
- Sumando los límites actuales de los servicios de larga duración que `--day` no levanta (`dashboard` 768,
  `docker-socket-proxy` 64, `airflow-apiserver` 1 024, `airflow-scheduler` 1 024 y `airflow-dag-processor` 768 =
  **3 648 MiB**) más los **1 536 MiB** de una tarea de Airflow, las cifras a 500 ev/s **no caben en 13 GiB** en ninguna
  de las dos variantes ([performance.md](../performance.md#dimensionamiento-para-producción)):
  - con `docker stats` en `[60, 190]`: `18 688 + 3 648 + 1 536 = 23 872 MiB` (**23,31 GiB**, **+10 560 MiB** sobre
    13 GiB; 23 552 MiB sin `producer`);
  - usando el pico de memoria anónima para los cuatro servicios hoy sin límite (`kafka` 960, `objectstore` 1 344,
    `postgres` 128, `producer` 320): `14 528 + 3 648 + 1 536 = 19 712 MiB` (**19,25 GiB**, **+6 400 MiB** sobre 13 GiB;
    19 392 MiB sin `producer`).
- Por tanto, esta PR **no modifica ningún límite de `compose.yaml`**: acota en disco el `backfill` que murió en el día
  simulado (`StorageLevel.DISK_ONLY`, lotes de 1 000 filas), instrumenta el desglose por proceso del worker
  (`worker_processes`) y la memoria residente de `api` (`ProcessCollector`), comprueba en una carga aislada de 40
  minutos (`--baseline`) que la observabilidad no desplaza la memoria, y deja el recorte y la tabla definitiva de
  límites a la PR 18 medida a los **50 ev/s** nominales de producción.

## Alternativas consideradas

- **Añadir Prometheus, Alertmanager y Grafana al stack.** Descartado para `v0.1.0`: suman varios cientos de MiB fijos
  en un servidor cuyo presupuesto de 13 GiB ya está comprometido, duplican el cuadro de mando en Streamlit y obligan a
  mantener otra pila de configuración y credenciales. Exponer `/metrics` en formato estándar deja lista la integración
  para quien tenga un recolector externo.
- **Servir `/metrics` de la API sin autenticación o con una clave `operator`.** Sin autenticación regala a cualquiera en
  la red una ruta que consulta cachés y contadores (`/ready` ya consumía 480–615 % de CPU con 50 clientes antes de
  cachearse); con una clave `operator`, `dashboard` y `airflow-scheduler` tendrían que guardar una credencial con poder
  administrativo sobre la API. Un token Bearer específico de solo lectura separa ambos planos.
- **Un DAG `alerts_check` independiente o una regla `progress_stale` aparte.** Con un DAG separado, `streaming_health` y
  las alertas consultarían el driver por duplicado y podrían discrepar; evaluar todas las reglas en `check_health` y
  enlazar `notify_if_unhealthy` con `one_failed` avisa en la misma pasada tras los dos reintentos. `progress_stale` era
  redundante con `query_unhealthy`, cuya ventana dinámica ya vigila la edad monótona del último progreso.
- **Seguir reordenando con Z-order todas las particiones de Silver, o incluir también `hoy` a las 02:30.** Reordenar
  todo hace crecer sin techo la escritura diaria y el espacio retenido hasta el `VACUUM`; incluir `hoy` a las 02:30
  reescribe la partición en curso para que diez minutos después (`02:40`) la compactación horaria vuelva a tocarla si
  quedó por debajo de 32 MiB. Limitar el Z-order a `ayer` ordena cada día cerrado una sola vez.
- **Subir ya los límites de `compose.yaml` con los picos de 500 ev/s.** El pico de `spark-worker` a 500 ev/s está
  censurado por el tope de 4,5 GB con cuatro OOM y llevaría la suma del stack a 19,25–23,31 GiB, por encima de los
  16 GB físicos del servidor objetivo. A 50 ev/s (diez veces menos caudal) el trabajo por lote y la presión de memoria
  son otros: los límites de producción deben salir de una medición limpia a esa tasa en la PR 18.

## Consecuencias

- Cualquier operador o herramienta externa puede inspeccionar logs homogéneos con `jq` (`select(.service == "…")`) y
  leer `/metrics` del driver y de la API sin entrar a contenedores ni exponer tokens en `ps`.
- `streaming_health` y la página Salud comparten código, umbrales y semántica, inmunes a saltos del reloj de pared en
  las ventanas cortas, y recuerdan fallos de mantenimiento (`last_by_op`) aunque corra otra operación detrás.
- Cada partición diaria de Silver se reordena con Z-order una única noche (al día siguiente de cerrarse), y las
  anteriores solo compactan los ficheros pequeños que añada un backfill tardío; medido sobre cuatro días vivos, las dos
  pasadas nocturnas seguidas bajaron a **16,4 s** y **7,1 s** (13,0 s y **1,8 s** cuando solo existe `hoy`, frente a
  69,2 s y 32,5 s en la base), reescribiendo en la segunda únicamente el fichero de `ayer` en las cinco tablas con
  Z-order y dejando intactas las demás particiones ([performance.md](../performance.md#esta-pr-frente-al-día-simulado)).
- En la carga aislada de 40 minutos a 500 ev/s (`docs/perf/perf-verify-observability.json`), `streaming` (−61,4 MiB) y
  `api` (−12,4 MiB, p95 de espera del cerrojo de auditoría en **2,2 ms** sobre 1 600 anexos) no desplazaron su memoria,
  el `backfill` en disco completó 1,24–1,34 millones de filas en 27,3–43,3 s y `worker_processes` descartó al demonio
  (~328 MiB) y a los trabajadores Python (~427 MiB): **toda la subida (~2,3 GiB, hasta 3 412 MiB en streaming y
  3 797 MiB en la compactación) es memoria nativa fuera del heap dentro de `CoarseGrainedExecutorBackend`**. El
  `backfill` de 4 h de esa carga empezó con el ejecutor muerto por el cgroup: `memory.peak` en 4 608,1 MiB (el techo de
  medida de 4,5 GB) y `oom_kill = 1` a los ~2 s de arrancar; Spark lo reintentó en un ejecutor nuevo. Por eso esa carga
  no cumple su propio criterio de parada (que ningún ejecutor muera por memoria).
- Siguen abiertos, con la instrumentación ya desplegada para medirlos a 50 ev/s (la hora a 50 ev/s del stack de
  producción no los midió; lo que falta, en [performance.md](../performance.md#dimensionamiento-para-producción)): (a)
  qué subsistema nativo de `CoarseGrainedExecutorBackend` retiene esa memoria fuera del heap y cuánto ocupa a 50 ev/s;
  (b) la causa del escalón y la rampa de memoria de `api` (`ProcessCollector` y `arrow_allocated`); y (c) si el
  encarecimiento de ~0,29 s/h del `MERGE` de `charging_sessions` a 500 ev/s es apreciable a 50 ev/s
  (`streamhouse_query_batch_duration_seconds{query="charging_sessions"}`). El encaje del stack bajo 13 GiB en el
  servidor de 16 GB lo descartó el [ADR-0017](0017-infraestructura-de-produccion-en-un-servidor.md), que pasa a `cx53`
  con límites provisionales; su ajuste depende de (a), (b) y (c).
