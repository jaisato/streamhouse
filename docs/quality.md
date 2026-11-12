# Calidad de datos: Great Expectations

Cada día se validan las cuatro capas del lakehouse (Bronze, Silver, agregados y Gold) con Great Expectations 1.24.1 y
se escribe un informe de representatividad y sesgos para el Art. 10 del Reglamento de IA, que tiene su propio documento:
[ai-act-art10-audit.md](ai-act-art10-audit.md). Las decisiones están en el
[ADR-0010](adr/0010-great-expectations-y-metodologia-del-art-10.md) y las suites, como código, en
`src/streamhouse/quality/suites.py`.

## Cómo se lanza

| Qué | Cómo | Cuándo |
|---|---|---|
| Validar un día | `make gx-validate DATE=AAAA-MM-DD` (o `uv run streamhouse quality validate --date …`) | a mano; lee `.env` y necesita `make up` |
| DAG `quality_gx` | tarea `validate_layers` | cada día a las 04:00 UTC, sobre el día anterior |
| Informe del Art. 10 | `make art10-report DATE=AAAA-MM-DD` | a mano; ver [ai-act-art10-audit.md](ai-act-art10-audit.md) |
| DAG `art10_bias_report` | tarea `art10_report` | cada día a las 04:30 UTC, sobre el día anterior |

`--source ci` valida las tablas de `tests/fixtures/lakehouse` y los marts que deja `make dbt-test` en `target/gold`, sin
S3; los resultados quedan en `target/quality/` con la misma estructura que el bucket.

Las tareas de Airflow validan «ayer». En una ejecución programada, el día anterior a la fecha lógica. En una manual sin
fecha lógica (lo que crea `airflow dags trigger <dag>` por defecto), el día anterior al momento del disparo. Si lanzas
`airflow dags trigger quality_gx --logical-date <D+1>T04:00:00Z`, valida el día D, siempre que D+1 no sea futuro: el
scheduler de Airflow 3.3 no ejecuta una ejecución con fecha lógica en el futuro y se queda en `running` sin avanzar.
Para el día de hoy, usa `make gx-validate DATE=<hoy>`.

## Las ocho suites

Cada tabla tiene una suite de filas (`<suite>`) sobre la muestra del día y una de perfil (`<suite>__profile`) sobre la
partición entera (ver [Muestra y perfil](#muestra-y-perfil)). Las severidades son `critical` (falla la tarea) y `warning`
(queda en los resultados y las Data Docs; la tarea sigue en verde). Cada expectativa declara la suya.

### `bronze_events` (Bronze, partición `ingest_date`, clave `topic, partition, offset`)

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `topic` en la lista de topics del contrato | critical |
| filas | `offset` ≥ 0 | critical |
| filas | `ingest_date` no nulo | critical |
| perfil | `rows` ≥ 1 | critical |
| perfil | `duplicate_keys` = 0 | critical |

### `silver_meter_values` (Silver, partición `event_date`, clave `event_id`)

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `event_id`, `charge_point_id` y `event_time` no nulos (tres expectativas) | critical |
| filas | `charge_point_id` cumple el patrón del contrato (`^CP-[A-Z]{2}-[A-Z]{3}-[0-9]{4}$`) | critical |
| filas | `region` en las regiones de la red | critical |
| filas | `power_w` entre 0 y 350 000 | warning |
| filas | `soc_pct` entre 0 y 100 | warning |
| filas | `voltage_v` entre 0 y 1 000 | warning |
| perfil | `duplicate_keys` = 0 | critical |

### `silver_payment_receipts` (Silver, partición `event_date`, clave `receipt_id`)

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `receipt_id` único | critical |
| filas | `price_total` ≥ 0 | critical |
| filas | `status` en los estados del contrato | critical |
| filas | `payment_method` en los medios del contrato | critical |
| filas | `vat_rate` entre 0 y 0,3 | warning |
| perfil | `duplicate_keys` = 0 | critical |

### `silver_quarantine` (Silver, partición `ingest_date`, clave `topic, partition, offset`)

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `reason` en los motivos de rechazo del contrato | critical |
| perfil | `quarantine_rate` (cuarentena / Bronze del día) entre 0 y 0,05 | warning |

### `aggregates_cp_metrics_1m` (agregados, partición `event_date`, clave `charge_point_id, connector_id, window_start`)

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `samples` ≥ 1 | critical |
| filas | `energy_wh` ≥ 0 | warning |
| filas | `window_end` > `window_start` | critical |
| perfil | `duplicate_keys` = 0 | critical |

### `aggregates_charging_sessions` (agregados, partición `start_date`, clave `session_id`)

También valida, el día de su `updated_at`, las sesiones con inicio desconocido (`start_date` nulo).

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `ended_at` > `started_at` (si falta alguno, no se compara) | critical |
| filas | `energy_kwh` entre 0 y 200 | warning |
| filas | proporción de `started_at` no nulo ≥ 0,95 | warning |
| perfil | `duplicate_keys` = 0 | critical |

### `gold_fact_charging_session` (Gold, partición `start_date_key`, clave `session_key`)

Igual que la anterior, incluye el día de su `updated_at` las sesiones con `start_date_key = -1`.

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `session_key`, `charge_point_key`, `site_key`, `driver_key`, `tariff_key`, `start_date_key`, `start_time_key`, `end_date_key` no nulos (ocho expectativas) | critical |
| filas | a lo sumo un 1 % de filas en el miembro desconocido de `charge_point_key`, `site_key`, `driver_key` y `tariff_key` (cuatro expectativas) | warning |
| filas | a lo sumo un 1 % de filas con `start_date_key` y `start_time_key` en `-1` (dos expectativas) | warning |
| perfil | `rows` ≥ 1 | critical |

### `gold_fact_meter_reading_1min` (Gold, partición `date_key`, clave `meter_reading_key`)

| Suite | Expectativa | Severidad |
|---|---|---|
| filas | `meter_reading_key`, `charge_point_key`, `site_key`, `date_key`, `time_key` no nulos (cinco expectativas) | critical |
| filas | a lo sumo un 1 % de filas en el miembro desconocido de `charge_point_key` y `site_key` (dos expectativas) | warning |
| perfil | `rows` ≥ 1 | critical |

Las tablas `silver_session_started`, `silver_session_ended`, `silver_heartbeats` y `silver_status_notifications` no
tienen suite propia: `charging_sessions` y su mart ya cubren lo que importa de las sesiones.

## Muestra y perfil

`frames.load_layer` devuelve dos marcos por tabla, para no reventar los 1,5 GiB de la tarea:

- **Muestra** (`<suite>`): hasta 200 000 filas de la partición del día,
  `USING SAMPLE reservoir(200000 ROWS) REPEATABLE (42)`, ordenadas por la clave. Las expectativas de fila miran solo esa
  muestra. **Gold no se muestrea** (es pequeño).
- **Perfil** (`<suite>__profile`): una fila calculada por DuckDB sobre la partición **entera**: `rows`, `duplicate_keys`
  (las claves repetidas, sin contar filas con la clave nula) y, en Bronze y la cuarentena, `quarantine_rows`, `bronze_rows`
  y `quarantine_rate`.

La muestra es **repetible solo para un mismo estado de la tabla**. Con la misma semilla y los mismos ficheros salen las
mismas filas, pero un `OPTIMIZE` que reordene los ficheros, o una partición que aún esté recibiendo datos, cambia qué
filas salen (no cuántas). Por eso una expectativa de fila que falle puede no repetirse si la tabla cambió: para
investigar, ve al perfil o a la tabla, no a la muestra.

DuckDB trabaja con `memory_limit='1GB'` y `temp_directory='/tmp/duckdb'` para derramar a disco. La sesión está en UTC.

## Memoria y volumen

Medido el 08-11-2026 en el portátil de referencia (WSL 2, 12 núcleos lógicos), con el contenedor de tarea real
(imagen `streamhouse-app:local`, límite 1 536 MiB, `mem_limit=1536m`): `docker stats` cada 2–3 s (uso sin la caché de
ficheros inactiva, máximo muestreado) y el pico de su cgroup (`memory.peak`, con caché), en un caso con muestreo rápido
de 0,25 s. Las cifras son de los días que se generaron; no extrapoles a días con más datos que estos.

| Día validado | Datos de ese día | `docker stats` (máx.) | `memory.peak` | Duración |
|---|---|---|---|---|
| 2026-10-25, 50 ev/s | `silver_meter_values` 3 222 288 filas, `cp_metrics_1m` 459 482, Gold 18 465 sesiones y 462 044 minutos; Bronze sin datos ese día | 1 273 MiB | 1 461 MiB | 15 s |
| 2026-11-08, Bronze entero | `bronze_events` 7 874 516 registros (ingeridos ese día); Silver, agregados y Gold de ese día casi vacíos | 373 MiB | 1 157 MiB | 13 s |
| 2026-11-07, 5 ev/s | `fact_charging_session` 1 899 sesiones, `fact_meter_reading_1min` 35 295 minutos | 663 MiB | 927 MiB | 13 s |
| 2026-11-08, 19 minutos a 50 ev/s | el stack recién creado, sin apenas historia | 358 MiB | 390 MiB | 15 s |

Un día del productor a 50 ev/s (3,2 millones de filas de `silver_meter_values`) cabe dentro de los 1,5 GiB, pero con poco
margen: el pico del cgroup es 1 461 MiB (95 % del límite), con caché de ficheros incluida, y el uso sin caché
inactiva que muestrea `docker stats` llegó a 1 273 MiB. DuckDB tiene `memory_limit='1GB'` y derrama a `/tmp/duckdb`, y la
muestra acota las expectativas de fila, de modo que un día con más filas pesa sobre todo en el perfil. Si un día más
grande acerca el límite, baja `ROW_SAMPLE_SIZE` o el `memory_limit` de `frames.py`.

**Qué se rompe primero al crecer el volumen**: la lectura entera de Gold y que Great Expectations materialice las filas
que no cumplen (`unexpected_rows`). El `memory_limit` de DuckDB no cubre el montón de Python, que es donde viven
ambas cosas: el pico medido (1 461 de 1 536 MiB) lo muestra. Bajar el `memory_limit` no lo arregla; haría falta medir
antes de acotar el tamaño de lo que se lee.

## Dónde quedan los resultados

| Artefacto | Ruta en `s3://quality/` | Notas |
|---|---|---|
| Resultado por suite | `gx/results/date=<D>/<suite>.json` | Ocho ficheros: la suite y su perfil, con `ok`, y en `results[]` `evaluated`, `critical_failures`, `warning_failures` y `failed` |
| Data Docs, índice | `data_docs/index.html` | Enlaces a las cuatro capas (solo se reescribe con `--layer all`) |
| Data Docs, por capa | `data_docs/<layer>/…` | Un sitio de GX por capa |
| Informe del Art. 10 | `art10/date=<D>/report.json` y `report.md` | Ver [ai-act-art10-audit.md](ai-act-art10-audit.md) |

**Las Data Docs guardan solo la última ejecución** de cada capa: el contexto de GX es efímero y el sitio se reconstruye en
cada pasada, así que `s3://quality/data_docs/` enseña el último día validado. La historia está en
`gx/results/date=<D>/`. Para ver otro día, valida ese día (`make gx-validate DATE=<D>`) y recarga.

Para abrir las Data Docs, descarga el prefijo `data_docs/` con las credenciales de `.env` y abre `index.html`; Caddy las
servirá en `/quality/` en la PR 18:

```bash
aws --endpoint-url http://localhost:8333 s3 sync s3://quality/data_docs/ ./data_docs/
```

La página Calidad del [cuadro de mando](dashboard.md) lee estos mismos ficheros: el día más reciente con resultados de
los últimos siete (hoy incluido), con sus suites, sus fallos críticos y de aviso, y el informe del Art. 10 de ese día
si existe. Un fichero roto se deja fuera con un aviso `dashboard_quality_file_skipped` en su log, y un almacén que no
se puede leer da «No se han podido leer los resultados de calidad.». Enlaza las Data Docs solo si
`STREAMHOUSE_DASHBOARD_DATA_DOCS_URL` dice dónde se sirven.

## Cómo leer un fallo

`quality validate` imprime una línea por suite y termina con el veredicto:

```text
WARN  gold_fact_charging_session  evaluated=15 critical=0 warnings=3  failed: gold_fact_charging_session: expect_column_values_to_not_be_in_set[start_date_key]; …
quality validate ok: 2026-11-08, layers bronze, silver, aggregates, gold, 8 suites
```

- `OK`: ninguna expectativa falló. `WARN`: fallaron solo `warning`. `FAIL`: falló al menos una `critical`.
- `evaluated` cuenta las expectativas de la suite y de su perfil; `failed` da cada expectativa como
  `<expectativa>[<columnas>]`, con el prefijo `<suite>__profile` si es del perfil. Los fallos de `__profile` son
  invariantes de la partición entera (filas, duplicados, cuarentena); los demás, de la muestra.
- El detalle está en `gx/results/date=<D>/<suite>.json` y, con los valores que no cumplen, en las Data Docs de la capa
  (`validations/…`).
- **El primer día de un stack nuevo** la tarea queda en rojo: «ayer» no tiene Bronze ni Gold. Es esperado, y cuesta
  tres ejecuciones del contenedor y unos 20 minutos en `up_for_retry` (dos reintentos de diez minutos).
- **Una partición vacía**: `rows ≥ 1` de Bronze y de Gold falla (una capa sin datos un día es un problema: lo normal es
  que falle también el Art. 10 y que el cuadro de mando no se actualice). **Las suites de Silver y de los agregados no
  fallan en un día vacío**: no tienen esa expectativa, porque un día sin datos en una tabla puede ser normal; como
  mucho, `aggregates_charging_sessions` da un `warning` por la proporción de `started_at` sobre cero filas. El fallo
  real de un día vacío lo marcan Bronze y Gold.
- **Avisos esperados en los datos de ejemplo.** Sobre las tablas de `tests/fixtures/lakehouse`, a propósito:
  - 2026-11-02: `gold_fact_charging_session`, `expect_column_values_to_not_be_in_set[tariff_key]` (una sesión con la
    tarifa desconocida).
  - 2026-11-03: `aggregates_charging_sessions`, la proporción de `started_at` (el recibo que llega antes que el inicio);
    `gold_fact_charging_session`, `site_key`, `start_date_key` y `start_time_key`;
    `gold_fact_meter_reading_1min`, `site_key` (el punto `CP-ES-ZAZ-0999`, sin referencia).
  - En el stack real, con el simulador (medido el 08-11-2026): `gold_fact_charging_session` avisa en `start_date_key`,
    `start_time_key` y `tariff_key` con un día de 329 sesiones (19 minutos de un stack nuevo), porque el 1 % de filas de
    las claves desconocidas son unas pocas sesiones; `silver_meter_values` avisa en `power_w` (el defecto
    `POWER_OUTLIER` del simulador llega a 400 kW, y el límite de la expectativa es 350 kW); y `site_key`
    avisa en los marts cuando las tablas de referencia se han reescrito con otra tasa (la flota es otra).

## Códigos de salida

| Comando | Código | Cuándo |
|---|---|---|
| `quality validate` | 0 | ninguna expectativa `critical` falló (los `warning` no cuentan) |
| | 1 | falló una `critical` (el mensaje nombra las suites), o faltan ajustes de producción |
| | 2 | una tabla no se puede leer (mensaje con la tabla y el tipo de error), falla la subida al almacén, o error de uso |
| `quality art10-report` | 0 | `pass`, `insufficient_data` o `breach` sin `--fail-on-breach` |
| | 3 | `breach` con `--fail-on-breach` (el informe se escribe antes de salir) |
| | 2 | las fuentes no se pueden leer, falla la subida o error de uso |

El código 2 lo comparten una fuente ilegible, un fallo de subida y los errores de uso de Click (una fecha mal escrita,
`--reference-days 0`); el mensaje los distingue. Antes de la primera construcción de Gold el informe no falla: sale con
`insufficient_data` y código 0.

`art10_bias_report` no reintenta (`retries=0`): si un fallo puntual del almacén la deja en rojo con código 2,
**relánzala a mano** (`airflow dags trigger art10_bias_report --logical-date <D+1>T04:30:00Z`, o
`make art10-report DATE=<D>`). `quality_gx` reintenta dos veces con diez minutos de espera, así que un fallo puntual se
recupera solo.

## Cómo añadir una expectativa

1. Añádela en `suites.py`, en la suite de filas o en la del perfil, con `severity=CRITICAL` o `severity=WARNING`. Si falta
   la columna, añádela al `SELECT` de `frames.py`.
2. En `tests/unit/quality/datasets.py`, un marco `BAD` que la rompa solo a ella: `test_a_bad_frame_fails_only_its_expectation…`
   comprueba que falle esa, con su severidad, y `test_every_expectation_states_its_severity…` que esté declarada.
3. `uv run pytest tests/unit/quality` y, sobre el stack, `make gx-validate DATE=<día>`.
4. `docs/quality.md`: añade la fila a la tabla de su suite.
