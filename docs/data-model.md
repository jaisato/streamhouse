# Modelo de datos: Gold

Gold es un esquema en estrella que dbt construye con DuckDB sobre el lakehouse: dos hechos y seis dimensiones, un
fichero Parquet por modelo en `s3://lakehouse/gold/<modelo>.parquet`. Por qué está montado así, con sus alternativas:
[ADR-0009](adr/0009-dbt-duckdb-y-marts-parquet.md). El proyecto dbt está en `dbt/`; lo ejecuta
`streamhouse gold build` (dbt en el mismo proceso, con el entorno que derivan los ajustes de la aplicación).

## De dónde lee

| Fuente | Qué es | Cómo la lee |
|---|---|---|
| `aggregates/charging_sessions` | Una fila por sesión de carga; el `MERGE` del driver la completa cuando llegan el final y el recibo ([streaming.md](streaming.md)) | `delta_scan(...)` |
| `aggregates/cp_metrics_1m` | Un conector y un minuto cerrado: energía, potencia y estado de carga | `delta_scan(...)` |
| `reference/charge_points`, `reference/sites`, `reference/tariffs` | Las tablas de referencia que exporta el productor al arrancar (Parquet sin log de Delta) | `read_parquet(...)` |

Las rutas salen de `meta.external_location` en `dbt/models/staging/_sources.yml`, con la raíz de los agregados
(`STREAMHOUSE_DBT_AGGREGATES_URI`, `s3://<bucket de streaming>`: donde los escribe el driver), la de la referencia
(`STREAMHOUSE_DBT_LAKEHOUSE_URI`, `s3://<lakehouse>`) y su prefijo (`STREAMHOUSE_DBT_REFERENCE_PREFIX`) en
variables. En `--target ci` las dos raíces son `tests/fixtures/lakehouse`, unas tablas pequeñas versionadas que genera
`make lakehouse-fixtures` con el Spark del proyecto. Encima de las fuentes hay cinco tablas de staging (`stg_*`), que
solo renombran y tipan: una instantánea de las fuentes por ejecución, porque el driver sigue escribiendo mientras dbt
construye y así los marts y los tests leen todos los mismos datos (ADR-0009).

## Los modelos y su grano

| Modelo | Grano (una fila por…) | Clave suplente | Clave natural |
|---|---|---|---|
| `fact_charging_session` | sesión de carga, también las incompletas (`is_complete`) | `session_key` | `session_id` |
| `fact_meter_reading_1min` | conector y minuto cerrado de `cp_metrics_1m` | `meter_reading_key` | `charge_point_id`, `connector_id`, minuto (`date_key`, `time_key`) |
| `dim_charge_point` | punto de carga de la referencia o visto en los datos (`in_reference` dice cuál) | `charge_point_key` | `charge_point_id` |
| `dim_site` | emplazamiento de la referencia | `site_key` | `site_id` |
| `dim_driver` | seudónimo de conductor visto en las sesiones | `driver_key` | `driver_pseudo_id` |
| `dim_tariff` | tarifa de la referencia | `tariff_key` | `tariff_id` |
| `dim_date` | día UTC, del primero al último con una sesión o una lectura | `date_key` (`yyyymmdd`) | la fecha |
| `dim_time` | minuto del día UTC (los 1 440) | `time_key` (`hhmm`) | hora y minuto |

- **`fact_charging_session`** lleva las claves del punto de carga, el emplazamiento (el `site_id` de la propia
  sesión), la región de la sesión (degenerada: la conserva aunque el punto no esté en la referencia), el conductor y
  la tarifa, la fecha y la hora de inicio y la fecha de fin, y las medidas: `duration_min`,
  `energy_kwh` (la del recibo), `meter_energy_kwh` (la del contador, fin menos inicio), los importes, el IVA, el
  motivo de parada y el pago.
- **`fact_meter_reading_1min`** lleva el punto de carga, el emplazamiento del punto según la referencia (la lectura
  no trae sitio), la fecha y la hora del minuto, y las medidas del minuto: muestras, contador al principio y al
  final, energía, potencia media y máxima y el último estado de carga.
- **`dim_driver` está seudonimizada**: solo el HMAC `driver_pseudo_id`, su versión de pimienta, el tipo de
  identificador y unas cuentas (primera y última sesión, número de sesiones). Ningún otro dato del conductor llega a
  Gold. Reiniciar el productor con la misma `--seed` repite los mismos conductores, por lo que `dim_driver` puede dejar
  de crecer (478 filas en la verificación) mientras `sessions` y `last_session_at` sí lo hacen.

```mermaid
erDiagram
    dim_charge_point ||--o{ fact_charging_session : charge_point_key
    dim_site ||--o{ fact_charging_session : site_key
    dim_driver ||--o{ fact_charging_session : driver_key
    dim_tariff ||--o{ fact_charging_session : tariff_key
    dim_date ||--o{ fact_charging_session : "start_date_key, end_date_key"
    dim_time ||--o{ fact_charging_session : start_time_key
    dim_charge_point ||--o{ fact_meter_reading_1min : charge_point_key
    dim_site ||--o{ fact_meter_reading_1min : site_key
    dim_date ||--o{ fact_meter_reading_1min : date_key
    dim_time ||--o{ fact_meter_reading_1min : time_key

    fact_charging_session {
        varchar session_key PK
        varchar session_id
        varchar charge_point_key FK
        varchar site_key FK
        varchar region
        varchar driver_key FK
        varchar tariff_key FK
        int start_date_key FK
        int start_time_key FK
        int end_date_key FK
        double duration_min
        decimal energy_kwh
        decimal meter_energy_kwh
        decimal price_total
        boolean is_complete
    }
    fact_meter_reading_1min {
        varchar meter_reading_key PK
        varchar charge_point_key FK
        varchar site_key FK
        int date_key FK
        int time_key FK
        int connector_id
        double energy_wh
        double avg_power_w
        double max_power_w
    }
    dim_charge_point {
        varchar charge_point_key PK
        varchar charge_point_id
        varchar site_id
        varchar region
        boolean in_reference
    }
    dim_site {
        varchar site_key PK
        varchar site_id
        varchar region
    }
    dim_driver {
        varchar driver_key PK
        varchar driver_pseudo_id
        int pepper_version
    }
    dim_tariff {
        varchar tariff_key PK
        varchar tariff_id
        decimal energy_eur_kwh
    }
    dim_date {
        int date_key PK
        date date
        boolean is_weekend
    }
    dim_time {
        int time_key PK
        int hour
        varchar day_part
    }
```

## Claves y miembro desconocido

- **Claves suplentes `md5` de la clave natural** (`streamhouse.surrogate_key`): deterministas, así que una
  reconstrucción da las mismas claves y un hecho nuevo encaja con una dimensión nueva sin tabla de correspondencias.
  Un `NULL` entra como `'__null__'`, para que `('a', NULL)` y `(NULL, 'a')` no choquen.
- **Miembro desconocido en cada dimensión**: la clave `md5('__unknown__')` (`streamhouse.unknown_key`) en las cuatro
  dimensiones de entidades, `-1` en `dim_date` y `dim_time`. Un hecho cuya clave falta o no está en la dimensión
  apunta a él, nunca a `NULL`: los tests `relationships` y `not_null` de los hechos pasan siempre que el modelo es
  correcto, y un recuento por dimensión no pierde filas.
- **Fechas y horas enteras, en UTC**: `date_key` `yyyymmdd` y `time_key` `hhmm`, con `-1` para un instante que falta
  (la fecha de fin de una sesión abierta). Las macros pasan por UTC sea cual sea la zona de la sesión.
- **Un punto de carga que no está en la referencia** (una sesión o una lectura de un punto que el productor no
  exportó) entra en `dim_charge_point` con `in_reference = false` y los atributos a `NULL`, salvo la región, que toma
  de su última sesión (sigue `NULL` si el punto solo tiene lecturas): el hecho conserva su punto en lugar de caer al
  desconocido, y su propia `region`, por lo que el reparto por región cuenta esas sesiones.

## Multi-dialecto

Lo que cambia entre DuckDB (targets `prod` y `ci`) y Databricks (el target de la PR 20) vive en macros con
`adapter.dispatch(..., "streamhouse")`: `duckdb__` hoy, `databricks__` escritas y sin probar todavía. Los modelos solo
llaman a las macros.

| Macro | Qué da |
|---|---|
| `surrogate_key(columnas)` | `md5` de las columnas unidas con `\|` |
| `unknown_key()` | la clave del miembro desconocido |
| `date_key(ts)`, `time_key(ts)`, `utc_date(ts)` | `yyyymmdd`, `hhmm` y la fecha, en UTC; `-1` si falta |
| `minutes_between(inicio, fin)` | minutos entre dos instantes (`DOUBLE`); `NULL` si falta uno |
| `date_spine(inicio, fin)` | un día por fila, los dos extremos incluidos |
| `iso_day_of_week(fecha)` | 1 (lunes) a 7 (domingo) |

## Reconstrucción completa y un fichero por mart

- **Cada ejecución reconstruye los ocho marts enteros.** dbt-duckdb no admite estrategias incrementales en modelos
  `external`, y la reconstrucción completa refleja por construcción las sesiones que el `MERGE` de
  `charging_sessions` reescribe, también con lo que trae el backfill (ver [Límites](#límites)). Con el volumen de la demo cuesta segundos (ver [Medido](#medido)).
- **Un fichero por mart, sin particiones.** En S3 sustituir un objeto es atómico: un lector ve el Parquet anterior o
  el nuevo, nunca uno a medias. Comprobado en SeaweedFS con un lector concurrente (ver [Medido](#medido)). Lo atómico
  es cada fichero, no el conjunto: durante los dos segundos que dura una reconstrucción, una consulta que lee varios
  marts puede mezclar dos ejecuciones. Como las dimensiones se escriben antes que los hechos, lo normal es ver
  dimensiones nuevas con el hecho anterior, que es inocuo porque las claves son deterministas; solo una consulta que
  leyera una dimensión justo antes de reescribirse y el hecho justo después vería una clave nueva sin su miembro.
- **Cada mart termina en `order by` de su clave**: una reconstrucción sin datos nuevos da el mismo contenido, fila a
  fila.

## Límites

- **Los minutos que perdió `cp_metrics_1m` no vuelven.** `fact_meter_reading_1min` lee el agregado en streaming, no
  Silver: una lectura que llega más tarde que la marca de agua de su ventana (10 minutos) no entra en el minuto, ni
  aunque el backfill la meta después en Silver ([streaming.md](streaming.md#garantías-y-límites)). Recalcular los
  minutos desde `silver/meter_values` en cada reconstrucción es posible, pero no está hecho. Se midió y se descartó:
  rehacer el hecho de minutos desde Silver con un mes (98 M de filas sintéticas, 56 M de grupos, el peor caso) agota la
  memoria de DuckDB con 1 GB y con 1,2 GB; un solo día tarda 1,2 s con 1 GB.
- **Lo que sí recoge** cada reconstrucción es lo que funde `charging_sessions`: finales, recibos y tardíos que trae el
  backfill. La energía de una sesión (`meter_energy_kwh`) sale de sus contadores de inicio y fin, no de los minutos.

## Tests

`dbt build` ejecuta los modelos y sus tests en orden; con un test fallido, los modelos que dependen de ese nodo no se
construyen y su Parquet anterior se queda.

- **Tests de datos** (86 en `dbt build`: 83 en `_staging.yml` y `_marts.yml` y los tres singulares): `unique` y
  `not_null` de cada clave, `relationships` de cada clave de hecho a su dimensión, `accepted_values` con los
  enumerados del contrato (motivo de parada, método y estado del pago) y `non_negative` (test genérico propio) en la
  duración de la sesión, energías, importes, IVA, contadores y potencias.
- **Tres tests singulares** (`dbt/tests/`): `assert_every_session_in_fact` (ninguna sesión de staging falta en el
  hecho), `assert_session_energy_matches_meter` (la energía del recibo y la del contador difieren como mucho 0,01 kWh)
  y `assert_meter_minutes_unique_per_connector` (un solo minuto por conector, el grano del hecho de lecturas).
- **Cinco tests unitarios** (`_unit_tests.yml`), sobre los modelos `external` mismos: una sesión sin final, una con el
  fin y el recibo pero sin el evento de inicio, una que cruza la medianoche, una tarifa desconocida y el calendario ISO
  de `dim_date`.
- **`indirect_selection: buildable`** (`dbt_project.yml`): con `--select`, un test entra si cada uno de sus padres
  está seleccionado o es antepasado de un nodo seleccionado. `--select staging` no ejecuta
  `assert_every_session_in_fact`, que también lee el hecho.

Una sesión con el fin anterior al inicio, si llegara, haría fallar el `non_negative` de `duration_min` en cada
ejecución y dejaría en rojo cada hora el DAG `silver_to_gold_dbt`, aunque Gold se siga escribiendo (ningún modelo
depende del hecho). No tiene remedio soportado: el `MERGE` de `charging_sessions` solo rellena lo que está a NULL, la
tabla no tiene retención y el plano de control no tiene ninguna ruta para corregir una fila. El simulador no la produce:
sus sesiones duran 5 minutos como mínimo.

El resultado de cada nodo queda en `run_results.json` del directorio de destino de dbt (`dbt/target/` en un clon,
`/tmp/dbt/target/` en el contenedor de tarea): `status` (`success`, `pass`, `fail`, `error`, `skipped`) y, para un
test, `failures` (filas que lo incumplen).

## Cómo se construye

| Dónde | Orden | Lee | Escribe |
|---|---|---|---|
| CI y `make dbt-test` | `streamhouse gold build --target ci` | `tests/fixtures/lakehouse` | `target/gold/` del directorio de trabajo |
| Airflow, tras cada backfill | `silver_to_gold_dbt` → `gold build --target prod` en un contenedor de la imagen | `s3://lakehouse` | `s3://lakehouse/gold/` |
| A mano, con el stack | `make gold-build` (`gold build --target prod` con el `.env`) | `s3://lakehouse` | `s3://lakehouse/gold/` |

**El DAG `silver_to_gold_dbt`** se dispara con el asset `silver`, que `streaming_backfill` actualiza en cada ejecución
horaria, aunque no inserte nada: Gold se reconstruye una vez por hora, siempre al día con lo que el backfill haya
recuperado. Se mantiene así porque la reconstrucción entera tarda segundos; si pasara de un par de minutos, el
backfill emitiría el asset solo cuando `inserted_by_type` no está vacío (decisión y medida en
[ADR-0009](adr/0009-dbt-duckdb-y-marts-parquet.md)). Detalle del DAG:
[orchestration.md](orchestration.md#los-dag).

### Gold y el reloj

dbt enlaza cada nodo con sus padres comparando marcas del reloj de pared del proceso: si el reloj del sistema
retrocedía mientras dbt analizaba el proyecto (una sincronización que lo corrige hacia atrás, como la de WSL con
Windows), algunos nodos se quedaban sin sus dependencias y sus tests se ejecutaban antes que su modelo, y la
compilación fallaba de forma intermitente con «dbt was unable to infer all dependencies for the model». Ya no: mientras
dbt corre dentro de `streamhouse gold build`, el reloj que lee el proceso nunca vuelve atrás (se queda en lo último que
devolvió hasta que el real lo alcanza), y al terminar vuelve a ser el del sistema, también si dbt falla.

Si hubo retroceso, la compilación lo dice una vez al terminar: un aviso `gold_build_clock_stepped_back` con `target`
(`ci` o `prod`) y `seconds`, el mayor retroceso absorbido, en segundos. Es un aviso, no un error: la compilación sigue
y su resultado no cambia. Las duraciones que dbt mide durante el retroceso pueden salir algo más cortas. Si aparece en
cada ejecución, el reloj de la máquina salta demasiado: revisa su sincronización.

## Consultar Gold desde el host

Con el stack en marcha y `compose.override.yaml` (el almacén en `127.0.0.1:8333`), DuckDB lee los Parquet
directamente. El cliente del proyecto crea el secreto S3 con las credenciales de `.env` sin imprimirlas:

```bash
uv run python - <<'EOF'
from streamhouse.config import S3Settings
from streamhouse.lakehouse import duck

con = duck.connect(S3Settings())
gold = "s3://lakehouse/gold"
print(con.sql(f"""
    select s.region, d.date, count(*) as sessions, sum(f.energy_kwh) as kwh
    from '{gold}/fact_charging_session.parquet' as f
    join '{gold}/dim_site.parquet' as s using (site_key)
    join '{gold}/dim_date.parquet' as d on f.start_date_key = d.date_key
    group by all order by all
"""))
EOF
```

Cada consulta lee el objeto tal como está en ese momento: no hace falta parar el DAG para consultar.

## Medido

En el stack local del 08-11-2026 (portátil de referencia, WSL 2, 12 núcleos lógicos), en un proyecto de compose
aparte con los perfiles `core`, `streaming` y `orchestration` y el simulador a 50 eventos/s (unos 400 minutos de
conector por minuto de reloj).

| Medida | Valor |
|---|---|
| Datos | 11 minutos de lecturas: 4 450 filas en `cp_metrics_1m`, 484 sesiones en `charging_sessions` |
| Tarea `dbt_build` en Airflow (del inicio al fin de la tarea, contenedor incluido) | 6,3–8,2 s en seis ejecuciones |
| `dbt build` dentro del contenedor | 1,9–2,5 s («Finished running 8 external models, 83 data tests, 4 unit tests, 5 view models» (entonces staging eran vistas; ahora son 5 table models)); el resto es el arranque del contenedor y el análisis completo del proyecto (unos 2 s, sin análisis parcial) |
| Memoria del contenedor de tarea | 227 MiB de pico del cgroup (`memory.peak`, caché incluida); 207–214 MiB en `docker stats`. Límite, 1 536 MiB |
| Recuentos | `fact_charging_session` 484 = 484 `session_id` distintos en `charging_sessions`; `fact_meter_reading_1min` 4 450 = filas de `cp_metrics_1m` |
| Dos reconstrucciones seguidas sin datos nuevos | Los mismos recuentos y la misma suma de `hash` por columna en los ocho marts, y los mismos tamaños de fichero |
| Con más datos | 10 162 lecturas y 813 sesiones (unos 25 minutos de simulador, con el productor en marcha): la tarea, 7,2 s; `fact_meter_reading_1min` 638 KiB, los ocho marts 852 KiB; 813 filas = 813 `session_id` y 10 162 = 10 162 |
| Lector concurrente | `count(*)` de `fact_meter_reading_1min` cada 0,5 s durante dos reconstrucciones: 100 lecturas, 0 errores; en bucle sin pausa durante otras dos: 21 332 lecturas, 0 errores, siempre el mismo recuento |

| Mart | Filas | Tamaño |
|---|---|---|
| `fact_meter_reading_1min` | 4 450 | 297 KiB |
| `fact_charging_session` | 484 | 83 KiB |
| `dim_driver` | 478 | 54 KiB |
| `dim_charge_point` | 669 | 30 KiB |
| `dim_time` | 1 441 | 13 KiB |
| `dim_site` | 168 | 6,9 KiB |
| `dim_tariff` | 4 | 1,2 KiB |
| `dim_date` | 2 | 1,1 KiB |
| **Total** | | **487 KiB** |

**Cuánto crece.** El hecho de lecturas manda: unos 68 bytes por fila, unas 600 000 filas y 40 MB por día de simulador
a 50 eventos/s. El `order by` de cada mart ordena el hecho entero en cada ejecución; medido aparte con DuckDB (2 hilos,
1 GB de memoria) sobre un hecho con la forma de `fact_meter_reading_1min`:

| Filas | Equivale a | Sin `order by` | Con `order by` |
|---|---|---|---|
| 138 240 | 1 día de 96 conectores | 0,09 s | 0,11 s |
| 967 680 | 1 semana de 96 conectores | 0,40 s | 0,61 s |
| 4 147 200 | 30 días de 96 conectores, o una semana de la demo | 1,27 s | 2,90 s |

El `order by` cuesta menos de 2 s con un mes de datos, así que se queda: hace que dos reconstrucciones sin datos nuevos
den el mismo fichero fila a fila, que es lo que comprueba `tests/unit/gold/test_marts.py`.
