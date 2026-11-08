# Fixtures del lakehouse

Un lakehouse pequeño y determinista que leen `dbt build --target ci` y los tests de Great Expectations y del
Art. 10, sin S3 ni Spark. Lo escribe `scripts/lakehouse_fixtures.py` con el Spark del proyecto (`local[2]`, la
sesión de los tests unitarios) y `ensure_table`: cada tabla Delta tiene el esquema, las particiones y las
propiedades de su `TableSpec` y el protocolo (1, 2) que lee la extensión `delta` de DuckDB.

## Regenerar

```bash
make lakehouse-fixtures   # uv run python scripts/lakehouse_fixtures.py --out tests/fixtures/lakehouse
```

Hace falta Java 17 o 21 (como para los tests de Spark). El guion borra `bronze/`, `silver/`, `aggregates/` y
`reference/` y los vuelve a escribir; este README se conserva. Las filas salen idénticas: lo único que cambia
en cada regeneración son las marcas de tiempo de los `_delta_log` y los nombres de los ficheros Parquet.
`tests/unit/lakehouse/test_fixtures.py` regenera en un directorio temporal y compara cada tabla, fila a fila,
con esta copia: si cambia un `TableSpec`, el simulador o una agregación, el test falla hasta que se regenere y
se versione el resultado.

## Contenido

| Ruta | Formato | Filas | Versiones |
| --- | --- | ---: | ---: |
| `bronze/events` | Delta, por `ingest_date` y `topic` | 231 | 0–1 |
| `silver/meter_values` | Delta, por `event_date` | 161 | 0–1 |
| `silver/session_started` | Delta, por `event_date` | 22 | 0–1 |
| `silver/session_ended` | Delta, por `event_date` | 23 | 0–1 |
| `silver/payment_receipts` | Delta, por `event_date` | 23 | 0–1 |
| `silver/quarantine` | Delta, por `ingest_date` | 2 | 0–1 |
| `aggregates/cp_metrics_1m` | Delta, por `event_date` | 92 | 0–1 |
| `aggregates/charging_sessions` | Delta, por `start_date` | 24 | 0–2 (dos `MERGE`) |
| `reference/{charge_points,sites,tariffs}/part-00000.parquet` | Parquet (`export_reference`, semilla 42) | 48, 12, 3 | — |

Tres días UTC, del 2026-11-01 al 2026-11-03. Cada día hay una sesión completa en cada una de las seis regiones
(punto `CP-ES-<región>-0001`, conector 1, a las 08:00 UTC más una hora por región en el orden de `Region`, tres
minutos, una lectura cada 30 s). Los eventos son eventos reales del contrato: Bronze guarda su JSON y Silver
sus columnas tipadas, con las mismas coordenadas de Kafka. Dos registros malformados van a Bronze y a la
cuarentena (`INVALID_JSON` el 2026-11-01 y `VALIDATION_FAILED` el 2026-11-02, con el motivo y el detalle del
decodificador real). `cp_metrics_1m` sale de `cp_metrics` sobre las lecturas de Silver y `charging_sessions` de
`session_rows`, fusionadas como las fusiona la consulta de streaming.

## Casos fijados

Encima de las sesiones regulares, en el punto `CP-ES-<región>-0002` salvo que se diga otra cosa.
`PINNED` del guion da el `session_id` de cada uno.

| Caso | `session_id` | Qué hay |
| --- | --- | --- |
| `complete` | `01a1961f-5c00-7000-8000-5e5500000000` | La sesión regular de MAD del 2026-11-01: inicio, lecturas, final y recibo; ninguna columna nula. |
| `midnight` | `01a1998c-6f40-7000-8000-5e5500000012` | BCN, conector 2, del 2026-11-01 23:58 al 2026-11-02 00:01: minutos en las dos fechas, `start_date` 2026-11-01. |
| `orphan_end` | `01a19c8f-4f00-7000-8000-5e5500000013` | VLC, 2026-11-02 14:00: lecturas y final sin inicio; `started_at` sale del final, sin `pepper_version`, `id_tag_type`, `meter_start_wh` ni recibo. |
| `receipt_first` | `01a19cc6-3d80-7000-8000-5e5500000014` | SVQ, un recibo el 2026-11-02 15:03:30 cuyo inicio y final no han llegado: `started_at` y `start_date` NULL (la partición NULL). |
| `late_completion` | `01a1a223-8800-7000-8000-5e5500000015` | BIO, 2026-11-03 16:00: el final y el recibo se produjeron tarde (23:51) y entran en el segundo `MERGE`: en la versión 1 de `charging_sessions` la fila no tiene final; en la 2 está completa (`updated_at` 23:50 y 23:55). |
| `unknown_charge_point` | `01a1a25a-7680-7000-8000-5e5500000016` | ZAZ, 2026-11-03 17:00 en `CP-ES-ZAZ-0999`, que la referencia no tiene: `site_id` NULL. |
| `zero_energy_minute` | `01a1a291-6500-7000-8000-5e5500000017` | MAD, 2026-11-03 18:00: potencia 0 y contador plano en el minuto 18:02; esa fila de `cp_metrics_1m` tiene `samples` 2 y `energy_wh` 0. |

## Lectura con DuckDB

```sql
SET TimeZone = 'UTC';  -- TIMESTAMP WITH TIME ZONE vuelve en la zona de la sesión
SELECT * FROM delta_scan('tests/fixtures/lakehouse/aggregates/charging_sessions');
SELECT * FROM read_parquet('tests/fixtures/lakehouse/reference/charge_points/*.parquet');
```

Los ficheros Parquet van con zstd, sin diccionarios, con estadísticas recortadas a 32 caracteres y sin
estadísticas de tamaño, y sin ficheros `.crc`: el árbol entero ocupa menos de 300 KB.
