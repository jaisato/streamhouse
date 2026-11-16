# Informes de rendimiento

Los informes JSON de `make perf` y `make perf-day` (`scripts/perf.py`) de los que salen las cifras de
[performance.md](../performance.md), copiados desde `perf/`, que no va a git. Todos son de la máquina de la tabla de
[condiciones](../performance.md#condiciones), con semilla 42 y `config/faults-steady.yaml`; los de `make perf`, con 6
minutos de productor (salvo la prueba de resistencia) y los 2 primeros descartados. Las claves de cada informe
(`latency_ms`, `per_minute`, `batches`, `resources`, `kafka_lag`, `soak`, etc.) se describen en
[Cómo se mide](../performance.md#cómo-se-mide), y las del día simulado (`compactions`, `samples`, `memory`, `clock`,
`nightly_optimize`…), en
[La compactación horaria: un día simulado](../performance.md#la-compactación-horaria-un-día-simulado).

| Fichero | Qué es | Cómo se regenera |
|---|---|---|
| `perf-1000-antes.json` | 1 000 ev/s antes de las optimizaciones de Silver (imagen con el código de `36e5298`) | `make perf PERF_RATES=1000` sobre `36e5298` |
| `perf-1000-despues.json` | 1 000 ev/s después de las optimizaciones; también es la fila de 1 000 ev/s de la matriz | `make perf PERF_RATES=1000` |
| `perf-500.json`, `perf-2000.json` | El resto de la matriz: 500 y 2 000 ev/s | `make perf PERF_RATES=500,2000` |
| `perf-2450.json` | 2 450 ev/s, el techo del simulador | `make perf PERF_RATES=2450` |
| `perf-soak.json` | La prueba de resistencia: 45 minutos a 500 ev/s | `make perf PERF_RATES= SOAK=45` |
| `perf-day.json` | El día simulado de la compactación horaria (13-11-2026): 190 minutos a 500 ev/s, tres pasadas, la API cada 5 minutos, la memoria cada minuto y dos `OPTIMIZE` nocturnos. Salió con 1 (`ok: false`): [por qué](../performance.md#el-resultado-salida-1) | `make perf-day` con las imágenes ya construidas (`IMAGE_TAG`), y después `uv run python -m json.tool --compact --no-ensure-ascii perf/perf-day.json docs/perf/perf-day.json` |
| `perf-verify-observability.json` | Verificación de observabilidad frente al día simulado (14-11-2026): 40 minutos a 500 ev/s con una compactación en el minuto 40, comparación de deriva de memoria (`--baseline docs/perf/perf-day.json`), desglose de procesos del worker, backfill en disco, reconciliación estricta 0/0 y dos `OPTIMIZE` nocturnos con el Z-order limitado ([detalle](../performance.md#esta-pr-frente-al-día-simulado)) | `uv run python scripts/perf.py --day --day-minutes 40 --compact-every 40 --worker-memory 4.5G --baseline docs/perf/perf-day.json`, y después `uv run python -m json.tool --compact --no-ensure-ascii perf/perf-day.json docs/perf/perf-verify-observability.json` |
| `perf-prod-local.json` | Stack de producción completo en local (`compose.yaml` + `compose.prod.yaml`, 15-11-2026): 60 minutos monótonos a 50 ev/s tras `make e2e KEEP=1`, los 14 servicios de larga duración sin swap (`memswap_limit = memory`), 61 muestras de `docker stats` y cgroup v2 (`0` `max_events`, `0` `oom_kills`, `0,0 MiB` de swap) ([detalle](../performance.md#producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria)) | `make e2e KEEP=1 && make prod-soak`, y copiar `perf/perf-prod-local.json` a `docs/perf/perf-prod-local.json` |
| `perf-history.json` | Historia sembrada a 30 y 90 días (15-11-2026, 21 024 sesiones/día en 360 puntos de carga): `gold build --target prod` como contenedor de tarea de 1 536 MiB sin swap, las seis páginas de `AppTest` en `dashboard`, `/me/sessions` sin `since` (20 peticiones con `perf_counter`) y tamaños por prefijo en S3 ([detalle](../performance.md#historia-sembrada-30-y-90-días-y-proyección-de-disco-a-90-días)) | Sembrar con `scripts/history_seed.py --days 30 --max-points 360` y `+60` días con productor y driver parados sobre `streamhouse-e2e`, ejecutar `gold build --target prod`, `AppTest` y `/me/sessions` |

`make perf` escribe `perf/perf-<tasa>.json` (y `perf/perf-soak.json`), y `make perf-day`, `perf/perf-day.json`. Para
sustituir un informe de aquí, mide en la misma máquina y con la misma semilla, copia el JSON con el nombre de la tabla
y actualiza las cifras de [performance.md](../performance.md) en el mismo commit. Los de `make perf` se copian tal
cual; el del día simulado, sin sangría y con el mismo contenido (con ella pesa 684 KiB, sobre todo por la lista de
los perdidos de la reconciliación, y el gancho `check-added-large-files` corta en 512 KiB). Los logs del driver y del
productor de cada ejecución no se guardan, ni los ficheros en bruto del día simulado (`perf-day.load.jsonl`,
`perf-day.clock.json` y sus dos logs, 4,2 MiB): pesan demasiado y los informes ya traen lo que se publica.
