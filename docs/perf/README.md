# Informes de rendimiento

Los informes JSON de `make perf` (`scripts/perf.py`) de los que salen las cifras de
[performance.md](../performance.md), copiados tal cual desde `perf/`, que no va a git. Todos son de la máquina de la
tabla de [condiciones](../performance.md#condiciones), con semilla 42, `config/faults-steady.yaml`, 6 minutos de
productor (salvo la prueba de resistencia) y los 2 primeros descartados. Las claves de cada informe (`latency_ms`,
`per_minute`, `batches`, `resources`, `kafka_lag`, `soak`, etc.) se describen en
[Cómo se mide](../performance.md#cómo-se-mide).

| Fichero | Qué es | Cómo se regenera |
|---|---|---|
| `perf-1000-antes.json` | 1 000 ev/s antes de las optimizaciones de Silver (imagen con el código de `36e5298`) | `make perf PERF_RATES=1000` sobre `36e5298` |
| `perf-1000-despues.json` | 1 000 ev/s después de las optimizaciones; también es la fila de 1 000 ev/s de la matriz | `make perf PERF_RATES=1000` |
| `perf-500.json`, `perf-2000.json` | El resto de la matriz: 500 y 2 000 ev/s | `make perf PERF_RATES=500,2000` |
| `perf-2450.json` | 2 450 ev/s, el techo del simulador | `make perf PERF_RATES=2450` |
| `perf-soak.json` | La prueba de resistencia: 45 minutos a 500 ev/s | `make perf PERF_RATES= SOAK=45` |

`make perf` escribe `perf/perf-<tasa>.json` (y `perf/perf-soak.json`). Para sustituir un informe de aquí, mide en la
misma máquina y con la misma semilla, copia el JSON con el nombre de la tabla y actualiza las cifras de
[performance.md](../performance.md) en el mismo commit. Los logs del driver y del productor de cada ejecución no se
guardan: pesan cientos de KB y los informes ya traen lo que se publica.
