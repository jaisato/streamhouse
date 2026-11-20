# Coste de operación y proyección a ×10

Desglose del coste mensual real del despliegue en producción de `streamhouse` y estimación razonada para multiplicar por
diez la tasa máxima sostenible medida (`20 000 ev/s`), usando exclusivamente precios verificados en Hetzner Cloud y
Hetzner Object Storage el **20-11-2026** (fuentes:
[Hetzner Cloud](https://www.hetzner.com/cloud/) y
[Hetzner Object Storage](https://www.hetzner.com/storage/object-storage/)).

## Coste actual en producción (50 ev/s, 90 días de historia)

El despliegue completo (los catorce contenedores de larga duración sin swap más una tarea Docker efímera de Airflow,
`22 976 + 1 536 = 24 512 MiB` de presupuesto) corre en un único servidor Hetzner Cloud **`CX53`** (16 vCPU compartidos
x86, 32 GB de RAM, 320 GB NVMe, 20 TB de tráfico incluidos;
[ADR-0017](adr/0017-infraestructura-de-produccion-en-un-servidor.md),
[performance.md](performance.md#producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria)):

| Partida | Especificación | Sin IVA / mes | Con 21 % IVA / mes | Notas |
|---|---|---:|---:|---|
| Servidor Hetzner `CX53` (`nbg1`/`hel1`/`fsn1`) | 16 vCPU, 32 GB RAM, 320 GB NVMe, 20 TB tráfico | 29,99 € | 36,29 € | `29,49 €` base + `0,50 €` IPv4 primaria; ~85–95 GB usados a los 90 días (27–30 % del NVMe) |
| Hetzner Backups (20 % de la base del servidor) | 7 instantáneas automáticas del disco completo | 5,90 € | 7,14 € | `20 % × 29,49 €`; complementa la copia nocturna lógica en `/var/backups/streamhouse` |
| Dominio `jasato.com` | Ya existente (cuatro registros `A`) | 0,00 € | 0,00 € | Sin coste incremental |
| Databricks Free Edition | Cómputo serverless + SQL warehouse 2X-Small + Unity Catalog | 0,00 € | 0,00 € | Solo paridad por muestra bajo demanda ([databricks.md](databricks.md)) |
| **Subtotal fijo mensual** | | **35,89 €** | **43,43 €** | |

- **Por qué `CX53` y no `CX43` (16,49 € + 3,20 € = 19,69 €/mes sin IVA; `15,99 €` base + `0,50 €` IPv4 y 20 % backups
  sobre la base):** en un servidor de 16 GB (`CX43`) quedan
  `13 312 MiB` útiles tras reservar 3 GiB al anfitrión. Como `spark-worker` (`5 760 MiB`) y `streaming` (`3 712 MiB`)
  suman solos `9 472 MiB` sobre el suelo medido en el día simulado y una tarea de Airflow ocupa `1 536 MiB`, incluso
  recortando el resto a `ceil64(1,25 × pico)` el conjunto supera `15,4 GiB` y provocaría OOM sin swap
  ([performance.md](performance.md#producción-en-local-60-minutos-a-50-evs-y-presupuesto-de-memoria)).
- **Coste variable de GitHub Actions y GHCR (repositorio privado):**
  - **CI por pull request** (`ci.yml`): mediana medida de `20 min 39 s` en `ubuntu-24.04` (`0,006 $/min`, redondeo al
    minuto superior por job → ≈ `0,14 $` por ejecución; solo corre en PR, nunca al fusionar en `main`).
  - **Publicación de una versión** (`release.yml`): `≈ 0,30–0,37 $` por etiqueta (45–75 min facturados entre calidad,
    integración, compilación de tres imágenes con SBOM/procedencia y despliegue); un redespliegue o vuelta atrás cuesta
    `≈ 0,05 $` y un ensayo `≈ 0,10 $` ([release.md](release.md#coste-estimado-en-github-actions)).
  - **Almacenamiento GHCR:** tres imágenes propias (~6,3 GB combinados + `:buildcache`), cubiertos dentro de la cuota o
    con un impacto marginal (`0,25 $/GB/mes` por encima del incluido).

## Proyección a ×10 (20 000 ev/s)

Estimación razonada a partir de los cuellos de botella medidos y del dimensionamiento de
[performance.md](performance.md#proyección-a-10-20-000-evs) (no es una medición real). A `20 000 ev/s` (unos 8 MB/s
sostenidos en Kafka y ~150 000 filas por lote de Silver de 10 s), un único nodo deja de ser viable y el sistema pasa a
separar Kafka, Spark, los servicios web/orquestación y el almacenamiento de objetos:

| Bloque | Arquitectura a 20 000 ev/s | Recurso Hetzner (precio 20-11-2026) | Sin IVA / mes |
|---|---|---|---:|
| Kafka (3 brokers, RF 3) | 3 nodos KRaft con 24–48 particiones en `meter_values` (~24 MB/s escritos en total con RF 3) | `3 × CX33` (4 vCPU, 8 GB RAM, 80 GB NVMe, 8,99 €/u) | 26,97 € |
| Discos de segmentos Kafka (retención 24 h) | A 20 000 ev/s (`~8 MB/s` crudos → `~691 GB/día` antes de compresión `zstd` de `KafkaSink`), reducir la retención de los topics a 24 h (30 d completos siguen en `bronze_events` sobre Object Storage) requiere ~350–450 GB por broker con RF 3 | `3 × 500 GB` Hetzner Cloud Volumes (`0,0572 €/GB/mes`) | 85,80 € |
| Ejecutores Spark | 4 workers con disco local NVMe para estado RocksDB y derrame de `backfill` (32 vCPU / 64 GB RAM, holgura sobre los 12–16 núcleos mínimos y la compactación horaria) | `4 × CX43` (8 vCPU, 16 GB RAM, 160 GB NVMe, 16,49 €/u) | 65,96 € |
| Plano de control Spark y orquestación | `spark-master`, driver `streaming` y Airflow (`apiserver`, `scheduler`, `dag-processor` y tareas dbt/GX) | `1 × CX43` (8 vCPU, 16 GB RAM, 160 GB NVMe) | 16,49 € |
| API, cuadro de mando, PostgreSQL y Caddy | Tráfico público HTTPS, `audit_log` en Postgres, exportaciones y Dashboard (incluye Hetzner Backups 20 % sobre base = 3,20 €) | `1 × CX43` + Backups | 19,69 € |
| Almacén S3 (Hetzner Object Storage) | ~10 TB en régimen permanente escalando ×400 la línea base de `50 ev/s` (`~12 GB` Silver 90 d → `4,8 TB`, `~9 GB` Bronze 30 d + margen `VACUUM` → `3,6 TB`, `~3,6 GB` agregados + Gold 90 d → `1,44 TB`, más `quality` y `exports`; `6,49 €` base 1 TB + `9 × 5,99 €/TB`; ingress y llamadas API sin coste) | Hetzner Object Storage (10 TB, ≤ 1 TB egress/mes) | 60,40 € |
| **Total estimado ×10 (Hetzner)** | 9 servidores + 1,5 TB Cloud Volumes + 10 TB Object Storage | | **275,31 €** |

Con el 21 % de IVA, la proyección ×10 suma **333,13 €/mes**. Si en lugar de acortar la retención de Kafka a 24 h se
mantuvieran los 7 días en telemetría y 30 días en sesiones/pagos configurados para `50 ev/s` (`~6–8 GB × 400 = 2,4–3,2
TB` por broker con RF 3), harían falta `3 × 3 TB` de Cloud Volumes (`514,80 €/mes` en lugar de `85,80 €`, llevando el
total a `704,31 €/mes` sin IVA), por lo que a esa escala la retención larga recae en `bronze_events` sobre Object
Storage.

> Si el proyecto se moviera a servicios gestionados de una nube mayor (Kafka gestionado tipo MSK/Confluent Cloud, clúster
> Spark/Databricks gestionado, PostgreSQL gestionado y S3 estándar con peticiones por millar), el coste fijo de
> infraestructura sería un orden de magnitud superior a cambio de descargar la operación del broker, del clúster y de la
> base de datos; esas cifras dependen del contrato y del tráfico real de peticiones S3, por lo que no se inventan aquí.

## Qué no incluye ninguna de las dos cifras

- **Operación humana y guardias 24/7**: el coste mostrado es estrictamente de infraestructura.
- **Alta disponibilidad activo-activo y multi-región**: el despliegue actual es un único VPS en una sola ubicación
  (`nbg1`/`hel1`/`fsn1`), y la proyección ×10 asume una sola región con réplica de Kafka pero sin conmutación automática
  de Postgres ni del driver de Spark.
- **Auditorías legales o de seguridad externas**, certificaciones formales ni soporte comercial de terceros.
- **Egress extraordinario** por encima de los 20 TB/mes del servidor (o 1 TB/mes incluido en Object Storage; 1,00 €/TB
  adicional en Hetzner Object Storage).
