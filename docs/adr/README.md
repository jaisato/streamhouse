# Registro de decisiones de arquitectura (ADR)

Cada decisión con alternativas reales se documenta en un ADR numerado. Un ADR aceptado no se reescribe: si la
decisión cambia, se escribe uno nuevo que lo sustituye y el antiguo pasa a «sustituido».

| ADR | Título | Estado |
|---|---|---|
| [0001](0001-stack-y-alcance.md) | Stack y alcance | Aceptado |
| [0002](0002-ci-en-un-solo-job-con-uv.md) | CI en un único job con uv | Aceptado |
| [0003](0003-seaweedfs-como-almacen-s3.md) | SeaweedFS como almacén S3 | Aceptado |
| [0004](0004-defectos-por-defecto-del-simulador.md) | Defectos por defecto del simulador | Aceptado |
| [0005](0005-un-solo-escritor-delta-y-driver-unico.md) | Un solo escritor Delta y un driver único de streaming | Aceptado |
| [0006](0006-silver-valida-con-el-decodificador-del-contrato.md) | Silver valida con el decodificador del contrato | Aceptado |
| [0007](0007-ventanas-sesiones-y-backfill.md) | Ventanas, sesiones y backfill dentro del driver único | Aceptado |
| [0008](0008-airflow-por-componentes-y-proxy-del-socket.md) | Airflow por componentes, tareas del plano de control y proxy del socket de Docker | Aceptado |
| [0009](0009-dbt-duckdb-y-marts-parquet.md) | dbt con DuckDB y marts Parquet reconstruidos enteros | Aceptado |
| [0010](0010-great-expectations-y-metodologia-del-art-10.md) | Great Expectations en contexto efímero y metodología del informe del Art. 10 | Aceptado |
| [0011](0011-api-fastapi-postgres-y-auditoria-encadenada.md) | API con FastAPI y Postgres, claves con HMAC y auditoría encadenada | Aceptado |
| [0012](0012-acceso-del-titular-fuentes-frescura-y-formatos.md) | Acceso del titular: fuentes, frescura y formatos | Aceptado |
| [0013](0013-concesiones-exportaciones-y-barrido.md) | Concesiones, exportaciones, barrido y memoria de la API | Aceptado |
| [0014](0014-cuadro-de-mando-streamlit-sobre-gold.md) | Cuadro de mando en Streamlit sobre Gold | Aceptado |
| [0015](0015-compactacion-horaria-de-las-particiones-recientes.md) | Compactación horaria de las particiones recientes | Aceptado |
| [0016](0016-observabilidad-y-memoria-del-worker.md) | Observabilidad y memoria del worker | Aceptado |
| [0017](0017-infraestructura-de-produccion-en-un-servidor.md) | Infraestructura de producción en un servidor | Aceptado |
| [0018](0018-release-por-etiqueta-y-despliegue-por-digest.md) | Release por etiqueta y despliegue por digest | Aceptado |
| [0019](0019-databricks-free-edition-y-paridad.md) | Databricks Free Edition, muestra con manifiesto y paridad DuckDB–Databricks | Aceptado |
| [0020](0020-demo-publica-y-cifras-trazables.md) | Demo pública, trazabilidad de cifras y comprobación automática de documentación | Aceptado |

Las decisiones de método de las pruebas de caos y de rendimiento (proyecto de compose aislado, carga sostenida,
reconciliación estricta y referencia de los micro-benchmarks medida en el runner) no tienen un ADR propio: están en
[Método de las pruebas](../runbook.md#método-de-las-pruebas), junto a los procedimientos.

## Plantilla

```markdown
# NNNN. Título

- Estado: propuesto | aceptado | sustituido por NNNN
- Fecha: AAAA-MM-DD

## Contexto

## Decisión

## Alternativas consideradas

## Consecuencias
```
