# 0019. Databricks Free Edition, muestra con manifiesto y paridad DuckDB–Databricks

- Estado: aceptado
- Fecha: 2026-11-20

## Contexto

El proyecto ejecuta su lakehouse en producción con Spark 4.1.4, Delta Lake 4.4.1 (protocolo legado 1/2), DuckDB 1.5.6 y
dbt-duckdb 1.11.1 sobre SeaweedFS en un único servidor. Uno de los objetivos del diseño es demostrar compatibilidad real
con Databricks (Unity Catalog, Spark serverless y SQL warehouse) sin mantener dos copias de las transformaciones ni
romper la regla de un único escritor Delta en producción
([ADR-0005](0005-un-solo-escritor-delta-y-driver-unico.md)), manteniendo además el coste en 0 € y sin contaminar
`uv.lock` ni las imágenes Docker con dependencias incompatibles de Databricks.

Al evaluar las dependencias de Python de Databricks contra `pyproject.toml`:

- `dbt-databricks==1.13.0` exige `pydantic<2.13.0`, incompatible con `pydantic>=2.14` del proyecto;
- `databricks-connect` exige `pyarrow<25`, incompatible con `pyarrow>=26` del proyecto.

## Decisión

1. **Databricks Free Edition (0 €) aislado en Unity Catalog**: el bundle (`databricks/databricks.yml`, objetivos `dev`
   y `free`) crea tres schemas (`streamhouse_sample`, `streamhouse_aggregates`, `streamhouse_gold`) y un volume
   gestionado (`samples`) en el catálogo configurable (`workspace` por defecto). Databricks nunca accede al bucket
   `s3://lakehouse` ni al servidor de producción.
2. **Misma lógica, dos motores en modo batch**: se extraen `union_kinds`, `session_rows` y `charging_sessions_schema` a
   `streamhouse.streaming.aggregations.session_rows` sin imports de `delta`, y se compone `aggregate_batch` en
   `streamhouse.streaming.batch`. Tanto el oráculo local (`streamhouse.parity.expected`) como el job serverless de
   Databricks (`streamhouse-dbx` en `streamhouse.parity.jobs`) ejecutan exactamente esas funciones en batch sobre la
   misma muestra de Silver, y los mismos modelos dbt de `dbt/` despachando únicamente por `target.type` (`duckdb` o
   `databricks`, nunca por `target.name`).
3. **Muestra determinista con manifiesto y protección contra mezclas**: `streamhouse parity sample` exporta con DuckDB
   (solo lectura, sin Spark) las cuatro tablas de Silver de una ventana UTC `[inicio, fin)` y las tres de referencia a
   Parquet (tope 200 MiB) con `manifest.json` y `sample_id = <origen>-<aaaammdd>-<8 hex>`. El oráculo local escribe
   `expected.json` con `manifest_sha256`; la tarea `parity` verifica el hash (código de salida `3` si no coincide) y
   compara las once tablas con tolerancia exacta en enteros, decimales canónicos, claves e instantes UTC y `1e-9` en
   dobles (`None` frente a `0` es diferencia).
4. **Cero dependencias de Databricks en `uv.lock`**: el Databricks CLI (`1.24.0`) se instala como binario verificado por
   SHA-256 desde `databricks/cli.env` mediante `scripts/install-databricks-cli.sh`; `dbt-core==1.12.6` y
   `dbt-databricks==1.13.0` viven únicamente en el entorno serverless `dbt` del bundle (`environment_version: "6"`).
5. **Autenticación y CI manual**: OAuth U2M en local (`databricks auth login --profile streamhouse`) y PAT de 90 días
   en el entorno `databricks` de GitHub Actions para `.github/workflows/databricks.yml`, disparado solo con
   `workflow_dispatch`, sin acciones de terceros de `databricks/` y con `--no-wait` para limitar el gasto de minutos.

## Alternativas consideradas

- **Reescribir las transformaciones en notebooks de Databricks**: descartado porque rompería la garantía de ejecutar
  exactamente el mismo código probado en local y duplicaría mantenimiento.
- **Ejecutar dbt desde una tarea Python con `dbtRunner` dentro del wheel**: descartado porque obligaría a instalar
  `dbt-databricks` junto al wheel, chocando con `pydantic>=2.14`. La `dbt_task` nativa con su propio entorno serverless
  aísla por completo las dependencias de dbt.
- **Comparar Databricks directamente contra las tablas de streaming en vivo de producción**: descartado porque el
  streaming introduce marcas de agua y eventos tardíos en curso; comparar ambos motores en batch sobre una muestra
  congelada aísla la paridad de motores (el comportamiento streaming frente a batch ya lo prueban el caos y la
  reconciliación).
- **Prueba de 14 días de Databricks de pago o federación OIDC de GitHub**: descartados porque la prueba caduca y la
  federación OIDC exige consola de cuenta, no disponible en Free Edition.

## Consecuencias

- Las imágenes Docker (`app`, `spark`, `airflow`) y `uv.lock` no cambian de tamaño ni incorporan JVM ni paquetes de
  Databricks.
- Toda la lógica de paridad, el punto de entrada `streamhouse-dbx`, los macros multi-dialecto de dbt y la estructura del
  bundle quedan verificados en `make ci` al 100 % de cobertura sin requerir cuenta ni credenciales de Databricks.
- La ejecución contra Databricks Free Edition queda lista para reproducirse en cualquier cuenta mediante `make dab-*` o
  el workflow manual, sustituyendo la tabla local de `docs/databricks.md` por el resultado del workspace.
