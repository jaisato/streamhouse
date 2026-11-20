# Bundle de Databricks Free Edition

Este directorio define el Declarative Automation Bundle (`databricks.yml`) que despliega el wheel de
`streamhouse`, sincroniza `dbt/` y ejecuta el job serverless de cuatro tareas (`load` → `aggregate` →
`gold` → `parity`) sobre Unity Catalog, junto con `cli.env` (versión y SHA-256 del Databricks CLI).

Guía completa de configuración, reproducción local y en Free Edition, tolerancias y tabla de paridad:
[docs/databricks.md](../docs/databricks.md).
