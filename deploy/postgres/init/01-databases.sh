#!/bin/bash
# Primer arranque de Postgres: bases de datos y roles de la aplicación y de Airflow.
# La imagen solo ejecuta este directorio con el volumen de datos vacío.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -v streamhouse_password="$STREAMHOUSE_DB_PASSWORD" \
  -v airflow_password="$AIRFLOW_DB_PASSWORD" <<'SQL'
CREATE ROLE streamhouse LOGIN PASSWORD :'streamhouse_password';
CREATE DATABASE streamhouse OWNER streamhouse;
REVOKE ALL ON DATABASE streamhouse FROM PUBLIC;

CREATE ROLE airflow LOGIN PASSWORD :'airflow_password';
CREATE DATABASE airflow OWNER airflow;
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
SQL
