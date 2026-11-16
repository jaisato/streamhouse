#!/bin/sh
# Primer arranque de Postgres (opcional): rol de mínimos privilegios `streamhouse_app` para los
# servicios `api` y `airflow-scheduler` en producción. Si no se define STREAMHOUSE_DB_APP_PASSWORD
# (entorno local por defecto), sale sin cambios. Idempotente si se vuelve a ejecutar.
set -eu

if [ -z "${STREAMHOUSE_DB_APP_PASSWORD:-}" ]; then
  exit 0
fi

DB_NAME="${STREAMHOUSE_DB_NAME:-streamhouse}"
DB_OWNER="${STREAMHOUSE_DB_OWNER:-streamhouse}"
APP_ROLE="${STREAMHOUSE_DB_APP_USER:-streamhouse_app}"

psql -v ON_ERROR_STOP=1 \
  --username "${POSTGRES_USER:-postgres}" \
  --dbname "$DB_NAME" \
  -v db_name="$DB_NAME" \
  -v db_owner="$DB_OWNER" \
  -v app_role="$APP_ROLE" \
  -v app_password="$STREAMHOUSE_DB_APP_PASSWORD" <<'SQL'
SELECT CASE
  WHEN NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'app_role')
    THEN format('CREATE ROLE %I LOGIN PASSWORD %L', :'app_role', :'app_password')
  ELSE format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'app_role', :'app_password')
END \gexec

SELECT format('GRANT CONNECT ON DATABASE %I TO %I', :'db_name', :'app_role') \gexec
SELECT format('GRANT USAGE ON SCHEMA public TO %I', :'app_role') \gexec
SELECT format(
  'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %I',
  :'db_owner',
  :'app_role'
) \gexec
SELECT format(
  'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO %I',
  :'db_owner',
  :'app_role'
) \gexec
SQL
