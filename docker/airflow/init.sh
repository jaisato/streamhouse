#!/usr/bin/env bash
# Trabajo airflow-init: prepara los metadatos y la autenticación antes de que arranquen el
# api-server, el scheduler y el dag-processor. Idempotente: se puede repetir en cada `make up`.
#   1. `airflow db migrate` (crea o actualiza el esquema en Postgres);
#   2. el fichero de contraseñas de SimpleAuthManager, {"admin": …, "demo": …}, legible solo por
#      su dueño y sin escribir las contraseñas en la salida;
#   3. los pools de un hueco que usan los DAG (src/streamhouse/orchestration/schedules.py).
# Sale con el primer error.
set -euo pipefail

: "${AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE:?falta AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE}"
: "${AIRFLOW_ADMIN_PASSWORD:?falta AIRFLOW_ADMIN_PASSWORD}"
: "${AIRFLOW_DEMO_PASSWORD:?falta AIRFLOW_DEMO_PASSWORD}"

airflow db migrate

umask 077
passwords_file="$AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"
mkdir -p "$(dirname "$passwords_file")"
# Las contraseñas pasan por el entorno, nunca por argumentos (visibles en ps) ni por la salida.
python3 -c '
import json, os, sys
with open(sys.argv[1], "w", encoding="utf-8") as handle:
    json.dump({"admin": os.environ["AIRFLOW_ADMIN_PASSWORD"], "demo": os.environ["AIRFLOW_DEMO_PASSWORD"]}, handle)
os.chmod(sys.argv[1], 0o600)  # umask no cambia los permisos de un fichero que ya existía
' "$passwords_file"
echo "fichero de contraseñas escrito en $passwords_file"

airflow pools set control_plane 1 "Operaciones del plano de control del driver: una a la vez"
airflow pools set docker_tasks 1 "Contenedores de tarea de la imagen de la aplicación: uno a la vez"
