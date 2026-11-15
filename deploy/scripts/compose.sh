#!/usr/bin/env bash
# Ejecuta `docker compose` con la configuración y la etiqueta activa de /opt/streamhouse.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

require_deployed
exec docker compose --env-file "$STREAMHOUSE_ENV_FILE" "$@"
