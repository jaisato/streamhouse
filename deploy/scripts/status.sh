#!/usr/bin/env bash
# Muestra el estado operativo del despliegue en /opt/streamhouse sin exponer secretos.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

cur_tag="$(deployed_tag)"
prev_tag="$(previous_tag)"

echo "=== Versiones ==="
echo "Actual:   ${cur_tag:-ninguna}"
if [[ -n "$cur_tag" && -f "${STREAMHOUSE_DEPLOY_ROOT}/releases/${cur_tag}/deploy/images.env" ]]; then
  release_image_refs "${STREAMHOUSE_DEPLOY_ROOT}/releases/${cur_tag}" 2>/dev/null | sed 's/^/  /' || true
fi
echo "Anterior: ${prev_tag:-ninguna}"
if [[ -n "$prev_tag" && -f "${STREAMHOUSE_DEPLOY_ROOT}/releases/${prev_tag}/deploy/images.env" ]]; then
  release_image_refs "${STREAMHOUSE_DEPLOY_ROOT}/releases/${prev_tag}" 2>/dev/null | sed 's/^/  /' || true
fi

echo
echo "=== Último registro de despliegue ==="
shopt -s nullglob
deploy_logs=("${STREAMHOUSE_DEPLOY_ROOT}/logs"/deploy-*.log)
shopt -u nullglob
if ((${#deploy_logs[@]} > 0)); then
  echo "${deploy_logs[$((${#deploy_logs[@]} - 1))]}"
else
  echo "Sin registros de despliegue todavía"
fi

if [[ -n "$cur_tag" && -d "${STREAMHOUSE_DEPLOY_ROOT}/current" ]]; then
  activate_release_env "${STREAMHOUSE_DEPLOY_ROOT}/current" "$cur_tag"
  echo
  echo "=== Servicios (docker compose ps) ==="
  run_compose ps
  echo
  echo "=== Memoria y CPU (docker stats --no-stream) ==="
  docker stats --no-stream
fi

echo
echo "=== Uso de disco ==="
"${SCRIPT_DIR}/disk-check.sh" "$STREAMHOUSE_DEPLOY_ROOT" 85 || true
if [[ -e "$STREAMHOUSE_BACKUP_ROOT" ]]; then
  "${SCRIPT_DIR}/disk-check.sh" "$STREAMHOUSE_BACKUP_ROOT" 85 || true
fi

echo
echo "=== Última copia nocturna ==="
backup_log="${STREAMHOUSE_BACKUP_ROOT}/logs/backup.jsonl"
if [[ -f "$backup_log" ]]; then
  tail -n 1 "$backup_log"
else
  echo "Sin copias registradas todavía"
fi
