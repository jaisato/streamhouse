#!/usr/bin/env bash
# Comprueba que el sistema de ficheros de <ruta> no supere <máx % usado>; sale con 5 si lo supera.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Uso: disk-check.sh <ruta> <max_porcentaje_usado>" >&2
  exit 2
fi

target_path="$1"
max_used="$2"

if [[ ! "$max_used" =~ ^[0-9]+$ ]]; then
  echo "Porcentaje máximo no válido: ${max_used}" >&2
  exit 2
fi

check_path="$target_path"
while [[ ! -e "$check_path" && "$check_path" != "/" ]]; do
  check_path="$(dirname "$check_path")"
done

used_pct="$(df -P "$check_path" | awk 'NR == 2 { gsub(/%/, "", $5); print $5 }')"
if [[ -z "$used_pct" || ! "$used_pct" =~ ^[0-9]+$ ]]; then
  echo "No se pudo leer el uso de disco de ${target_path}" >&2
  exit 5
fi

if ((used_pct > max_used)); then
  echo "Espacio en disco insuficiente en ${target_path}: ${used_pct}% usado (máximo ${max_used}%)" >&2
  exit 5
fi

echo "Uso de disco en ${target_path}: ${used_pct}% (máximo ${max_used}%)"
