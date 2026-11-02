#!/usr/bin/env bash
# Crea .env a partir de .env.example y rellena cada variable vacía de la sección de secretos
# con un valor aleatorio alfanumérico. No sobrescribe un .env existente salvo con --force.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
example="${root}/.env.example"
target="${root}/.env"

if [[ -e "$target" && "${1:-}" != "--force" ]]; then
  echo ".env ya existe; no se toca (usa --force para regenerarlo)" >&2
  exit 0
fi

umask 077
in_secrets=0
while IFS= read -r line || [[ -n "$line" ]]; do
  if [[ "$line" == "# --- Obligatorias"* ]]; then in_secrets=1
  elif [[ "$line" == "# ---"* ]]; then in_secrets=0
  fi
  if [[ $in_secrets -eq 1 && "$line" =~ ^([A-Z0-9_]+)=$ ]]; then
    printf '%s=%s\n' "${BASH_REMATCH[1]}" "$(openssl rand -hex 24)"
  else
    printf '%s\n' "$line"
  fi
done < "$example" > "$target"
echo ".env creado con secretos aleatorios (permisos 600)"
