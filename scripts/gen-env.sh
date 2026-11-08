#!/usr/bin/env bash
# Crea .env a partir de .env.example y rellena cada variable vacía de la sección de secretos
# con un valor aleatorio: hexadecimal, salvo las que acaban en _FERNET_KEY, que reciben 32 bytes en
# base64 url-safe (una clave Fernet válida). No imprime ningún valor. No sobrescribe un .env
# existente salvo con --force.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
example="${root}/.env.example"
target="${root}/.env"

if [[ -e "$target" && "${1:-}" != "--force" ]]; then
  echo ".env ya existe; no se toca (usa --force para regenerarlo)" >&2
  exit 0
fi

if ! command -v openssl >/dev/null; then
  echo "falta openssl, que es lo que genera los secretos: instálalo y repite make env" >&2
  exit 1
fi

umask 077
# Se escribe en un temporal del mismo directorio y solo al terminar se mueve a .env: un fallo a medias
# no deja un .env con secretos vacíos ni toca el que había, y el fichero final nace con permisos 600
# aunque el anterior fuera más abierto (mktemp crea siempre con 600).
tmp="$(mktemp "${target}.XXXXXX")"
trap 'rm -f "$tmp"' EXIT

in_secrets=0
while IFS= read -r line || [[ -n "$line" ]]; do
  if [[ "$line" == "# --- Obligatorias"* ]]; then in_secrets=1
  elif [[ "$line" == "# ---"* ]]; then in_secrets=0
  fi
  if [[ $in_secrets -eq 1 && "$line" =~ ^([A-Z0-9_]+)=$ ]]; then
    # En su propia sentencia: dentro de los argumentos de printf, set -e no vería que openssl falla
    # (y pipefail hace que el fallo de openssl cuente aunque tr termine bien).
    if [[ "${BASH_REMATCH[1]}" == *_FERNET_KEY ]]; then
      secret="$(openssl rand -base64 32 | tr '+/' '-_')" || { echo "openssl no pudo generar un secreto; no se crea .env" >&2; exit 1; }
    else
      secret="$(openssl rand -hex 24)" || { echo "openssl no pudo generar un secreto; no se crea .env" >&2; exit 1; }
    fi
    printf '%s=%s\n' "${BASH_REMATCH[1]}" "$secret"
  else
    printf '%s\n' "$line"
  fi
done < "$example" > "$tmp"
mv -f "$tmp" "$target"
echo ".env creado con secretos aleatorios (permisos 600)"
