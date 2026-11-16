#!/usr/bin/env bash
# Sube el entorno de producción (0600, fuera del repositorio) a /opt/streamhouse/.env
# y, salvo con `--env-only`, autentica la cuenta en GHCR pasando el token solo por stdin.
set -euo pipefail

env_only=0
if [[ "${1:-}" == "--env-only" ]]; then
  env_only=1
  shift
fi

if [[ $env_only -eq 1 ]]; then
  if [[ $# -ne 2 ]]; then
    echo "Uso: bootstrap.sh --env-only <host> <env_file>" >&2
    exit 2
  fi
  host="$1"
  env_file="$2"
  ghcr_user=""
else
  if [[ $# -ne 3 ]]; then
    echo "Uso: bootstrap.sh [--env-only] <host> <env_file> [ghcr_user]" >&2
    exit 2
  fi
  host="$1"
  env_file="$2"
  ghcr_user="$3"
fi

if [[ ! "$host" =~ ^[A-Za-z0-9._:-]+$ ]]; then
  echo "Nombre o dirección de servidor no válido: ${host}" >&2
  exit 2
fi

if [[ $env_only -eq 0 && ! "$ghcr_user" =~ ^[A-Za-z0-9._-]+$ ]]; then
  echo "Usuario de GHCR no válido: ${ghcr_user}" >&2
  exit 2
fi

if [[ ! -f "$env_file" ]]; then
  echo "No existe el fichero de entorno: ${env_file}" >&2
  exit 2
fi

mode="$(stat -c '%a' "$env_file")"
if [[ "$mode" != "600" ]]; then
  echo "El fichero ${env_file} tiene permisos ${mode}; debe tener exactamente 600" >&2
  exit 2
fi

env_real="$(realpath "$env_file")"
repo_root="$(git rev-parse --show-toplevel 2>/dev/null || true)"
if [[ -n "$repo_root" ]]; then
  repo_real="$(realpath "$repo_root")"
  if [[ "$env_real" == "$repo_real" || "$env_real" == "${repo_real}/"* ]]; then
    echo "El fichero de entorno no puede residir dentro del repositorio (${repo_real})" >&2
    exit 2
  fi
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

domain="$(read_env_var STREAMHOUSE_DOMAIN "$env_real")"
acme_email="$(read_env_var ACME_EMAIL "$env_real")"
if [[ -z "$domain" || -z "$acme_email" ]]; then
  echo "STREAMHOUSE_DOMAIN y ACME_EMAIL deben estar definidos y no vacíos en ${env_file}" >&2
  exit 2
fi

ssh_opts=()
if [[ -n "${SSH_OPTS:-}" ]]; then
  read -r -a ssh_opts <<< "$SSH_OPTS"
fi

ssh "${ssh_opts[@]}" "deploy@${host}" 'umask 077 && cat > /opt/streamhouse/.env' < "$env_real"
echo "Entorno subido a deploy@${host}:/opt/streamhouse/.env (permisos 600)"

if [[ $env_only -eq 1 ]]; then
  exit 0
fi

token=""
if [[ -t 0 ]]; then
  IFS= read -rs -p "Token de GHCR (read:packages) para ${ghcr_user}: " token || true
  echo >&2
else
  IFS= read -rs token || true
fi

if [[ -z "$token" ]]; then
  echo "El token de GHCR no puede estar vacío" >&2
  exit 2
fi

printf '%s\n' "$token" | ssh "${ssh_opts[@]}" "deploy@${host}" "docker login ghcr.io -u '${ghcr_user}' --password-stdin"
unset token
echo "Sesión iniciada en ghcr.io en deploy@${host}"
