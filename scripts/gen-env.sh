#!/usr/bin/env bash
# Crea un fichero de entorno con secretos aleatorios sin imprimir ningún valor:
# - Sin `--production`: escribe `.env` en la raíz del repositorio a partir de `.env.example`
#   (no sobrescribe uno existente salvo con `--force`).
# - Con `--production --out RUTA`: escribe un entorno de producción (permisos 600) a partir de
#   `deploy/env.production.example`, rechazando rutas dentro del repositorio o ya existentes (salvo `--force`).
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

generate_from_template() {
  local template_file="$1"
  local target_file="$2"
  local domain_override="${3:-}"
  local acme_override="${4:-}"
  local tls_override="${5:-}"
  local images_prefix="${6:-}"

  umask 077
  local tmp
  tmp="$(mktemp "${target_file}.XXXXXX")"
  # shellcheck disable=SC2064
  trap "rm -f '$tmp'" EXIT

  local in_secrets=0
  local line key secret
  while IFS= read -r line || [[ -n "$line" ]]; do
    if [[ "$line" == "# --- Obligatorias"* ]]; then
      in_secrets=1
    elif [[ "$line" == "# ---"* ]]; then
      in_secrets=0
    fi

    if [[ $in_secrets -eq 1 && "$line" =~ ^([A-Z0-9_]+)=$ ]]; then
      key="${BASH_REMATCH[1]}"
      if [[ "$key" == *_FERNET_KEY ]]; then
        secret="$(openssl rand -base64 32 | tr '+/' '-_')" || {
          echo "openssl no pudo generar un secreto; no se crea el fichero de entorno" >&2
          exit 1
        }
      else
        secret="$(openssl rand -hex 24)" || {
          echo "openssl no pudo generar un secreto; no se crea el fichero de entorno" >&2
          exit 1
        }
      fi
      printf '%s=%s\n' "$key" "$secret"
    elif [[ -n "$domain_override" && "$line" == STREAMHOUSE_DOMAIN=* ]]; then
      printf 'STREAMHOUSE_DOMAIN=%s\n' "$domain_override"
    elif [[ -n "$acme_override" && "$line" == ACME_EMAIL=* ]]; then
      printf 'ACME_EMAIL=%s\n' "$acme_override"
    elif [[ -n "$tls_override" && "$line" == STREAMHOUSE_TLS_MODE=* ]]; then
      printf 'STREAMHOUSE_TLS_MODE=%s\n' "$tls_override"
    elif [[ -n "$images_prefix" && "$line" == STREAMHOUSE_IMAGE=* ]]; then
      printf 'STREAMHOUSE_IMAGE=%s-app\n' "$images_prefix"
    elif [[ -n "$images_prefix" && "$line" == STREAMHOUSE_SPARK_IMAGE=* ]]; then
      printf 'STREAMHOUSE_SPARK_IMAGE=%s-spark\n' "$images_prefix"
    elif [[ -n "$images_prefix" && "$line" == STREAMHOUSE_AIRFLOW_IMAGE=* ]]; then
      printf 'STREAMHOUSE_AIRFLOW_IMAGE=%s-airflow\n' "$images_prefix"
    else
      printf '%s\n' "$line"
    fi
  done < "$template_file" > "$tmp"

  mv -f "$tmp" "$target_file"
  trap - EXIT
}

if [[ "${1:-}" != "--production" ]]; then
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

  generate_from_template "$example" "$target"
  echo ".env creado con secretos aleatorios (permisos 600)"
  exit 0
fi

shift
out_path=""
domain=""
acme_email=""
tls_mode=""
images_prefix=""
force=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out)
      [[ $# -ge 2 ]] || { echo "Falta el valor de --out" >&2; exit 2; }
      out_path="$2"
      shift 2
      ;;
    --domain)
      [[ $# -ge 2 ]] || { echo "Falta el valor de --domain" >&2; exit 2; }
      domain="$2"
      shift 2
      ;;
    --acme-email)
      [[ $# -ge 2 ]] || { echo "Falta el valor de --acme-email" >&2; exit 2; }
      acme_email="$2"
      shift 2
      ;;
    --tls-mode)
      [[ $# -ge 2 ]] || { echo "Falta el valor de --tls-mode" >&2; exit 2; }
      tls_mode="$2"
      shift 2
      ;;
    --images)
      [[ $# -ge 2 ]] || { echo "Falta el valor de --images" >&2; exit 2; }
      images_prefix="$2"
      shift 2
      ;;
    --force)
      force=1
      shift
      ;;
    *)
      echo "Opción desconocida en gen-env.sh --production: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "$out_path" ]]; then
  echo "En modo --production es obligatorio indicar --out RUTA (fuera del repositorio)" >&2
  exit 2
fi

if [[ -n "$tls_mode" && "$tls_mode" != "acme" && "$tls_mode" != "internal" ]]; then
  echo "--tls-mode debe ser 'acme' o 'internal'" >&2
  exit 2
fi

if ! command -v openssl >/dev/null; then
  echo "falta openssl, que es lo que genera los secretos" >&2
  exit 1
fi

root_real="$(realpath "$root")"
out_real="$(realpath -m "$out_path")"

if [[ "$out_real" == "$root_real" || "$out_real" == "${root_real}/"* ]]; then
  echo "El entorno de producción no puede guardarse dentro del repositorio: ${out_path}" >&2
  exit 2
fi

if [[ -e "$out_real" && $force -ne 1 ]]; then
  echo "El fichero ya existe y no se sobrescribe sin --force: ${out_path}" >&2
  exit 1
fi

umask 077
mkdir -p "$(dirname "$out_real")"
generate_from_template \
  "${root}/deploy/env.production.example" \
  "$out_real" \
  "$domain" \
  "$acme_email" \
  "$tls_mode" \
  "$images_prefix"

echo "Entorno de producción creado en ${out_real} (permisos 600)"
