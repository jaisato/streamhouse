#!/usr/bin/env bash
# Despliega una versión sincronizada en /opt/streamhouse/releases/<tag> o vuelve a la anterior (`rollback`).
# Códigos de salida:
#   0  versión desplegada y sana (o vuelta atrás manual completada)
#   1  la versión nueva falló y se volvió automáticamente a la versión anterior sana
#   3  la versión nueva falló y la vuelta atrás también falló
#   4  no existe releases/<tag>, se pidió rollback sin versión anterior, o falló el primer despliegue
#   5  disco por encima del 85 % de uso
#   6  otra operación (despliegue, copia o restauración) sostiene el cerrojo
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

if [[ $# -ne 1 ]]; then
  echo "Uso: deploy.sh <vX.Y.Z|rollback>" >&2
  exit 2
fi

order="$1"
is_manual_rollback=0
if [[ "$order" == "rollback" ]]; then
  is_manual_rollback=1
  target_tag="$(previous_tag)"
  if [[ -z "$target_tag" ]]; then
    echo "No existe versión anterior (.previous-tag) a la que volver" >&2
    exit 4
  fi
elif [[ "$order" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  target_tag="$order"
else
  echo "Etiqueta de despliegue no válida: ${order}" >&2
  exit 2
fi

target_dir="${STREAMHOUSE_DEPLOY_ROOT}/releases/${target_tag}"
if [[ ! -d "$target_dir" ]]; then
  echo "No existe el directorio de la versión ${target_dir}" >&2
  exit 4
fi

if [[ ! -f "$STREAMHOUSE_ENV_FILE" ]]; then
  echo "Falta ${STREAMHOUSE_ENV_FILE}; ejecuta primero el arranque del servidor" >&2
  exit 4
fi

acquire_lock 0
"${SCRIPT_DIR}/disk-check.sh" "$STREAMHOUSE_DEPLOY_ROOT" 85

before_tag="$(deployed_tag)"
saved_prev_tag="$(previous_tag)"

switch_current_symlink() {
  local rel_dir="$1"
  local tmp_link="${STREAMHOUSE_DEPLOY_ROOT}/.current.tmp.$$"
  ln -sfn "$rel_dir" "$tmp_link"
  mv -Tf "$tmp_link" "${STREAMHOUSE_DEPLOY_ROOT}/current"
}

wait_http_endpoint() {
  local endpoint="$1"
  local timeout_s="$2"
  local poll_s="${STREAMHOUSE_POLL_INTERVAL_S:-2}"
  local deadline=$((SECONDS + timeout_s))
  while :; do
    if run_compose exec -T api python -c \
      "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000${endpoint}', timeout=5).read()" \
      >/dev/null 2>&1; then
      return 0
    fi
    if ((SECONDS >= deadline)); then
      return 1
    fi
    sleep "$poll_s"
  done
}

bring_up_and_verify() {
  local tag="$1"
  local rel_dir="${STREAMHOUSE_DEPLOY_ROOT}/releases/${tag}"

  if [[ -d "${STREAMHOUSE_DEPLOY_ROOT}/current" && -n "$(deployed_tag)" ]]; then
    # Detiene primero el driver activo para garantizar un único escritor sobre Delta en todo instante.
    activate_release_env "${STREAMHOUSE_DEPLOY_ROOT}/current" "$(deployed_tag)"
    run_compose stop streaming >/dev/null 2>&1 || true
  fi

  switch_current_symlink "$rel_dir"
  activate_release_env "${STREAMHOUSE_DEPLOY_ROOT}/current" "$tag"

  # En entornos locales con pull_policy=never o registro sin red se tolera si las imágenes ya existen;
  # en producción `pull` descarga las imágenes antes de recrear servicios.
  if [[ "${STREAMHOUSE_SKIP_PULL:-false}" != "true" ]]; then
    run_compose pull || return 1
  fi
  run_compose up -d --remove-orphans || return 1
  WAIT_TIMEOUT="${STREAMHOUSE_WAIT_TIMEOUT:-600}" "${STREAMHOUSE_DEPLOY_ROOT}/current/scripts/wait-for-stack.sh" || return 1
  wait_http_endpoint "/health" "${STREAMHOUSE_HEALTH_TIMEOUT_S:-300}" || return 1
  wait_http_endpoint "/ready" "${STREAMHOUSE_READY_TIMEOUT_S:-600}" || return 1
  return 0
}

cleanup_old_images() {
  local active_tag="$1"
  local prev_keep_tag="$2"
  local -A keep_ids=()
  local ref id repo

  while IFS= read -r ref; do
    [[ -z "$ref" ]] && continue
    id="$(docker image inspect --format '{{.Id}}' "$ref" 2>/dev/null || true)"
    [[ -n "$id" ]] && keep_ids["$id"]=1
  done < <(release_image_refs "${STREAMHOUSE_DEPLOY_ROOT}/releases/${active_tag}")

  if [[ -n "$prev_keep_tag" && -d "${STREAMHOUSE_DEPLOY_ROOT}/releases/${prev_keep_tag}" ]]; then
    while IFS= read -r ref; do
      [[ -z "$ref" ]] && continue
      id="$(docker image inspect --format '{{.Id}}' "$ref" 2>/dev/null || true)"
      [[ -n "$id" ]] && keep_ids["$id"]=1
    done < <(release_image_refs "${STREAMHOUSE_DEPLOY_ROOT}/releases/${prev_keep_tag}")
  fi

  for key in STREAMHOUSE_IMAGE STREAMHOUSE_SPARK_IMAGE STREAMHOUSE_AIRFLOW_IMAGE; do
    repo="$(read_env_var "$key")"
    [[ -z "$repo" ]] && continue
    while IFS= read -r id; do
      [[ -z "$id" ]] && continue
      if [[ -z "${keep_ids[$id]:-}" ]]; then
        docker image rm "$id" >/dev/null 2>&1 || true
      fi
    done < <(docker image ls --no-trunc --format '{{.ID}}' "$repo" 2>/dev/null | sort -u)
  done

  if [[ "${STREAMHOUSE_PRUNE_DANGLING:-true}" == "true" ]]; then
    docker image prune -f >/dev/null 2>&1 || true
  fi
}

if [[ $is_manual_rollback -eq 0 && -n "$before_tag" && "$before_tag" != "$target_tag" ]]; then
  printf '%s\n' "$before_tag" > "${STREAMHOUSE_DEPLOY_ROOT}/.previous-tag"
fi

if bring_up_and_verify "$target_tag"; then
  printf '%s\n' "$target_tag" > "${STREAMHOUSE_DEPLOY_ROOT}/.deployed-tag"
  current_prev="$(previous_tag)"
  cleanup_old_images "$target_tag" "$current_prev"
  echo "Versión ${target_tag} desplegada y verificada"
  exit 0
fi

echo "Fallo al desplegar ${target_tag}" >&2

if [[ $is_manual_rollback -eq 1 ]]; then
  echo "La vuelta atrás manual a ${target_tag} no superó las comprobaciones" >&2
  exit 3
fi

if [[ -z "$before_tag" ]]; then
  echo "Fallo en el primer despliegue (${target_tag}) y no existe versión anterior a la que volver" >&2
  exit 4
fi

if [[ -n "$saved_prev_tag" ]]; then
  printf '%s\n' "$saved_prev_tag" > "${STREAMHOUSE_DEPLOY_ROOT}/.previous-tag"
else
  rm -f "${STREAMHOUSE_DEPLOY_ROOT}/.previous-tag"
fi

echo "Iniciando vuelta atrás automática a ${before_tag} (sin deshacer migraciones)" >&2
if bring_up_and_verify "$before_tag"; then
  printf '%s\n' "$before_tag" > "${STREAMHOUSE_DEPLOY_ROOT}/.deployed-tag"
  echo "Vuelta atrás a ${before_tag} completada tras el fallo de ${target_tag}" >&2
  exit 1
fi

echo "Fallo crítico: también falló la vuelta atrás a ${before_tag}" >&2
exit 3
