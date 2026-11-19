#!/usr/bin/env bash
# Despliega una versión sincronizada en /opt/streamhouse/releases/<tag> o vuelve a la anterior (`rollback`).
# Corre desacoplado de la sesión SSH con `setsid` y escribe el registro en /opt/streamhouse/logs/.
# Códigos de salida:
#   0  versión desplegada y sana (o vuelta atrás manual completada)
#   1  la versión pedida falló (también en `rollback`) y el servidor volvió a la última versión
#      verificada (`.deployed-tag`)
#   3  la versión pedida falló y también falló la vuelta a la última versión verificada
#   4  no existe releases/<tag>, digests no válidos, rollback sin versión anterior o sin versión verificada,
#      directorio de estado inservible, no se pudieron descargar las imágenes (en estos casos no se paró
#      nada; como mucho se creó el directorio de estado) o falló el primer despliegue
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
  if [[ -z "$(deployed_tag)" ]]; then
    echo "No hay ninguna versión verificada (.deployed-tag) a la que volver si falla la vuelta atrás: no se ha tocado nada" >&2
    exit 4
  fi
elif [[ "$order" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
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

# Valida los digests de la versión pedida antes de tocar nada ni desacoplar.
load_images "$target_dir" "$target_tag"

prune_deploy_logs() {
  local logs_dir="$1"
  local -a existing=()
  local f
  shopt -s nullglob
  existing=("${logs_dir}"/deploy-*.log)
  shopt -u nullglob
  local count=${#existing[@]}
  if ((count > 20)); then
    local to_delete=$((count - 20))
    local i
    for ((i = 0; i < to_delete; i++)); do
      f="${existing[$i]}"
      rm -f "$f" "${f}.rc" "${f}.pid"
    done
  fi
}

if [[ "${STREAMHOUSE_DEPLOY_DETACHED:-0}" != "1" ]]; then
  logs_dir="${STREAMHOUSE_DEPLOY_ROOT}/logs"
  mkdir -p "$logs_dir"
  ts="$(date -u +%Y%m%dT%H%M%SZ)"
  base_name="deploy-${ts}-${target_tag}"
  log_file="${logs_dir}/${base_name}.log"
  seq_n=2
  while [[ -e "$log_file" ]]; do
    log_file="${logs_dir}/${base_name}-${seq_n}.log"
    seq_n=$((seq_n + 1))
  done
  pid_file="${log_file}.pid"
  rc_file="${log_file}.rc"
  : > "$log_file"
  prune_deploy_logs "$logs_dir"

  STREAMHOUSE_DEPLOY_DETACHED=1 \
  STREAMHOUSE_DEPLOY_PID_FILE="$pid_file" \
  STREAMHOUSE_DEPLOY_RC_FILE="$rc_file" \
    setsid --fork "${BASH_SOURCE[0]}" "$order" </dev/null >>"$log_file" 2>&1

  for _ in $(seq 1 100); do
    if [[ -s "$pid_file" || -s "$rc_file" ]]; then
      break
    fi
    sleep 0.02
  done

  (
    while [[ ! -s "$rc_file" ]]; do
      if [[ -s "$pid_file" ]]; then
        dpid="$(<"$pid_file")"
        if [[ ! -r "/proc/${dpid}/stat" ]] || grep -q ') Z ' "/proc/${dpid}/stat" 2>/dev/null; then
          break
        fi
      fi
      sleep 0.05
    done
  ) &
  watcher_pid=$!
  tail -n +1 -f -s 0.05 --pid="$watcher_pid" "$log_file" || true
  wait "$watcher_pid" 2>/dev/null || true

  for _ in $(seq 1 20); do
    [[ -s "$rc_file" ]] && break
    sleep 0.02
  done

  child_rc=1
  if [[ -s "$rc_file" ]]; then
    child_rc="$(<"$rc_file")"
  fi
  rm -f "$rc_file" "$pid_file"
  exit "$child_rc"
fi

if [[ -n "${STREAMHOUSE_DEPLOY_PID_FILE:-}" ]]; then
  printf '%s\n' "$$" > "${STREAMHOUSE_DEPLOY_PID_FILE}.tmp"
  mv -f "${STREAMHOUSE_DEPLOY_PID_FILE}.tmp" "$STREAMHOUSE_DEPLOY_PID_FILE"
fi

record_detached_exit() {
  local rc=$?
  printf "%d\n" "$rc" > "${STREAMHOUSE_DEPLOY_RC_FILE}.tmp"
  mv -f "${STREAMHOUSE_DEPLOY_RC_FILE}.tmp" "$STREAMHOUSE_DEPLOY_RC_FILE"
  rm -f "${STREAMHOUSE_DEPLOY_PID_FILE:-}"
}

if [[ -n "${STREAMHOUSE_DEPLOY_RC_FILE:-}" ]]; then
  trap record_detached_exit EXIT
fi

acquire_lock 0
"${SCRIPT_DIR}/disk-check.sh" "$STREAMHOUSE_DEPLOY_ROOT" 85

# The driver mounts the host state directory without creating it and the nightly backup writes its
# marker there: one that cannot serve is refused now, before anything is downloaded or stopped.
if ! ensure_state_dir; then
  echo "Directorio de estado inservible: no se ha tocado la versión en marcha" >&2
  exit 4
fi

# The new images are fetched while the running release is still untouched, so an unreachable
# registry or an expired token never stops the driver. Rollbacks reuse the images kept on disk.
if [[ $is_manual_rollback -eq 0 && "${STREAMHOUSE_SKIP_PULL:-false}" != "true" ]]; then
  activate_release_env "$target_dir" "$target_tag"
  if ! run_compose pull; then
    echo "No se pudieron descargar las imágenes de ${target_tag}: no se ha tocado la versión en marcha" >&2
    exit 4
  fi
fi

before_tag="$(deployed_tag)"
saved_prev_tag="$(previous_tag)"

switch_current_symlink() {
  local rel_dir="$1"
  local tmp_link="${STREAMHOUSE_DEPLOY_ROOT}/.current.tmp.$$"
  ln -sfn "$rel_dir" "$tmp_link"
  mv -Tf "$tmp_link" "${STREAMHOUSE_DEPLOY_ROOT}/current"
}

record_deployed_tag() {
  local tag="$1"
  printf '%s\n' "$tag" > "${STREAMHOUSE_DEPLOY_ROOT}/.deployed-tag.tmp"
  mv -f "${STREAMHOUSE_DEPLOY_ROOT}/.deployed-tag.tmp" "${STREAMHOUSE_DEPLOY_ROOT}/.deployed-tag"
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
  local running_tag
  running_tag="$(active_release_tag)"

  if [[ -n "$running_tag" ]]; then
    # Detiene primero el driver activo para garantizar un único escritor sobre Delta en todo instante.
    activate_release_env "${STREAMHOUSE_DEPLOY_ROOT}/current" "$running_tag"
    run_compose stop streaming >/dev/null 2>&1 || true
  fi

  switch_current_symlink "$rel_dir"
  activate_release_env "${STREAMHOUSE_DEPLOY_ROOT}/current" "$tag"

  run_compose up -d --remove-orphans || return 1
  WAIT_TIMEOUT="${STREAMHOUSE_WAIT_TIMEOUT:-600}" "${STREAMHOUSE_DEPLOY_ROOT}/current/scripts/wait-for-stack.sh" || return 1
  wait_http_endpoint "/health" "${STREAMHOUSE_HEALTH_TIMEOUT_S:-300}" || return 1
  wait_http_endpoint "/ready" "${STREAMHOUSE_READY_TIMEOUT_S:-600}" || return 1
  return 0
}

inspect_ref_id() {
  local ref="$1"
  local id=""
  id="$(docker image inspect --format '{{.Id}}' "$ref" 2>/dev/null || true)"
  if [[ -z "$id" && "$ref" == *@* ]]; then
    local before_at="${ref%@*}"
    local repo_only="${before_at%:*}"
    local digest_only="${ref#*@}"
    id="$(docker image inspect --format '{{.Id}}' "${repo_only}@${digest_only}" 2>/dev/null || true)"
  fi
  printf '%s' "$id"
}

cleanup_old_images() {
  local active_tag="$1"
  local prev_keep_tag="$2"
  local -A keep_ids=()
  local ref id repo

  while IFS= read -r ref; do
    [[ -z "$ref" ]] && continue
    id="$(inspect_ref_id "$ref")"
    [[ -n "$id" ]] && keep_ids["$id"]=1
  done < <(release_image_refs "${STREAMHOUSE_DEPLOY_ROOT}/releases/${active_tag}")

  if [[ -n "$prev_keep_tag" && -d "${STREAMHOUSE_DEPLOY_ROOT}/releases/${prev_keep_tag}" ]]; then
    while IFS= read -r ref; do
      [[ -z "$ref" ]] && continue
      id="$(inspect_ref_id "$ref")"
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
  current_prev="$(previous_tag)"
  cleanup_old_images "$target_tag" "$current_prev"
  echo "Versión ${target_tag} desplegada y verificada"
  record_deployed_tag "$target_tag"
  exit 0
fi

echo "Fallo al desplegar ${target_tag}" >&2

# Only a first deploy gets here without `.deployed-tag`: a rollback without one is refused above.
if [[ -z "$before_tag" ]]; then
  echo "Fallo en el primer despliegue (${target_tag}) y no existe versión anterior a la que volver" >&2
  exit 4
fi

# Both directions return to the last verified release, `.deployed-tag`, which is not necessarily
# the one `current` pointed to when this run started (a previous deploy may have been cut short).
if [[ $is_manual_rollback -eq 1 ]]; then
  echo "La vuelta atrás manual a ${target_tag} no superó las comprobaciones; se vuelve a ${before_tag}" >&2
else
  if [[ -n "$saved_prev_tag" ]]; then
    printf '%s\n' "$saved_prev_tag" > "${STREAMHOUSE_DEPLOY_ROOT}/.previous-tag"
  else
    rm -f "${STREAMHOUSE_DEPLOY_ROOT}/.previous-tag"
  fi
  echo "Iniciando vuelta atrás automática a ${before_tag} (sin deshacer migraciones)" >&2
fi

if bring_up_and_verify "$before_tag"; then
  record_deployed_tag "$before_tag"
  echo "Vuelta atrás a ${before_tag} completada tras el fallo de ${target_tag}" >&2
  exit 1
fi

echo "Fallo crítico: también falló la vuelta atrás a ${before_tag}" >&2
exit 3
