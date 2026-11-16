#!/usr/bin/env bash
# Biblioteca común de los guiones operativos en /opt/streamhouse.
# Nunca hace `source` del `.env`: extrae claves individuales como texto plano y pasa el fichero
# a Docker Compose mediante `--env-file` y `COMPOSE_ENV_FILES`.

export STREAMHOUSE_DEPLOY_ROOT="${STREAMHOUSE_DEPLOY_ROOT:-/opt/streamhouse}"
export STREAMHOUSE_BACKUP_ROOT="${STREAMHOUSE_BACKUP_ROOT:-/var/backups/streamhouse}"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-streamhouse}"
export STREAMHOUSE_ENV_FILE="${STREAMHOUSE_DEPLOY_ROOT}/.env"

compose_files_for_dir() {
  local release_dir="$1"
  local files="${release_dir}/compose.yaml:${release_dir}/compose.prod.yaml"
  if [[ -n "${STREAMHOUSE_COMPOSE_EXTRA:-}" ]]; then
    files="${files}:${STREAMHOUSE_COMPOSE_EXTRA}"
  fi
  printf '%s' "$files"
}

read_env_var() {
  local wanted="$1"
  local file="${2:-$STREAMHOUSE_ENV_FILE}"
  [[ -f "$file" ]] || return 0
  local line key val
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ "$line" =~ ^[[:space:]]*# || -z "${line//[[:space:]]/}" ]] && continue
    if [[ "$line" =~ ^([A-Z0-9_]+)=(.*)$ ]]; then
      key="${BASH_REMATCH[1]}"
      val="${BASH_REMATCH[2]}"
      if [[ "$key" == "$wanted" ]]; then
        if [[ "$val" =~ ^\"(.*)\"$ ]]; then
          val="${BASH_REMATCH[1]}"
        elif [[ "$val" =~ ^\'(.*)\'$ ]]; then
          val="${BASH_REMATCH[1]}"
        fi
        printf '%s' "$val"
        return 0
      fi
    fi
  done < "$file"
}

deployed_tag() {
  local tag_file="${STREAMHOUSE_DEPLOY_ROOT}/.deployed-tag"
  if [[ -f "$tag_file" ]]; then
    local val
    IFS= read -r val < "$tag_file" || true
    printf '%s' "${val//[[:space:]]/}"
  fi
}

previous_tag() {
  local tag_file="${STREAMHOUSE_DEPLOY_ROOT}/.previous-tag"
  if [[ -f "$tag_file" ]]; then
    local val
    IFS= read -r val < "$tag_file" || true
    printf '%s' "${val//[[:space:]]/}"
  fi
}

hash_release_files() {
  local release_dir="$1"
  shift
  local rel_path
  local existing=()
  for rel_path in "$@"; do
    if [[ -f "${release_dir}/${rel_path}" ]]; then
      existing+=("$rel_path")
    fi
  done
  if ((${#existing[@]} == 0)); then
    printf '%s' ""
    return 0
  fi
  (
    cd "$release_dir" && sha256sum "${existing[@]}"
  ) | sha256sum | awk '{print $1}'
}

activate_release_env() {
  local release_dir="$1"
  local tag="$2"
  export IMAGE_TAG="$tag"
  export COMPOSE_FILE
  COMPOSE_FILE="$(compose_files_for_dir "$release_dir")"
  export COMPOSE_ENV_FILES="$STREAMHOUSE_ENV_FILE"
  # Propaga a Compose el resumen de los ficheros montados desde `current/` para que `up -d`
  # recree Caddy o SeaweedFS cuando una subida o vuelta atrás cambie su configuración o entrypoint.
  export STREAMHOUSE_CADDY_CONFIG_SHA256
  STREAMHOUSE_CADDY_CONFIG_SHA256="$(
    hash_release_files "$release_dir" deploy/caddy/Caddyfile deploy/caddy/entrypoint.sh
  )"
  export STREAMHOUSE_SEAWEEDFS_CONFIG_SHA256
  STREAMHOUSE_SEAWEEDFS_CONFIG_SHA256="$(
    hash_release_files "$release_dir" deploy/seaweedfs/entrypoint.sh
  )"
  export STREAMHOUSE_SEAWEEDFS_INIT_SHA256
  STREAMHOUSE_SEAWEEDFS_INIT_SHA256="$(
    hash_release_files "$release_dir" deploy/seaweedfs/init-buckets.sh
  )"
  if [[ -z "${COMPOSE_PROFILES:-}" ]]; then
    local profiles
    profiles="$(read_env_var COMPOSE_PROFILES)"
    export COMPOSE_PROFILES="${profiles:-core,streaming,orchestration,serving}"
  fi
}

require_deployed() {
  local tag
  tag="$(deployed_tag)"
  if [[ -z "$tag" ]]; then
    echo "No hay ninguna versión desplegada en ${STREAMHOUSE_DEPLOY_ROOT}/.deployed-tag" >&2
    exit 4
  fi
  local current_dir="${STREAMHOUSE_DEPLOY_ROOT}/current"
  if [[ ! -d "$current_dir" ]]; then
    echo "Falta el enlace o directorio activo ${current_dir}" >&2
    exit 4
  fi
  activate_release_env "$current_dir" "$tag"
}

run_compose() {
  docker compose --env-file "$STREAMHOUSE_ENV_FILE" "$@"
}

acquire_lock() {
  local wait_s="$1"
  mkdir -p "$STREAMHOUSE_DEPLOY_ROOT"
  exec 9>"${STREAMHOUSE_DEPLOY_ROOT}/.lock"
  if [[ "$wait_s" == "0" ]]; then
    if ! flock -n 9; then
      echo "Otra operación en curso sobre ${STREAMHOUSE_DEPLOY_ROOT} (cerrojo ocupado)" >&2
      exit 6
    fi
  else
    if ! flock -w "$wait_s" 9; then
      echo "Otra operación en curso tras esperar ${wait_s}s sobre ${STREAMHOUSE_DEPLOY_ROOT}" >&2
      exit 6
    fi
  fi
}

release_image_refs() {
  local release_dir="$1"
  local tag
  tag="$(basename "$release_dir")"
  local app_repo spark_repo airflow_repo
  app_repo="$(read_env_var STREAMHOUSE_IMAGE)"
  spark_repo="$(read_env_var STREAMHOUSE_SPARK_IMAGE)"
  airflow_repo="$(read_env_var STREAMHOUSE_AIRFLOW_IMAGE)"
  [[ -n "$app_repo" ]] && printf '%s:%s\n' "$app_repo" "$tag"
  [[ -n "$spark_repo" ]] && printf '%s:%s\n' "$spark_repo" "$tag"
  [[ -n "$airflow_repo" ]] && printf '%s:%s\n' "$airflow_repo" "$tag"
  return 0
}
