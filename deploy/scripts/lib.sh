#!/usr/bin/env bash
# Biblioteca común de los guiones operativos en /opt/streamhouse.
# Nunca hace `source` del `.env` ni de `deploy/images.env`: extrae y valida claves individuales
# como texto plano y pasa `.env` a Docker Compose mediante `--env-file` y `COMPOSE_ENV_FILES`.

export STREAMHOUSE_DEPLOY_ROOT="${STREAMHOUSE_DEPLOY_ROOT:-/opt/streamhouse}"
export STREAMHOUSE_BACKUP_ROOT="${STREAMHOUSE_BACKUP_ROOT:-/var/backups/streamhouse}"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-streamhouse}"
export STREAMHOUSE_ENV_FILE="${STREAMHOUSE_DEPLOY_ROOT}/.env"
# Host state the production driver mounts read-only at /host-state (the nightly backup's marker).
# Every production `docker compose` call goes through this file, so all of them mount the same
# path; a different one would make Compose recreate `streaming`.
export STREAMHOUSE_STATE_DIR="${STREAMHOUSE_STATE_DIR:-${STREAMHOUSE_DEPLOY_ROOT}/state}"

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

load_images() {
  local release_dir="$1"
  local expected_tag="$2"
  local images_file="${release_dir}/deploy/images.env"
  if [[ ! -f "$images_file" || -L "$images_file" ]]; then
    echo "Falta el fichero de digests de la versión: ${images_file}" >&2
    exit 4
  fi

  local tag_re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
  local digest_re='^sha256:[0-9a-f]{64}$'
  local rel_tag="" app_digest="" spark_digest="" airflow_digest=""
  local line_count=0 line key val

  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    line_count=$((line_count + 1))
    if ((line_count > 4)) || [[ ! "$line" =~ ^([A-Z0-9_]+)=(.*)$ ]]; then
      echo "Formato no válido en ${images_file} (línea ${line_count})" >&2
      exit 4
    fi
    key="${BASH_REMATCH[1]}"
    val="${BASH_REMATCH[2]}"
    case "$key" in
      STREAMHOUSE_RELEASE_TAG)
        [[ -z "$rel_tag" ]] || { echo "Clave repetida en ${images_file}: ${key}" >&2; exit 4; }
        rel_tag="$val"
        ;;
      STREAMHOUSE_APP_DIGEST)
        [[ -z "$app_digest" ]] || { echo "Clave repetida en ${images_file}: ${key}" >&2; exit 4; }
        app_digest="$val"
        ;;
      STREAMHOUSE_SPARK_DIGEST)
        [[ -z "$spark_digest" ]] || { echo "Clave repetida en ${images_file}: ${key}" >&2; exit 4; }
        spark_digest="$val"
        ;;
      STREAMHOUSE_AIRFLOW_DIGEST)
        [[ -z "$airflow_digest" ]] || { echo "Clave repetida en ${images_file}: ${key}" >&2; exit 4; }
        airflow_digest="$val"
        ;;
      *)
        echo "Clave desconocida en ${images_file}: ${key}" >&2
        exit 4
        ;;
    esac
  done < "$images_file"

  if ((line_count != 4)) \
    || [[ ! "$rel_tag" =~ $tag_re ]] \
    || [[ "$rel_tag" != "$expected_tag" ]] \
    || [[ ! "$app_digest" =~ $digest_re ]] \
    || [[ ! "$spark_digest" =~ $digest_re ]] \
    || [[ ! "$airflow_digest" =~ $digest_re ]]; then
    echo "Digests o etiqueta incoherentes en ${images_file} para ${expected_tag}" >&2
    exit 4
  fi

  export STREAMHOUSE_APP_DIGEST="$app_digest"
  export STREAMHOUSE_SPARK_DIGEST="$spark_digest"
  export STREAMHOUSE_AIRFLOW_DIGEST="$airflow_digest"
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
  load_images "$release_dir" "$tag"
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

# Prints the name of the release directory `current` points to; nothing when it does not exist.
active_release_tag() {
  local current_dir="${STREAMHOUSE_DEPLOY_ROOT}/current"
  [[ -d "$current_dir" ]] || return 0
  basename "$(realpath "$current_dir")"
}

# Activates the environment of the release that `current` points to. `.deployed-tag` only says
# which release was last verified: a deploy in progress or cut short leaves them apart, and the
# containers in that case run from `current`, so a mismatch is reported and does not stop the caller.
require_deployed() {
  local current_dir="${STREAMHOUSE_DEPLOY_ROOT}/current"
  local active recorded
  active="$(active_release_tag)"
  if [[ -z "$active" ]]; then
    echo "Falta el enlace o directorio activo ${current_dir}" >&2
    exit 4
  fi
  recorded="$(deployed_tag)"
  if [[ "$recorded" != "$active" ]]; then
    echo "Aviso: current apunta a ${active} y .deployed-tag dice ${recorded:-nada}; se usa ${active}" >&2
  fi
  activate_release_env "$current_dir" "$active"
}

run_compose() {
  docker compose --env-file "$STREAMHOUSE_ENV_FILE" "$@"
}

# Creates the host state directory (or fixes its mode) whatever the caller's umask, and requires it
# to belong to, and be writable by, the user running the script. The driver reads it as another
# user, so it must be open to others; the mount never creates it (Docker would make it root's) and
# the nightly backup writes its marker there as this user. Says what is wrong and returns 1
# otherwise, so callers can refuse before they stop or change anything.
ensure_state_dir() {
  local dir="$STREAMHOUSE_STATE_DIR"
  local user
  user="$(id -un)"
  if [[ -e "$dir" || -L "$dir" ]]; then
    if [[ ! -d "$dir" ]]; then
      echo "La ruta del directorio de estado ${dir} existe y no es un directorio" >&2
      return 1
    fi
    if [[ ! -O "$dir" ]]; then
      echo "El directorio de estado ${dir} no es de ${user}, que es quien ejecuta los guiones" >&2
      return 1
    fi
  fi
  if ! install -d -m 0755 "$dir"; then
    echo "No se pudo crear el directorio de estado ${dir} con modo 0755" >&2
    return 1
  fi
  if [[ ! -w "$dir" ]]; then
    echo "${user} no puede escribir en el directorio de estado ${dir}" >&2
    return 1
  fi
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
  local real_dir tag
  real_dir="$(realpath "$release_dir" 2>/dev/null || printf '%s' "$release_dir")"
  tag="$(basename "$real_dir")"
  (
    load_images "$real_dir" "$tag"
    local app_repo spark_repo airflow_repo
    app_repo="$(read_env_var STREAMHOUSE_IMAGE)"
    spark_repo="$(read_env_var STREAMHOUSE_SPARK_IMAGE)"
    airflow_repo="$(read_env_var STREAMHOUSE_AIRFLOW_IMAGE)"
    [[ -n "$app_repo" ]] && printf '%s:%s@%s\n' "$app_repo" "$tag" "$STREAMHOUSE_APP_DIGEST"
    [[ -n "$spark_repo" ]] && printf '%s:%s@%s\n' "$spark_repo" "$tag" "$STREAMHOUSE_SPARK_DIGEST"
    [[ -n "$airflow_repo" ]] && printf '%s:%s@%s\n' "$airflow_repo" "$tag" "$STREAMHOUSE_AIRFLOW_DIGEST"
    return 0
  )
}
