#!/usr/bin/env bash
# Copia nocturna en /var/backups/streamhouse:
#   1) bucket `quality` (anclas de auditoría antes que la base),
#   2) `pg_dump -Fc` de `streamhouse` y `airflow`,
#   3) parada de `streaming`, `rclone sync` de `lakehouse`, arranque garantizado por `trap`,
#   4) instantánea diaria por enlaces duros (`snapshots/<AAAA-MM-DD>`) y purga de > 7 días,
#   5) solo si todo fue bien, el resumen en /opt/streamhouse/state/backup.json para la alerta.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

RCLONE_IMAGE="rclone/rclone:1.76.0@sha256:7cbeec24a44f206067597c0368be4de90ae19a64d5113c7d1938bd737a81e466"

# Like every other script, this one follows `current`: a first deploy that failed leaves it, and
# perhaps part of the stack, without `.deployed-tag`, and that is copied too (with a warning).
# Only a server where nothing was ever deployed skips the copy: no `current`, not even a broken
# link, and no `.deployed-tag`. Any other `current` that is not valid fails in `require_deployed`.
current_link="${STREAMHOUSE_DEPLOY_ROOT}/current"
if [[ ! -e "$current_link" && ! -L "$current_link" && -z "$(deployed_tag)" ]]; then
  echo "Nada desplegado todavía en ${STREAMHOUSE_DEPLOY_ROOT}; se omite la copia nocturna"
  exit 0
fi

# The lock comes first: a deploy in progress holds it while `current` and `.deployed-tag` differ.
acquire_lock "${STREAMHOUSE_LOCK_WAIT_S:-600}"
require_deployed
"${SCRIPT_DIR}/disk-check.sh" "$STREAMHOUSE_BACKUP_ROOT" 85 >/dev/null
# The driver's mount needs the state directory: without it, starting `streaming` again after the
# copy would fail and leave it stopped. Checked before anything is stopped.
if ! ensure_state_dir; then
  echo "Directorio de estado inservible: no se ha tocado nada y no se hace la copia" >&2
  exit 4
fi

started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
snap_date="$(date -u +%Y-%m-%d)"
total_t0=$SECONDS
driver_stopped=0
driver_stopped_s=0
rclone_env=""
state_tmp=""

cleanup() {
  local rc=$?
  if [[ $driver_stopped -eq 1 ]]; then
    run_compose start streaming >/dev/null 2>&1 || true
  fi
  if [[ -n "$rclone_env" && -f "$rclone_env" ]]; then
    rm -f "$rclone_env"
  fi
  if [[ -n "$state_tmp" && -f "$state_tmp" ]]; then
    rm -f "$state_tmp"
  fi
  exit "$rc"
}
trap cleanup EXIT

s3_access="$(read_env_var STREAMHOUSE_S3_ACCESS_KEY)"
s3_secret="$(read_env_var STREAMHOUSE_S3_SECRET_KEY)"
lakehouse_bucket="$(read_env_var STREAMHOUSE_S3_LAKEHOUSE_BUCKET)"
quality_bucket="$(read_env_var STREAMHOUSE_S3_QUALITY_BUCKET)"
lakehouse_bucket="${lakehouse_bucket:-lakehouse}"
quality_bucket="${quality_bucket:-quality}"
docker_net="${STREAMHOUSE_DOCKER_NETWORK:-streamhouse}"

umask 077
rclone_env="$(mktemp "${STREAMHOUSE_DEPLOY_ROOT}/.rclone-env.XXXXXX")"
cat > "$rclone_env" <<EOF
RCLONE_CONFIG_S3_TYPE=s3
RCLONE_CONFIG_S3_PROVIDER=Other
RCLONE_CONFIG_S3_ACCESS_KEY_ID=${s3_access}
RCLONE_CONFIG_S3_SECRET_ACCESS_KEY=${s3_secret}
RCLONE_CONFIG_S3_ENDPOINT=http://objectstore:8333
RCLONE_CONFIG_S3_FORCE_PATH_STYLE=true
EOF

current_backup="${STREAMHOUSE_BACKUP_ROOT}/current"
pg_dir="${STREAMHOUSE_BACKUP_ROOT}/postgres/${snap_date}"
snaps_root="${STREAMHOUSE_BACKUP_ROOT}/snapshots"
snap_dir="${snaps_root}/${snap_date}"

mkdir -p "${current_backup}/quality" "${current_backup}/lakehouse" "$pg_dir" "$snaps_root"

run_rclone() {
  docker run --rm \
    --network "$docker_net" \
    --cap-drop ALL \
    --security-opt no-new-privileges:true \
    --read-only \
    --user "$(id -u):$(id -g)" \
    --env-file "$rclone_env" \
    -v "${current_backup}:/backup" \
    "$RCLONE_IMAGE" "$@"
}

# 1. Bucket quality primero (anclas antes que el volcado de la base).
run_rclone sync "s3:${quality_bucket}" "/backup/quality"

# 2. Volcados lógicos comprimidos de las dos bases en Postgres.
run_compose exec -T postgres pg_dump -Fc -U postgres streamhouse > "${pg_dir}/streamhouse.dump.tmp"
mv -f "${pg_dir}/streamhouse.dump.tmp" "${pg_dir}/streamhouse.dump"

run_compose exec -T postgres pg_dump -Fc -U postgres airflow > "${pg_dir}/airflow.dump.tmp"
mv -f "${pg_dir}/airflow.dump.tmp" "${pg_dir}/airflow.dump"

# 3. Parada del único escritor Delta, sincronización exacta de lakehouse y arranque inmediato.
stop_t0=$SECONDS
run_compose stop streaming >/dev/null
driver_stopped=1

run_rclone sync "s3:${lakehouse_bucket}" "/backup/lakehouse"

run_compose start streaming >/dev/null
driver_stopped=0
driver_stopped_s=$((SECONDS - stop_t0))

# 4. Instantánea inmutable del día por enlaces duros y retención de 7 días.
snap_tmp="${snaps_root}/.${snap_date}.tmp.$$"
rm -rf -- "$snap_tmp"
cp -al "$current_backup" "$snap_tmp"
rm -rf -- "$snap_dir"
mv "$snap_tmp" "$snap_dir"

cutoff="$(date -u -d '7 days ago' +%Y-%m-%d)"
for root_dir in "$snaps_root" "${STREAMHOUSE_BACKUP_ROOT}/postgres"; do
  [[ -d "$root_dir" ]] || continue
  for entry in "${root_dir}"/*; do
    [[ -e "$entry" ]] || continue
    name="$(basename "$entry")"
    if [[ "$name" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ && "$name" < "$cutoff" ]]; then
      rm -rf -- "$entry"
    fi
  done
done

bytes_snap="$(du -sb "$snap_dir" "$pg_dir" 2>/dev/null | awk '{sum += $1} END {print sum + 0}')"
duration_s=$((SECONDS - total_t0))

mkdir -p "${STREAMHOUSE_BACKUP_ROOT}/logs"
summary="$(printf '{"started_at":"%s","duration_s":%d,"driver_stopped_s":%d,"bytes":%s,"snapshot":"%s"}' \
  "$started_at" "$duration_s" "$driver_stopped_s" "$bytes_snap" "$snap_date")"
printf '%s\n' "$summary" >> "${STREAMHOUSE_BACKUP_ROOT}/logs/backup.jsonl"

# 5. The marker whose age the driver reports. Nothing else ever writes in the state directory: the
# marker is prepared in its parent (the same filesystem wherever the directory lives, unless it is a
# mount point itself) and enters with a single rename, so a failed or cut-short run leaves the
# directory, and the age counted from it, untouched.
marker="${STREAMHOUSE_STATE_DIR}/backup.json"
if ! {
  state_tmp="$(mktemp "$(dirname "$STREAMHOUSE_STATE_DIR")/.backup-state.XXXXXX")" \
    && printf '%s\n' "$summary" > "$state_tmp" \
    && chmod 0644 "$state_tmp" \
    && mv -f "$state_tmp" "$marker"
}; then
  echo "La copia se completó, pero no se pudo dejar constancia en ${marker}" >&2
  exit 1
fi
state_tmp=""

printf '%s\n' "$summary"
