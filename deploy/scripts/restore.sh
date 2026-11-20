#!/usr/bin/env bash
# Restaura una copia diaria (<AAAA-MM-DD>) en /opt/streamhouse:
#   restore.sh <AAAA-MM-DD> --yes [--fresh-kafka]
# Aparta cualquier ancla posterior o distinta en `s3://<quality>/audit/anchors-set-aside/restore-<UTC>/`
# y termina verificando la cadena de auditoría (`streamhouse api audit verify`).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/scripts/lib.sh
source "${SCRIPT_DIR}/lib.sh"

RCLONE_IMAGE="rclone/rclone:1.76.0@sha256:7cbeec24a44f206067597c0368be4de90ae19a64d5113c7d1938bd737a81e466"

if [[ $# -lt 2 ]]; then
  echo "Uso: restore.sh <AAAA-MM-DD> --yes [--fresh-kafka]" >&2
  exit 2
fi

snap_date="$1"
shift
if [[ ! "$snap_date" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "Fecha de instantánea no válida (esperado AAAA-MM-DD): ${snap_date}" >&2
  exit 2
fi

confirmed=0
fresh_kafka=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --yes)
      confirmed=1
      shift
      ;;
    --fresh-kafka)
      fresh_kafka=1
      shift
      ;;
    *)
      echo "Opción desconocida en restore.sh: $1" >&2
      exit 2
      ;;
  esac
done

if [[ $confirmed -ne 1 ]]; then
  echo "La restauración sobrescribe las bases y el lakehouse; confirma con --yes" >&2
  exit 2
fi

require_deployed
acquire_lock 0

snap_dir="${STREAMHOUSE_BACKUP_ROOT}/snapshots/${snap_date}"
pg_dir="${STREAMHOUSE_BACKUP_ROOT}/postgres/${snap_date}"

if [[ ! -d "$snap_dir" || ! -f "${pg_dir}/streamhouse.dump" || ! -f "${pg_dir}/airflow.dump" ]]; then
  echo "No existe una copia completa para la fecha ${snap_date} en ${STREAMHOUSE_BACKUP_ROOT}" >&2
  exit 4
fi
# The driver's mount needs the state directory: without it, bringing the stack up again after the
# restore would fail and leave it stopped. Checked before anything is stopped or started.
if ! ensure_state_dir; then
  echo "Directorio de estado inservible: no se ha parado nada y no se restaura la copia" >&2
  exit 4
fi

rclone_env=""
empty_anchors_dir=""
cleanup() {
  if [[ -n "$rclone_env" && -f "$rclone_env" ]]; then
    rm -f "$rclone_env"
  fi
  if [[ -n "$empty_anchors_dir" && -d "$empty_anchors_dir" ]]; then
    rmdir "$empty_anchors_dir" 2>/dev/null || rm -rf -- "$empty_anchors_dir"
  fi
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

# 1. Para todos los servicios salvo postgres y objectstore (y asegura que ambos estén arriba).
run_compose stop \
  producer streaming spark-worker spark-master \
  api dashboard caddy \
  airflow-scheduler airflow-dag-processor airflow-apiserver >/dev/null 2>&1 || true
run_compose up -d postgres objectstore objectstore-init >/dev/null

run_rclone() {
  docker run --rm \
    --network "$docker_net" \
    --cap-drop ALL \
    --security-opt no-new-privileges:true \
    --read-only \
    --user "$(id -u):$(id -g)" \
    --env-file "$rclone_env" \
    -v "${snap_dir}:/backup:ro" \
    "$RCLONE_IMAGE" "$@"
}

# 2. Lakehouse exacto desde la instantánea (con el driver parado).
run_rclone sync "/backup/lakehouse" "s3:${lakehouse_bucket}"

# 3. Bucket quality conservando en anchors-set-aside cualquier ancla posterior o distinta.
restore_ts="$(date -u +%Y%m%dT%H%M%SZ)"
run_rclone sync "/backup/quality" "s3:${quality_bucket}" --exclude "audit/**"
if [[ -d "${snap_dir}/quality/audit/anchors" ]]; then
  run_rclone sync \
    "/backup/quality/audit/anchors" \
    "s3:${quality_bucket}/audit/anchors" \
    --backup-dir "s3:${quality_bucket}/audit/anchors-set-aside/restore-${restore_ts}/"
else
  empty_anchors_dir="$(mktemp -d "${STREAMHOUSE_DEPLOY_ROOT}/.empty-anchors.XXXXXX")"
  chmod 0755 "$empty_anchors_dir"
  docker run --rm \
    --network "$docker_net" \
    --cap-drop ALL \
    --security-opt no-new-privileges:true \
    --read-only \
    --user "$(id -u):$(id -g)" \
    --env-file "$rclone_env" \
    -v "${empty_anchors_dir}:/empty:ro" \
    "$RCLONE_IMAGE" sync \
    "/empty" \
    "s3:${quality_bucket}/audit/anchors" \
    --backup-dir "s3:${quality_bucket}/audit/anchors-set-aside/restore-${restore_ts}/"
fi

# 4. Restauración de las dos bases de datos en Postgres.
run_compose exec -T postgres psql -U postgres -d postgres -c \
  "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname IN ('streamhouse', 'airflow') AND pid <> pg_backend_pid();" \
  >/dev/null 2>&1 || true
run_compose exec -T postgres pg_restore --clean --if-exists -U postgres -d streamhouse < "${pg_dir}/streamhouse.dump"
run_compose exec -T postgres pg_restore --clean --if-exists -U postgres -d airflow < "${pg_dir}/airflow.dump"

# 5. Arranque del stack (con paso transitorio sin fallo por pérdida de offsets si Kafka es nuevo).
wait_timeout="${STREAMHOUSE_WAIT_TIMEOUT:-600}"
if [[ $fresh_kafka -eq 1 ]]; then
  STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS=false run_compose up -d --remove-orphans
  STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS=false WAIT_TIMEOUT="$wait_timeout" \
    "${STREAMHOUSE_DEPLOY_ROOT}/current/scripts/wait-for-stack.sh"
fi

run_compose up -d --remove-orphans
WAIT_TIMEOUT="$wait_timeout" "${STREAMHOUSE_DEPLOY_ROOT}/current/scripts/wait-for-stack.sh"

# 6. Verificación íntegra de la cadena de auditoría frente al ancla restaurada.
run_compose exec -T api streamhouse api audit verify
