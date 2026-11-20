#!/bin/sh
# Genera las identidades S3 de SeaweedFS a partir de variables de entorno y arranca el servidor.
# En local genera solo la identidad administradora (`streamhouse`); en producción añade hasta cinco
# identidades acotadas por bucket (`lakehouse`, `api`, `signer`, `dashboard`, `tasks`) cuando su par
# `STREAMHOUSE_S3_<ROL>_ACCESS_KEY` / `_SECRET_KEY` está definido. Un par a medias o una clave con
# caracteres no alfanuméricos detiene el arranque con código 1.
#
# En la red del contenedor solo escucha la pasarela S3: el 8333, con estas identidades, y su gRPC,
# el 18333, que rechaza las llamadas de administración que no lleguen desde el propio contenedor.
# El master (9333 y 19333), el servidor de volúmenes (8080 y 18080) y el filer (8888 y 18888)
# atienden sin credenciales a quien los alcance, así que escuchan solo en 127.0.0.1. Hacen falta
# las dos banderas: `-ip.bind` elige dónde escuchan y `-ip`, la dirección con la que se anuncian
# entre ellos. Con solo `-ip.bind` el almacén pasa el healthcheck, pero el master reparte la IP de
# red del servidor de volúmenes, donde ya no escucha, y el primer `PUT` de un objeto falla con 500.
# Los puertos de Iceberg (8181) y Lance (9101), que la pasarela abre por defecto y nadie usa, se
# apagan.
set -eu

: "${STREAMHOUSE_S3_ACCESS_KEY:?falta STREAMHOUSE_S3_ACCESS_KEY}"
: "${STREAMHOUSE_S3_SECRET_KEY:?falta STREAMHOUSE_S3_SECRET_KEY}"

check_alnum() {
  case "$2" in
    ""|*[!A-Za-z0-9]*)
      echo "La clave S3 en $1 solo puede contener letras y números" >&2
      exit 1
      ;;
  esac
}

check_bucket_name() {
  case "$2" in
    ""|*[!A-Za-z0-9._-]*)
      echo "Nombre de bucket S3 no válido en $1" >&2
      exit 1
      ;;
  esac
}

check_alnum "STREAMHOUSE_S3_ACCESS_KEY" "$STREAMHOUSE_S3_ACCESS_KEY"
check_alnum "STREAMHOUSE_S3_SECRET_KEY" "$STREAMHOUSE_S3_SECRET_KEY"

LAKEHOUSE_BUCKET="${STREAMHOUSE_S3_LAKEHOUSE_BUCKET:-lakehouse}"
EXPORTS_BUCKET="${STREAMHOUSE_S3_EXPORTS_BUCKET:-exports}"
QUALITY_BUCKET="${STREAMHOUSE_S3_QUALITY_BUCKET:-quality}"

check_bucket_name "STREAMHOUSE_S3_LAKEHOUSE_BUCKET" "$LAKEHOUSE_BUCKET"
check_bucket_name "STREAMHOUSE_S3_EXPORTS_BUCKET" "$EXPORTS_BUCKET"
check_bucket_name "STREAMHOUSE_S3_QUALITY_BUCKET" "$QUALITY_BUCKET"

CONFIG_DIR="${SEAWEEDFS_CONFIG_DIR:-/etc/seaweedfs}"
CONFIG_FILE="${CONFIG_DIR}/s3.json"
mkdir -p "$CONFIG_DIR"

IDENTITIES=$(cat <<EOF
    {
      "name": "streamhouse",
      "credentials": [
        {"accessKey": "${STREAMHOUSE_S3_ACCESS_KEY}", "secretKey": "${STREAMHOUSE_S3_SECRET_KEY}"}
      ],
      "actions": ["Admin", "Read", "List", "Tagging", "Write"]
    }
EOF
)

append_identity() {
  role_name="$1"
  access_var="$2"
  secret_var="$3"
  actions_json="$4"
  access_val="$5"
  secret_val="$6"

  if [ -z "$access_val" ] && [ -z "$secret_val" ]; then
    return 0
  fi
  if [ -z "$access_val" ]; then
    echo "Falta ${access_var} (definida ${secret_var})" >&2
    exit 1
  fi
  if [ -z "$secret_val" ]; then
    echo "Falta ${secret_var} (definida ${access_var})" >&2
    exit 1
  fi
  check_alnum "$access_var" "$access_val"
  check_alnum "$secret_var" "$secret_val"

  entry=$(cat <<EOF
    {
      "name": "${role_name}",
      "credentials": [
        {"accessKey": "${access_val}", "secretKey": "${secret_val}"}
      ],
      "actions": ${actions_json}
    }
EOF
)
  IDENTITIES="${IDENTITIES},
${entry}"
}

append_identity \
  "lakehouse" \
  "STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY" \
  "STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY" \
  "[\"Read:${LAKEHOUSE_BUCKET}\", \"Write:${LAKEHOUSE_BUCKET}\", \"List:${LAKEHOUSE_BUCKET}\"]" \
  "${STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY:-}" \
  "${STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY:-}"

append_identity \
  "api" \
  "STREAMHOUSE_S3_API_ACCESS_KEY" \
  "STREAMHOUSE_S3_API_SECRET_KEY" \
  "[\"Read:${LAKEHOUSE_BUCKET}\", \"List:${LAKEHOUSE_BUCKET}\", \"Read:${QUALITY_BUCKET}\", \"List:${QUALITY_BUCKET}\", \"Read:${EXPORTS_BUCKET}\", \"Write:${EXPORTS_BUCKET}\", \"List:${EXPORTS_BUCKET}\"]" \
  "${STREAMHOUSE_S3_API_ACCESS_KEY:-}" \
  "${STREAMHOUSE_S3_API_SECRET_KEY:-}"

append_identity \
  "signer" \
  "STREAMHOUSE_S3_SIGNER_ACCESS_KEY" \
  "STREAMHOUSE_S3_SIGNER_SECRET_KEY" \
  "[\"Read:${EXPORTS_BUCKET}\"]" \
  "${STREAMHOUSE_S3_SIGNER_ACCESS_KEY:-}" \
  "${STREAMHOUSE_S3_SIGNER_SECRET_KEY:-}"

append_identity \
  "dashboard" \
  "STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY" \
  "STREAMHOUSE_S3_DASHBOARD_SECRET_KEY" \
  "[\"Read:${LAKEHOUSE_BUCKET}\", \"List:${LAKEHOUSE_BUCKET}\", \"Read:${QUALITY_BUCKET}\", \"List:${QUALITY_BUCKET}\"]" \
  "${STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY:-}" \
  "${STREAMHOUSE_S3_DASHBOARD_SECRET_KEY:-}"

append_identity \
  "tasks" \
  "STREAMHOUSE_S3_TASKS_ACCESS_KEY" \
  "STREAMHOUSE_S3_TASKS_SECRET_KEY" \
  "[\"Read:${LAKEHOUSE_BUCKET}\", \"Write:${LAKEHOUSE_BUCKET}\", \"List:${LAKEHOUSE_BUCKET}\", \"Read:${QUALITY_BUCKET}\", \"Write:${QUALITY_BUCKET}\", \"List:${QUALITY_BUCKET}\", \"Read:${EXPORTS_BUCKET}\", \"Write:${EXPORTS_BUCKET}\", \"List:${EXPORTS_BUCKET}\"]" \
  "${STREAMHOUSE_S3_TASKS_ACCESS_KEY:-}" \
  "${STREAMHOUSE_S3_TASKS_SECRET_KEY:-}"

umask 077
cat > "$CONFIG_FILE" <<EOF
{
  "identities": [
${IDENTITIES}
  ]
}
EOF
chmod 600 "$CONFIG_FILE"
if [ "$(id -u)" -eq 0 ]; then
  chown seaweed:seaweed "$CONFIG_FILE"
fi

if [ -n "${SEAWEEDFS_ENTRYPOINT:-}" ]; then
  SERVER_BIN="$SEAWEEDFS_ENTRYPOINT"
elif [ -x /entrypoint.sh ]; then
  SERVER_BIN="/entrypoint.sh"
else
  SERVER_BIN="entrypoint.sh"
fi

exec "$SERVER_BIN" server -s3 -s3.port=8333 -s3.config="$CONFIG_FILE" -ip=127.0.0.1 -ip.bind=127.0.0.1 -s3.ip.bind=0.0.0.0 -s3.port.iceberg=0 -s3.port.lance=0 "$@"
