#!/bin/sh
# Genera la identidad S3 de SeaweedFS a partir de variables de entorno y arranca el servidor.
# Se ejecuta como root para escribir la configuración; el entrypoint de la imagen baja después
# al usuario `seaweed`. Las claves deben ser alfanuméricas (`make env` las genera así).
set -eu

: "${STREAMHOUSE_S3_ACCESS_KEY:?falta STREAMHOUSE_S3_ACCESS_KEY}"
: "${STREAMHOUSE_S3_SECRET_KEY:?falta STREAMHOUSE_S3_SECRET_KEY}"

case "${STREAMHOUSE_S3_ACCESS_KEY}${STREAMHOUSE_S3_SECRET_KEY}" in
  *[!A-Za-z0-9]*)
    echo "Las claves S3 solo pueden contener letras y números" >&2
    exit 1
    ;;
esac

mkdir -p /etc/seaweedfs
cat > /etc/seaweedfs/s3.json <<JSON
{
  "identities": [
    {
      "name": "streamhouse",
      "credentials": [
        {"accessKey": "${STREAMHOUSE_S3_ACCESS_KEY}", "secretKey": "${STREAMHOUSE_S3_SECRET_KEY}"}
      ],
      "actions": ["Admin", "Read", "List", "Tagging", "Write"]
    }
  ]
}
JSON
chown seaweed:seaweed /etc/seaweedfs/s3.json
chmod 600 /etc/seaweedfs/s3.json

exec /entrypoint.sh server -s3 -s3.port=8333 -s3.config=/etc/seaweedfs/s3.json "$@"
