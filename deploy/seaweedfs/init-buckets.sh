#!/bin/sh
# Crea los buckets de streamhouse con la API S3 (firma SigV4) si no existen.
# Idempotente: 200 = creado, 409 = ya existía y es nuestro.
set -eu

: "${STREAMHOUSE_S3_ACCESS_KEY:?falta STREAMHOUSE_S3_ACCESS_KEY}"
: "${STREAMHOUSE_S3_SECRET_KEY:?falta STREAMHOUSE_S3_SECRET_KEY}"
endpoint="${STREAMHOUSE_S3_INTERNAL_ENDPOINT:-http://objectstore:8333}"
buckets="${STREAMHOUSE_S3_BUCKETS:-lakehouse exports quality}"

for bucket in $buckets; do
  code=$(curl -s -o /dev/null -w '%{http_code}' \
    --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user "${STREAMHOUSE_S3_ACCESS_KEY}:${STREAMHOUSE_S3_SECRET_KEY}" \
    -X PUT "${endpoint}/${bucket}")
  case "$code" in
    200) echo "bucket ${bucket}: creado" ;;
    409) echo "bucket ${bucket}: ya existía" ;;
    *) echo "bucket ${bucket}: error HTTP ${code}" >&2; exit 1 ;;
  esac
done
