#!/bin/sh
# Crea los buckets de streamhouse con la API S3 (firma SigV4) si no existen y escribe en cada uno
# un objeto de calentamiento. Idempotente: 200 = creado, 409 = ya existía y es nuestro.
#
# La primera escritura en un bucket hace que el master reserve volúmenes para él. En un clúster
# nuevo el master espera unos 10 s tras ser líder antes de repartir ids de volumen, y tras un
# reinicio esa primera escritura puede tardar más de 20 s. Si la hiciera un cliente real (un job
# de Spark, `make smoke`) heredaría la espera y podría agotar su tiempo; hecha aquí, quien dependa
# de este servicio encuentra el almacén ya listo para escribir.
set -eu

: "${STREAMHOUSE_S3_ACCESS_KEY:?falta STREAMHOUSE_S3_ACCESS_KEY}"
: "${STREAMHOUSE_S3_SECRET_KEY:?falta STREAMHOUSE_S3_SECRET_KEY}"
endpoint="${STREAMHOUSE_S3_INTERNAL_ENDPOINT:-http://objectstore:8333}"
buckets="${STREAMHOUSE_S3_BUCKETS:-lakehouse exports quality}"

request_max_time=60 # segundos que espera cada petición (la primera escritura de un bucket es la lenta)
warmup_key="_init/warmup"
warmup_attempts=3
warmup_pause=3 # segundos entre intentos

# Imprime el código HTTP de una petición firmada (000 si curl no llega a obtener respuesta o se
# agota su plazo). Uso: s3_status MÉTODO RUTA [opciones de curl...]
#
# Las claves no van en la línea de comandos, donde `ps` las enseñaría a cualquier usuario de la
# máquina mientras dura la petición: curl lee `user` de su configuración, que le llega por la entrada
# estándar (`-K -`). Son alfanuméricas (lo exige entrypoint.sh), así que no hace falta escaparlas.
s3_status() {
  method=$1
  path=$2
  shift 2
  curl -s -o /dev/null -w '%{http_code}' \
    --max-time "$request_max_time" \
    --aws-sigv4 "aws:amz:us-east-1:s3" \
    -K - \
    -X "$method" "$@" "${endpoint}/${path}" <<EOF || true
user = "${STREAMHOUSE_S3_ACCESS_KEY}:${STREAMHOUSE_S3_SECRET_KEY}"
EOF
}

# Escribe y borra el objeto de calentamiento de un bucket, con un número acotado de intentos.
warm_up() {
  bucket=$1
  attempt=1
  while :; do
    put=$(s3_status PUT "${bucket}/${warmup_key}" --data-binary warmup)
    delete="-"
    if [ "$put" = 200 ]; then
      delete=$(s3_status DELETE "${bucket}/${warmup_key}")
      if [ "$delete" = 204 ]; then
        echo "bucket ${bucket}: calentado"
        return 0
      fi
    fi
    if [ "$attempt" -ge "$warmup_attempts" ]; then
      echo "bucket ${bucket}: la escritura de calentamiento falló tras ${attempt} intentos (PUT ${put:-000}, DELETE ${delete:-000})" >&2
      return 1
    fi
    echo "bucket ${bucket}: calentamiento sin éxito (PUT ${put:-000}, DELETE ${delete:-000}); reintento ${attempt}/${warmup_attempts}" >&2
    attempt=$((attempt + 1))
    sleep "$warmup_pause"
  done
}

for bucket in $buckets; do
  code=$(s3_status PUT "$bucket")
  case "$code" in
    200) echo "bucket ${bucket}: creado" ;;
    409) echo "bucket ${bucket}: ya existía" ;;
    *) echo "bucket ${bucket}: error HTTP ${code:-000}" >&2; exit 1 ;;
  esac
done

# Los buckets primero: es lo barato y falla pronto; el calentamiento puede esperar al master.
for bucket in $buckets; do
  warm_up "$bucket"
done
