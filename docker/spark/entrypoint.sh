#!/usr/bin/env bash
# Entrypoint de la imagen de Spark de streamhouse: el primer argumento elige el papel.
#   master             Master del clúster standalone (7077, UI en 8080)
#   worker             Worker que se registra en SPARK_MASTER_URL (UI en 8081)
#   driver <args...>   La CLI `streamhouse` con <args...> (p. ej. `driver streaming run`)
# PySpark sale de la distribución de Spark, no del entorno virtual: PYTHONPATH apunta a sus zips
# (el de py4j lleva la versión en el nombre, de ahí el glob).
set -euo pipefail

usage() {
  echo "Uso: entrypoint.sh master | worker | driver <argumentos de streamhouse>" >&2
  exit 2
}

role="${1:-}"
case "$role" in
  master | worker | driver) shift ;;
  *) usage ;;
esac

py4j=(/opt/spark/python/lib/py4j-*-src.zip)
if [[ ! -f "${py4j[0]}" ]]; then
  echo "No se encuentra el zip de py4j en /opt/spark/python/lib" >&2
  exit 1
fi
export PYTHONPATH="/opt/spark/python/lib/pyspark.zip:${py4j[0]}"

case "$role" in
  master)
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
      --host 0.0.0.0 --port 7077 --webui-port 8080
    ;;
  worker)
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker \
      "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
      --cores "${SPARK_WORKER_CORES:-2}" --memory "${SPARK_WORKER_MEMORY:-2g}" \
      --webui-port 8081 --work-dir /opt/spark/work
    ;;
  driver)
    exec /app/.venv/bin/streamhouse "$@"
    ;;
esac
