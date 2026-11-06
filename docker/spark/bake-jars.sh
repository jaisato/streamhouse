#!/usr/bin/env bash
# Hornea los jars de SPARK_PACKAGES en la imagen de Spark (solo al construir, docker/spark/Dockerfile).
# spark-submit los resuelve con Ivy sobre un script vacío; después se copian a <destino> solo los
# que la distribución no trae ya en /opt/spark/jars, comparando el artefacto sin la versión: Ivy
# también baja, por ejemplo, hadoop-client-runtime, parquet o jackson-databind (otra versión), y dos
# versiones del mismo jar en el classpath son un error que solo aparece en ejecución.
# Deja junto a <destino> las listas jars-added.txt y jars-skipped.txt.
#
# Uso: bake-jars.sh <coordenadas separadas por comas> <destino>
set -euo pipefail

packages="$1"
target="$2"
ivy="$(mktemp -d)"
trap 'rm -rf "$ivy"' EXIT

/opt/spark/bin/spark-submit --master 'local[1]' --packages "$packages" \
  --conf "spark.jars.ivy=$ivy" "$(dirname "$0")/noop.py"

# org.apache.hadoop_hadoop-aws-3.4.2.jar (Ivy) y hadoop-aws-3.4.2.jar (distribución) -> hadoop-aws;
# zstd-jni-1.5.7-3.jar -> zstd-jni; spark-sql-kafka-0-10_2.13-4.1.4.jar -> spark-sql-kafka-0-10_2.13.
artifact() {
  basename "$1" | sed -E 's/(-[0-9][0-9A-Za-z.]*)+\.jar$//'
}

declare -A present=()
for jar in /opt/spark/jars/*.jar; do
  present["$(artifact "$jar")"]=1
done

mkdir -p "$target"
added="$target/../jars-added.txt"
skipped="$target/../jars-skipped.txt"
: > "$added"
: > "$skipped"
for jar in "$ivy"/jars/*.jar; do
  name="$(basename "$jar")"
  # Ivy antepone el grupo y un guion bajo: org.apache.hadoop_hadoop-aws-3.4.2.jar.
  if [[ -n "${present[$(artifact "${name#*_}")]:-}" ]]; then
    echo "$name" >> "$skipped"
  else
    cp "$jar" "$target/"
    echo "$name" >> "$added"
  fi
done

echo "Jars añadidos a la distribución:"
cat "$added"
echo "Jars omitidos (la distribución ya trae el artefacto):"
cat "$skipped"
