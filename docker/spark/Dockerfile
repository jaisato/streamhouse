# Imagen de Spark de streamhouse: master, worker y driver de streaming (docker/spark/entrypoint.sh
# elige el papel). Parte de la imagen oficial de Spark, que no trae Python, y le añade:
#   - Python 3.12 (el de uv, en /opt/python) y el entorno virtual /app/.venv con el proyecto y el
#     extra `streaming`, SIN pyspark: PySpark sale de la propia distribución (PYTHONPATH lo pone el
#     entrypoint), así la versión del lado Python y la de los jars no pueden divergir;
#   - los jars de Kafka, S3A y Delta (SPARK_PACKAGES), resueltos con Ivy al construir y horneados en
#     /opt/spark/jars: en ejecución no hay Ivy ni red.
# Las versiones y digests vienen de docker/versions.env (fuente: src/streamhouse/streaming/versions.py);
# los ARG llevan por defecto las mismas y `make docker-build-spark` las pasa desde ese fichero.

ARG SPARK_IMAGE_TAG=4.1.4-scala2.13-java21-ubuntu
ARG SPARK_IMAGE_DIGEST=sha256:d7a09d9408dbae2a85f312d0768eacfe9f66727f56102c031f843e881bc44be5
ARG UV_VERSION=0.13.7
ARG UV_IMAGE_DIGEST=sha256:96f40d3904aad8d0bd010539001d36c8e2188b981e1334471a90c4a1d93bb490

FROM ghcr.io/astral-sh/uv:${UV_VERSION}@${UV_IMAGE_DIGEST} AS uv


# Python 3.12 gestionado por uv en una ruta fija, que las demás etapas copian tal cual. Es la única
# etapa que corre como root: deja /app y /opt/streamhouse al usuario `spark` (185) de la imagen base.
FROM apache/spark:${SPARK_IMAGE_TAG}@${SPARK_IMAGE_DIGEST} AS python

USER 0
COPY --from=uv /uv /uvx /bin/
ENV UV_PYTHON_INSTALL_DIR=/opt/python
RUN uv python install 3.12 \
    && install -d -o 185 -g 185 /app /opt/streamhouse
USER 185


# Jars de Kafka, S3A y Delta, resueltos con Ivy y horneados sin duplicar los de la distribución
# (ver docker/spark/bake-jars.sh). Etapa propia que solo depende de Python y de estos tres
# ficheros: un cambio en src/ o en uv.lock no vuelve a descargar 1,1 GB de jars. Las listas de
# añadidos y omitidos quedan en /opt/streamhouse/jars-*.txt.
FROM python AS jars

COPY docker/versions.env docker/spark/bake-jars.sh docker/spark/noop.py /opt/streamhouse/
RUN . /opt/streamhouse/versions.env \
    && PYSPARK_PYTHON="$(echo /opt/python/cpython-3.12-*/bin/python3.12)" \
        /opt/streamhouse/bake-jars.sh "$SPARK_PACKAGES" /opt/streamhouse/jars


# El entorno virtual desde uv.lock. Bytecode compilado al construir porque el driver corre con el
# sistema de ficheros de solo lectura; la caché de uv vive en un montaje de BuildKit, no en la capa.
FROM python AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_CACHE_DIR=/tmp/uv-cache

WORKDIR /app
# Primero solo las dependencias (capa reutilizable mientras no cambie uv.lock), después el proyecto.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/tmp/uv-cache,uid=185,gid=185 \
    uv venv --python 3.12 /app/.venv \
    && uv sync --locked --no-dev --no-install-project --no-editable --extra streaming --no-install-package pyspark
COPY README.md LICENSE ./
COPY src ./src
RUN --mount=type=cache,target=/tmp/uv-cache,uid=185,gid=185 \
    uv sync --locked --no-dev --no-editable --extra streaming --no-install-package pyspark


FROM apache/spark:${SPARK_IMAGE_TAG}@${SPARK_IMAGE_DIGEST}

ARG VERSION=dev
ARG REVISION=unknown

LABEL org.opencontainers.image.source="https://github.com/jaisato/streamhouse" \
      org.opencontainers.image.title="streamhouse-spark" \
      org.opencontainers.image.description="Spark de streamhouse: master, worker y driver de streaming con Python 3.12 y los jars de Kafka, S3A y Delta" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.licenses="MIT"

# De lo que menos cambia a lo que más: los jars (1,1 GB) primero, para que un cambio en Python o en
# el código no reescriba su capa.
COPY --from=jars /opt/streamhouse/jars/ /opt/spark/jars/
COPY --from=jars /opt/streamhouse/jars-added.txt /opt/streamhouse/jars-skipped.txt /opt/streamhouse/
COPY --from=python /opt/python /opt/python
COPY --from=builder /app/.venv /app/.venv
COPY docker/spark/conf/ /opt/spark/conf/
COPY docker/spark/entrypoint.sh /opt/streamhouse/entrypoint.sh

# El worker escribe aquí los directorios de las aplicaciones (en compose, un volumen con nombre que
# hereda este propietario). El usuario de la imagen base ya es `spark` (185), dueño de /opt/spark.
USER 185
RUN mkdir /opt/spark/work

# PYTHONPATH no va aquí: lo calcula el entrypoint con el zip de py4j que traiga la distribución.
ENV PYSPARK_PYTHON=/app/.venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/app/.venv/bin/python \
    STREAMHOUSE_STREAMING_JARS_BAKED=true \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["/opt/streamhouse/entrypoint.sh"]
CMD ["driver", "--help"]
