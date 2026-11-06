# Imagen de Spark de streamhouse: master, worker y driver de streaming (docker/spark/entrypoint.sh
# elige el papel). Parte de la imagen oficial de Spark, que no trae Python, y le añade:
#   - Python 3.12 (el de uv, en /opt/python) y el entorno virtual /app/.venv con el proyecto y el
#     extra `streaming`, SIN pyspark: PySpark sale de la propia distribución (PYTHONPATH lo pone el
#     entrypoint), así la versión del lado Python y la de los jars no pueden divergir;
#   - los jars de Kafka, S3A y Delta (SPARK_PACKAGES), resueltos con Ivy al construir y horneados en
#     /opt/spark/jars: en ejecución no hay Ivy ni red.
# Las versiones vienen de docker/versions.env (fuente: src/streamhouse/streaming/versions.py); los
# ARG llevan por defecto las mismas y `make docker-build-spark` las pasa desde ese fichero.

ARG SPARK_IMAGE_TAG=4.1.4-scala2.13-java21-ubuntu
ARG UV_VERSION=0.13.7

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv


FROM apache/spark:${SPARK_IMAGE_TAG} AS builder

USER 0

COPY --from=uv /uv /uvx /bin/

# Python gestionado por uv en una ruta fija (la segunda etapa la copia tal cual); bytecode compilado
# al construir porque el driver corre con el sistema de ficheros de solo lectura.
ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app
RUN uv python install 3.12 \
    && uv venv --python 3.12 /app/.venv \
    && install -d -o 185 -g 185 /opt/streamhouse

# Primero solo las dependencias (capa reutilizable mientras no cambie uv.lock), después el proyecto.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-editable --extra streaming --no-install-package pyspark
COPY README.md LICENSE ./
COPY src ./src
RUN uv sync --locked --no-dev --no-editable --extra streaming --no-install-package pyspark

# Jars de Kafka, S3A y Delta, resueltos con Ivy y horneados sin duplicar los de la distribución
# (ver docker/spark/bake-jars.sh). La descarga corre ya con el usuario sin privilegios de la imagen
# base; las listas de añadidos y omitidos quedan en /opt/streamhouse/jars-*.txt.
COPY docker/versions.env docker/spark/bake-jars.sh docker/spark/noop.py /opt/streamhouse/
USER 185
RUN . /opt/streamhouse/versions.env \
    && PYSPARK_PYTHON=/app/.venv/bin/python \
        /opt/streamhouse/bake-jars.sh "$SPARK_PACKAGES" /opt/streamhouse/jars


FROM apache/spark:${SPARK_IMAGE_TAG}

LABEL org.opencontainers.image.source="https://github.com/jaisato/streamhouse" \
      org.opencontainers.image.title="streamhouse-spark" \
      org.opencontainers.image.description="Spark de streamhouse: master, worker y driver de streaming con Python 3.12 y los jars de Kafka, S3A y Delta"

COPY --from=builder /opt/python /opt/python
COPY --from=builder /app/.venv /app/.venv
COPY --from=builder /opt/streamhouse/jars/ /opt/spark/jars/
COPY --from=builder /opt/streamhouse/jars-added.txt /opt/streamhouse/jars-skipped.txt /opt/streamhouse/
COPY docker/spark/entrypoint.sh /opt/streamhouse/entrypoint.sh

# El worker escribe aquí los directorios de las aplicaciones (en compose, un volumen con nombre que
# hereda este propietario). El usuario de la imagen base ya es `spark` (185), dueño de /opt/spark.
USER 185
RUN mkdir /opt/spark/work

# PYTHONPATH no va aquí: lo calcula el entrypoint con el zip de py4j que traiga la distribución.
ENV PYSPARK_PYTHON=/app/.venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/app/.venv/bin/python \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["/opt/streamhouse/entrypoint.sh"]
CMD ["driver", "--help"]
