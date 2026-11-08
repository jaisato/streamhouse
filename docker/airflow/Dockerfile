# Imagen de Airflow de streamhouse: api-server, scheduler, dag-processor y el trabajo airflow-init
# (docker/airflow/init.sh). Parte de la imagen oficial `slim` y le añade:
#   - el extra `postgres` (metadatos en el Postgres del stack) y el provider de Docker, fijados a
#     las versiones de src/streamhouse/orchestration/versions.py;
#   - el paquete streamhouse como wheel SIN dependencias: dentro de Airflow solo se usa
#     streamhouse.orchestration, que es solo biblioteca estándar; pydantic, pyspark y el resto de
#     dependencias de la aplicación no entran ni pueden cambiar las de Airflow;
#   - los DAG de airflow/dags horneados en /opt/airflow/dags (sin montajes en ejecución).
# Las tareas Docker hablan con el proxy del socket por TCP: esta imagen no monta ni conoce el socket.
# Las versiones vienen de docker/versions.env; los ARG llevan por defecto las mismas y
# `make docker-build-airflow` las pasa desde ese fichero.

ARG AIRFLOW_IMAGE_TAG=slim-3.3.2-python3.12
ARG UV_VERSION=0.13.7

FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv


# El wheel del proyecto, construido con uv (backend hatchling de pyproject.toml).
FROM python:3.12-slim-bookworm AS wheel

COPY --from=uv /uv /bin/
ENV UV_PYTHON_DOWNLOADS=never
WORKDIR /src
# hatch lee README.md y LICENSE (`readme` y `license-files` de pyproject.toml) al construir.
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN uv build --wheel --out-dir /dist


FROM apache/airflow:${AIRFLOW_IMAGE_TAG}

ARG AIRFLOW_VERSION=3.3.2
ARG AIRFLOW_PROVIDERS_DOCKER_VERSION=4.6.1

LABEL org.opencontainers.image.source="https://github.com/jaisato/streamhouse" \
      org.opencontainers.image.title="streamhouse-airflow" \
      org.opencontainers.image.description="Airflow de streamhouse con los DAG horneados y el operador Docker restringido"

# La imagen base corre como `airflow` (50000) con su entorno en /home/airflow/.local: pip instala
# ahí sin root. Repetir apache-airflow==versión impide que el provider arrastre otro Airflow.
RUN pip install --no-cache-dir \
        "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
        "apache-airflow-providers-docker==${AIRFLOW_PROVIDERS_DOCKER_VERSION}"

# El wheel llega por un montaje de la etapa `wheel`: no queda copia en ninguna capa.
RUN --mount=type=bind,from=wheel,source=/dist,target=/tmp/dist \
    pip install --no-cache-dir --no-deps /tmp/dist/streamhouse-*.whl

COPY docker/airflow/init.sh /opt/airflow/init.sh
COPY airflow/dags /opt/airflow/dags

# El usuario `airflow` (50000) existe en la imagen base; se nombra para que el contrato sea legible.
# hadolint ignore=DL3066
USER airflow
