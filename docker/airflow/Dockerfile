# Imagen de Airflow de streamhouse: api-server, scheduler, dag-processor y el trabajo airflow-init
# (docker/airflow/init.sh). Parte de la imagen oficial `slim` y le añade:
#   - los providers de Postgres (metadatos en el Postgres del stack) y de Docker, fijados como
#     Airflow a src/streamhouse/orchestration/versions.py; el resto de la resolución sigue las
#     constraints oficiales de Airflow para esa versión y Python 3.12, y `pip check` la valida;
#   - el paquete streamhouse como wheel SIN dependencias: dentro de Airflow solo se usa
#     streamhouse.orchestration, que es solo biblioteca estándar; pydantic, pyspark y el resto de
#     dependencias de la aplicación no entran ni pueden cambiar las de Airflow;
#   - los DAG de airflow/dags horneados en /opt/airflow/dags (sin montajes en ejecución).
# Las tareas Docker hablan con el proxy del socket por TCP: esta imagen no monta ni conoce el socket.
# Las versiones vienen de docker/versions.env; los ARG llevan por defecto las mismas y
# `make docker-build-airflow` las pasa desde ese fichero.

ARG AIRFLOW_IMAGE_TAG=slim-3.3.2-python3.12
ARG AIRFLOW_VERSION=3.3.2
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


# Constraints oficiales de Airflow sin las líneas de los tres paquetes que fijamos nosotros (el
# provider de Docker de las constraints es más antiguo): así ganan nuestros pins y nada más se mueve.
FROM python:3.12-slim-bookworm AS constraints

ARG AIRFLOW_VERSION
ADD https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt /constraints/official.txt
RUN grep -v -E '^(apache-airflow|apache-airflow-providers-docker|apache-airflow-providers-postgres)==' \
        /constraints/official.txt > /constraints/filtered.txt


FROM apache/airflow:${AIRFLOW_IMAGE_TAG}

ARG AIRFLOW_VERSION
ARG AIRFLOW_PROVIDERS_DOCKER_VERSION=4.6.1
ARG AIRFLOW_PROVIDERS_POSTGRES_VERSION=7.0.2

LABEL org.opencontainers.image.source="https://github.com/jaisato/streamhouse" \
      org.opencontainers.image.title="streamhouse-airflow" \
      org.opencontainers.image.description="Airflow de streamhouse con los DAG horneados y el operador Docker restringido"

# La imagen base corre como `airflow` (50000) con su entorno en /home/airflow/.local: pip instala
# ahí sin root. Repetir apache-airflow==versión impide que un provider arrastre otro Airflow.
RUN --mount=type=bind,from=constraints,source=/constraints,target=/tmp/constraints \
    pip install --no-cache-dir --constraint /tmp/constraints/filtered.txt \
        "apache-airflow==${AIRFLOW_VERSION}" \
        "apache-airflow-providers-docker==${AIRFLOW_PROVIDERS_DOCKER_VERSION}" \
        "apache-airflow-providers-postgres==${AIRFLOW_PROVIDERS_POSTGRES_VERSION}"

# Antes del wheel: tras él `pip check` fallaría a propósito (va sin dependencias). Aquí una
# resolución incoherente de Airflow y sus providers rompe la construcción.
RUN pip check

# El wheel llega por un montaje de la etapa `wheel`: no queda copia en ninguna capa.
RUN --mount=type=bind,from=wheel,source=/dist,target=/tmp/dist \
    pip install --no-cache-dir --no-deps /tmp/dist/streamhouse-*.whl

COPY docker/airflow/init.sh /opt/airflow/init.sh
COPY airflow/dags /opt/airflow/dags

# Punto de montaje del volumen airflow-auth (compose): un volumen nuevo copia el propietario del
# directorio sobre el que se monta, así que, creado aquí por `airflow`, airflow-init puede escribir
# el fichero de contraseñas sin root.
RUN mkdir -p /opt/airflow/auth

# El usuario `airflow` (50000) existe en la imagen base; se nombra para que el contrato sea legible.
# hadolint ignore=DL3066
USER airflow
