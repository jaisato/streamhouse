# Imagen de la aplicación (CLI `streamhouse`): la usan `topics-init` y `producer` en compose.yaml, y las
# tareas Docker de Airflow (`lakehouse_reconcile` lee Silver con DuckDB: extra lakehouse).
# Dos etapas: la primera instala las dependencias con uv desde uv.lock; la segunda copia solo el
# entorno virtual, sin uv, sin compiladores y sin caché. Sin JVM: Spark corre en su propia imagen.

FROM python:3.12-slim-bookworm AS builder

COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /uvx /bin/

# Bytecode compilado al construir (el sistema de ficheros del contenedor es de solo lectura) y
# copias en lugar de enlaces duros, porque la caché de uv no viaja a la segunda etapa.
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Primero solo las dependencias: esta capa se reutiliza mientras no cambie uv.lock.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-editable --extra producer --extra serving --extra lakehouse

# Después el proyecto, instalado en el entorno virtual (no editable, para no depender de src/).
COPY README.md LICENSE ./
COPY src ./src
RUN uv sync --locked --no-dev --no-editable --extra producer --extra serving --extra lakehouse


FROM python:3.12-slim-bookworm

LABEL org.opencontainers.image.source="https://github.com/jaisato/streamhouse" \
      org.opencontainers.image.title="streamhouse" \
      org.opencontainers.image.description="CLI de streamhouse: simulador de la red de carga, topics de Kafka y productor"

# Usuario de sistema sin shell ni directorio personal; el uid fijo permite fijarlo en Kubernetes.
RUN useradd --system --uid 10001 --user-group --no-create-home --shell /usr/sbin/nologin streamhouse

WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
# Los defectos por defecto del simulador; compose.override.yaml monta encima la copia local.
COPY config ./config

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

USER 10001

ENTRYPOINT ["streamhouse"]
CMD ["--help"]
