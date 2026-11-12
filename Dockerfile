# Imagen de la aplicación (CLI `streamhouse`): la usan `topics-init` y `producer` en compose.yaml, `api-migrate`
# y `api` en el perfil serving (FastAPI, uvicorn, SQLAlchemy y Alembic: extra serving), `dashboard` en el mismo
# perfil (Streamlit: extra dashboard), y las tareas Docker de Airflow (`lakehouse_reconcile` lee Silver con
# DuckDB: extra lakehouse; Gold con dbt y el proyecto dbt/, y las validaciones con Great Expectations: extra
# quality).
# Dos etapas: la primera instala las dependencias con uv desde uv.lock; la segunda copia solo el
# entorno virtual, sin uv, sin compiladores y sin caché. Sin JVM: Spark corre en su propia imagen.

FROM python:3.12-slim-bookworm AS builder

COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /uvx /bin/

# Bytecode compilado al construir (los servicios de compose corren con el sistema de ficheros de solo lectura) y
# copias en lugar de enlaces duros, porque la caché de uv no viaja a la segunda etapa.
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Primero solo las dependencias: esta capa se reutiliza mientras no cambie uv.lock. En la misma capa se
# descargan las extensiones de DuckDB (delta para delta_scan, httpfs para S3), con el DuckDB que fija
# uv.lock: el contenedor corre sin red hacia extensions.duckdb.org, con el sistema de ficheros de solo
# lectura y un usuario sin $HOME (el defecto de DuckDB es ~/.duckdb). STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY
# apunta `duck.connect` a este directorio; su INSTALL las encuentra instaladas y no descarga nada.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-editable --extra producer --extra serving --extra lakehouse --extra quality --extra dashboard \
    && /app/.venv/bin/python -c "import duckdb; con = duckdb.connect(); \
con.execute(\"SET extension_directory='/app/duckdb-extensions'\"); \
con.execute('INSTALL delta'); con.execute('INSTALL httpfs')"

# Después el proyecto, instalado en el entorno virtual (no editable, para no depender de src/).
COPY README.md LICENSE ./
COPY src ./src
RUN uv sync --locked --no-dev --no-editable --extra producer --extra serving --extra lakehouse --extra quality --extra dashboard


FROM python:3.12-slim-bookworm

LABEL org.opencontainers.image.source="https://github.com/jaisato/streamhouse" \
      org.opencontainers.image.title="streamhouse" \
      org.opencontainers.image.description="CLI de streamhouse: simulador de la red de carga, topics de Kafka, productor, API de portabilidad y cuadro de mando"

# Usuario de sistema sin shell ni directorio personal; el uid fijo permite fijarlo en Kubernetes.
RUN useradd --system --uid 10001 --user-group --no-create-home --shell /usr/sbin/nologin streamhouse

WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
# De root y legibles por todos (umask 022): el usuario 10001 solo las carga.
COPY --from=builder /app/duckdb-extensions /app/duckdb-extensions
# Los defectos por defecto del simulador; compose.override.yaml monta encima la copia local.
COPY config ./config
# El proyecto dbt de Gold (`streamhouse gold build --target prod` lo busca en ./dbt): de root y de solo
# lectura para el usuario 10001; target/ y logs/ van al tmpfs (DBT_TARGET_PATH y DBT_LOG_PATH).
COPY dbt ./dbt

# dbt escribe target/ y logs/: van a /tmp, que en los servicios de compose es un tmpfs (los contenedores de tarea
# aún tienen capa escribible; la PR 18 los endurece). Ni GX ni Streamlit envían
# analítica de uso.
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY=/app/duckdb-extensions \
    DBT_TARGET_PATH=/tmp/dbt/target \
    DBT_LOG_PATH=/tmp/dbt/logs \
    GX_ANALYTICS_ENABLED=false \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false

USER 10001

ENTRYPOINT ["streamhouse"]
CMD ["--help"]
