"""``streamhouse dashboard``: serve the Streamlit dashboard.

Streamlit and pandas (the dashboard extra) load in the process ``serve`` hands over to, never
here; DuckDB and the modules by which the app sets up its connection
(:mod:`streamhouse.dashboard.duck`, over :mod:`streamhouse.lakehouse.duck`) load inside
``serve``: ``streamhouse --help`` and ``dashboard --help`` load none of them.

``serve`` reads the dashboard's settings and the object store's first, and exits 1 naming each
variable that is missing or not valid, never its value, instead of leaving the pages to say only
that the configuration is not valid. Then it sets up DuckDB's connection once, as the app does,
and closes it: a memory limit that fits the settings' pattern and that DuckDB refuses, an
extension that will not load or an S3 secret that cannot be made fail here, with a fixed text
(the log names the type of DuckDB's error). Setting it up asks the store nothing. The key of the
portability demo and the control plane's read-only token are optional: without them the dashboard
starts, and their pages say they are not configured. Then the process becomes the dashboard
launcher (:mod:`streamhouse.dashboard.launch`, via ``os.execv``), which sets up the project's JSON
logging, folds Streamlit's own loggers and startup banner into it, and hands over to Streamlit
(``app.py`` keeps its own logging guard for a direct ``streamlit run``).

Exit codes: none of its own once Streamlit runs; 1 a setting is missing or not valid, or DuckDB's
connection cannot be set up with them; 2 a usage error.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import typer

from streamhouse.config import (
    DashboardSettings,
    LogLevel,
    S3Settings,
    get_settings,
    load_settings,
)
from streamhouse.logging import get_logger

_log = get_logger(__name__)

#: The script ``streamlit run`` is given: the app of this package, which navigates its pages.
APP_PATH = Path(__file__).with_name("app.py")
#: What ``serve`` says when DuckDB's connection cannot be set up: fixed, as DuckDB's own text may
#: quote a value.
CONNECTION_NOT_SET_UP = (
    "No se puede montar la conexión de DuckDB del cuadro de mando: revisa "
    "STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT, las variables STREAMHOUSE_S3_* y las extensiones "
    "de DuckDB"
)

dashboard_app = typer.Typer(help="Serve the Streamlit dashboard over Gold.", no_args_is_help=True)


def streamlit_argv(settings: DashboardSettings, *, log_level: LogLevel) -> list[str]:
    """The command line of the dashboard's server: ``streamlit run`` of :data:`APP_PATH`.

    It listens on ``bind_host`` and ``port``, never opens a browser, sends no usage statistics
    and watches no file (the code does not change under a running server). Its banner names
    ``localhost``, where compose publishes the port on the host: listening on every interface
    without it, Streamlit asks a service on the internet for the machine's public address to
    print it. An error that a page does not catch reaches the browser as a generic message: its
    type, its text and its traceback go to the log alone. The menu of the page offers a viewer's
    options only, never "Clear cache" nor "Deploy" (which ``auto`` shows to whoever opens it at
    ``localhost``): emptying the resource cache would open a second DuckDB, with its own gate,
    beside the one the queries in course hold. Streamlit's own log keeps to
    ``log_level``, the project's, but never below ``info``: at ``debug`` its loggers of the
    WebSocket write a piece of every frame, the content of the pages (the holder's data of the
    portability page among them). The dashboard's own logs keep the project's level.
    """
    streamlit_level = "info" if log_level == "DEBUG" else log_level.lower()
    return [
        sys.executable,
        "-m",
        "streamhouse.dashboard.launch",
        "run",
        str(APP_PATH),
        "--server.address",
        settings.bind_host,
        "--server.port",
        str(settings.port),
        "--server.headless",
        "true",
        "--browser.gatherUsageStats",
        "false",
        "--browser.serverAddress",
        "localhost",
        "--server.fileWatcherType",
        "none",
        "--client.showErrorDetails",
        "none",
        "--client.toolbarMode",
        "viewer",
        "--logger.level",
        streamlit_level,
    ]


@dashboard_app.command("serve")
def serve() -> None:
    """Serve the dashboard on STREAMHOUSE_DASHBOARD_BIND_HOST:STREAMHOUSE_DASHBOARD_PORT.

    It needs the object store's settings; STREAMHOUSE_DASHBOARD_DEMO_API_KEY and
    STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN are optional.
    """
    errors: list[str] = []
    settings = load_settings(DashboardSettings, errors)
    s3 = load_settings(S3Settings, errors)
    if settings is None or s3 is None:
        for line in errors:
            typer.echo(line, err=True)
        raise typer.Exit(code=1)
    _check_connection(settings, s3)
    argv = streamlit_argv(settings, log_level=get_settings().log_level)
    # The process is replaced as it is: nothing buffered would reach its output afterwards.
    sys.stdout.flush()
    sys.stderr.flush()
    os.execv(argv[0], argv)  # noqa: S606 - this interpreter, Streamlit and options of ours


def _check_connection(settings: DashboardSettings, s3: S3Settings) -> None:
    """Open DuckDB's connection with the app's own function
    (:func:`streamhouse.dashboard.duck.open_connection`, which loads no Streamlit cache), and
    close it; exit 1 with :data:`CONNECTION_NOT_SET_UP` if it cannot be. Nothing is read with it."""
    import duckdb

    from streamhouse.dashboard import duck
    from streamhouse.lakehouse.duck import DuckDBSetupError

    try:
        duck.open_connection(settings, s3).close()
    except (DuckDBSetupError, duckdb.Error) as error:
        # The types alone: the texts may name the endpoint or quote a value. ``cause`` is the
        # type of DuckDB's error, under the setup error, as the pages' reads name it.
        _log.error(
            "dashboard_connection_not_set_up",
            error=type(error).__name__,
            cause=getattr(error, "duckdb_error", type(error).__name__),
        )
        typer.echo(CONNECTION_NOT_SET_UP, err=True)
        raise typer.Exit(code=1) from None
