"""``streamhouse dashboard serve``: what it checks, and the Streamlit it turns into.

The command line is compared whole and parsed by Streamlit's own ``run`` command; ``serve`` is run
against a fake ``os.execv`` for what it checks first (the settings, and DuckDB's connection) and
hands over, and once for real, as a process that becomes the server and answers its health. The
app's logging is asked of an ``AppTest`` of ``app.py``.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import secrets
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import streamlit as st
import structlog
from pydantic import SecretStr
from streamlit.config import ShowErrorDetailsConfigOptions
from streamlit.proto.NewSession_pb2 import Config
from streamlit.testing.v1 import AppTest
from streamlit.web.cli import main_run
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import DashboardSettings, LogLevel, S3Settings
from streamhouse.dashboard import cache
from streamhouse.dashboard import cli as dashboard_cli
from streamhouse.dashboard import duck as dashboard_duck
from streamhouse.dashboard.cli import APP_PATH, streamlit_argv
from streamhouse.lakehouse import duck as lakehouse_duck
from streamhouse.lakehouse.duck import DuckDBSetupError
from streamhouse.logging import get_logger

runner = CliRunner()
#: The console script of the package, next to the interpreter that runs the tests.
CLI = Path(sys.executable).with_name("streamhouse")
#: A proxy nobody answers on loopback: an HTTP request through it fails without leaving the machine.
DEAD_PROXY = "http://127.0.0.1:1"
#: The options the command line gives, as ``streamlit run`` names its parameters.
STREAMLIT_PARAMS = (
    "server_address",
    "server_port",
    "server_headless",
    "browser_gatherUsageStats",
    "browser_serverAddress",
    "server_fileWatcherType",
    "client_showErrorDetails",
    "client_toolbarMode",
    "logger_level",
)


def _settings(**values: object) -> DashboardSettings:
    return DashboardSettings(_env_file=None, **values)  # type: ignore[arg-type]


# --- the command line ----------------------------------------------------------------------------


def test_the_app_is_the_one_of_the_package_that_navigates_the_pages() -> None:
    assert Path(cache.__file__).parent / "app.py" == APP_PATH
    assert APP_PATH.is_file()


def test_the_command_line_runs_the_app_headless_without_statistics_watcher_nor_error_details() -> (
    None
):
    assert streamlit_argv(_settings(), log_level="INFO") == [
        sys.executable,
        "-m",
        "streamhouse.dashboard.launch",
        "run",
        str(APP_PATH),
        "--server.address",
        "127.0.0.1",
        "--server.port",
        "8501",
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
        "info",
    ]


def test_streamlit_s_own_run_command_takes_every_option_with_its_type() -> None:
    argv = streamlit_argv(_settings(bind_host="0.0.0.0", port=9000), log_level="WARNING")  # noqa: S104

    # What `streamlit run` makes of the arguments: an unknown option or a bad value raises here.
    params = main_run.make_context("run", argv[4:]).params

    assert (params["target"], params["args"]) == (str(APP_PATH), ())
    assert {name: params[name] for name in STREAMLIT_PARAMS} == {
        "server_address": "0.0.0.0",  # noqa: S104 - inside the container only
        "server_port": 9000,
        "server_headless": True,
        "browser_gatherUsageStats": False,
        "browser_serverAddress": "localhost",
        "server_fileWatcherType": "none",
        "client_showErrorDetails": "none",
        "client_toolbarMode": "viewer",
        "logger_level": "warning",
    }
    # The least the browser is told of an error the pages do not catch: a generic message.
    assert ShowErrorDetailsConfigOptions(params["client_showErrorDetails"]) is (
        ShowErrorDetailsConfigOptions.NONE
    )
    # The menu of whoever opens the page offers no "Clear cache" nor "Deploy": emptying the
    # resource cache would open another DuckDB, with another gate, beside the one in use. The
    # value is the one of the browser's own options (an unknown one would fail every session).
    assert getattr(Config.ToolbarMode, params["client_toolbarMode"].upper()) == (
        Config.ToolbarMode.VIEWER
    )


@pytest.mark.parametrize(
    ("project", "streamlit"),
    [("DEBUG", "info"), ("INFO", "info"), ("WARNING", "warning"), ("ERROR", "error")],
)
def test_streamlit_logs_at_the_level_of_the_project_but_never_below_info(
    project: LogLevel, streamlit: str
) -> None:
    # At debug, Streamlit's loggers of the WebSocket write a piece of every frame: the content of
    # the pages, the holder's data of the portability page among them.
    argv = streamlit_argv(_settings(), log_level=project)

    assert argv[argv.index("--logger.level") + 1] == streamlit


# --- serve ---------------------------------------------------------------------------------------


@pytest.fixture
def execv(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, list[str]]]:
    """The calls to ``os.execv``, which returns instead of replacing the process."""
    calls: list[tuple[str, list[str]]] = []
    monkeypatch.setattr(dashboard_cli.os, "execv", lambda path, argv: calls.append((path, argv)))
    return calls


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> tuple[str, str]:
    """The object store's credentials, made for this run."""
    access, secret = secrets.token_hex(10), secrets.token_hex(20)
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", access)
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secret)
    return access, secret


@pytest.mark.usefixtures("store")
def test_serve_hands_the_process_over_to_streamlit_without_the_optional_settings(
    execv: list[tuple[str, list[str]]],
) -> None:
    # Neither the demo key nor the read-only token: their pages say they are not configured.
    result = runner.invoke(app, ["dashboard", "serve"])

    assert result.exit_code == 0, result.output
    assert execv == [(sys.executable, streamlit_argv(_settings(), log_level="INFO"))]


@pytest.mark.usefixtures("store")
def test_serve_listens_where_the_settings_say_and_logs_at_the_level_of_the_project(
    execv: list[tuple[str, list[str]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_BIND_HOST", "0.0.0.0")  # noqa: S104
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_PORT", "9000")
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "warning")

    result = runner.invoke(app, ["dashboard", "serve"])

    assert result.exit_code == 0, result.output
    [(_, argv)] = execv
    assert argv == streamlit_argv(
        _settings(bind_host="0.0.0.0", port=9000),  # noqa: S104
        log_level="WARNING",
    )
    assert argv[-2:] == ["--logger.level", "warning"]


def test_serve_without_the_store_names_its_variables_and_starts_nothing(
    execv: list[tuple[str, list[str]]],
) -> None:
    result = runner.invoke(app, ["dashboard", "serve"])

    assert result.exit_code == 1
    assert result.stderr.splitlines() == [
        "Falta la variable STREAMHOUSE_S3_ACCESS_KEY",
        "Falta la variable STREAMHOUSE_S3_SECRET_KEY",
    ]
    assert execv == []


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("STREAMHOUSE_DASHBOARD_API_URL", "http://demo:{secret}@api:8000"),
        ("STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT", "{secret}"),
        ("STREAMHOUSE_DASHBOARD_PORT", "{secret}"),
        ("STREAMHOUSE_DASHBOARD_PORT", "70000"),
        ("STREAMHOUSE_DASHBOARD_GOLD_URI", "s3://lakehouse/gold*"),
        ("STREAMHOUSE_DASHBOARD_QUALITY_URI", "s3://quality[1]"),
        ("STREAMHOUSE_S3_ENDPOINT", "http://admin:{secret}@objectstore:8333"),
    ],
)
def test_serve_with_a_setting_that_is_not_valid_names_it_without_its_value_and_starts_nothing(
    execv: list[tuple[str, list[str]]],
    store: tuple[str, str],
    monkeypatch: pytest.MonkeyPatch,
    variable: str,
    value: str,
) -> None:
    secret = secrets.token_hex(12)
    monkeypatch.setenv(variable, value.format(secret=secret))

    result = runner.invoke(app, ["dashboard", "serve"])

    assert result.exit_code == 1
    [line] = result.stderr.splitlines()
    assert line.startswith(f"Valor no válido en {variable}: ")
    for value_seen in (secret, *store):
        assert value_seen not in result.output
    assert execv == []


def _log(output: str, event: str) -> dict[str, object]:
    """The JSON line of ``event`` among the lines of ``output``."""
    lines = [json.loads(line) for line in output.splitlines() if line.startswith("{")]
    [entry] = [line for line in lines if line.get("event") == event]
    return entry


def test_serve_with_a_memory_limit_that_duckdb_refuses_says_so_without_it_and_starts_nothing(
    execv: list[tuple[str, list[str]]], store: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # It fits the pattern of the settings, and DuckDB refuses it when the connection applies it.
    limit = "99999999999GB"
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT", limit)
    with duckdb.connect() as reference, pytest.raises(duckdb.Error) as refused:
        reference.execute("SET memory_limit = ?", [limit])

    result = runner.invoke(app, ["dashboard", "serve"])

    assert result.exit_code == 1
    assert result.stderr.splitlines() == [dashboard_cli.CONNECTION_NOT_SET_UP]
    assert _log(result.stdout, "dashboard_connection_not_set_up") | {"timestamp": None} == {
        "event": "dashboard_connection_not_set_up",
        "error": type(refused.value).__name__,
        "cause": type(refused.value).__name__,
        "level": "error",
        "logger": "streamhouse.dashboard.cli",
        "service": "cli",
        "timestamp": None,
    }
    for value in ("99999999999", *store):
        assert value not in result.output
    assert execv == []


def test_serve_when_duckdb_cannot_set_up_the_store_says_so_and_starts_nothing(
    execv: list[tuple[str, list[str]]], store: tuple[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # As `connect` fails when an extension will not load or the S3 secret cannot be made.
    def refused(s3: object) -> None:
        raise DuckDBSetupError("objectstore:8333", "IOException")

    monkeypatch.setattr(lakehouse_duck, "connect", refused)

    result = runner.invoke(app, ["dashboard", "serve"])

    assert result.exit_code == 1
    assert result.stderr.splitlines() == [dashboard_cli.CONNECTION_NOT_SET_UP]
    entry = _log(result.stdout, "dashboard_connection_not_set_up")
    assert (entry["error"], entry["cause"]) == ("DuckDBSetupError", "IOException")
    assert execv == []


@pytest.mark.usefixtures("store")
def test_serve_sets_up_the_connection_of_the_app_without_asking_the_store(
    execv: list[tuple[str, list[str]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    with socket.create_server(("127.0.0.1", 0)) as listening:
        monkeypatch.setenv(
            "STREAMHOUSE_S3_ENDPOINT", f"http://127.0.0.1:{listening.getsockname()[1]}"
        )

        result = runner.invoke(app, ["dashboard", "serve"])

        # A connection the store took would be waiting to be accepted.
        listening.setblocking(False)
        with pytest.raises(BlockingIOError):
            listening.accept()
    assert result.exit_code == 0, result.output
    assert len(execv) == 1


def _the_app_s_connection() -> None:
    """A script that opens the app's connection as its pages do, through the cache."""
    from streamhouse.dashboard import cache

    cache.connection()


@pytest.mark.usefixtures("store", "_empty_caches")
def test_serve_and_the_app_open_their_connection_with_the_same_function(
    execv: list[tuple[str, list[str]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[tuple[str, str]] = []
    open_connection = dashboard_duck.open_connection

    def recorded(settings: DashboardSettings, s3: S3Settings) -> duckdb.DuckDBPyConnection:
        opened.append((settings.duckdb_memory_limit, s3.endpoint))
        return open_connection(settings, s3)

    monkeypatch.setattr(dashboard_duck, "open_connection", recorded)
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT", "64MB")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "http://127.0.0.1:1")  # nobody listens

    result = runner.invoke(app, ["dashboard", "serve"])
    script = AppTest.from_function(_the_app_s_connection, default_timeout=30).run()

    assert result.exit_code == 0, result.output
    assert not script.exception
    assert opened == [("64MB", "http://127.0.0.1:1")] * 2


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def _health(port: int, process: subprocess.Popen[str], timeout_s: float = 90) -> int:
    """The first status of ``/_stcore/health`` once the server answers; fails if it exits first."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        assert process.poll() is None, process.communicate()[0]
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/_stcore/health", timeout=2
            ) as response:
                status: int = response.status
                return status
        except urllib.error.HTTPError as error:
            return error.code
        except OSError:
            time.sleep(0.2)
    pytest.fail(f"the dashboard did not answer within {timeout_s} s")


@pytest.fixture
def extension_directory() -> str:
    """Where this interpreter's DuckDB keeps ``delta`` and ``httpfs``, installed now if missing.

    Installing them is what the first connection to the store of any test does. The server is
    given this directory, as the image is given the one it bakes, so it never installs anything
    itself (with its ``$HOME`` elsewhere, DuckDB's default would be an empty directory).
    """
    s3 = S3Settings(
        endpoint="http://127.0.0.1:1",  # setting the connection up asks the store nothing
        access_key=SecretStr(secrets.token_hex(10)),
        secret_key=SecretStr(secrets.token_hex(20)),
        _env_file=None,
    )
    with lakehouse_duck.connect(s3) as con:
        [(path,)] = con.execute(
            "SELECT install_path FROM duckdb_extensions() WHERE extension_name = 'httpfs'"
        ).fetchall()
    # <directory>/<DuckDB's version>/<platform>/httpfs.duckdb_extension
    return str(Path(path).parents[2])


@pytest.fixture
def served(
    tmp_path: Path, extension_directory: str
) -> Iterator[tuple[subprocess.Popen[str], int, tuple[str, str]]]:
    """``streamhouse dashboard serve`` running, on a free port of loopback, with its secrets."""
    port = _free_port()
    access, secret = secrets.token_hex(10), secrets.token_hex(20)
    environment = {
        **os.environ,  # without STREAMHOUSE_*: the isolation fixture removed them
        "HOME": str(tmp_path),  # Streamlit's ~/.streamlit, as the service's tmpfs
        "STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY": extension_directory,
        "STREAMHOUSE_DASHBOARD_PORT": str(port),
        "STREAMHOUSE_S3_ENDPOINT": "http://127.0.0.1:1",  # nobody listens: never asked
        "STREAMHOUSE_S3_ACCESS_KEY": access,
        "STREAMHOUSE_S3_SECRET_KEY": secret,
        # Should the server ask the internet anything over HTTP, it fails here, on loopback.
        **dict.fromkeys(("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"), DEAD_PROXY),
        **dict.fromkeys(("NO_PROXY", "no_proxy"), ""),
    }
    process = subprocess.Popen(
        [str(CLI), "dashboard", "serve"],
        cwd=tmp_path,
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        yield process, port, (access, secret)
    finally:
        # The whole group: a server left behind by a failed test would hold the pipe open.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.communicate()


def test_serve_becomes_the_streamlit_server_which_answers_its_health_and_stops_on_sigterm(
    served: tuple[subprocess.Popen[str], int, tuple[str, str]],
) -> None:
    process, port, credentials = served

    assert _health(port, process) == 200
    # The same process, now the project's Streamlit launcher: what compose and docker signal is
    # the server itself.
    command_line = Path(f"/proc/{process.pid}/cmdline").read_bytes().split(b"\0")
    assert command_line[1:5] == [
        b"-m",
        b"streamhouse.dashboard.launch",
        b"run",
        str(APP_PATH).encode(),
    ]
    process.send_signal(signal.SIGTERM)
    output, _ = process.communicate(timeout=30)

    assert process.returncode == 0, output
    for value in credentials:
        assert value not in output
    records = [json.loads(line) for line in output.splitlines() if line.strip()]
    assert records, output
    for record in records:
        assert {"timestamp", "level", "logger", "event", "service"} <= record.keys()
    # One address, the one given: Streamlit looks up the machine's public address on the internet
    # for its banner otherwise (when it listens on every interface, as in the container).
    assert _log(output, "dashboard_listening")["url"] == f"http://localhost:{port}"


# --- the app's logging ---------------------------------------------------------------------------


@pytest.fixture
def _empty_caches() -> Iterator[None]:
    """Streamlit's caches belong to the process: the app's run leaves none of its answers."""
    st.cache_data.clear()
    st.cache_resource.clear()
    yield
    st.cache_data.clear()
    st.cache_resource.clear()


@pytest.mark.usefixtures("_empty_caches")
def test_the_app_sets_up_the_logging_of_the_project_on_its_first_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "warning")
    structlog.reset_defaults()

    AppTest.from_file(APP_PATH, default_timeout=30).run()
    capsys.readouterr()
    get_logger("streamhouse.dashboard").info("dashboard_hidden")
    get_logger("streamhouse.dashboard").warning("dashboard_shown", page="Red")

    assert logging.getLogger().level == logging.WARNING
    [line] = capsys.readouterr().out.splitlines()
    assert json.loads(line) | {"timestamp": None} == {
        "event": "dashboard_shown",
        "page": "Red",
        "level": "warning",
        "logger": "streamhouse.dashboard",
        "service": "cli",
        "timestamp": None,
    }


@pytest.mark.usefixtures("_empty_caches")
def test_the_app_leaves_a_logging_that_is_already_set_up() -> None:
    # The reruns of the app in one process, and the tests that capture its logs.
    structlog.configure(processors=[structlog.processors.JSONRenderer()])
    before = structlog.get_config()

    AppTest.from_file(APP_PATH, default_timeout=30).run()

    assert structlog.get_config() == before
