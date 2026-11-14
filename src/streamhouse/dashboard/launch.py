"""Streamlit launcher that routes Streamlit's own logs and CLI output into JSON logging.

``streamhouse dashboard serve`` replaces its process with ``python -m streamhouse.dashboard.launch
run ...`` instead of ``python -m streamlit run ...``. Before ``streamlit.web.cli.main`` starts the
server, this module configures the project's logging with ``STREAMHOUSE_SERVICE`` and replaces four
hooks of the pinned Streamlit version:

- ``streamlit.logger.setup_formatter``, so every logger Streamlit creates (including any created at
  import time, stored in ``streamlit.logger._loggers``) drops its private ``StreamHandler`` and
  propagates to the root handler;
- ``streamlit.web.bootstrap._print_url``, so the multi-line startup banner becomes a single
  ``dashboard_listening`` JSON line;
- ``streamlit.cli_util.print_to_cli``, so lifecycle notices such as ``Stopping...`` are emitted as
  structured log events instead of plain terminal lines;
- ``streamlit.web.server.starlette.starlette_server._get_uvicorn_config_kwargs``, adding
  ``log_config=None`` so Uvicorn keeps the root handler instead of installing its plain-text one.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Sequence
from typing import Any, NoReturn

import streamlit.cli_util
import streamlit.logger
import streamlit.web.bootstrap
import streamlit.web.cli
from streamlit import config
from streamlit.web.server import server_util
from streamlit.web.server.starlette import starlette_server

from streamhouse.config import get_settings
from streamhouse.logging import configure_logging, get_logger

_log = get_logger(__name__)


def _route_to_root(logger: logging.Logger) -> None:
    """Clear Streamlit's private console handler and let records propagate to the root handler."""
    logger.handlers.clear()
    logger.propagate = True


def _log_listening_url(is_running_hello: bool) -> None:
    """Emit a single structured log line instead of Streamlit's multi-line CLI banner."""
    del is_running_hello
    host = str(config.get_option("browser.serverAddress") or "localhost")
    _log.info(
        "dashboard_listening",
        url=server_util.get_url(host),
        bind_host=config.get_option("server.address"),
        port=config.get_option("server.port"),
    )


def _log_cli_message(message: str, **kwargs: Any) -> None:
    """Fold non-empty ``print_to_cli`` lines (such as ``Stopping...``) into structured logs."""
    del kwargs
    text = message.strip()
    if text:
        _log.info("streamlit_cli", message=text)


def adopt_streamlit_logging() -> None:
    """Fold Streamlit's loggers, Uvicorn config and CLI notices into the root structured logger."""
    streamlit.logger.setup_formatter = _route_to_root
    for logger in streamlit.logger._loggers.values():
        _route_to_root(logger)
    streamlit.web.bootstrap._print_url = _log_listening_url
    streamlit.cli_util.print_to_cli = _log_cli_message
    original_uvicorn_kwargs = starlette_server._get_uvicorn_config_kwargs

    def uvicorn_kwargs_without_log_config() -> dict[str, Any]:
        return {**original_uvicorn_kwargs(), "log_config": None}

    starlette_server._get_uvicorn_config_kwargs = uvicorn_kwargs_without_log_config


def main(argv: Sequence[str] | None = None) -> NoReturn:
    """Configure project logging, adopt Streamlit's hooks, and invoke ``streamlit.web.cli.main``."""
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_json, settings.service)
    adopt_streamlit_logging()
    sys.exit(streamlit.web.cli.main(args=argv, prog_name="streamlit"))


if __name__ == "__main__":
    main()
