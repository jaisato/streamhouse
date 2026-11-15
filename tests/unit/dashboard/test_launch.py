"""``streamhouse.dashboard.launch``: Streamlit's own logs and banner folded into JSON logging."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator

import pytest
import streamlit.cli_util
import streamlit.logger
import streamlit.web.bootstrap
from streamlit.testing.v1 import AppTest
from streamlit.web.server.starlette import starlette_server

from streamhouse.dashboard import launch
from streamhouse.logging import configure_logging


@pytest.fixture(autouse=True)
def _restore_streamlit_hooks(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Leave Streamlit's module-level logging hooks and existing loggers as they were."""
    before = {
        name: (
            logger.propagate,
            list(logger.handlers),
            getattr(logger, "streamlit_console_handler", None),
        )
        for name, logger in streamlit.logger._loggers.items()
    }
    monkeypatch.setattr(streamlit.logger, "setup_formatter", streamlit.logger.setup_formatter)
    monkeypatch.setattr(streamlit.web.bootstrap, "_print_url", streamlit.web.bootstrap._print_url)
    monkeypatch.setattr(streamlit.cli_util, "print_to_cli", streamlit.cli_util.print_to_cli)
    monkeypatch.setattr(
        starlette_server,
        "_get_uvicorn_config_kwargs",
        starlette_server._get_uvicorn_config_kwargs,
    )
    yield
    for name in list(streamlit.logger._loggers):
        if name not in before:
            logger = streamlit.logger._loggers.pop(name)
            logger.handlers.clear()
            logger.propagate = True
    for name, (propagate, handlers, console_handler) in before.items():
        logger = streamlit.logger._loggers[name]
        logger.propagate = propagate
        logger.handlers[:] = handlers
        if console_handler is not None:
            logger.streamlit_console_handler = console_handler  # type: ignore[attr-defined]


def test_the_pinned_streamlit_still_has_the_hooks() -> None:
    assert callable(streamlit.logger.setup_formatter)
    assert isinstance(streamlit.logger._loggers, dict)
    assert callable(streamlit.web.bootstrap._print_url)
    assert callable(streamlit.cli_util.print_to_cli)
    assert callable(starlette_server._get_uvicorn_config_kwargs)


def test_streamlit_loggers_write_the_project_json(capsys: pytest.CaptureFixture[str]) -> None:
    early = streamlit.logger.get_logger("streamlit.early")
    configure_logging(level="INFO", json_output=True, service="dashboard")
    launch.adopt_streamlit_logging()
    capsys.readouterr()

    assert starlette_server._get_uvicorn_config_kwargs()["log_config"] is None
    early.warning("before_adopt")
    try:
        raise ValueError("broken frame")
    except ValueError as err:
        streamlit.logger.get_logger("streamlit.x").error("boom", exc_info=err)

    captured = capsys.readouterr()
    assert captured.err == ""
    lines = [json.loads(line) for line in captured.out.strip().splitlines()]
    assert len(lines) == 2
    assert lines[0]["logger"] == "streamlit.early"
    assert lines[0]["event"] == "before_adopt"
    assert lines[0]["service"] == "dashboard"
    assert lines[1]["logger"] == "streamlit.x"
    assert lines[1]["event"] == "boom"
    assert lines[1]["service"] == "dashboard"
    assert "ValueError: broken frame" in lines[1]["exception"]


def test_the_banner_is_one_json_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(level="INFO", json_output=True, service="dashboard")
    launch.adopt_streamlit_logging()
    capsys.readouterr()

    streamlit.web.bootstrap._print_url(False)
    streamlit.cli_util.print_to_cli("")
    streamlit.cli_util.print_to_cli("  Stopping...", fg="blue")

    captured = capsys.readouterr()
    assert captured.err == ""
    lines = [json.loads(line) for line in captured.out.strip().splitlines()]
    assert len(lines) == 2
    assert lines[0]["event"] == "dashboard_listening"
    assert lines[0]["service"] == "dashboard"
    assert lines[0]["url"].startswith("http://")
    assert lines[1]["event"] == "streamlit_cli"
    assert lines[1]["message"] == "Stopping..."
    assert lines[1]["service"] == "dashboard"


def test_stop_and_rerun_still_work_under_the_launcher() -> None:
    configure_logging(level="INFO", json_output=True, service="dashboard")
    launch.adopt_streamlit_logging()
    script = (
        "import streamlit as st\n"
        "if not st.session_state.get('reran'):\n"
        "    st.session_state['reran'] = True\n"
        "    st.rerun()\n"
        "st.markdown('done')\n"
        "st.stop()\n"
    )

    app = AppTest.from_string(script, default_timeout=30).run()

    assert not app.exception
    assert [block.value for block in app.markdown] == ["done"]


def test_main_configures_logging_adopts_streamlit_and_exits(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("STREAMHOUSE_SERVICE", "dashboard")

    with pytest.raises(SystemExit) as excinfo:
        launch.main(["--version"])

    assert excinfo.value.code == 0
    assert "Streamlit" in capsys.readouterr().out
    assert logging.getLogger().handlers
