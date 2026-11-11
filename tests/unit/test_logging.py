import io
import json
import logging
import sys

import pytest

from streamhouse.logging import configure_logging, get_logger


def test_json_logging_emits_one_json_object_per_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(level="INFO", json_output=True)

    get_logger("streamhouse.test").info("hello", batch_id=7)

    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["event"] == "hello"
    assert record["level"] == "info"
    assert record["logger"] == "streamhouse.test"
    assert record["batch_id"] == 7
    assert record["timestamp"].endswith("Z")


def test_level_filters_lower_severity(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(level="WARNING", json_output=True)

    get_logger("streamhouse.test").info("hidden")
    get_logger("streamhouse.test").warning("shown")

    out = capsys.readouterr().out
    assert "hidden" not in out
    assert "shown" in out


def test_stdlib_loggers_share_the_json_format(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(level="INFO", json_output=True)

    logging.getLogger("thirdparty").warning("from stdlib")

    record = json.loads(capsys.readouterr().out.strip())
    assert record["event"] == "from stdlib"
    assert record["logger"] == "thirdparty"


def test_console_renderer_is_plain_text(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(level="INFO", json_output=False)

    get_logger("streamhouse.test").info("readable")

    out = capsys.readouterr().out
    assert "readable" in out
    with pytest.raises(json.JSONDecodeError):
        json.loads(out)


def test_handler_writes_to_the_current_stdout(monkeypatch: pytest.MonkeyPatch) -> None:
    configure_logging(level="INFO", json_output=True)
    replacement = io.StringIO()
    monkeypatch.setattr(sys, "stdout", replacement)

    get_logger("streamhouse.test").info("after swap")

    assert json.loads(replacement.getvalue())["event"] == "after swap"


def test_alembic_does_not_announce_its_plugins_but_still_tells_what_it_migrates(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Importing alembic logs one "setup plugin" line per plugin at INFO: seven lines of noise
    # before the output of every `streamhouse api` command.
    configure_logging(level="INFO", json_output=True)

    logging.getLogger("alembic.runtime.plugins").info("setup plugin alembic.autogenerate.schemas")
    logging.getLogger("alembic.runtime.migration").info("Running upgrade  -> 0001")

    out = capsys.readouterr().out
    assert "setup plugin" not in out
    assert "Running upgrade" in out
