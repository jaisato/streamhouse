import io
import json
import logging
import sys
import threading
import warnings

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


def test_every_line_carries_the_five_keys_and_the_service(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging(level="INFO", json_output=True, service="api")

    get_logger("streamhouse.api").info("started")
    thread = threading.Thread(target=lambda: logging.getLogger("x").warning("from_thread"))
    thread.start()
    thread.join()
    warnings.warn("careful now", UserWarning, stacklevel=1)

    lines = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
    assert len(lines) == 3
    for record in lines:
        assert {"timestamp", "level", "logger", "event", "service"} <= record.keys()
        assert record["timestamp"].endswith("Z")
        assert record["service"] == "api"
    assert [record["logger"] for record in lines] == ["streamhouse.api", "x", "py.warnings"]


def test_a_service_field_given_by_a_call_is_overwritten(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging(level="INFO", json_output=True, service="api")

    get_logger("streamhouse.api").info("e", service="otro")

    record = json.loads(capsys.readouterr().out.strip())
    assert record["service"] == "api"


def test_credentials_in_urls_are_scrubbed_from_every_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging(level="INFO", json_output=True, service="api")

    try:
        raise RuntimeError("boom at http://u:p@h:1/db")
    except RuntimeError:
        get_logger("streamhouse.api").exception("failed", error="cannot reach http://u:p@h:1/s3")

    raw = capsys.readouterr().out.strip()
    assert "u:p@" not in raw
    record = json.loads(raw)
    assert record["error"] == "cannot reach http://h:1/s3"
    assert "http://h:1/db" in record["exception"]
