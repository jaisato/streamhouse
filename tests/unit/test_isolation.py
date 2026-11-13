"""The suite reads neither the ``.env`` nor the ``STREAMHOUSE_*`` variables of whoever runs it.

Inside a test, ``_isolated_environment`` hides those variables and runs it in its own temporary
directory, where there is no ``.env``. Settings made outside a test (a session or module fixture,
a module constant) go through ``isolated_settings``, which reads no ``.env`` and hides the
variables while it builds them. ``PYTHON_DOTENV_DISABLED`` keeps dbt from loading into the process
the ``.env`` it finds from the working directory upwards.
"""

from __future__ import annotations

import os
import secrets
from pathlib import Path

import dotenv
import pytest
from pydantic import SecretStr

from streamhouse.config import StreamingSettings
from tests.conftest import isolated_settings

#: Invented for this test: no setting reads it.
PROBE = "TESTS_DOTENV_PROBE"
#: A setting the session fixtures leave at its default (None).
READ_TOKEN = "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN"


def test_no_dotenv_is_loaded_even_from_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # As dbt loads one when it is imported and on every dbtRunner.invoke.
    (tmp_path / ".env").write_text(f"{PROBE}=loaded\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    # load_dotenv writes os.environ itself: whatever it sets is gone when the test ends.
    monkeypatch.setenv(PROBE, "")
    monkeypatch.delenv(PROBE)

    found = dotenv.find_dotenv(usecwd=True)
    loaded = dotenv.load_dotenv(found, override=False)

    assert found == str(tmp_path / ".env")
    assert loaded is False
    assert PROBE not in os.environ


@pytest.mark.parametrize("source", ["dotenv", "exported", "exported in lower case"])
def test_settings_made_outside_a_test_read_neither_a_dotenv_nor_an_exported_variable(
    source: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # As whoever runs the suite may have them: a .env where it is launched, or the variable
    # exported in the shell, in any case (pydantic-settings matches names in any case). The value
    # is invented.
    read_token = secrets.token_hex(16)
    name = READ_TOKEN.lower() if source == "exported in lower case" else READ_TOKEN
    if source == "dotenv":
        (tmp_path / ".env").write_text(f"{READ_TOKEN}={read_token}\n", encoding="utf-8")
        monkeypatch.chdir(tmp_path)
    else:
        monkeypatch.setenv(name, read_token)

    settings = isolated_settings(StreamingSettings, control_token=SecretStr(secrets.token_hex(10)))

    assert settings.control_read_token is None
    # Hidden while the settings are built, not removed: the caller's variables are back.
    assert os.environ.get(name) == (None if source == "dotenv" else read_token)
