"""The suite is isolated from the environment of whoever runs it: no ``.env`` reaches it."""

from __future__ import annotations

import os
from pathlib import Path

import dotenv
import pytest

#: Invented for this test: no setting reads it.
PROBE = "TESTS_DOTENV_PROBE"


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
