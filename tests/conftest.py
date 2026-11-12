"""Fixtures shared by every test: isolation from the developer's environment and global state."""

from __future__ import annotations

import logging
import os
from collections.abc import Iterator
from pathlib import Path

import pytest
import structlog

from streamhouse.config import get_settings

# dbt loads a .env into os.environ when it is imported and on every dbtRunner.invoke, looking for
# one from the working directory upwards: from a checkout with a .env, or a worktree inside one,
# the suite would see the variables of whoever runs it. pytest imports this file before any test
# module, and nothing imported above brings dbt in. Assigned, not defaulted, so that a value in
# the caller's environment cannot turn the loading back on.
os.environ["PYTHON_DOTENV_DISABLED"] = "1"


@pytest.fixture(autouse=True)
def _isolated_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    """Hide STREAMHOUSE_* variables and any .env of the working tree from each test."""
    for name in list(os.environ):
        if name.startswith("STREAMHOUSE_"):
            monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
def _restore_logging_state() -> Iterator[None]:
    """Undo any logging configuration a test applies, so later tests start clean."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
    structlog.reset_defaults()
