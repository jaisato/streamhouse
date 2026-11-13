"""Fixtures shared by every test: isolation from the developer's environment and global state."""

from __future__ import annotations

import logging
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import structlog
from pydantic_settings import BaseSettings

from streamhouse.config import get_settings

# dbt loads a .env into os.environ when it is imported and on every dbtRunner.invoke, looking for
# one from the working directory upwards: from a checkout with a .env, or a worktree inside one,
# the suite would see the variables of whoever runs it. pytest imports this file before any test
# module, and nothing imported above brings dbt in. Assigned, not defaulted, so that a value in
# the caller's environment cannot turn the loading back on.
os.environ["PYTHON_DOTENV_DISABLED"] = "1"


def hide_streamhouse_variables(patch: pytest.MonkeyPatch) -> None:
    """Remove every ``STREAMHOUSE_*`` variable through ``patch``, which puts them back on undo.

    In any case: pydantic-settings matches the variables' names regardless of case. Also for what
    runs outside a test in its own ``MonkeyPatch.context()`` (a session or module build of Gold).
    """
    for name in list(os.environ):
        if name.upper().startswith("STREAMHOUSE_"):
            patch.delenv(name)


def isolated_settings[S: BaseSettings](cls: type[S], **values: Any) -> S:
    """``cls(**values)`` from neither a ``.env`` nor the ``STREAMHOUSE_*`` variables of the caller.

    For settings made outside a test (a session or module fixture, a module constant), which
    :func:`_isolated_environment` does not cover: the variables are hidden only while they are
    built.
    """
    with pytest.MonkeyPatch.context() as patch:
        hide_streamhouse_variables(patch)
        return cls(_env_file=None, **values)


@pytest.fixture(autouse=True)
def _isolated_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    """Hide STREAMHOUSE_* variables and any .env of the working tree from each test."""
    hide_streamhouse_variables(monkeypatch)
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
