"""Fixtures shared by the quality tests: one real Gold build for the whole session."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import pytest
from typer.testing import CliRunner

from streamhouse.cli import app


@dataclass(frozen=True)
class Gold:
    root: Path
    exit_code: int
    output: str


@pytest.fixture(scope="session")
def gold(tmp_path_factory: pytest.TempPathFactory) -> Gold:
    """One real ``gold build --target ci`` for the session: marts in ``<tmp>/target/gold``.

    Built in its own directory, as in ``tests/unit/gold/test_marts.py``, and shared by the modules
    that read Gold (``test_frames`` and ``test_suites``).
    """
    root = tmp_path_factory.mktemp("gold")
    with pytest.MonkeyPatch.context() as patch:
        for name in list(os.environ):
            if name.startswith("STREAMHOUSE_"):
                patch.delenv(name)
        patch.chdir(root)
        patch.setenv("DBT_TARGET_PATH", str(root / "dbt-target"))
        patch.setenv("DBT_LOG_PATH", str(root / "dbt-logs"))
        result = CliRunner().invoke(app, ["gold", "build", "--target", "ci"])
    return Gold(root / "target" / "gold", result.exit_code, result.output)
