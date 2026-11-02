"""Behaviour of scripts/gen-env.sh: fills secrets, keeps the rest, never overwrites by accident."""

import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def project(tmp_path: Path) -> Path:
    (tmp_path / "scripts").mkdir()
    shutil.copy(ROOT / "scripts" / "gen-env.sh", tmp_path / "scripts" / "gen-env.sh")
    shutil.copy(ROOT / ".env.example", tmp_path / ".env.example")
    return tmp_path


def _run(project: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(project / "scripts" / "gen-env.sh"), *args],
        capture_output=True,
        text=True,
        check=True,
    )


def test_fills_every_empty_secret_with_random_hex(project: Path) -> None:
    _run(project)

    env = (project / ".env").read_text()
    secrets = re.findall(
        r"^(POSTGRES_PASSWORD|STREAMHOUSE_\w+_(?:PASSWORD|KEY)|AIRFLOW_DB_PASSWORD)=(.*)$",
        env,
        re.M,
    )
    assert len(secrets) == 5
    assert all(re.fullmatch(r"[0-9a-f]{48}", value) for _, value in secrets)
    assert len({value for _, value in secrets}) == 5


def test_keeps_optional_values_and_comments(project: Path) -> None:
    _run(project)

    env = (project / ".env").read_text()
    assert "COMPOSE_PROFILES=core" in env
    assert env.count("#") == (project / ".env.example").read_text().count("#")


def test_env_file_is_private(project: Path) -> None:
    _run(project)

    assert stat.S_IMODE((project / ".env").stat().st_mode) == 0o600


def test_existing_env_is_not_overwritten_without_force(project: Path) -> None:
    (project / ".env").write_text("POSTGRES_PASSWORD=mine\n")

    _run(project)
    assert (project / ".env").read_text() == "POSTGRES_PASSWORD=mine\n"

    _run(project, "--force")
    assert "POSTGRES_PASSWORD=mine" not in (project / ".env").read_text()
