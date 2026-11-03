import shutil
import subprocess
from importlib.metadata import version
from pathlib import Path

import pytest
from typer.testing import CliRunner

import streamhouse
from streamhouse.cli import app
from streamhouse.contracts import EventType

runner = CliRunner()

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILES = [f"{event_type.value}.v1.json" for event_type in EventType]


def test_package_version_comes_from_installed_metadata() -> None:
    assert streamhouse.__version__ == version("streamhouse")


def test_version_flag_prints_package_version() -> None:
    result = runner.invoke(app, ["--version"])

    assert result.exit_code == 0
    assert result.output.strip() == f"streamhouse {streamhouse.__version__}"


def test_help_exits_zero() -> None:
    result = runner.invoke(app, ["--help"])

    assert result.exit_code == 0
    assert "streamhouse" in result.output.lower()


def test_contracts_without_a_subcommand_lists_its_commands() -> None:
    result = runner.invoke(app, ["contracts"])

    assert "export-schemas" in result.output


def test_export_schemas_writes_one_file_per_event_type_and_lists_them(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"

    result = runner.invoke(app, ["contracts", "export-schemas", "--out", str(out_dir)])

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [str(out_dir / name) for name in SCHEMA_FILES]
    assert sorted(path.name for path in out_dir.iterdir()) == sorted(SCHEMA_FILES)


def test_export_schemas_writes_to_schemas_by_default(tmp_path: Path) -> None:
    # The conftest runs every test from its own temporary directory, so this is "./schemas".
    result = runner.invoke(app, ["contracts", "export-schemas"])

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [f"schemas/{name}" for name in SCHEMA_FILES]
    assert sorted(path.name for path in (tmp_path / "schemas").iterdir()) == sorted(SCHEMA_FILES)


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_make_schemas_runs_the_export_into_the_schemas_directory() -> None:
    result = subprocess.run(
        ["make", "-n", "schemas"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "streamhouse contracts export-schemas --out schemas" in result.stdout
