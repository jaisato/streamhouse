from importlib.metadata import version

from typer.testing import CliRunner

import streamhouse
from streamhouse.cli import app

runner = CliRunner()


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
