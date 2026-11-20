"""Static structural checks on the Databricks bundle, CLI pin and Makefile targets."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
BUNDLE = ROOT / "databricks" / "databricks.yml"
CLI_ENV = ROOT / "databricks" / "cli.env"
INSTALL_SCRIPT = ROOT / "scripts" / "install-databricks-cli.sh"
MAKEFILE = ROOT / "Makefile"
PYPROJECT = ROOT / "pyproject.toml"


def _load_bundle() -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load(BUNDLE.read_text(encoding="utf-8"))
    return data


def _parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def _dbt_core_pin() -> str:
    pyproject = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    quality_deps: list[str] = pyproject["project"]["optional-dependencies"]["quality"]
    for dep in quality_deps:
        if dep.startswith("dbt-core=="):
            return dep
    raise AssertionError("dbt-core pin not found in pyproject.toml")


def test_bundle_contains_no_workspace_host_ids_or_tokens() -> None:
    content = "\n".join(
        line
        for line in BUNDLE.read_text(encoding="utf-8").splitlines()
        if not line.lstrip().startswith("#")
    )

    for forbidden in (
        "host:",
        "workspace_id",
        "token",
        "cloud.databricks.com",
        "azuredatabricks.net",
        "dapi",
    ):
        assert forbidden not in content.lower(), f"Forbidden token {forbidden!r} in databricks.yml"
    assert not re.search(r"\b[0-9a-f]{16}\b", content), "Found 16-hex ID literal in databricks.yml"


def test_bundle_environments_tasks_and_sync_paths_match_contract() -> None:
    bundle = _load_bundle()

    assert bundle["bundle"]["name"] == "streamhouse"
    assert "../dbt" in bundle["sync"]["paths"]
    assert "dev" in bundle["targets"]
    assert "free" in bundle["targets"]
    assert bundle["targets"]["dev"]["mode"] == "development"

    job = bundle["resources"]["jobs"]["streamhouse_parity"]
    assert job["max_concurrent_runs"] == 1
    envs = {env["environment_key"]: env["spec"] for env in job["environments"]}
    assert set(envs) == {"spark", "dbt"}
    assert envs["spark"]["environment_version"] == "6"
    assert envs["dbt"]["environment_version"] == "6"

    spark_deps = " ".join(envs["spark"]["dependencies"]).lower()
    for forbidden in ("pyspark", "delta-spark", "databricks-connect", "duckdb"):
        assert forbidden not in spark_deps
    assert "../dist/*.whl" in envs["spark"]["dependencies"]
    assert "--clear" in bundle["artifacts"]["streamhouse"]["build"]

    dbt_deps = set(envs["dbt"]["dependencies"])
    assert "dbt-databricks==1.13.0" in dbt_deps
    assert _dbt_core_pin() in dbt_deps

    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert list(tasks) == ["load", "aggregate", "gold", "parity"]
    for name, task in tasks.items():
        assert task["environment_key"] in envs, name
        assert task["max_retries"] == 0, name
        assert task["timeout_seconds"] <= 1800, name

    assert tasks["gold"]["dbt_task"]["warehouse_id"] == "${var.warehouse_id}"
    assert tasks["gold"]["dbt_task"]["catalog"] == "${var.catalog}"


def test_cli_pin_installer_and_makefile_dab_targets() -> None:
    env = _parse_env(CLI_ENV)
    assert re.fullmatch(r"\d+\.\d+\.\d+", env["DATABRICKS_CLI_VERSION"])
    assert re.fullmatch(r"[0-9a-f]{64}", env["DATABRICKS_CLI_SHA256"])

    script_text = INSTALL_SCRIPT.read_text(encoding="utf-8")
    assert "databricks/cli.env" in script_text
    assert "sha256sum -c" in script_text
    assert "set -x" not in script_text

    makefile = MAKEFILE.read_text(encoding="utf-8")
    for target in (
        "dab-cli",
        "dab-sample",
        "dab-expected",
        "dab-upload",
        "dab-validate",
        "dab-deploy",
        "dab-run",
        "dab-parity",
        "dab-destroy",
    ):
        assert re.search(rf"^\.PHONY:.* {re.escape(target)}( |$)", makefile, re.M), target
        assert re.search(rf"^{re.escape(target)}:", makefile, re.M), target
