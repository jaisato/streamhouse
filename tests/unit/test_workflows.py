"""House rules of the GitHub Actions workflows, checked statically.

A workflow cannot be tried before it is pushed and, in a private repository, every run is paid
minutes: the rules the CI relies on are asserted here, where checking them is free.
"""

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
PINNED_ACTION = re.compile(r"uses:\s+[\w./-]+@[0-9a-f]{40}\s+#\s+v\d+(?:\.\d+)*\s*$")

all_workflows = pytest.mark.parametrize("path", WORKFLOWS, ids=lambda path: path.name)


def _load(name: str) -> dict[str, Any]:
    workflow: dict[str, Any] = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text())
    # YAML 1.1 reads the key `on` as the boolean True.
    workflow["on"] = workflow.pop(True)
    return workflow


def test_the_workflows_are_found() -> None:
    assert {path.name for path in WORKFLOWS} >= {"ci.yml", "integration.yml"}


@all_workflows
def test_workflow_grants_no_permissions_by_default(path: Path) -> None:
    assert _load(path.name)["permissions"] == {}


@all_workflows
def test_every_job_has_a_timeout_and_can_only_read_the_repository(path: Path) -> None:
    for name, job in _load(path.name)["jobs"].items():
        assert isinstance(job.get("timeout-minutes"), int), f"{name} sin timeout-minutes"
        assert job["permissions"] == {"contents": "read"}, f"{name} con permisos de más"


@all_workflows
def test_actions_are_pinned_to_a_commit_with_their_version_in_a_comment(path: Path) -> None:
    uses = [line.strip() for line in path.read_text().splitlines() if "uses:" in line]

    assert uses
    assert [line for line in uses if not PINNED_ACTION.search(line)] == []


@all_workflows
def test_checkout_does_not_leave_credentials_behind(path: Path) -> None:
    steps = [step for job in _load(path.name)["jobs"].values() for step in job["steps"]]
    checkouts = [step for step in steps if step.get("uses", "").startswith("actions/checkout@")]

    assert checkouts
    assert all(step["with"]["persist-credentials"] is False for step in checkouts)


@all_workflows
def test_a_newer_run_cancels_the_one_in_progress(path: Path) -> None:
    assert _load(path.name)["concurrency"]["cancel-in-progress"] is True


def test_integration_runs_only_on_main_when_something_it_covers_changes_and_by_hand() -> None:
    # Not on pull requests: the integration job is the costly one (ADR-0002).
    triggers = _load("integration.yml")["on"]

    assert set(triggers) == {"push", "workflow_dispatch"}
    assert triggers["push"] == {
        "branches": ["main"],
        "paths": [
            "src/**",
            "tests/integration/**",
            "tests/conftest.py",
            "uv.lock",
            "compose*.yaml",
            "deploy/**",
            ".github/workflows/integration.yml",
        ],
    }


def test_integration_has_a_single_job_that_runs_the_integration_tests() -> None:
    jobs = _load("integration.yml")["jobs"]

    assert list(jobs) == ["integration"]
    assert jobs["integration"]["timeout-minutes"] == 25
    assert (
        jobs["integration"]["steps"][-1]["run"] == "uv run pytest -m integration tests/integration"
    )


def test_integration_pulls_the_images_of_compose_before_running_the_tests() -> None:
    # On a clean runner the tests would pull the images while they start their containers: the
    # time is not predictable, and the Kafka container, whose host port is picked before the pull,
    # may find it taken by the time Docker binds it.
    steps = _load("integration.yml")["jobs"]["integration"]["steps"]
    pulls = [
        (index, line.removeprefix("docker pull ").strip())
        for index, step in enumerate(steps)
        for line in step.get("run", "").splitlines()
        if line.startswith("docker pull ")
    ]
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]

    assert {image for _, image in pulls} == {
        services[name]["image"] for name in ("kafka", "objectstore", "postgres")
    }
    assert max(index for index, _ in pulls) < len(steps) - 1  # the tests are the last step
