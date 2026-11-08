"""House rules of the Airflow image (``docker/airflow/Dockerfile``) and its init job.

`make hadolint` lints the Dockerfile and `make docker-build-airflow` builds it; what is asserted
here is what would break silently: a base tag or a pin that drifts from
``orchestration/versions.py``, a wheel that drags the application's dependencies into Airflow's
environment, a root user, a Docker socket, a pool name that the DAGs do not use.
"""

import json
import re
import subprocess
from pathlib import Path

import pytest

from streamhouse.orchestration import schedules
from streamhouse.orchestration import versions as orchestration_versions
from streamhouse.streaming import versions

ROOT = Path(__file__).resolve().parents[2]
AIRFLOW_DIR = ROOT / "docker" / "airflow"
DOCKERFILE = (AIRFLOW_DIR / "Dockerfile").read_text()
INIT = AIRFLOW_DIR / "init.sh"


def _instructions(text: str) -> list[str]:
    """Return the instructions with their continuation lines joined."""
    joined = re.sub(r"\\\n\s*", " ", text)
    return [
        line.strip()
        for line in joined.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


INSTRUCTIONS = _instructions(DOCKERFILE)
RUNTIME = _instructions(DOCKERFILE.split("\nFROM ")[-1])


def _arg_default(name: str) -> str:
    match = re.search(rf"^ARG {name}=(\S+)$", DOCKERFILE, re.M)
    assert match, f"falta ARG {name} con valor por defecto"
    return match.group(1)


def test_the_build_args_default_to_the_pinned_versions() -> None:
    assert _arg_default("AIRFLOW_IMAGE_TAG") == orchestration_versions.AIRFLOW_IMAGE_TAG
    assert _arg_default("AIRFLOW_VERSION") == orchestration_versions.AIRFLOW_VERSION
    assert (
        _arg_default("AIRFLOW_PROVIDERS_DOCKER_VERSION")
        == orchestration_versions.AIRFLOW_PROVIDERS_DOCKER_VERSION
    )
    assert _arg_default("UV_VERSION") == versions.UV_VERSION


def test_the_stages_start_from_the_tags_of_versions_env() -> None:
    froms = [line for line in INSTRUCTIONS if line.startswith("FROM ")]

    assert froms == [
        "FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv",
        "FROM python:3.12-slim-bookworm AS wheel",
        "FROM apache/airflow:${AIRFLOW_IMAGE_TAG}",
    ]


def test_the_wheel_is_built_with_uv() -> None:
    wheel = _instructions(DOCKERFILE.split("AS wheel")[1].split("\nFROM ")[0])

    assert "COPY --from=uv /uv /bin/" in wheel
    assert any("uv build --wheel" in line for line in wheel)


def test_airflow_and_the_docker_provider_are_pinned_to_the_orchestration_versions() -> None:
    installs = [line for line in RUNTIME if "pip install" in line]

    assert len(installs) == 2
    assert all("--no-cache-dir" in line for line in installs)
    assert '"apache-airflow[postgres]==${AIRFLOW_VERSION}"' in installs[0]
    assert '"apache-airflow-providers-docker==${AIRFLOW_PROVIDERS_DOCKER_VERSION}"' in installs[0]


def test_the_project_wheel_brings_no_dependencies() -> None:
    # Only the stdlib-only orchestration package is used inside Airflow: pydantic, pyspark and the
    # rest of the application's dependencies must not reach (or upgrade) Airflow's environment.
    installs = [line for line in RUNTIME if "pip install" in line]

    assert "--no-deps" in installs[1]
    assert "from=wheel" in installs[1]
    assert re.search(r"\S+\.whl", installs[1])


def test_the_dags_and_the_init_job_are_baked_in() -> None:
    copies = [line for line in RUNTIME if line.startswith("COPY ")]

    assert any(line.endswith("airflow/dags /opt/airflow/dags") for line in copies)
    assert any("docker/airflow/init.sh" in line for line in copies)


def test_the_image_ends_as_the_airflow_user() -> None:
    users = [line for line in RUNTIME if line.startswith("USER ")]
    last_layer = max(i for i, line in enumerate(RUNTIME) if line.startswith(("RUN ", "COPY ")))

    assert users == ["USER airflow"]
    assert RUNTIME.index("USER airflow") > last_layer


def test_no_docker_socket_reaches_the_image() -> None:
    assert "docker.sock" not in DOCKERFILE
    assert "docker.sock" not in INIT.read_text()


def test_the_image_carries_the_oci_labels() -> None:
    labels = " ".join(line for line in RUNTIME if line.startswith("LABEL "))
    for key in ("source", "title", "description"):
        assert f"org.opencontainers.image.{key}=" in labels


# --- Build context: its own ignore file, closed by default -------------------------------------


def _ignore_patterns() -> list[str]:
    lines = (AIRFLOW_DIR / "Dockerfile.dockerignore").read_text().splitlines()
    return [line.strip() for line in lines if line.strip() and not line.startswith("#")]


def _copied_from_context() -> set[str]:
    sources: set[str] = set()
    for line in INSTRUCTIONS:
        if line.startswith("COPY ") and "--from=" not in line:
            words = [word for word in line.split()[1:] if not word.startswith("--")]
            sources.update(word.rstrip("/") for word in words[:-1])
    return sources


def test_the_build_context_opens_only_what_the_dockerfile_copies() -> None:
    patterns = _ignore_patterns()
    opened = {p.removeprefix("!").rstrip("/") for p in patterns if p.startswith("!")}

    assert patterns[0] == "*"
    assert opened == _copied_from_context()
    assert {"src", "airflow/dags", "docker/airflow/init.sh"} <= opened
    assert ".env" not in opened


# --- init.sh -----------------------------------------------------------------------------------


def test_the_init_job_stops_at_the_first_error() -> None:
    text = INIT.read_text()

    assert text.startswith("#!/usr/bin/env bash\n")
    assert "set -euo pipefail" in text


def test_the_init_job_migrates_the_database_before_anything_else() -> None:
    commands = [
        line.strip() for line in INIT.read_text().splitlines() if line.startswith("airflow ")
    ]

    assert commands[0] == "airflow db migrate"


def test_the_init_job_creates_the_pools_the_dags_use() -> None:
    pools = re.findall(r"^airflow pools set (\S+) (\d+) ", INIT.read_text(), re.M)

    assert pools == [(schedules.CONTROL_PLANE_POOL, "1"), (schedules.DOCKER_TASKS_POOL, "1")]


def _run_init(tmp_path: Path, **env: str) -> subprocess.CompletedProcess[str]:
    # A fake `airflow` on PATH records its arguments; everything else is the real script.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "airflow"
    fake.write_text('#!/usr/bin/env bash\necho "$*" >> "$AIRFLOW_CALLS"\n')
    fake.chmod(0o755)
    return subprocess.run(
        ["bash", str(INIT)],
        capture_output=True,
        text=True,
        check=False,
        env={
            "PATH": f"{bin_dir}:/usr/bin:/bin",
            "AIRFLOW_CALLS": str(tmp_path / "calls.txt"),
            **env,
        },
    )


def test_the_init_job_writes_the_passwords_file_privately_and_without_echoing_them(
    tmp_path: Path,
) -> None:
    passwords = tmp_path / "auth" / "passwords.json"

    result = _run_init(
        tmp_path,
        AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=str(passwords),
        AIRFLOW_ADMIN_PASSWORD="s3cr3t-admin",
        AIRFLOW_DEMO_PASSWORD='s3cr3t "demo"',
    )

    assert result.returncode == 0, result.stderr
    assert json.loads(passwords.read_text()) == {
        "admin": "s3cr3t-admin",
        "demo": 's3cr3t "demo"',
    }
    assert passwords.stat().st_mode & 0o077 == 0
    assert "s3cr3t" not in result.stdout + result.stderr
    calls = (tmp_path / "calls.txt").read_text().splitlines()
    assert calls[0] == "db migrate"
    assert [call.split()[:3] for call in calls[1:]] == [
        ["pools", "set", schedules.CONTROL_PLANE_POOL],
        ["pools", "set", schedules.DOCKER_TASKS_POOL],
    ]


@pytest.mark.parametrize(
    "missing",
    [
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE",
        "AIRFLOW_ADMIN_PASSWORD",
        "AIRFLOW_DEMO_PASSWORD",
    ],
)
def test_the_init_job_fails_before_migrating_without_its_variables(
    tmp_path: Path, missing: str
) -> None:
    env = {
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE": str(tmp_path / "passwords.json"),
        "AIRFLOW_ADMIN_PASSWORD": "a",
        "AIRFLOW_DEMO_PASSWORD": "d",
    }
    del env[missing]

    result = _run_init(tmp_path, **env)

    assert result.returncode != 0
    assert missing in result.stderr
    assert not (tmp_path / "calls.txt").exists()
