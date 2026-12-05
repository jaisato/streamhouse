"""House rules of the Airflow image (``docker/airflow/Dockerfile``) and its init job.

`make hadolint` lints the Dockerfile and `make docker-build-airflow` builds it; what is asserted
here is what would break silently: a base tag or a pin that drifts from
``orchestration/versions.py``, a wheel that drags the application's dependencies into Airflow's
environment, a root user, a Docker socket, a pool name that the DAGs do not use.
"""

import json
import re
import secrets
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


def _arg_default(name: str, text: str = DOCKERFILE) -> str:
    match = re.search(rf"^ARG {name}=(\S+)$", text, re.M)
    assert match, f"falta ARG {name} con valor por defecto"
    return match.group(1)


def test_the_build_args_default_to_the_pinned_versions() -> None:
    assert _arg_default("AIRFLOW_IMAGE_TAG") == orchestration_versions.AIRFLOW_IMAGE_TAG
    assert _arg_default("AIRFLOW_VERSION") == orchestration_versions.AIRFLOW_VERSION
    assert (
        _arg_default("AIRFLOW_PROVIDERS_DOCKER_VERSION")
        == orchestration_versions.AIRFLOW_PROVIDERS_DOCKER_VERSION
    )
    assert (
        _arg_default("AIRFLOW_PROVIDERS_POSTGRES_VERSION")
        == orchestration_versions.AIRFLOW_PROVIDERS_POSTGRES_VERSION
    )
    assert _arg_default("UV_VERSION") == versions.UV_VERSION


def test_the_digest_defaults_are_the_ones_of_versions_env() -> None:
    streaming_env = versions.versions_env()
    orch_env = orchestration_versions.versions_env()

    assert _arg_default("AIRFLOW_IMAGE_DIGEST") == orch_env["AIRFLOW_IMAGE_DIGEST"]
    assert _arg_default("AIRFLOW_CONSTRAINTS_SHA256") == orch_env["AIRFLOW_CONSTRAINTS_SHA256"]
    assert _arg_default("UV_IMAGE_DIGEST") == streaming_env["UV_IMAGE_DIGEST"]
    assert _arg_default("PYTHON_IMAGE_DIGEST") == streaming_env["PYTHON_IMAGE_DIGEST"]


def test_the_stages_start_from_the_tags_of_versions_env() -> None:
    froms = [line for line in INSTRUCTIONS if line.startswith("FROM ")]

    assert froms == [
        "FROM ghcr.io/astral-sh/uv:${UV_VERSION}@${UV_IMAGE_DIGEST} AS uv",
        "FROM python:3.12-slim-bookworm@${PYTHON_IMAGE_DIGEST} AS wheel",
        "FROM python:3.12-slim-bookworm@${PYTHON_IMAGE_DIGEST} AS constraints",
        "FROM python:3.12-slim-bookworm@${PYTHON_IMAGE_DIGEST} AS debs",
        "FROM apache/airflow:${AIRFLOW_IMAGE_TAG}@${AIRFLOW_IMAGE_DIGEST}",
    ]


def test_every_from_is_pinned_by_digest() -> None:
    pinned = re.compile(r"^FROM \S+@(?:\$\{\w+_DIGEST\}|sha256:[0-9a-f]{64})(?: AS \w+)?$")
    froms = [line for line in INSTRUCTIONS if line.startswith("FROM ")]

    assert len(froms) == 5
    assert [line for line in froms if not pinned.fullmatch(line)] == []


def test_the_airflow_constraints_are_checked_by_hash() -> None:
    constraints = _stage("constraints")

    assert any(
        line.startswith("ADD --checksum=sha256:${AIRFLOW_CONSTRAINTS_SHA256} ")
        and "constraints-${AIRFLOW_VERSION}/constraints-3.12.txt /constraints/official.txt" in line
        for line in constraints
    )


def test_the_images_carry_version_revision_and_licenses() -> None:
    runtime_raw = DOCKERFILE.split("\nFROM ")[-1]
    labels = " ".join(line for line in RUNTIME if line.startswith("LABEL "))

    assert _arg_default("VERSION", runtime_raw) == "dev"
    assert _arg_default("REVISION", runtime_raw) == "unknown"
    assert 'org.opencontainers.image.version="${VERSION}"' in labels
    assert 'org.opencontainers.image.revision="${REVISION}"' in labels
    assert 'org.opencontainers.image.licenses="MIT"' in labels


def test_the_wheel_is_built_with_uv() -> None:
    wheel = _instructions(DOCKERFILE.split("AS wheel")[1].split("\nFROM ")[0])

    assert "COPY --from=uv /uv /bin/" in wheel
    assert any("uv build --wheel" in line for line in wheel)


def test_airflow_and_both_providers_are_pinned_to_the_orchestration_versions() -> None:
    installs = [line for line in RUNTIME if "pip install" in line]

    assert len(installs) == 2
    assert all("--no-cache-dir" in line for line in installs)
    assert '"apache-airflow==${AIRFLOW_VERSION}"' in installs[0]
    assert '"apache-airflow-providers-docker==${AIRFLOW_PROVIDERS_DOCKER_VERSION}"' in installs[0]
    assert (
        '"apache-airflow-providers-postgres==${AIRFLOW_PROVIDERS_POSTGRES_VERSION}"' in installs[0]
    )
    # No extra: an extra would pull providers that no pin and no constraint covers.
    assert "[postgres]" not in DOCKERFILE


def _stage(name: str) -> list[str]:
    return _instructions(DOCKERFILE.split(f"AS {name}\n")[1].split("\nFROM ")[0])


def test_the_rest_of_the_resolution_follows_airflows_official_constraints() -> None:
    constraints = " ".join(_stage("constraints"))
    install = next(line for line in RUNTIME if "pip install" in line)

    assert (
        "https://raw.githubusercontent.com/apache/airflow/"
        "constraints-${AIRFLOW_VERSION}/constraints-3.12.txt" in constraints
    )
    # Our three pins win over the constraints: their lines are removed from the file.
    for package in (
        "apache-airflow",
        "apache-airflow-providers-docker",
        "apache-airflow-providers-postgres",
    ):
        assert package in constraints
    assert "from=constraints" in install
    assert "--constraint " in install


def test_certifi_and_pip_are_pinned_ahead_of_what_airflow_ships() -> None:
    # CVE-2026-144304 (fixed in certifi 2026.10.18): the official constraints pin an affected
    # certifi and the pip of the base image vendors another one, which pip 26.2.2 replaces. The
    # certifi pin only wins because its line is filtered out of the constraints.
    install = next(line for line in RUNTIME if "pip install" in line)
    filtered = next(line for line in _stage("constraints") if line.startswith("RUN grep -v "))
    certifi = re.search(r'"certifi==(\d+)\.(\d+)\.(\d+)"', install)
    pip = re.search(r'"pip==(\d+)\.(\d+)\.(\d+)"', install)

    assert certifi
    assert pip
    assert tuple(map(int, certifi.groups())) >= (2026, 10, 18)
    assert tuple(map(int, pip.groups())) >= (26, 2, 2)
    assert "|certifi)==" in filtered


def test_the_debian_fixes_are_downloaded_at_exact_versions_by_the_python_image() -> None:
    # The apt of the Airflow image (2.6.1) is the one CVE-2026-109518 is about, so the fixed
    # packages are fetched by the apt of the python image, the same Debian 12, in its own stage.
    download = next(line for line in _stage("debs") if "apt-get download " in line)
    packages = download.split("apt-get download ")[1].split(" && ")[0].split()
    app = re.sub(r"\\\n\s*", " ", (ROOT / "Dockerfile").read_text())
    app_packages = app.split(" --only-upgrade ")[1].split(" && ")[0].split()

    assert [p for p in packages if not re.fullmatch(r"[a-z0-9.+-]+=\d[^\s=]*", p)] == []
    # The application image upgrades the same linux-pam, zstd and zlib; only apt itself is extra.
    extra = {p.split("=")[0] for p in set(packages) - set(app_packages)}
    assert extra == {"apt", "apt-transport-https", "apt-utils", "libapt-pkg6.0"}
    assert set(app_packages) <= set(packages)


def test_root_only_installs_the_downloaded_fixes_and_without_network() -> None:
    root = RUNTIME.index("USER 0")

    assert " ".join(RUNTIME[root + 1].split()) == (
        "RUN --network=none --mount=type=bind,from=debs,source=/debs,target=/tmp/debs "
        "apt-get install --yes --no-install-recommends --only-upgrade /tmp/debs/*.deb"
    )
    assert RUNTIME[root + 2] == "USER 50000"
    assert sum("apt-get" in line for line in RUNTIME) == 1


def test_pip_check_runs_before_the_wheel_without_dependencies() -> None:
    # The wheel is installed with --no-deps on purpose, so `pip check` would fail after it: it
    # validates Airflow's own resolution first and the build stops if it is inconsistent.
    runs = [line for line in RUNTIME if line.startswith("RUN ")]
    check = next(i for i, line in enumerate(runs) if line == "RUN pip check")
    wheel = next(i for i, line in enumerate(runs) if "--no-deps" in line)
    airflow = next(i for i, line in enumerate(runs) if "apache-airflow==" in line)

    assert airflow < check < wheel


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


def test_the_image_has_the_auth_directory_for_the_passwords_volume() -> None:
    # A new named volume copies the ownership of the directory it is mounted on: created here, by
    # the airflow user, airflow-init (uid 50000) can write the passwords file into airflow-auth.
    runs = [line for line in RUNTIME if line.startswith("RUN mkdir")]
    copy_dags = next(i for i, line in enumerate(RUNTIME) if line.endswith("/opt/airflow/dags"))

    assert runs == ["RUN mkdir -p /opt/airflow/auth"]
    assert RUNTIME.index(runs[0]) > copy_dags


def test_the_image_ends_as_the_airflow_user() -> None:
    users = [line for line in RUNTIME if line.startswith("USER ")]
    last_layer = max(i for i, line in enumerate(RUNTIME) if line.startswith(("RUN ", "COPY ")))

    # Root (0) covers one step, the Debian security fixes; pip and the rest run as airflow (50000).
    assert users == ["USER 0", "USER 50000", "USER airflow"]
    assert RUNTIME.index("USER 50000") < next(i for i, x in enumerate(RUNTIME) if "pip " in x)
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


def test_the_init_job_creates_the_passwords_file_private_from_the_start() -> None:
    # No window with default permissions: the file is born 0600, not chmod-ed after writing.
    text = INIT.read_text()

    assert "os.open(" in text
    assert "os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600" in text
    assert "os.fchmod(" in text
    assert 'open(sys.argv[1], "w"' not in text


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


def secrets_hex(demo_password: str) -> str:
    """The random part of the demo password built in the test (between the quotes)."""
    return demo_password.split('"')[1]


def test_the_init_job_writes_the_passwords_file_privately_and_without_echoing_them(
    tmp_path: Path,
) -> None:
    passwords = tmp_path / "auth" / "passwords.json"
    passwords.parent.mkdir()
    passwords.write_text("old")
    passwords.chmod(0o644)  # a previous run left it readable: it must end private anyway
    # Built at run time (never literals a scanner could mistake for a real credential); the demo one
    # keeps a quote and a space so the JSON escaping is exercised.
    admin_password = "admin-" + secrets.token_hex(4)
    demo_password = 'demo "' + secrets.token_hex(4) + '"'

    result = _run_init(
        tmp_path,
        AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=str(passwords),
        AIRFLOW_ADMIN_PASSWORD=admin_password,
        AIRFLOW_DEMO_PASSWORD=demo_password,
    )

    assert result.returncode == 0, result.stderr
    assert json.loads(passwords.read_text()) == {
        "admin": admin_password,
        "demo": demo_password,
    }
    assert passwords.stat().st_mode & 0o077 == 0
    output = result.stdout + result.stderr
    assert admin_password not in output
    assert secrets_hex(demo_password) not in output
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
