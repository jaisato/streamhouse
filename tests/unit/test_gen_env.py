"""Behaviour of scripts/gen-env.sh: fills secrets, keeps the rest, never overwrites by accident."""

import base64
import os
import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
BASH = shutil.which("bash") or "/bin/bash"
# What the script needs besides ``openssl`` and the shell's own builtins.
TOOLS = ("dirname", "mktemp", "mv", "rm")


@pytest.fixture
def project(tmp_path: Path) -> Path:
    proj = tmp_path / "repo"
    (proj / "scripts").mkdir(parents=True)
    (proj / "deploy").mkdir(parents=True)
    shutil.copy(ROOT / "scripts" / "gen-env.sh", proj / "scripts" / "gen-env.sh")
    shutil.copy(ROOT / ".env.example", proj / ".env.example")
    prod_example = ROOT / "deploy" / "env.production.example"
    if prod_example.is_file():
        shutil.copy(prod_example, proj / "deploy" / "env.production.example")
    return proj


def _run(project: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(project / "scripts" / "gen-env.sh"), *args],
        capture_output=True,
        text=True,
        check=True,
    )


def _run_with_path(project: Path, path: str, *args: str) -> subprocess.CompletedProcess[str]:
    """Run the script with exactly ``path`` as its PATH, without failing on a non-zero exit."""
    return subprocess.run(
        [BASH, str(project / "scripts" / "gen-env.sh"), *args],
        env={"PATH": path},
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.fixture
def path_without_openssl(tmp_path: Path) -> str:
    """A PATH with the tools the script needs and no ``openssl``."""
    tools = tmp_path / "tools"
    tools.mkdir()
    for name in TOOLS:
        found = shutil.which(name)
        assert found, name
        (tools / name).symlink_to(found)
    return str(tools)


@pytest.fixture
def path_with_broken_openssl(tmp_path: Path) -> str:
    """A PATH whose first ``openssl`` fails with 127, as a broken installation does."""
    broken = tmp_path / "broken"
    broken.mkdir()
    openssl = broken / "openssl"
    openssl.write_text("#!/bin/sh\necho 'openssl: simulated failure' >&2\nexit 127\n")
    openssl.chmod(0o755)
    return f"{broken}{os.pathsep}/usr/bin{os.pathsep}/bin"


def _env_files(project: Path) -> list[str]:
    """Names of the ``.env*`` files in the project: a leftover temporary file would show up."""
    return sorted(path.name for path in project.glob(".env*"))


def _secret_names(project: Path) -> list[str]:
    """Names of the variables of the example's secrets section, in order."""
    names: list[str] = []
    in_secrets = False
    for line in (project / ".env.example").read_text().splitlines():
        if line.startswith("# ---"):
            in_secrets = line.startswith("# --- Obligatorias")
        elif in_secrets and (match := re.fullmatch(r"([A-Z0-9_]+)=", line)):
            names.append(match.group(1))
    return names


def _generated(project: Path) -> dict[str, str]:
    env = dict(re.findall(r"^([A-Z0-9_]+)=(.*)$", (project / ".env").read_text(), re.M))
    return {name: env[name] for name in _secret_names(project)}


def test_the_secrets_section_holds_the_secrets_of_the_stack(project: Path) -> None:
    assert _secret_names(project) == [
        "POSTGRES_PASSWORD",
        "STREAMHOUSE_DB_PASSWORD",
        "AIRFLOW_DB_PASSWORD",
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
        "STREAMHOUSE_PRODUCER_PEPPER",
        "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
        # Optional in compose (a .env made before it still works), generated with the others.
        "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN",
        "STREAMHOUSE_API_KEY_PEPPER",
        "STREAMHOUSE_API_METRICS_TOKEN",
        "AIRFLOW_FERNET_KEY",
        "AIRFLOW_JWT_SECRET",
        "AIRFLOW_API_SECRET_KEY",
        "AIRFLOW_ADMIN_PASSWORD",
        "AIRFLOW_DEMO_PASSWORD",
    ]


def test_fills_every_empty_secret_with_random_hex_but_the_fernet_key(project: Path) -> None:
    _run(project)

    secrets = _generated(project)
    hex_secrets = {k: v for k, v in secrets.items() if not k.endswith("_FERNET_KEY")}
    assert len(hex_secrets) == 14
    assert all(re.fullmatch(r"[0-9a-f]{48}", value) for value in hex_secrets.values())
    assert len(set(secrets.values())) == len(secrets)


def test_the_fernet_key_is_a_valid_url_safe_key_of_32_bytes(project: Path) -> None:
    _run(project)

    key = _generated(project)["AIRFLOW_FERNET_KEY"]
    assert len(key) == 44
    assert re.fullmatch(r"[A-Za-z0-9_-]{43}=", key)
    assert len(base64.urlsafe_b64decode(key)) == 32


def test_two_runs_give_different_fernet_keys(project: Path) -> None:
    _run(project)
    first = _generated(project)["AIRFLOW_FERNET_KEY"]
    _run(project, "--force")

    assert _generated(project)["AIRFLOW_FERNET_KEY"] != first


def test_the_generated_values_are_never_printed(project: Path) -> None:
    result = _run(project)

    for value in _generated(project).values():
        assert value not in result.stdout + result.stderr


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


def test_a_successful_run_leaves_no_temporary_file_behind(project: Path) -> None:
    _run(project)

    assert _env_files(project) == [".env", ".env.example"]


def test_force_makes_an_env_that_was_world_readable_private_again(project: Path) -> None:
    env = project / ".env"
    env.write_text("POSTGRES_PASSWORD=mine\n")
    env.chmod(0o644)

    _run(project, "--force")

    assert stat.S_IMODE(env.stat().st_mode) == 0o600
    assert "POSTGRES_PASSWORD=mine" not in env.read_text()


def test_without_openssl_it_fails_with_a_clear_message_and_creates_nothing(
    project: Path, path_without_openssl: str
) -> None:
    result = _run_with_path(project, path_without_openssl)

    assert result.returncode != 0
    assert "falta openssl" in result.stderr
    assert "creado" not in result.stdout + result.stderr
    assert _env_files(project) == [".env.example"]


def test_an_openssl_that_fails_aborts_without_leaving_an_env_with_empty_secrets(
    project: Path, path_with_broken_openssl: str
) -> None:
    result = _run_with_path(project, path_with_broken_openssl)

    assert result.returncode != 0
    assert "openssl no pudo generar un secreto" in result.stderr  # the script's own message
    assert "creado" not in result.stdout + result.stderr
    assert _env_files(project) == [".env.example"]  # no .env, no temporary file


def test_a_failure_halfway_does_not_touch_the_env_that_force_was_going_to_replace(
    project: Path, path_with_broken_openssl: str
) -> None:
    env = project / ".env"
    env.write_text("POSTGRES_PASSWORD=mine\n")

    result = _run_with_path(project, path_with_broken_openssl, "--force")

    assert result.returncode != 0
    assert env.read_text() == "POSTGRES_PASSWORD=mine\n"
    assert _env_files(project) == [".env", ".env.example"]


def _run_unchecked(project: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [BASH, str(project / "scripts" / "gen-env.sh"), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_production_refuses_path_inside_repository_or_existing_without_force(
    project: Path, tmp_path: Path
) -> None:
    in_repo = _run_unchecked(project, "--production", "--out", str(project / "prod.env"))
    assert in_repo.returncode != 0
    assert not (project / "prod.env").exists()

    out = tmp_path / "external" / "prod.env"
    out.parent.mkdir(parents=True)
    out.write_text("EXISTING=1\n", encoding="utf-8")

    existing = _run_unchecked(project, "--production", "--out", str(out))
    assert existing.returncode != 0
    assert out.read_text(encoding="utf-8") == "EXISTING=1\n"

    forced = _run_unchecked(
        project,
        "--production",
        "--out",
        str(out),
        "--domain",
        "streamhouse.example.test",
        "--acme-email",
        "ops@streamhouse.example.test",
        "--force",
    )
    assert forced.returncode == 0, forced.stderr


def test_production_generates_0600_env_with_distinct_secrets_and_options(
    project: Path, tmp_path: Path
) -> None:
    out = tmp_path / "external" / "prod.env"
    res = _run_unchecked(
        project,
        "--production",
        "--out",
        str(out),
        "--domain",
        "streamhouse.localhost",
        "--acme-email",
        "ops@streamhouse.localhost",
        "--tls-mode",
        "internal",
        "--images",
        "streamhouse-e2e",
    )
    assert res.returncode == 0, res.stderr
    assert stat.S_IMODE(out.stat().st_mode) == 0o600

    template_keys = re.findall(
        r"^([A-Z0-9_]+)=",
        (ROOT / "deploy" / "env.production.example").read_text(encoding="utf-8"),
        re.M,
    )
    generated = dict(re.findall(r"^([A-Z0-9_]+)=(.*)$", out.read_text(encoding="utf-8"), re.M))
    assert set(template_keys) <= set(generated)
    assert generated["STREAMHOUSE_DOMAIN"] == "streamhouse.localhost"
    assert generated["ACME_EMAIL"] == "ops@streamhouse.localhost"
    assert generated["STREAMHOUSE_TLS_MODE"] == "internal"
    assert generated["STREAMHOUSE_IMAGE"] == "streamhouse-e2e-app"
    assert generated["STREAMHOUSE_SPARK_IMAGE"] == "streamhouse-e2e-spark"
    assert generated["STREAMHOUSE_AIRFLOW_IMAGE"] == "streamhouse-e2e-airflow"

    secret_keys = [
        line.split("=", 1)[0]
        for line in (ROOT / "deploy" / "env.production.example")
        .read_text(encoding="utf-8")
        .splitlines()
        if re.fullmatch(r"[A-Z0-9_]+=", line)
        and line.split("=", 1)[0] not in {"STREAMHOUSE_DOMAIN", "ACME_EMAIL"}
    ]
    secret_vals = [generated[k] for k in secret_keys]
    assert all(secret_vals)
    assert len(set(secret_vals)) == len(secret_vals)
    for k in secret_keys:
        if k.startswith("STREAMHOUSE_S3_"):
            assert re.fullmatch(r"[A-Za-z0-9]+", generated[k]), k
        assert generated[k] not in (res.stdout + res.stderr), k
