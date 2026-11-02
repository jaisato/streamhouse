"""Checks of the compose files: required secrets, local-only ports, pinned images, health.

Besides static checks, the objectstore healthcheck is run against a fake ``wget``.
"""

import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SECRET_VARIABLES = (
    "POSTGRES_PASSWORD",
    "STREAMHOUSE_DB_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "STREAMHOUSE_S3_ACCESS_KEY",
    "STREAMHOUSE_S3_SECRET_KEY",
)


def _load(name: str) -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load((ROOT / name).read_text())
    return data


@pytest.mark.parametrize("variable", SECRET_VARIABLES)
def test_secret_is_required_without_default(variable: str) -> None:
    references = re.findall(r"\$\{" + variable + r"([^}]*)\}", (ROOT / "compose.yaml").read_text())

    assert references, f"{variable} no aparece en compose.yaml"
    assert all(ref.startswith(":?") for ref in references), f"{variable} debe usar :? sin valor"


def test_base_compose_publishes_no_ports() -> None:
    services = _load("compose.yaml")["services"]

    assert [name for name, svc in services.items() if "ports" in svc] == []


def test_development_ports_bind_to_localhost_only() -> None:
    for name, service in _load("compose.override.yaml")["services"].items():
        for port in service.get("ports", []):
            assert str(port).startswith("127.0.0.1:"), f"{name} publica {port} fuera de localhost"


def test_images_are_pinned_to_a_version() -> None:
    for name, service in _load("compose.yaml")["services"].items():
        image = service["image"]
        assert ":" in image, f"{name} sin etiqueta"
        assert not image.endswith(":latest"), f"{name} usa latest"


def test_long_running_services_have_healthchecks() -> None:
    for name, service in _load("compose.yaml")["services"].items():
        one_shot = service.get("restart") == "no"
        optional_ui = "ui" in service.get("profiles", [])
        if not (one_shot or optional_ui):
            assert "healthcheck" in service, f"{name} sin healthcheck"


def test_network_has_a_fixed_name() -> None:
    assert _load("compose.yaml")["networks"]["default"]["name"] == "streamhouse"


@pytest.mark.parametrize("variable", SECRET_VARIABLES)
def test_env_example_declares_secret_empty(variable: str) -> None:
    assert re.search(rf"^{variable}=$", (ROOT / ".env.example").read_text(), re.MULTILINE)


# What the SeaweedFS master answers at /cluster/status: a single node that leads reports
# IsLeader; one that has not won the election yet (right after a restart) omits it.
LEADER_STATUS = '{"IsLeader":true,"Leader":"172.28.0.3:9333.19333","MaxVolumeId":14}'
NO_LEADER_STATUS = '{"MaxVolumeId":21}'

FAKE_WGET = """\
#!/bin/sh
# Answers the two URLs of the objectstore healthcheck from FAKE_MASTER_STATUS and FAKE_S3_UP.
for url; do :; done
case "$url" in
  http://127.0.0.1:9333/cluster/status) printf '%s' "$FAKE_MASTER_STATUS" ;;
  http://127.0.0.1:8333/healthz) [ "$FAKE_S3_UP" = yes ] ;;
  *) exit 1 ;;
esac
"""


@pytest.mark.parametrize(
    ("master_status", "s3_up", "healthy"),
    [
        pytest.param(LEADER_STATUS, "yes", True, id="leader-and-gateway"),
        pytest.param(NO_LEADER_STATUS, "yes", False, id="gateway-answers-but-no-leader"),
        pytest.param(LEADER_STATUS, "no", False, id="leader-but-gateway-down"),
        pytest.param("", "no", False, id="nothing-answers"),
    ],
)
def test_objectstore_is_healthy_only_with_a_master_leader_and_an_s3_gateway(
    tmp_path: Path, master_status: str, s3_up: str, healthy: bool
) -> None:
    # Right after a restart the S3 gateway answers /healthz 12 to 20 s before the master wins its
    # election, and writes issued in that window block for tens of seconds.
    test = _load("compose.yaml")["services"]["objectstore"]["healthcheck"]["test"]
    assert test[0] == "CMD-SHELL"
    wget = tmp_path / "wget"
    wget.write_text(FAKE_WGET)
    wget.chmod(0o755)

    result = subprocess.run(
        ["sh", "-c", test[1]],
        env={
            "PATH": f"{tmp_path}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "FAKE_MASTER_STATUS": master_status,
            "FAKE_S3_UP": s3_up,
        },
        capture_output=True,
        check=False,
    )

    assert (result.returncode == 0) is healthy
