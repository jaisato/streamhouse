"""Checks of the compose files: required secrets, local-only ports, pinned images, health.

Besides static checks, the objectstore healthcheck is run against a fake ``wget``, and the images
and settings the integration tests use are compared with the ones compose declares.
"""

import os
import re
import shlex
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from streamhouse.config import S3Settings
from tests.integration import containers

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


def test_every_service_declares_its_restart_policy() -> None:
    # scripts/wait-for-stack.sh takes a container without a healthcheck and with restart `no` for
    # an initialisation job and waits for it to exit; with `unless-stopped` it is ready once it is
    # running. A service that forgets `restart` gets compose's default, `no`: if it is long-running
    # and has no healthcheck, `make up` would wait for it until the timeout without saying why.
    for name, service in _load("compose.yaml")["services"].items():
        assert service.get("restart") in ("unless-stopped", "no"), f"{name} sin restart explícito"


def test_postgres_is_healthy_only_when_the_real_server_answers_over_tcp() -> None:
    # On the first start the entrypoint runs a temporary server that listens on the Unix socket
    # only. pg_isready through the socket would say "healthy" while it is still initialising;
    # through TCP it only says so once the real server is up.
    test = _load("compose.yaml")["services"]["postgres"]["healthcheck"]["test"]
    assert test[0] == "CMD-SHELL"
    command = shlex.split(test[1])

    assert command[0] == "pg_isready"
    assert "-h" in command, "sin -h, pg_isready va por el socket Unix"
    assert command[command.index("-h") + 1] == "127.0.0.1"


def test_network_has_a_fixed_name() -> None:
    assert _load("compose.yaml")["networks"]["default"]["name"] == "streamhouse"


@pytest.mark.parametrize("variable", SECRET_VARIABLES)
def test_env_example_declares_secret_empty(variable: str) -> None:
    assert re.search(rf"^{variable}=$", (ROOT / ".env.example").read_text(), re.MULTILINE)


# The same buckets have two knobs: STREAMHOUSE_S3_BUCKETS is what objectstore-init creates, and the
# three STREAMHOUSE_S3_*_BUCKET are what the clients use. Left at their defaults they must agree.
BUCKET_SETTINGS = {
    "STREAMHOUSE_S3_LAKEHOUSE_BUCKET": "lakehouse_bucket",
    "STREAMHOUSE_S3_EXPORTS_BUCKET": "exports_bucket",
    "STREAMHOUSE_S3_QUALITY_BUCKET": "quality_bucket",
}


def _default_buckets() -> tuple[str, ...]:
    return S3Settings(access_key="a", secret_key="b", _env_file=None).buckets


def test_the_default_buckets_that_are_created_are_the_ones_the_clients_use() -> None:
    environment = _load("compose.yaml")["services"]["objectstore-init"]["environment"]
    in_compose = re.fullmatch(
        r"\$\{STREAMHOUSE_S3_BUCKETS:-([^}]*)\}", environment["STREAMHOUSE_S3_BUCKETS"]
    )
    in_script = re.search(
        r'^buckets="\$\{STREAMHOUSE_S3_BUCKETS:-([^}]*)\}"$',
        (ROOT / "deploy" / "seaweedfs" / "init-buckets.sh").read_text(),
        re.MULTILINE,
    )

    assert in_compose
    assert in_script
    assert tuple(in_compose.group(1).split()) == _default_buckets()
    assert tuple(in_script.group(1).split()) == _default_buckets()


def test_env_example_documents_both_knobs_of_the_buckets_with_their_defaults() -> None:
    example = (ROOT / ".env.example").read_text()
    defaults = S3Settings(access_key="a", secret_key="b", _env_file=None)
    expected = {
        "STREAMHOUSE_S3_BUCKETS": " ".join(defaults.buckets),
        **{variable: getattr(defaults, field) for variable, field in BUCKET_SETTINGS.items()},
    }

    # They are optional, so they are documented commented out.
    documented = dict(re.findall(r'^# (STREAMHOUSE_S3_\w*BUCKETS?)="?([^"\n]*?)"?$', example, re.M))

    assert documented == expected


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


def test_integration_containers_use_the_images_of_compose() -> None:
    services = _load("compose.yaml")["services"]

    assert services["kafka"]["image"] == containers.KAFKA_IMAGE
    assert services["objectstore"]["image"] == containers.SEAWEEDFS_IMAGE
    assert services["postgres"]["image"] == containers.POSTGRES_IMAGE


def test_integration_kafka_runs_the_kraft_block_of_compose() -> None:
    compose = {
        key: str(value)
        for key, value in _load("compose.yaml")["services"]["kafka"]["environment"].items()
    }
    broker = containers.kafka_environment(9092)

    # Compose interpolates these two from .env; the tests advertise their own port and fix the heap.
    for key in ("KAFKA_ADVERTISED_LISTENERS", "KAFKA_HEAP_OPTS"):
        del compose[key]
        del broker[key]
    assert broker == compose


def test_integration_seaweedfs_starts_through_the_entrypoint_of_compose() -> None:
    objectstore = _load("compose.yaml")["services"]["objectstore"]

    assert objectstore["entrypoint"] == ["/bin/sh", containers.ENTRYPOINT_IN_CONTAINER]
    assert (
        f"./deploy/seaweedfs/entrypoint.sh:{containers.ENTRYPOINT_IN_CONTAINER}:ro"
        in objectstore["volumes"]
    )


def test_objectstore_grows_one_volume_per_bucket() -> None:
    # Each bucket is a SeaweedFS collection. The default growth of 7 volumes per collection runs
    # out of volume slots on small disks (slots = free disk / 1 GB): a CI runner failed the first
    # write to the third bucket with "No writable volumes and no free volumes left".
    environment = _load("compose.yaml")["services"]["objectstore"]["environment"]

    assert str(environment["WEED_MASTER_VOLUME_GROWTH_COPY_1"]) == "1"


def test_integration_seaweedfs_uses_the_volume_growth_of_compose() -> None:
    environment = _load("compose.yaml")["services"]["objectstore"]["environment"]

    tuning = {name: str(value) for name, value in environment.items() if name.startswith("WEED_")}

    assert tuning == containers.SEAWEEDFS_TUNING
