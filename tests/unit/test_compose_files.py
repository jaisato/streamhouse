"""Checks of the compose files: required secrets, local-only ports, pinned images, health.

Besides static checks, the objectstore healthcheck is run against a fake ``wget``, and the images
and settings the integration tests use are compared with the ones compose declares.
"""

import os
import re
import shlex
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest
import typer.main
import yaml

from streamhouse.cli import app
from streamhouse.config import S3Settings
from tests.integration import containers

ROOT = Path(__file__).resolve().parents[2]
SECRET_VARIABLES = (
    "POSTGRES_PASSWORD",
    "STREAMHOUSE_DB_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "STREAMHOUSE_S3_ACCESS_KEY",
    "STREAMHOUSE_S3_SECRET_KEY",
    "STREAMHOUSE_PRODUCER_PEPPER",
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


# --- The application image: topics-init (a job) and producer (a service) -----------------------


def test_topics_init_is_an_initialisation_job_that_waits_for_a_healthy_kafka() -> None:
    service = _load("compose.yaml")["services"]["topics-init"]

    assert service["profiles"] == ["core"]
    assert service["restart"] == "no"
    assert "healthcheck" not in service, (
        "con healthcheck, wait-for-stack.sh no lo trata como trabajo"
    )
    assert service["command"] == ["topics", "init"]
    assert service["environment"]["STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS"] == "kafka:19092"
    assert service["depends_on"] == {"kafka": {"condition": "service_healthy"}}


def test_topics_init_and_producer_share_one_locally_built_image() -> None:
    services = _load("compose.yaml")["services"]
    image = "${STREAMHOUSE_IMAGE:-streamhouse-app}:${IMAGE_TAG:-local}"

    for name in ("topics-init", "producer"):
        assert services[name]["image"] == image
        assert services[name]["build"] == {"context": ".", "dockerfile": "Dockerfile"}


def test_producer_is_a_streaming_service_that_starts_after_the_topics_and_the_buckets() -> None:
    service = _load("compose.yaml")["services"]["producer"]

    assert service["profiles"] == ["streaming"]
    assert service["restart"] == "unless-stopped"
    assert service["depends_on"] == {
        "topics-init": {"condition": "service_completed_successfully"},
        "objectstore-init": {"condition": "service_completed_successfully"},
    }
    # A shutdown flushes Kafka once (up to 30 s) and then closes the manifest: 45 s cover both.
    assert service["stop_grace_period"] == "45s"


def test_producer_reaches_kafka_and_the_object_store_through_the_compose_network() -> None:
    environment = _load("compose.yaml")["services"]["producer"]["environment"]

    assert environment["STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS"] == "kafka:19092"
    assert environment["STREAMHOUSE_S3_ENDPOINT"] == "http://objectstore:8333"
    for secret in (
        "STREAMHOUSE_PRODUCER_PEPPER",
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
    ):
        assert environment[secret].startswith(f"${{{secret}:?"), f"{secret} debe ser obligatorio"


@pytest.mark.parametrize("name", ["producer", "topics-init"])
def test_the_services_of_the_app_image_are_hardened(name: str) -> None:
    service = _load("compose.yaml")["services"][name]

    assert service["read_only"] is True
    assert service["tmpfs"] == ["/tmp"]  # noqa: S108 - where the heartbeat lives
    assert service["security_opt"] == ["no-new-privileges:true"]


def test_producer_command_uses_options_the_cli_has() -> None:
    command = _load("compose.yaml")["services"]["producer"]["command"]
    # Read the options from the command object: the rendered help is colour-dependent.
    produce = typer.main.get_command(app).commands["produce"]  # type: ignore[attr-defined]
    cli_options = {opt for param in produce.params for opt in param.opts}

    options = [token for token in command if token.startswith("--")]
    assert command[0] == "produce"
    assert {"--rate", "--faults", "--manifest"} <= set(options)
    for option in options:
        assert option in cli_options, f"streamhouse produce no tiene {option}"
    # The manifest goes to the object store, so that it outlives the container, and to the
    # lakehouse bucket the clients are configured with.
    assert command[command.index("--manifest") + 1] == (
        "s3://${STREAMHOUSE_S3_LAKEHOUSE_BUCKET:-lakehouse}/manifests"
    )


HEARTBEAT = "/tmp/heartbeat"  # noqa: S108 - the path inside the container's tmpfs


def _heartbeat_check(tmp_path: Path, age_s: int | None) -> bool:
    test = _load("compose.yaml")["services"]["producer"]["healthcheck"]["test"]
    assert test[0] == "CMD-SHELL"
    heartbeat = tmp_path / "heartbeat"
    if age_s is not None:
        heartbeat.write_text("2026-11-04T10:00:00+00:00")
        now = time.time()
        os.utime(heartbeat, (now - age_s, now - age_s))

    result = subprocess.run(
        ["sh", "-c", test[1].replace(HEARTBEAT, str(heartbeat))],
        capture_output=True,
        check=False,
    )
    return result.returncode == 0


@pytest.mark.parametrize(
    ("age_s", "healthy"),
    [
        pytest.param(2, True, id="recent-heartbeat"),
        pytest.param(19, True, id="inside-three-beats"),
        pytest.param(60, False, id="stale-heartbeat"),
        pytest.param(None, False, id="no-heartbeat"),
    ],
)
def test_producer_is_healthy_only_while_the_runner_keeps_writing_its_heartbeat(
    tmp_path: Path, age_s: int | None, healthy: bool
) -> None:
    # The runner touches /tmp/heartbeat every 10 s; the check allows three missed beats.
    assert _heartbeat_check(tmp_path, age_s) is healthy


def test_producer_healthcheck_gives_the_fleet_time_to_be_built() -> None:
    check = _load("compose.yaml")["services"]["producer"]["healthcheck"]

    assert (check["interval"], check["timeout"], check["retries"]) == ("15s", "5s", 3)
    assert check["start_period"] == "90s"


def test_local_override_mounts_the_fault_file_into_the_producer() -> None:
    volumes = _load("compose.override.yaml")["services"]["producer"]["volumes"]

    assert volumes == ["./config/faults.yaml:/app/config/faults.yaml:ro"]


def test_env_example_documents_the_producer_rate_commented_out() -> None:
    assert re.search(r"^# PRODUCER_RATE=50$", (ROOT / ".env.example").read_text(), re.MULTILINE)


def _required_variables() -> set[str]:
    return set(re.findall(r"\$\{(\w+):\?", (ROOT / "compose.yaml").read_text()))


def test_the_dummy_values_that_validate_compose_cover_every_required_variable() -> None:
    # `make repo-checks` and the CI job run `docker compose config -q` without a real .env: a
    # required variable without a dummy value makes it fail, as the producer's pepper did.
    makefile = (ROOT / "Makefile").read_text()
    dummy_block = re.search(r"^COMPOSE_DUMMY_ENV := (.*?)\n\n", makefile, re.S | re.M)
    ci = _load_workflow("ci.yml")
    step = next(s for s in ci["jobs"]["repo-checks"]["steps"] if "compose" in s.get("name", ""))

    assert dummy_block
    assert _required_variables() <= set(re.findall(r"(\w+)=x", dummy_block.group(1)))
    assert _required_variables() <= set(step["env"])


def _load_workflow(name: str) -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text())
    return data
