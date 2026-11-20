"""Checks of the compose files: required secrets, local-only ports, pinned images, health.

Besides static checks, the objectstore healthcheck is run against a fake ``wget``, and the images
and settings the integration tests use are compared with the ones compose declares.
"""

import http.server
import os
import re
import shlex
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest
import typer.main
import yaml

from streamhouse.cli import app
from streamhouse.config import (
    ApiSettings,
    DashboardSettings,
    S3Settings,
    StreamingLocationSettings,
    StreamingSettings,
)
from streamhouse.orchestration import schedules
from streamhouse.orchestration import versions as orchestration_versions
from streamhouse.streaming import versions
from streamhouse.streaming.driver import QUERIES
from tests.integration import containers

ROOT = Path(__file__).resolve().parents[2]
SECRET_VARIABLES = (
    "POSTGRES_PASSWORD",
    "STREAMHOUSE_DB_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "STREAMHOUSE_S3_ACCESS_KEY",
    "STREAMHOUSE_S3_SECRET_KEY",
    "STREAMHOUSE_PRODUCER_PEPPER",
    "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
    "STREAMHOUSE_API_KEY_PEPPER",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_JWT_SECRET",
    "AIRFLOW_API_SECRET_KEY",
    "AIRFLOW_ADMIN_PASSWORD",
    "AIRFLOW_DEMO_PASSWORD",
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


def test_third_party_images_are_pinned_by_digest() -> None:
    pinned = re.compile(r"^\S+:(?!latest@)\S+@sha256:[0-9a-f]{64}$")
    for name, service in _load("compose.yaml")["services"].items():
        image = service["image"]
        if image.startswith("${STREAMHOUSE_"):
            assert ":" in image, name
            assert not image.endswith(":latest"), name
        else:
            assert pinned.fullmatch(image), f"{name} sin digest sha256: {image}"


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


def test_integration_seaweedfs_waits_with_the_healthcheck_of_compose() -> None:
    # Only the S3 gateway listens outside the loopback of the container, so the master can only be
    # asked from inside: the tests wait by running the very command of the healthcheck there.
    objectstore = _load("compose.yaml")["services"]["objectstore"]

    assert objectstore["healthcheck"]["test"] == ["CMD-SHELL", containers.SEAWEEDFS_HEALTHCHECK]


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


@pytest.mark.parametrize("name", ["producer", "topics-init", "api-migrate", "api", "dashboard"])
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
    assert {"--rate", "--faults", "--manifest", "--reference"} <= set(options)
    for option in options:
        assert option in cli_options, f"streamhouse produce no tiene {option}"
    # The manifest goes to the object store, so that it outlives the container, and to the
    # lakehouse bucket the clients are configured with.
    assert command[command.index("--manifest") + 1] == (
        "s3://${STREAMHOUSE_S3_LAKEHOUSE_BUCKET:-lakehouse}/manifests"
    )
    # The reference tables of the network go to the same bucket, for the aggregations to read.
    assert command[command.index("--reference") + 1] == (
        "s3://${STREAMHOUSE_S3_LAKEHOUSE_BUCKET:-lakehouse}/${STREAMHOUSE_STREAMING_REFERENCE_PREFIX:-reference}"
    )


HEARTBEAT = "/tmp/heartbeat"  # noqa: S108 - the path inside the container's tmpfs


def _heartbeat_check(tmp_path: Path, age_s: int | None, service: str = "producer") -> bool:
    test = _load("compose.yaml")["services"][service]["healthcheck"]["test"]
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


# --- The Spark image: master, worker and the streaming driver (profile streaming) ---------------

SPARK_SERVICES = ("spark-master", "spark-worker", "streaming")
SPARK_IMAGE = "${STREAMHOUSE_SPARK_IMAGE:-streamhouse-spark}:${IMAGE_TAG:-local}"


@pytest.mark.parametrize("name", SPARK_SERVICES)
def test_the_spark_services_share_one_locally_built_image_in_the_streaming_profile(
    name: str,
) -> None:
    service = _load("compose.yaml")["services"][name]

    assert service["image"] == SPARK_IMAGE
    assert service["build"]["context"] == "."
    assert service["build"]["dockerfile"] == "docker/spark/Dockerfile"
    assert service["profiles"] == ["streaming"]
    assert service["restart"] == "unless-stopped"
    assert service["security_opt"] == ["no-new-privileges:true"]


def test_the_spark_build_args_are_the_ones_of_versions_env() -> None:
    expected = {
        key: versions.versions_env()[key]
        for key in ("SPARK_IMAGE_TAG", "SPARK_IMAGE_DIGEST", "UV_VERSION", "UV_IMAGE_DIGEST")
    }
    for name in SPARK_SERVICES:
        args = _load("compose.yaml")["services"][name]["build"]["args"]
        assert args == expected


@pytest.mark.parametrize(
    ("name", "limit"), [("spark-master", "768M"), ("spark-worker", "3.5G"), ("streaming", "3G")]
)
def test_the_spark_services_have_a_memory_limit(name: str, limit: str) -> None:
    service = _load("compose.yaml")["services"][name]

    assert service["deploy"]["resources"]["limits"]["memory"] == limit


def test_the_master_and_the_worker_answer_on_their_web_ui() -> None:
    services = _load("compose.yaml")["services"]

    assert services["spark-master"]["command"] == ["master"]
    assert services["spark-worker"]["command"] == ["worker"]
    for name, port in (("spark-master", 8080), ("spark-worker", 8081)):
        test = services[name]["healthcheck"]["test"]
        assert test[0] == "CMD-SHELL"
        assert test[1] == f"curl -fsS http://localhost:{port}/ >/dev/null"


def test_the_master_keeps_nothing_on_disk() -> None:
    service = _load("compose.yaml")["services"]["spark-master"]

    assert service["read_only"] is True
    assert service["tmpfs"] == ["/tmp"]  # noqa: S108


def test_the_spark_daemons_keep_their_heap_below_the_container_limit() -> None:
    # spark-class gives the master and the worker a 1 GB heap by default: above the master's limit.
    services = _load("compose.yaml")["services"]

    for name in ("spark-master", "spark-worker"):
        assert services[name]["environment"]["SPARK_DAEMON_MEMORY"] == "512m"


def test_the_worker_offers_two_cores_and_two_gigabytes_once_the_master_is_healthy() -> None:
    service = _load("compose.yaml")["services"]["spark-worker"]

    assert service["environment"]["SPARK_WORKER_CORES"] == 2
    assert service["environment"]["SPARK_WORKER_MEMORY"] == "2g"
    assert service["environment"]["SPARK_LOCAL_DIRS"] == "/tmp/spark"  # noqa: S108
    assert service["depends_on"] == {"spark-master": {"condition": "service_healthy"}}
    assert service["read_only"] is True
    assert "tmpfs" not in service
    assert service["volumes"] == ["spark-work:/opt/spark/work", "spark-worker-tmp:/tmp"]
    assert "spark-worker-tmp" in _load("compose.yaml")["volumes"]


def test_the_worker_cleans_up_old_application_directories() -> None:
    opts = _load("compose.yaml")["services"]["spark-worker"]["environment"]["SPARK_WORKER_OPTS"]

    assert set(opts.split()) == {
        "-Dspark.worker.cleanup.enabled=true",
        "-Dspark.worker.cleanup.interval=3600",
        "-Dspark.worker.cleanup.appDataTtl=86400",
    }


def test_the_streaming_driver_runs_the_five_queries_against_the_cluster() -> None:
    service = _load("compose.yaml")["services"]["streaming"]
    environment = service["environment"]

    assert service["command"] == [
        "driver",
        "streaming",
        "run",
        "--queries",
        "bronze,silver,cp_metrics_1m,site_power_15m,charging_sessions",
    ]
    assert environment["STREAMHOUSE_STREAMING_MASTER"] == "spark://spark-master:7077"
    # The executors reach the driver by its service name.
    assert environment["STREAMHOUSE_STREAMING_DRIVER_HOST"] == "streaming"
    assert environment["STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS"] == "kafka:19092"
    assert environment["STREAMHOUSE_S3_ENDPOINT"] == "http://objectstore:8333"
    assert environment["STREAMHOUSE_LOG_LEVEL"] == "${STREAMHOUSE_LOG_LEVEL:-INFO}"
    assert environment["STREAMHOUSE_STREAMING_UI"] == "${STREAMHOUSE_STREAMING_UI:-false}"
    # The checkpoint resets of docs/streaming.md come from the shell or .env.
    assert environment["STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX"] == (
        "${STREAMHOUSE_STREAMING_CHECKPOINT_PREFIX:-_checkpoints}"
    )
    assert environment["STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME"] == (
        "${STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME:-silver}"
    )
    # The runbook's one restart with failOnDataLoss off comes from the shell or .env.
    assert environment["STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS"] == (
        "${STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS:-true}"
    )
    for secret in (
        "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
    ):
        assert environment[secret].startswith(f"${{{secret}:?"), f"{secret} debe ser obligatorio"


def test_the_driver_takes_an_optional_read_only_token_that_airflow_never_gets() -> None:
    services = _load("compose.yaml")["services"]
    variable = "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN"

    # Optional: unset, compose passes it empty, and the driver runs without a read-only token.
    assert services["streaming"]["environment"][variable] == f"${{{variable}:-}}"
    # The scheduler keeps the full token: it is the one that runs the maintenance.
    for name, service in services.items():
        if name.startswith("airflow"):
            assert variable not in service.get("environment", {}), name


def test_env_example_declares_the_read_only_token_empty_next_to_the_full_one() -> None:
    lines = (ROOT / ".env.example").read_text().splitlines()
    full = lines.index("STREAMHOUSE_STREAMING_CONTROL_TOKEN=")
    read = lines.index("STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN=")

    # Empty among the secrets, so `make env` generates it as it does the full one (compose still
    # takes it as optional, for a .env made before it). Only comments stand between the two, and
    # one of them says how to add it to such a .env by hand.
    between = lines[full + 1 : read]
    assert full < read
    assert all(line.startswith("#") for line in between)
    assert any("openssl rand -hex" in line for line in between)


def test_the_streaming_command_uses_options_the_cli_has() -> None:
    command = _load("compose.yaml")["services"]["streaming"]["command"]
    streaming = typer.main.get_command(app).commands["streaming"]  # type: ignore[attr-defined]
    run = streaming.commands["run"]
    cli_options = {opt for param in run.params for opt in param.opts}

    assert command[:3] == ["driver", "streaming", "run"]
    assert [token for token in command if token.startswith("--")] == ["--queries"]
    assert "--queries" in cli_options
    # Every requested query is one the driver knows, so the service does not exit at start-up.
    requested = command[command.index("--queries") + 1].split(",")
    assert set(requested) <= set(QUERIES)


def test_the_streaming_driver_starts_after_the_topics_the_buckets_and_the_cluster() -> None:
    service = _load("compose.yaml")["services"]["streaming"]

    assert service["depends_on"] == {
        "topics-init": {"condition": "service_completed_successfully"},
        "objectstore-init": {"condition": "service_completed_successfully"},
        "spark-master": {"condition": "service_healthy"},
        "spark-worker": {"condition": "service_healthy"},
    }
    # query.stop() interrupts the micro-batch in flight, which the restart replays from the
    # checkpoint; 60 s cover the stop of every query and of the session.
    assert service["stop_grace_period"] == "60s"


def test_the_streaming_driver_is_read_only_with_a_disk_volume_for_its_scratch_space() -> None:
    # Not tmpfs: RocksDB state, shuffle spills and the heartbeat live there, and memory is counted.
    service = _load("compose.yaml")["services"]["streaming"]

    assert service["read_only"] is True
    assert "tmpfs" not in service
    assert service["volumes"] == ["streaming-tmp:/tmp"]
    assert service["environment"]["SPARK_LOCAL_DIRS"] == "/tmp/spark"  # noqa: S108
    assert {"streaming-tmp", "spark-work"} <= set(_load("compose.yaml")["volumes"])


@pytest.mark.parametrize(
    ("age_s", "healthy"),
    [
        pytest.param(2, True, id="recent-heartbeat"),
        pytest.param(45, True, id="within-a-minute"),
        pytest.param(90, False, id="stale-heartbeat"),
        pytest.param(None, False, id="no-heartbeat"),
    ],
)
def test_the_streaming_driver_is_healthy_only_while_every_query_progresses(
    tmp_path: Path, age_s: int | None, healthy: bool
) -> None:
    # The driver touches /tmp/heartbeat every 10 s while every query reports progress.
    assert _heartbeat_check(tmp_path, age_s, "streaming") is healthy


def test_the_streaming_healthcheck_reads_the_heartbeat_the_driver_clears_at_start() -> None:
    # /tmp is a named volume: the driver unlinks its default heartbeat path before starting up, so
    # a beat left by the previous run cannot make a restarting container look healthy.
    test = _load("compose.yaml")["services"]["streaming"]["healthcheck"]["test"]
    default = StreamingSettings.model_fields["heartbeat_path"].default

    assert str(default) in test[1]
    assert (
        "STREAMHOUSE_STREAMING_HEARTBEAT_PATH"
        not in _load("compose.yaml")["services"]["streaming"]["environment"]
    )


def test_the_streaming_healthcheck_gives_spark_time_to_start() -> None:
    check = _load("compose.yaml")["services"]["streaming"]["healthcheck"]

    assert (check["interval"], check["timeout"], check["retries"]) == ("15s", "5s", 3)
    assert check["start_period"] == "120s"


def test_local_override_publishes_the_three_spark_uis_on_localhost() -> None:
    services = _load("compose.override.yaml")["services"]

    assert services["spark-master"]["ports"] == ["127.0.0.1:8080:8080"]
    assert services["spark-worker"]["ports"] == ["127.0.0.1:8081:8081"]
    assert services["streaming"]["ports"][0] == "127.0.0.1:4040:4040"


def test_local_override_publishes_the_control_plane_of_the_driver_on_localhost() -> None:
    services = _load("compose.override.yaml")["services"]

    # The driver listens on every interface inside the container; the host sees it on loopback only.
    assert services["streaming"]["ports"] == ["127.0.0.1:4040:4040", "127.0.0.1:8090:8090"]
    assert "ports" not in _load("compose.yaml")["services"]["streaming"]


@pytest.mark.parametrize(
    "line",
    [
        "# STREAMHOUSE_STREAMING_DRIVER_HOST=",
        "# STREAMHOUSE_STREAMING_EXECUTOR_MEMORY=1500m",
        "# STREAMHOUSE_STREAMING_EXECUTOR_CORES=2",
        "# STREAMHOUSE_STREAMING_CORES_MAX=2",
        "# STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS=true",
        "# STREAMHOUSE_STREAMING_CONTROL_PORT=8090",
        "# STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME=silver",
    ],
)
def test_env_example_documents_the_streaming_settings_commented_out(line: str) -> None:
    assert re.search(rf"^{re.escape(line)}$", (ROOT / ".env.example").read_text(), re.MULTILINE)


# --- Airflow by components and the Docker API proxy (profile orchestration) ---------------------

AIRFLOW_SERVICES = (
    "airflow-init",
    "airflow-apiserver",
    "airflow-scheduler",
    "airflow-dag-processor",
)
LONG_RUNNING_AIRFLOW = ("airflow-apiserver", "airflow-scheduler", "airflow-dag-processor")
ORCHESTRATION_SERVICES = ("docker-socket-proxy", *AIRFLOW_SERVICES)
AIRFLOW_IMAGE = "${STREAMHOUSE_AIRFLOW_IMAGE:-streamhouse-airflow}:${IMAGE_TAG:-local}"
AIRFLOW_BUILD_ARGS = (
    "AIRFLOW_IMAGE_TAG",
    "AIRFLOW_IMAGE_DIGEST",
    "AIRFLOW_CONSTRAINTS_SHA256",
    "AIRFLOW_VERSION",
    "AIRFLOW_PROVIDERS_DOCKER_VERSION",
    "AIRFLOW_PROVIDERS_POSTGRES_VERSION",
)
#: Exactly what the proxy allows; every other section of the Docker API keeps its default (denied).
PROXY_FLAGS = {
    "CONTAINERS": "1",
    "IMAGES": "1",
    "POST": "1",
    "ALLOW_START": "1",
    "ALLOW_STOP": "1",
    "EVENTS": "0",
}
ALERT_THRESHOLD_DEFAULTS = {
    "STREAMHOUSE_ALERTS_MAX_OFFSETS_BEHIND": "100000",
    "STREAMHOUSE_ALERTS_MAX_IDLE_S": "1800",
    "STREAMHOUSE_ALERTS_MAX_EXPORT_WAIT_S": "1800",
    "STREAMHOUSE_ALERTS_MAX_ANCHOR_AGE_S": "7200",
    "STREAMHOUSE_ALERTS_MAX_EXPORT_BUCKET_BYTES": "10737418240",
    "STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT": "75",
    "STREAMHOUSE_ALERTS_MAX_BACKUP_AGE_S": "93600",
}
SCHEDULER_ALERT_ONLY = (
    "STREAMHOUSE_ALERTS_API_URL",
    "STREAMHOUSE_API_METRICS_TOKEN",
    "STREAMHOUSE_ALERTS_WEBHOOK_URL",
    "STREAMHOUSE_ALERTS_WEBHOOK_SECRET",
)
#: What only the scheduler's task runner needs: the control plane and the task containers.
SCHEDULER_ONLY = (
    "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
    "STREAMHOUSE_APP_IMAGE",
    "STREAMHOUSE_DOCKER_URL",
    "STREAMHOUSE_DOCKER_NETWORK",
    "STREAMHOUSE_ORCHESTRATION_CONTROL_URL",
    *ALERT_THRESHOLD_DEFAULTS,
    *SCHEDULER_ALERT_ONLY,
    *schedules.FORWARDED_ENV,
)
#: What the scheduler forwards of the application database besides its host and password: the
#: model's own defaults give the port, name and user, as they do for the ``api`` service.
DATABASE_DEFAULTED = ("STREAMHOUSE_DB_PORT", "STREAMHOUSE_DB_NAME", "STREAMHOUSE_DB_USER")
UI_PASSWORDS = ("AIRFLOW_ADMIN_PASSWORD", "AIRFLOW_DEMO_PASSWORD")


def _required(variable: str) -> str:
    return f"${{{variable}:?define {variable} en .env (make env)}}"


COMMON_AIRFLOW_ENV = {
    "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": (
        f"postgresql+psycopg2://airflow:{_required('AIRFLOW_DB_PASSWORD')}@postgres:5432/airflow"
    ),
    "AIRFLOW__CORE__FERNET_KEY": _required("AIRFLOW_FERNET_KEY"),
    "AIRFLOW__API_AUTH__JWT_SECRET": _required("AIRFLOW_JWT_SECRET"),
    "AIRFLOW__API__SECRET_KEY": _required("AIRFLOW_API_SECRET_KEY"),
    "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": "http://airflow-apiserver:8080/execution/",
    "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "${AIRFLOW_DAGS_PAUSED:-true}",
    "AIRFLOW__CORE__DEFAULT_TIMEZONE": "utc",
    "AIRFLOW__CORE__PARALLELISM": "4",
    "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS": "admin:admin,demo:viewer",
    "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE": "/opt/airflow/auth/passwords.json",
    "AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK": "true",
    # Production's timetable for a cron string (CronTriggerTimetable), said explicitly.
    "AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS": "False",
}


def _services() -> dict[str, Any]:
    services: dict[str, Any] = _load("compose.yaml")["services"]
    return services


def _environment(name: str) -> dict[str, str]:
    return {key: str(value) for key, value in _services()[name].get("environment", {}).items()}


def test_the_orchestration_profile_holds_exactly_the_five_services() -> None:
    in_profile = {
        name for name, svc in _services().items() if "orchestration" in svc.get("profiles", [])
    }

    assert in_profile == set(ORCHESTRATION_SERVICES)
    for name in ORCHESTRATION_SERVICES:
        assert _services()[name]["profiles"] == ["orchestration"]


def test_only_the_proxy_mounts_the_docker_socket_and_read_only() -> None:
    compose = (ROOT / "compose.yaml").read_text()
    mounting = [
        name
        for name, svc in _services().items()
        if any("docker.sock" in str(volume) for volume in svc.get("volumes", []))
    ]

    assert mounting == ["docker-socket-proxy"]
    assert _services()["docker-socket-proxy"]["volumes"] == [
        "/var/run/docker.sock:/var/run/docker.sock:ro"
    ]
    # Not even through an anchor: the only non-comment line that names the socket is the proxy's.
    mentions = [line for line in compose.splitlines() if "docker.sock" in line.split("#", 1)[0]]
    assert mentions == ["      - /var/run/docker.sock:/var/run/docker.sock:ro"]
    assert "docker.sock" not in (ROOT / "compose.override.yaml").read_text()


def test_the_proxy_allows_exactly_the_api_sections_of_the_decisions() -> None:
    environment = _environment("docker-socket-proxy")

    assert environment == PROXY_FLAGS


def test_the_proxy_lives_only_on_the_internal_docker_api_network_without_ports() -> None:
    proxy = _services()["docker-socket-proxy"]
    networks = _load("compose.yaml")["networks"]

    assert proxy["networks"] == ["docker-api"]
    assert networks["docker-api"]["internal"] is True
    assert "ports" not in proxy
    assert "docker-socket-proxy" not in _load("compose.override.yaml")["services"]


def test_the_proxy_is_read_only_with_tmpfs_for_what_haproxy_writes() -> None:
    # The entrypoint renders /tmp/haproxy.cfg, haproxy writes its pid to /run and its server
    # state to /var/lib/haproxy: without the three tmpfs the read-only proxy exits at start.
    proxy = _services()["docker-socket-proxy"]

    assert proxy["read_only"] is True
    assert proxy["tmpfs"] == ["/run", "/var/lib/haproxy", "/tmp"]  # noqa: S108
    assert proxy["security_opt"] == ["no-new-privileges:true"]


def test_the_proxy_image_is_the_tag_of_versions_env() -> None:
    assert _services()["docker-socket-proxy"]["image"] == (
        f"tecnativa/docker-socket-proxy:{orchestration_versions.DOCKER_SOCKET_PROXY_TAG}"
        f"@{orchestration_versions.DOCKER_SOCKET_PROXY_DIGEST}"
    )


def test_the_proxy_is_healthy_when_its_api_answers() -> None:
    check = _services()["docker-socket-proxy"]["healthcheck"]

    assert check["test"] == ["CMD-SHELL", "wget -q -O /dev/null http://127.0.0.1:2375/_ping"]


def test_only_the_scheduler_joins_the_docker_api_network() -> None:
    on_docker_api = {
        name for name, svc in _services().items() if "docker-api" in svc.get("networks", [])
    }

    assert on_docker_api == {"docker-socket-proxy", "airflow-scheduler"}
    # It still needs the default network: Postgres, the api-server and the driver live there.
    assert sorted(_services()["airflow-scheduler"]["networks"]) == ["default", "docker-api"]


@pytest.mark.parametrize("name", AIRFLOW_SERVICES)
def test_the_airflow_services_share_one_locally_built_image(name: str) -> None:
    service = _services()[name]

    assert service["image"] == AIRFLOW_IMAGE
    assert service["build"]["context"] == "."
    assert service["build"]["dockerfile"] == "docker/airflow/Dockerfile"
    assert service["security_opt"] == ["no-new-privileges:true"]


def test_the_airflow_build_args_are_the_ones_of_versions_env() -> None:
    streaming_env = versions.versions_env()
    expected = {key: orchestration_versions.versions_env()[key] for key in AIRFLOW_BUILD_ARGS}
    for key in ("UV_VERSION", "UV_IMAGE_DIGEST", "PYTHON_IMAGE_DIGEST"):
        expected[key] = streaming_env[key]

    for name in AIRFLOW_SERVICES:
        assert _services()[name]["build"]["args"] == expected


@pytest.mark.parametrize("name", AIRFLOW_SERVICES)
def test_every_airflow_component_gets_the_common_environment(name: str) -> None:
    environment = _environment(name)

    assert {key: environment.get(key) for key in COMMON_AIRFLOW_ENV} == COMMON_AIRFLOW_ENV


def test_the_common_environment_carries_no_streamhouse_variable() -> None:
    # The x-airflow anchor is what every component shares: nothing of the application in it.
    shared = set.intersection(*(set(_environment(name)) for name in AIRFLOW_SERVICES))

    assert shared == set(COMMON_AIRFLOW_ENV)


def test_only_the_scheduler_gets_the_token_the_object_store_and_the_docker_settings() -> None:
    for name in ORCHESTRATION_SERVICES:
        if name != "airflow-scheduler":
            assert not [key for key in _environment(name) if key.startswith("STREAMHOUSE_")], name

    environment = _environment("airflow-scheduler")
    assert set(SCHEDULER_ONLY) - set(DATABASE_DEFAULTED) <= set(environment)
    assert set(environment) - set(COMMON_AIRFLOW_ENV) == {
        *SCHEDULER_ONLY,
        "STREAMHOUSE_STREAMING_BUCKET",
    } - set(DATABASE_DEFAULTED)


def test_only_the_scheduler_gets_the_database_of_the_api() -> None:
    environment = _environment("airflow-scheduler")

    assert environment["STREAMHOUSE_DB_HOST"] == "postgres"
    assert environment["STREAMHOUSE_DB_HOST"] == _environment("api")["STREAMHOUSE_DB_HOST"]
    # The same interpolation as the api service: required, with the same message.
    assert environment["STREAMHOUSE_DB_PASSWORD"] == _environment("api")["STREAMHOUSE_DB_PASSWORD"]
    assert environment["STREAMHOUSE_DB_PASSWORD"].startswith("${STREAMHOUSE_DB_PASSWORD:?")
    for name in AIRFLOW_SERVICES:
        if name != "airflow-scheduler":
            database = [key for key in _environment(name) if key.startswith("STREAMHOUSE_DB_")]
            assert not database, name


def test_the_scheduler_reaches_the_driver_the_proxy_and_the_app_image() -> None:
    environment = _environment("airflow-scheduler")

    assert environment["STREAMHOUSE_ORCHESTRATION_CONTROL_URL"] == "http://streaming:8090"
    assert environment["STREAMHOUSE_DOCKER_URL"] == "tcp://docker-socket-proxy:2375"
    assert (
        environment["STREAMHOUSE_DOCKER_NETWORK"]
        == _load("compose.yaml")["networks"]["default"]["name"]
    )
    assert environment["STREAMHOUSE_APP_IMAGE"] == (
        "${STREAMHOUSE_IMAGE:-streamhouse-app}:${IMAGE_TAG:-local}"
    )
    assert environment["STREAMHOUSE_APP_IMAGE"] == _services()["producer"]["image"]
    assert environment["STREAMHOUSE_S3_ENDPOINT"] == "http://objectstore:8333"
    assert environment["STREAMHOUSE_LOG_LEVEL"] == "${STREAMHOUSE_LOG_LEVEL:-INFO}"
    for secret in (
        "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
    ):
        assert environment[secret].startswith(f"${{{secret}:?"), f"{secret} debe ser obligatorio"


def test_the_forwarded_defaults_of_the_scheduler_are_the_settings_defaults() -> None:
    # A forwarded variable left unset in .env must give the task container what the settings
    # would give it anyway; otherwise reconcile would read another bucket than the driver writes.
    environment = _environment("airflow-scheduler")
    s3 = S3Settings(access_key="a", secret_key="b", _env_file=None)
    defaults = {
        f"STREAMHOUSE_S3_{field.upper()}": str(getattr(s3, field))
        for field in ("region", "lakehouse_bucket", "exports_bucket", "quality_bucket")
    }
    defaults["STREAMHOUSE_STREAMING_BUCKET"] = str(StreamingSettings.model_fields["bucket"].default)
    defaults["STREAMHOUSE_STREAMING_REFERENCE_PREFIX"] = str(
        StreamingLocationSettings.model_fields["reference_prefix"].default
    )

    for name, default in defaults.items():
        assert environment[name] == f"${{{name}:-{default}}}", name


def test_the_driver_and_the_scheduler_read_the_streaming_bucket_from_the_same_knob() -> None:
    assert (
        _environment("streaming")["STREAMHOUSE_STREAMING_BUCKET"]
        == _environment("airflow-scheduler")["STREAMHOUSE_STREAMING_BUCKET"]
    )


def test_the_producer_the_driver_and_the_scheduler_share_the_reference_prefix() -> None:
    # The producer writes the reference under it, the driver and gold build read it there.
    knob = "${STREAMHOUSE_STREAMING_REFERENCE_PREFIX:-reference}"
    command = _services()["producer"]["command"]

    assert command[command.index("--reference") + 1].endswith(f"/{knob}")
    assert _environment("streaming")["STREAMHOUSE_STREAMING_REFERENCE_PREFIX"] == knob
    assert _environment("airflow-scheduler")["STREAMHOUSE_STREAMING_REFERENCE_PREFIX"] == knob


def test_only_the_init_job_gets_the_passwords_of_the_ui() -> None:
    for name in _services():
        has = set(_environment(name)) & set(UI_PASSWORDS)
        if name == "airflow-init":
            assert has == set(UI_PASSWORDS)
        else:
            assert not has, name
    compose = (ROOT / "compose.yaml").read_text()
    for password in UI_PASSWORDS:
        assert compose.count(f"${{{password}:?") == 1


def test_the_init_job_runs_the_init_script_once_postgres_is_healthy() -> None:
    service = _services()["airflow-init"]

    # The official entrypoint runs a command that starts with bash; anything else is an
    # `airflow` subcommand.
    assert service["command"] == ["bash", "/opt/airflow/init.sh"]
    assert service["restart"] == "no"
    assert "healthcheck" not in service, (
        "con healthcheck, wait-for-stack.sh no lo trata como trabajo"
    )
    assert service["depends_on"] == {"postgres": {"condition": "service_healthy"}}


@pytest.mark.parametrize(
    ("name", "command"),
    [
        ("airflow-apiserver", ["api-server"]),
        ("airflow-scheduler", ["scheduler"]),
        ("airflow-dag-processor", ["dag-processor"]),
    ],
)
def test_the_long_running_components_start_after_the_init_job(
    name: str, command: list[str]
) -> None:
    service = _services()[name]

    assert service["command"] == command
    assert service["restart"] == "unless-stopped"
    depends = service["depends_on"]
    assert depends["airflow-init"] == {"condition": "service_completed_successfully"}
    assert depends["postgres"] == {"condition": "service_healthy"}


def test_the_scheduler_waits_for_the_proxy_too() -> None:
    depends = _services()["airflow-scheduler"]["depends_on"]

    assert depends["docker-socket-proxy"] == {"condition": "service_healthy"}


def test_the_api_server_is_healthy_when_its_monitor_answers() -> None:
    check = _services()["airflow-apiserver"]["healthcheck"]

    assert check["test"] == [
        "CMD-SHELL",
        "curl --fail --silent --output /dev/null http://localhost:8080/api/v2/monitor/health",
    ]


def test_the_scheduler_answers_its_own_health_endpoint() -> None:
    """The HTTP server of ENABLE_HEALTH_CHECK: no Python process and no DB query every 30 s."""
    scheduler = _services()["airflow-scheduler"]

    assert scheduler["healthcheck"]["test"] == [
        "CMD-SHELL",
        "curl --fail --silent --output /dev/null http://localhost:8974/health",
    ]
    environment = scheduler["environment"]
    assert str(environment["AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK"]).lower() == "true"


def test_the_dag_processor_checks_its_own_job() -> None:
    check = _services()["airflow-dag-processor"]["healthcheck"]

    # Compose turns $$ into $: the shell of the healthcheck expands the container's HOSTNAME,
    # which is the hostname Airflow records for the job.
    assert check["test"] == [
        "CMD-SHELL",
        'airflow jobs check --job-type DagProcessorJob --hostname "$${HOSTNAME}"',
    ]


@pytest.mark.parametrize(
    ("name", "limit"),
    [
        ("airflow-apiserver", "1G"),
        ("airflow-scheduler", "1G"),
        ("airflow-dag-processor", "768M"),
        ("docker-socket-proxy", "64M"),
        ("airflow-init", "512M"),
    ],
)
def test_the_orchestration_services_have_a_memory_limit(name: str, limit: str) -> None:
    assert _services()[name]["deploy"]["resources"]["limits"]["memory"] == limit


def test_the_airflow_volumes_logs_shared_and_auth_written_by_init() -> None:
    services = _services()
    logs = "airflow-logs:/opt/airflow/logs"
    auth = "airflow-auth:/opt/airflow/auth"

    for name in LONG_RUNNING_AIRFLOW:
        assert logs in services[name]["volumes"], name
    assert auth in services["airflow-init"]["volumes"]
    # SimpleAuthManager opens the file in a+ mode even when it only reads it: not :ro.
    assert auth in services["airflow-apiserver"]["volumes"]
    for name in ("airflow-scheduler", "airflow-dag-processor"):
        assert not [v for v in services[name]["volumes"] if v.startswith("airflow-auth:")], name
    assert {"airflow-logs", "airflow-auth"} <= set(_load("compose.yaml")["volumes"])


def test_local_override_publishes_the_airflow_ui_on_localhost() -> None:
    services = _load("compose.override.yaml")["services"]

    assert services["airflow-apiserver"]["ports"] == ["127.0.0.1:8088:8080"]
    for name in ORCHESTRATION_SERVICES:
        if name != "airflow-apiserver":
            assert "ports" not in services.get(name, {}), name


def test_env_example_documents_that_dags_start_paused_by_default() -> None:
    assert re.search(r"^# AIRFLOW_DAGS_PAUSED=true$", (ROOT / ".env.example").read_text(), re.M)


# --- Profile serving: the API, the migration of its database and the dashboard ------------------

SERVING_SERVICES = ("api-migrate", "api", "dashboard")
APP_IMAGE = "${STREAMHOUSE_IMAGE:-streamhouse-app}:${IMAGE_TAG:-local}"
API_PEPPER = "STREAMHOUSE_API_KEY_PEPPER"


def test_the_serving_profile_holds_the_api_its_migration_and_the_dashboard() -> None:
    in_profile = {name for name, svc in _services().items() if "serving" in svc.get("profiles", [])}

    assert in_profile == set(SERVING_SERVICES)
    for name in SERVING_SERVICES:
        assert _services()[name]["profiles"] == ["serving"]


@pytest.mark.parametrize("name", SERVING_SERVICES)
def test_the_serving_services_run_the_locally_built_app_image(name: str) -> None:
    service = _services()[name]

    assert service["image"] == APP_IMAGE
    assert service["build"] == {"context": ".", "dockerfile": "Dockerfile"}


def test_api_migrate_is_an_initialisation_job_that_waits_for_a_healthy_postgres() -> None:
    service = _services()["api-migrate"]

    assert service["command"] == ["api", "migrate"]
    assert service["restart"] == "no"
    assert "healthcheck" not in service, (
        "con healthcheck, wait-for-stack.sh no lo trata como trabajo"
    )
    assert service["depends_on"] == {"postgres": {"condition": "service_healthy"}}


def test_api_migrate_gets_the_database_and_nothing_else() -> None:
    # `api migrate` reads DatabaseSettings only: no pepper, no object store.
    environment = _environment("api-migrate")

    assert environment.keys() == {
        "STREAMHOUSE_DB_HOST",
        "STREAMHOUSE_DB_PASSWORD",
        "STREAMHOUSE_LOG_LEVEL",
        "STREAMHOUSE_SERVICE",
    }
    assert environment["STREAMHOUSE_DB_HOST"] == "postgres"
    assert environment["STREAMHOUSE_DB_PASSWORD"].startswith("${STREAMHOUSE_DB_PASSWORD:?")


def test_only_the_api_gets_the_pepper_of_the_keys() -> None:
    for name in _services():
        assert (API_PEPPER in _environment(name)) is (name == "api"), name
    assert (ROOT / "compose.yaml").read_text().count(f"${{{API_PEPPER}:?") == 1


def test_the_api_serves_on_every_interface_of_its_container_and_reaches_its_dependencies() -> None:
    service = _services()["api"]
    environment = _environment("api")

    assert service["command"] == ["api", "serve"]
    assert service["restart"] == "unless-stopped"
    # Inside the container only: the host sees the port on 127.0.0.1 (compose.override.yaml).
    assert environment["STREAMHOUSE_API_BIND_HOST"] == "0.0.0.0"  # noqa: S104
    assert environment["STREAMHOUSE_DB_HOST"] == "postgres"
    assert environment["STREAMHOUSE_S3_ENDPOINT"] == "http://objectstore:8333"
    for secret in (
        API_PEPPER,
        "STREAMHOUSE_DB_PASSWORD",
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
    ):
        assert environment[secret].startswith(f"${{{secret}:?"), f"{secret} debe ser obligatorio"
    # Read-only filesystem: DuckDB and boto3 look for their files under $HOME, the tmpfs.
    assert environment["HOME"] == "/tmp"  # noqa: S108


def test_the_forwarded_defaults_of_the_api_are_the_settings_defaults() -> None:
    environment = _environment("api")
    s3 = S3Settings(access_key="a", secret_key="b", _env_file=None)
    defaults = {
        f"STREAMHOUSE_S3_{field.upper()}": str(getattr(s3, field))
        for field in ("region", "lakehouse_bucket", "exports_bucket", "quality_bucket")
    }
    defaults["STREAMHOUSE_STREAMING_BUCKET"] = str(
        StreamingLocationSettings.model_fields["bucket"].default
    )
    defaults["STREAMHOUSE_LOG_LEVEL"] = "INFO"

    for name, default in defaults.items():
        assert environment[name] == f"${{{name}:-{default}}}", name
    # The same knob as the driver writes with and the other readers read with.
    assert (
        environment["STREAMHOUSE_STREAMING_BUCKET"]
        == _environment("streaming")["STREAMHOUSE_STREAMING_BUCKET"]
    )


def test_the_export_links_point_by_default_at_the_store_as_the_host_sees_it() -> None:
    # A presigned URL signs its host: the default is the address the override publishes the
    # object store on, the same .env.example gives the CLI of the host.
    example = dict(
        re.findall(r"^(STREAMHOUSE_\w+)=(.*)$", (ROOT / ".env.example").read_text(), re.M)
    )
    knob = "STREAMHOUSE_API_PUBLIC_S3_ENDPOINT"

    assert _environment("api")[knob] == f"${{{knob}:-{example['STREAMHOUSE_S3_ENDPOINT']}}}"
    assert _load("compose.override.yaml")["services"]["objectstore"]["ports"] == [
        "127.0.0.1:8333:8333"
    ]


def test_the_api_gets_what_its_export_worker_needs_and_runs_it() -> None:
    """The worker runs in the process of the API: it writes to the exports bucket, spills its
    DuckDB to the dedicated ``api-spill`` volume (never ``/tmp``) and signs links for the store's
    public address."""
    environment = _environment("api")

    assert {
        "STREAMHOUSE_S3_EXPORTS_BUCKET",
        "STREAMHOUSE_API_PUBLIC_S3_ENDPOINT",
        "STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY",
    } <= set(environment)
    assert (
        environment["STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY"]
        == "/var/lib/streamhouse/spill/exports"
    )
    assert "STREAMHOUSE_API_EXPORT_WORKER_ENABLED" not in environment
    compose = _load("compose.yaml")
    service = compose["services"]["api"]
    assert service["command"] == ["api", "serve"]
    assert (service["read_only"], service["tmpfs"]) == (True, ["/tmp"])  # noqa: S108
    assert service["volumes"] == ["api-spill:/var/lib/streamhouse/spill"]

    dashboard = compose["services"]["dashboard"]
    assert (
        _environment("dashboard")["STREAMHOUSE_DASHBOARD_DUCKDB_TEMP_DIRECTORY"]
        == "/var/lib/streamhouse/spill/dashboard"
    )
    assert dashboard["volumes"] == ["dashboard-spill:/var/lib/streamhouse/spill"]
    assert {"api-spill", "dashboard-spill"} <= set(compose["volumes"])


#: The bucket knobs each service of the application gets the store's settings for. A knob a
#: service does not get falls back to its default inside the container, whatever .env says, and
#: that service then reads another bucket than the one the rest write to.
BUCKETS_READ = {
    # serve: Silver and the aggregates, the exports its worker writes and signs, and the anchors
    # POST /admin/audit/verify checks the chain against (the quality bucket, where the sweep
    # writes them); the lakehouse bucket too, as every client of the store.
    "api": (*BUCKET_SETTINGS, "STREAMHOUSE_STREAMING_BUCKET"),
    # The default roots of its settings: Gold under the lakehouse bucket (where the gold task
    # writes it) and the quality results under the quality bucket.
    "dashboard": ("STREAMHOUSE_S3_LAKEHOUSE_BUCKET", "STREAMHOUSE_S3_QUALITY_BUCKET"),
    # Copied to every task container (FORWARDED_ENV): reconcile, gold, quality and the sweep.
    "airflow-scheduler": (*BUCKET_SETTINGS, "STREAMHOUSE_STREAMING_BUCKET"),
    "streaming": ("STREAMHOUSE_STREAMING_BUCKET",),
    # Its command names the lakehouse bucket with the same knob; it reads no bucket setting.
    "producer": (),
}


@pytest.mark.parametrize(("name", "knobs"), BUCKETS_READ.items(), ids=list(BUCKETS_READ))
def test_every_service_gets_the_buckets_its_code_reads(name: str, knobs: tuple[str, ...]) -> None:
    environment = _environment(name)

    assert [knob for knob in knobs if knob not in environment] == []


def test_the_services_that_reach_the_store_are_the_ones_whose_buckets_are_listed() -> None:
    """A new client of the store must say which buckets it reads, or this fails."""
    reaching = {name for name in _services() if "STREAMHOUSE_S3_ENDPOINT" in _environment(name)}

    assert reaching == set(BUCKETS_READ)


def test_the_api_starts_once_its_database_is_migrated_and_the_buckets_exist() -> None:
    assert _services()["api"]["depends_on"] == {
        "api-migrate": {"condition": "service_completed_successfully"},
        "objectstore-init": {"condition": "service_completed_successfully"},
    }


@pytest.mark.parametrize(
    ("name", "limit"), [("api", "1536M"), ("api-migrate", "256M"), ("dashboard", "768M")]
)
def test_the_serving_services_have_a_memory_limit(name: str, limit: str) -> None:
    """``api`` runs two DuckDB, the queries' and the export worker's, each within its own
    memory limit, besides the process, the buffers of the pages and the uploads, and what the
    allocators have not given back yet: measured (docs/api.md), a container that has already
    worked needed more than 1 024 MiB with both busy at once. ``dashboard`` runs one DuckDB, whose
    buffer keeps within its memory limit the queries in course and the cache of the files it
    reads; outside that limit go its answers on their way to pandas and what its allocator keeps:
    measured (docs/dashboard.md), its reads alone, without Streamlit, did not fit in the limit it
    had before."""
    assert _services()[name]["deploy"]["resources"]["limits"]["memory"] == limit


def test_the_api_writes_with_arrow_s_jemalloc_pool() -> None:
    """Measured (docs/api.md): with Arrow's default pool (mimalloc), each request thread kept
    what writing its Parquet pages took; with jemalloc, less. Only the variable reaches Arrow's
    own C++ default: ``pyarrow.set_memory_pool`` changes the pool of the Python calls alone."""
    assert _environment("api")["ARROW_DEFAULT_MEMORY_POOL"] == "jemalloc"


def test_duckdb_s_allocator_keeps_less_with_four_arenas() -> None:
    """Measured (docs/api.md): the jemalloc built into DuckDB kept the pages DuckDB had freed, a
    big share of the peak of ``api``; with four arenas instead of one per CPU of the machine
    (the container's limit does not lower that number), it keeps less.
    The variable is read by DuckDB's own jemalloc, not by Arrow's nor glibc's. Its
    ``background_thread`` does not leave the purging thread on with DuckDB 1.5.6 (read from the
    allocator): the API starts it with DuckDB's own setting in each of its instances."""
    assert _environment("api")["DUCKDB_JE_MALLOC_CONF"] == "narenas:4"


def test_the_api_reuses_its_closed_ports_to_the_store_and_has_room_for_many() -> None:
    """A query opens a connection per file it reads, and each one closed waits a
    minute in TIME_WAIT; with the default 28 232 ports, a minute of steady reads ran out of them."""
    assert _services()["api"]["sysctls"] == {
        "net.ipv4.tcp_tw_reuse": 1,
        "net.ipv4.ip_local_port_range": "1024 65535",
    }


def test_the_api_gives_up_on_a_name_that_does_not_resolve_within_seconds() -> None:
    """Measured: with the store's container stopped, resolving its name took about 5 s
    a try, twice per httpfs attempt, and a page took 10-12 s to say so; with one try of 2 s, a p95
    of 6 s (10 s once in five rounds); with one of 1 s, 4 s in all five. The names of the stack
    resolve in milliseconds from Docker's own DNS."""
    assert _services()["api"]["dns_opt"] == ["timeout:1", "attempts:1"]


class _HealthEndpoint(http.server.BaseHTTPRequestHandler):
    """Answers :attr:`path_answered` with :attr:`status`, as the API (or Streamlit) would."""

    path_answered = "/health"
    status = 200

    def do_GET(self) -> None:
        self.send_response(self.status if self.path == self.path_answered else 404)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:
        pass


def _check_passes(code: str, url: str, status: int) -> bool:
    """Whether the healthcheck's Python ``code``, which asks ``url``, passes against a server that
    answers the path of ``url`` with ``status``."""
    path = urlsplit(url).path
    handler = type("Handler", (_HealthEndpoint,), {"path_answered": path, "status": status})
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            local = code.replace(url, f"http://127.0.0.1:{server.server_port}{path}")
            result = subprocess.run(
                [sys.executable, "-c", local], capture_output=True, check=False, timeout=30
            )
        finally:
            server.shutdown()
            thread.join()
    return result.returncode == 0


@pytest.mark.parametrize(("status", "healthy"), [(200, True), (503, False)])
def test_the_api_is_healthy_only_while_its_health_endpoint_answers(
    status: int, healthy: bool
) -> None:
    check = _services()["api"]["healthcheck"]
    command = check["test"]
    url = f"http://127.0.0.1:{ApiSettings.model_fields['port'].default}/health"
    assert command[:3] == ["CMD", "python", "-c"]
    assert f"urlopen('{url}', timeout=3)" in command[3]
    # The check gives up on its own (3 s) before docker kills it (5 s): a slow answer is unhealthy.
    assert check["timeout"] == "5s"

    assert _check_passes(command[3], url, status) is healthy


def test_local_override_publishes_the_api_on_localhost_only() -> None:
    services = _load("compose.override.yaml")["services"]

    assert services["api"]["ports"] == ["127.0.0.1:8000:8000"]
    assert "ports" not in services.get("api-migrate", {})


def test_env_example_documents_the_public_address_of_the_store_commented_out() -> None:
    assert re.search(
        r"^# STREAMHOUSE_API_PUBLIC_S3_ENDPOINT=http://localhost:8333$",
        (ROOT / ".env.example").read_text(),
        re.M,
    )


# The dashboard: Streamlit over Gold and the quality artefacts, the control plane and the API.

FULL_TOKEN = "STREAMHOUSE_STREAMING_CONTROL_TOKEN"
READ_TOKEN = "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN"
API_METRICS_TOKEN = "STREAMHOUSE_API_METRICS_TOKEN"
DEMO_KEY = "STREAMHOUSE_DASHBOARD_DEMO_API_KEY"
DASHBOARD_ENVIRONMENT = {
    "STREAMHOUSE_DASHBOARD_BIND_HOST",
    "STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES",
    "STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT",
    "STREAMHOUSE_DASHBOARD_DUCKDB_TEMP_DIRECTORY",
    "STREAMHOUSE_DASHBOARD_DATA_DOCS_URL",
    DEMO_KEY,
    "STREAMHOUSE_ORCHESTRATION_CONTROL_URL",
    READ_TOKEN,
    API_METRICS_TOKEN,
    *ALERT_THRESHOLD_DEFAULTS,
    "STREAMHOUSE_S3_ENDPOINT",
    "STREAMHOUSE_S3_ACCESS_KEY",
    "STREAMHOUSE_S3_SECRET_KEY",
    "STREAMHOUSE_S3_REGION",
    "STREAMHOUSE_S3_LAKEHOUSE_BUCKET",
    "STREAMHOUSE_S3_QUALITY_BUCKET",
    "STREAMHOUSE_LOG_LEVEL",
    "STREAMHOUSE_SERVICE",
    "HOME",
}
#: The two settings of the dashboard's DuckDB that compose forwards, with their defaults.
DASHBOARD_DUCKDB_KNOBS = {
    f"STREAMHOUSE_DASHBOARD_{field.upper()}": str(DashboardSettings.model_fields[field].default)
    for field in ("max_concurrent_queries", "duckdb_memory_limit")
}


def test_the_dashboard_gets_the_store_the_read_only_token_and_the_demo_key_and_nothing_else() -> (
    None
):
    """It reads Gold and the quality artefacts from the store, asks the control plane with the
    read-only token and the API with the demo key: neither the pepper of the API keys, nor the
    database's password, nor the full token of the control plane, which runs the maintenance."""
    environment = _environment("dashboard")

    assert environment.keys() == DASHBOARD_ENVIRONMENT
    assert {API_PEPPER, "STREAMHOUSE_DB_PASSWORD", FULL_TOKEN}.isdisjoint(environment)


def test_only_the_driver_and_the_scheduler_get_the_full_token_of_the_control_plane() -> None:
    holders = {name for name in _services() if FULL_TOKEN in _environment(name)}

    assert holders == {"streaming", "airflow-scheduler"}


def test_only_the_api_and_its_metrics_readers_get_the_api_metrics_token() -> None:
    holders = {name for name in _services() if API_METRICS_TOKEN in _environment(name)}

    assert holders == {"api", "dashboard", "airflow-scheduler"}
    for name in holders:
        assert _environment(name)[API_METRICS_TOKEN] == f"${{{API_METRICS_TOKEN}:-}}"


def test_scheduler_and_dashboard_share_alert_thresholds_and_only_scheduler_gets_webhook() -> None:
    compose = _load("compose.yaml")
    expected_anchor = {
        name: f"${{{name}:-{default}}}" for name, default in ALERT_THRESHOLD_DEFAULTS.items()
    }
    assert compose["x-alert-thresholds"] == expected_anchor

    scheduler_env = _environment("airflow-scheduler")
    dashboard_env = _environment("dashboard")
    for name, value in expected_anchor.items():
        assert scheduler_env[name] == value
        assert dashboard_env[name] == value

    # `-` (not `:-`) so setting `STREAMHOUSE_ALERTS_API_URL=` in `.env` passes an empty string and
    # disables API monitoring for streaming-only runs, while leaving it unset defaults to api:8000.
    assert (
        scheduler_env["STREAMHOUSE_ALERTS_API_URL"]
        == "${STREAMHOUSE_ALERTS_API_URL-http://api:8000}"
    )
    for webhook_var in ("STREAMHOUSE_ALERTS_WEBHOOK_URL", "STREAMHOUSE_ALERTS_WEBHOOK_SECRET"):
        assert scheduler_env[webhook_var] == f"${{{webhook_var}:-}}"
        holders = {svc for svc in _services() if webhook_var in _environment(svc)}
        assert holders == {"airflow-scheduler"}

    example = (ROOT / ".env.example").read_text()
    for name, default in ALERT_THRESHOLD_DEFAULTS.items():
        assert re.search(rf"^# {name}={default}$", example, re.M), name
    assert re.search(r"^# STREAMHOUSE_ALERTS_API_URL=http://api:8000$", example, re.M)
    for webhook_var in ("STREAMHOUSE_ALERTS_WEBHOOK_URL", "STREAMHOUSE_ALERTS_WEBHOOK_SECRET"):
        assert re.search(rf"^# {webhook_var}=$", example, re.M), webhook_var


def test_the_demo_key_and_the_read_only_token_are_optional_for_the_dashboard() -> None:
    # Unset, compose passes them empty, which the dashboard takes as not configured: it starts,
    # and the portability and health pages say so.
    environment = _environment("dashboard")

    for variable in (DEMO_KEY, READ_TOKEN, API_METRICS_TOKEN):
        assert environment[variable] == f"${{{variable}:-}}", variable


def test_the_dashboard_links_the_data_docs_where_env_says_and_nowhere_by_default() -> None:
    # The quality page asks for the variable to link them: set in .env, it reaches the service;
    # unset, compose passes it empty, the setting's default, and the page links nothing.
    variable = "STREAMHOUSE_DASHBOARD_DATA_DOCS_URL"

    assert _environment("dashboard")[variable] == f"${{{variable}:-}}"
    assert DashboardSettings.model_fields["data_docs_url"].default == ""
    assert re.search(rf"^# {variable}=$", (ROOT / ".env.example").read_text(), re.M)


def test_the_dashboard_serves_on_every_interface_and_reaches_the_store_the_api_and_the_driver() -> (
    None
):
    service = _services()["dashboard"]
    environment = _environment("dashboard")
    control_port = StreamingSettings.model_fields["control_port"].default

    assert service["command"] == ["dashboard", "serve"]
    assert service["restart"] == "unless-stopped"
    # Inside the container only: the host sees the port on 127.0.0.1 (compose.override.yaml).
    assert environment["STREAMHOUSE_DASHBOARD_BIND_HOST"] == "0.0.0.0"  # noqa: S104
    assert environment["STREAMHOUSE_S3_ENDPOINT"] == "http://objectstore:8333"
    assert (
        environment["STREAMHOUSE_ORCHESTRATION_CONTROL_URL"] == f"http://streaming:{control_port}"
    )
    # The API by the default of its setting: the service api, on its port.
    assert DashboardSettings.model_fields["api_url"].default == (
        f"http://api:{ApiSettings.model_fields['port'].default}"
    )
    for secret in ("STREAMHOUSE_S3_ACCESS_KEY", "STREAMHOUSE_S3_SECRET_KEY"):
        assert environment[secret].startswith(f"${{{secret}:?"), f"{secret} debe ser obligatorio"
    # Read-only filesystem: DuckDB and Streamlit look for their files under $HOME, the tmpfs.
    assert environment["HOME"] == "/tmp"  # noqa: S108


def test_the_forwarded_defaults_of_the_dashboard_are_the_settings_defaults() -> None:
    environment = _environment("dashboard")
    s3 = S3Settings(access_key="a", secret_key="b", _env_file=None)
    defaults = {
        f"STREAMHOUSE_S3_{field.upper()}": str(getattr(s3, field))
        for field in ("region", "lakehouse_bucket", "quality_bucket")
    }
    defaults["STREAMHOUSE_LOG_LEVEL"] = "INFO"
    # The queries that run on its DuckDB at a time and that DuckDB's memory, which go together:
    # four of the sessions of a month fit in it, with room to spare.
    defaults.update(DASHBOARD_DUCKDB_KNOBS)

    for name, default in defaults.items():
        assert environment[name] == f"${{{name}:-{default}}}", name
    # Forwarded as to the API, whose DuckDB reaches the same store, and the same lakehouse bucket.
    for name in ("STREAMHOUSE_S3_REGION", "STREAMHOUSE_S3_LAKEHOUSE_BUCKET"):
        assert environment[name] == _environment("api")[name]


def test_env_example_documents_the_two_knobs_of_the_dashboard_s_duckdb_with_their_defaults() -> (
    None
):
    example = (ROOT / ".env.example").read_text()

    # Optional, so documented commented out, as compose forwards them.
    documented = dict(
        re.findall(
            r"^# (STREAMHOUSE_DASHBOARD_(?:MAX_CONCURRENT_QUERIES|DUCKDB_MEMORY_LIMIT))=(.*)$",
            example,
            re.M,
        )
    )

    assert documented == DASHBOARD_DUCKDB_KNOBS


def test_the_dashboard_starts_once_the_api_is_healthy() -> None:
    assert _services()["dashboard"]["depends_on"] == {"api": {"condition": "service_healthy"}}


def test_the_dashboard_gives_up_on_a_name_that_does_not_resolve_within_seconds() -> None:
    """As the API, measured there: with a container stopped, resolving its name took about 5 s a
    try. The dashboard resolves the store, the API and the driver (absent without the streaming
    profile), and a page must say that its source does not answer within seconds."""
    assert _services()["dashboard"]["dns_opt"] == ["timeout:1", "attempts:1"]


@pytest.mark.parametrize(("status", "healthy"), [(200, True), (503, False)])
def test_the_dashboard_is_healthy_only_while_streamlit_says_it_is_ready(
    status: int, healthy: bool
) -> None:
    # Streamlit answers /_stcore/health 200 once it takes browser connections, 503 before.
    check = _services()["dashboard"]["healthcheck"]
    command = check["test"]
    url = f"http://127.0.0.1:{DashboardSettings.model_fields['port'].default}/_stcore/health"
    assert command[:3] == ["CMD", "python", "-c"]
    assert f"urlopen('{url}', timeout=3)" in command[3]
    assert check["timeout"] == "5s"

    assert _check_passes(command[3], url, status) is healthy


def test_local_override_publishes_the_dashboard_on_localhost_only() -> None:
    services = _load("compose.override.yaml")["services"]

    assert services["dashboard"]["ports"] == ["127.0.0.1:8501:8501"]


def test_env_example_documents_the_demo_key_commented_out_with_the_command_that_makes_it() -> None:
    lines = (ROOT / ".env.example").read_text().splitlines()
    index = lines.index(f"# {DEMO_KEY}=")
    comments = []
    for line in reversed(lines[:index]):
        if not line.startswith("# "):
            break
        comments.append(line)

    # Optional, so commented out and outside the secrets that `make env` fills in: the key is
    # made by the API and shown once.
    assert any("make api-keys" in line for line in comments), comments
    assert index > lines.index("# --- Opcionales ---")


OWN_SERVICES = (
    "topics-init",
    "producer",
    "spark-master",
    "spark-worker",
    "streaming",
    "api-migrate",
    "api",
    "dashboard",
)


def test_every_own_service_sets_its_service_name_for_the_logs() -> None:
    expected = {name: name for name in OWN_SERVICES}
    actual = {
        name: _environment(name)["STREAMHOUSE_SERVICE"]
        for name in _services()
        if "STREAMHOUSE_SERVICE" in _environment(name)
    }

    assert actual == expected
