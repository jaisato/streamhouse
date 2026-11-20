"""Real Kafka, SeaweedFS and Postgres containers for the integration tests.

Kafka and SeaweedFS run the images and settings of ``compose.yaml``: the broker gets the same KRaft
block and the object store starts through the real ``deploy/seaweedfs/entrypoint.sh``, so these
tests also cover the platform's own configuration. Postgres comes from testcontainers.
"""

from __future__ import annotations

import socket
from collections.abc import Sequence
from pathlib import Path
from typing import ClassVar

from pydantic import SecretStr
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import ExecWaitStrategy, LogMessageWaitStrategy

from streamhouse.config import S3Settings
from streamhouse.storage.s3 import make_s3_client
from tests.conftest import isolated_settings

ROOT = Path(__file__).resolve().parents[2]

# Same images as compose.yaml; tests/unit/test_compose_files.py fails if they drift apart.
KAFKA_IMAGE = (
    "apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f"
)
SEAWEEDFS_IMAGE = (
    "chrislusf/seaweedfs:4.51"
    "@sha256:f7a49e3f3972ebed5be2ed4befa4a0c68eb7bdddba6e692d42729ceb545134b8"
)
POSTGRES_IMAGE = (
    "postgres:17-alpine@sha256:a77aa70e641402a21411b92b721c58d10f23b50ae5fdd2333efd22d166e1e5f7"
)

STARTUP_TIMEOUT_S = 120

KAFKA_HOSTNAME = "kafka"
KAFKA_HOST_LISTENER_PORT = 9092

ENTRYPOINT_IN_CONTAINER = "/opt/streamhouse/entrypoint.sh"
S3_PORT = 8333
WARMUP_KEY = "_init/warmup"


def kafka_environment(host_port: int) -> dict[str, str]:
    """Return the broker settings of ``compose.yaml`` advertising ``localhost:<host_port>``.

    ``host_port`` is where the ``PLAINTEXT_HOST`` listener is published on the host. The other
    listeners stay on the container's own hostname, ``kafka``, exactly as in compose.
    """
    return {
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "CONTROLLER://:29093,PLAINTEXT://:19092,PLAINTEXT_HOST://:9092",
        "KAFKA_ADVERTISED_LISTENERS": (
            f"PLAINTEXT://{KAFKA_HOSTNAME}:19092,PLAINTEXT_HOST://localhost:{host_port}"
        ),
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": (
            "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT"
        ),
        "KAFKA_CONTROLLER_QUORUM_VOTERS": f"1@{KAFKA_HOSTNAME}:29093",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
        "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR": "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
        "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
        "KAFKA_HEAP_OPTS": "-Xms512m -Xmx512m",
    }


def reserve_free_port() -> int:
    """Return a TCP port that is free on the loopback interface right now."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class ApacheKafkaContainer(DockerContainer):
    """Single-node KRaft broker (``apache/kafka``) that clients on the host can reach.

    A broker tells its clients where to reconnect, so the address it advertises has to be the one
    the host uses. Docker would pick the published port after the broker has started, which is too
    late: a free host port is reserved just before the container is created and both published
    and advertised as ``PLAINTEXT_HOST://localhost:<port>``.
    """

    def __init__(self, image: str = KAFKA_IMAGE) -> None:
        # The container's own hostname resolves to itself, which is what the listeners and the
        # controller quorum of compose.yaml (``kafka:19092``, ``1@kafka:29093``) rely on.
        super().__init__(image, hostname=KAFKA_HOSTNAME)
        self._host_port: int | None = None
        self.waiting_for(
            LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(STARTUP_TIMEOUT_S)
        )

    def _configure(self) -> None:
        self._host_port = reserve_free_port()
        self.with_envs(**kafka_environment(self._host_port))
        self.with_bind_ports(KAFKA_HOST_LISTENER_PORT, self._host_port)

    def get_bootstrap_server(self) -> str:
        """Return ``localhost:<port>``, the address the broker advertises to the host."""
        if self._host_port is None:
            raise RuntimeError("the Kafka container has not been started")
        return f"localhost:{self._host_port}"


#: Command of the healthcheck of the ``objectstore`` service of ``compose.yaml`` (a unit test keeps
#: them equal): the master has a raft leader (a follower omits ``IsLeader``) and the S3 gateway
#: answers. Both are asked on ``127.0.0.1``, from inside the container, as Docker does.
SEAWEEDFS_HEALTHCHECK = (
    "wget -qO- http://127.0.0.1:9333/cluster/status | grep -q '\"IsLeader\":true'"
    " && wget -q -O /dev/null http://127.0.0.1:8333/healthz"
)

#: SeaweedFS tuning shared with the ``objectstore`` service of ``compose.yaml`` (a unit test keeps
#: them equal): each bucket grows one volume at a time instead of 7, so few volume slots suffice.
SEAWEEDFS_TUNING = {"WEED_MASTER_VOLUME_GROWTH_COPY_1": "1"}


class SeaweedFSContainer(DockerContainer):
    """SeaweedFS (master, volume server, filer and S3 gateway) started by the real entrypoint.

    ``deploy/seaweedfs/entrypoint.sh`` is mounted into the container and builds the S3 identity
    from the fixed test credentials below, exactly as it does in compose.

    The container counts as started when the healthcheck of the ``objectstore`` service passes
    inside it: the master has a raft leader and the S3 gateway answers. Only the gateway listens
    outside the loopback of the container, so it is the one port published. Even then the first
    write blocks for several seconds while the master grows volumes, so :meth:`create_buckets`
    ends with a warm-up write.
    """

    # Alphanumeric only: the entrypoint refuses anything else.
    ACCESS_KEY = "accesoDePrueba"
    SECRET_KEY = "claveDePrueba"
    IDENTITIES: ClassVar[dict[str, tuple[str, str]]] = {
        "lakehouse": ("accesoLake", "claveLake"),
        "api": ("accesoApi", "claveApi"),
        "signer": ("accesoSign", "claveSign"),
        "dashboard": ("accesoDash", "claveDash"),
        "tasks": ("accesoTask", "claveTask"),
    }
    REGION = "us-east-1"
    BUCKETS = ("lakehouse", "exports", "quality")

    def __init__(self, image: str = SEAWEEDFS_IMAGE, server_args: tuple[str, ...] = ()) -> None:
        super().__init__(image, entrypoint=["/bin/sh", ENTRYPOINT_IN_CONTAINER])
        if server_args:
            # Extra `weed server` flags: the entrypoint forwards its arguments to the server.
            self.with_command(list(server_args))
        self.with_env("STREAMHOUSE_S3_ACCESS_KEY", self.ACCESS_KEY)
        self.with_env("STREAMHOUSE_S3_SECRET_KEY", self.SECRET_KEY)
        for role, (role_access, role_secret) in self.IDENTITIES.items():
            upper = role.upper()
            self.with_env(f"STREAMHOUSE_S3_{upper}_ACCESS_KEY", role_access)
            self.with_env(f"STREAMHOUSE_S3_{upper}_SECRET_KEY", role_secret)
        for name, value in SEAWEEDFS_TUNING.items():
            self.with_env(name, value)
        self.with_volume_mapping(
            ROOT / "deploy" / "seaweedfs" / "entrypoint.sh", ENTRYPOINT_IN_CONTAINER
        )
        self.with_exposed_ports(S3_PORT)
        self.waiting_for(
            ExecWaitStrategy(["sh", "-c", SEAWEEDFS_HEALTHCHECK]).with_startup_timeout(
                STARTUP_TIMEOUT_S
            )
        )

    def get_endpoint(self) -> str:
        """Return the ``http://host:port`` URL of the S3 gateway."""
        return f"http://{self.get_container_host_ip()}:{self.get_exposed_port(S3_PORT)}"

    def get_settings(self) -> S3Settings:
        """Return the settings of the store, built from explicit values and nothing else.

        The environment and ``.env`` of whoever runs the tests must not leak into them, so every
        field is given and the ``.env`` file is not read.
        """
        lakehouse, exports, quality = self.BUCKETS
        return isolated_settings(
            S3Settings,
            endpoint=self.get_endpoint(),
            access_key=self.ACCESS_KEY,
            secret_key=self.SECRET_KEY,
            region=self.REGION,
            lakehouse_bucket=lakehouse,
            exports_bucket=exports,
            quality_bucket=quality,
        )

    def identity_pair(self, name: str) -> tuple[str, str]:
        """Return ``(access_key, secret_key)`` configured for the scoped S3 identity ``name``."""
        return self.IDENTITIES[name]

    def identity_settings(self, name: str) -> S3Settings:
        """Return :class:`S3Settings` bound to the scoped S3 identity ``name``."""
        access_key, secret_key = self.identity_pair(name)
        return self.get_settings().model_copy(
            update={
                "access_key": SecretStr(access_key),
                "secret_key": SecretStr(secret_key),
            }
        )

    def create_buckets(self, names: Sequence[str]) -> None:
        """Create the buckets and write, then delete, a probe object in each of them.

        Each bucket is its own collection for SeaweedFS and its first write makes the master grow
        volumes, which on a fresh cluster waits for the grace period it enforces after electing a
        leader. Doing it here keeps that wait out of the tests.
        """
        client = make_s3_client(self.get_settings())
        for name in names:
            client.create_bucket(Bucket=name)
            client.put_object(Bucket=name, Key=WARMUP_KEY, Body=b"warmup")
            client.delete_object(Bucket=name, Key=WARMUP_KEY)
