"""Session fixtures: one real Kafka, SeaweedFS and Postgres shared by every integration test.

The settings fixtures are built from explicit values that point at the containers. Session
fixtures are created before the autouse fixtures of ``tests/conftest.py`` clear ``STREAMHOUSE_*``
and leave the working tree, so nothing here may read the environment or a ``.env`` file.
"""

from __future__ import annotations

import os
import secrets
import uuid
from collections.abc import Iterator

import pytest
from pydantic import SecretStr
from pyspark.sql import SparkSession
from testcontainers.community.postgres import PostgresContainer

from streamhouse.config import DatabaseSettings, KafkaSettings, S3Settings, StreamingSettings
from streamhouse.streaming.session import build_spark_session
from streamhouse.streaming.versions import SPARK_PACKAGES
from tests.conftest import isolated_settings
from tests.integration.containers import (
    POSTGRES_IMAGE,
    ROOT,
    ApacheKafkaContainer,
    SeaweedFSContainer,
)

DB_NAME = "streamhouse"
DB_USER = "streamhouse"
# Characters that a URI treats as delimiters, on purpose: they have to survive in the DSN.
DB_PASSWORD = "clave/de:prueba@1"
DB_APP_USER = "streamhouse_app"
DB_APP_PASSWORD = "clave-app"


@pytest.fixture(scope="session")
def kafka_container() -> Iterator[ApacheKafkaContainer]:
    with ApacheKafkaContainer() as container:
        yield container


#: Volume slots of the shared store: explicit, because by default SeaweedFS derives them from the
#: free disk (one per GB) and each bucket takes one, so a bigger environment on a GitHub runner
#: leaves too few and the next new bucket fails its first write with InternalError. Volumes are
#: not preallocated: a slot costs nothing until something is written to it.
SHARED_STORE_VOLUME_SLOTS = 32


@pytest.fixture(scope="session")
def seaweedfs_container() -> Iterator[SeaweedFSContainer]:
    with SeaweedFSContainer(server_args=(f"-volume.max={SHARED_STORE_VOLUME_SLOTS}",)) as container:
        container.create_buckets(SeaweedFSContainer.BUCKETS)
        yield container


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[PostgresContainer]:
    container = PostgresContainer(
        POSTGRES_IMAGE, username=DB_USER, password=DB_PASSWORD, dbname=DB_NAME, driver=None
    )
    container.with_env("STREAMHOUSE_DB_APP_PASSWORD", DB_APP_PASSWORD)
    container.with_volume_mapping(
        ROOT / "deploy" / "postgres" / "init" / "02-app-role.sh",
        "/docker-entrypoint-initdb.d/02-app-role.sh",
    )
    with container:
        yield container


@pytest.fixture(scope="session")
def kafka_bootstrap(kafka_container: ApacheKafkaContainer) -> str:
    """Bootstrap address (``localhost:<port>``) of the real broker."""
    return kafka_container.get_bootstrap_server()


@pytest.fixture(scope="session")
def s3_endpoint(seaweedfs_container: SeaweedFSContainer) -> str:
    """``http://host:port`` of the S3 gateway, with the buckets of the platform already created."""
    return seaweedfs_container.get_endpoint()


@pytest.fixture(scope="session")
def pg_dsn(postgres_container: PostgresContainer) -> str:
    """``postgresql://`` URI of the real database, built by testcontainers without a driver."""
    return postgres_container.get_connection_url(driver=None)


@pytest.fixture(scope="session")
def kafka_settings(kafka_bootstrap: str) -> KafkaSettings:
    return isolated_settings(KafkaSettings, bootstrap_servers=kafka_bootstrap)


@pytest.fixture(scope="session")
def s3_settings(seaweedfs_container: SeaweedFSContainer) -> S3Settings:
    return seaweedfs_container.get_settings()


@pytest.fixture(scope="session")
def db_settings(postgres_container: PostgresContainer) -> DatabaseSettings:
    return isolated_settings(
        DatabaseSettings,
        host=postgres_container.get_container_host_ip(),
        port=int(postgres_container.get_exposed_port(postgres_container.port)),
        name=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


@pytest.fixture(scope="session")
def spark_s3(seaweedfs_container: SeaweedFSContainer) -> Iterator[SparkSession]:
    """A Spark session wired to the SeaweedFS container; its jars come from Ivy (``~/.ivy2``)."""
    previous_ip = os.environ.get("SPARK_LOCAL_IP")
    # Loopback: a hostname that resolves to 127.0.1.1 (the Debian default) makes Spark warn.
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    settings = isolated_settings(
        StreamingSettings,
        bucket=f"spark-{uuid.uuid4().hex[:8]}",
        control_token=SecretStr(secrets.token_hex(10)),  # runtime secret, not a literal
        master="local[2]",
    )
    session = build_spark_session(
        settings,
        seaweedfs_container.get_settings(),
        "integration-tests",
        packages=SPARK_PACKAGES,
    )
    yield session
    session.stop()
    if previous_ip is None:
        os.environ.pop("SPARK_LOCAL_IP", None)
    else:
        os.environ["SPARK_LOCAL_IP"] = previous_ip
