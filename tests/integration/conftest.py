"""Session fixtures: one real Kafka, SeaweedFS and Postgres shared by every integration test.

The settings fixtures are built from explicit values that point at the containers. Session
fixtures are created before the autouse fixtures of ``tests/conftest.py`` clear ``STREAMHOUSE_*``
and leave the working tree, so nothing here may read the environment or a ``.env`` file.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from testcontainers.community.postgres import PostgresContainer

from streamhouse.config import DatabaseSettings, KafkaSettings, S3Settings
from tests.integration.containers import POSTGRES_IMAGE, ApacheKafkaContainer, SeaweedFSContainer

DB_NAME = "streamhouse"
DB_USER = "streamhouse"
# Characters that a URI treats as delimiters, on purpose: they have to survive in the DSN.
DB_PASSWORD = "clave/de:prueba@1"


@pytest.fixture(scope="session")
def kafka_container() -> Iterator[ApacheKafkaContainer]:
    with ApacheKafkaContainer() as container:
        yield container


@pytest.fixture(scope="session")
def seaweedfs_container() -> Iterator[SeaweedFSContainer]:
    with SeaweedFSContainer() as container:
        container.create_buckets(SeaweedFSContainer.BUCKETS)
        yield container


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[PostgresContainer]:
    with PostgresContainer(
        POSTGRES_IMAGE, username=DB_USER, password=DB_PASSWORD, dbname=DB_NAME, driver=None
    ) as container:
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
    return KafkaSettings(bootstrap_servers=kafka_bootstrap, _env_file=None)


@pytest.fixture(scope="session")
def s3_settings(seaweedfs_container: SeaweedFSContainer) -> S3Settings:
    return seaweedfs_container.get_settings()


@pytest.fixture(scope="session")
def db_settings(postgres_container: PostgresContainer) -> DatabaseSettings:
    return DatabaseSettings(
        host=postgres_container.get_container_host_ip(),
        port=int(postgres_container.get_exposed_port(postgres_container.port)),
        name=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        _env_file=None,
    )
