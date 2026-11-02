"""The smoke checks against real Kafka, SeaweedFS and Postgres in containers.

The unit tests drive each check with test doubles; these make sure the real clients behave the way
the doubles assume: the real broker, the real S3 identity set up by the real entrypoint and the
real libpq error messages.
"""

from __future__ import annotations

import http.client
import re
from urllib.parse import quote, urlsplit

import pytest
from pydantic import SecretStr
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import DatabaseSettings, KafkaSettings, S3Settings
from streamhouse.ops.smoke import check_kafka, check_object_store, check_postgres, run_smoke
from streamhouse.storage.s3 import make_s3_client
from tests.integration.containers import reserve_free_port

pytestmark = pytest.mark.integration

WRONG_SECRET = "otraClaveDePrueba"
WRONG_PASSWORD = "otra/clave:incorrecta@1"


def _offset(detail: str) -> int:
    """Offset that a successful Kafka check ends its detail with (``...smoke[0]@7``)."""
    match = re.search(r"@(\d+)$", detail)
    assert match, detail
    return int(match.group(1))


# --- Kafka ----------------------------------------------------------------------------------


def test_check_kafka_round_trips_a_message_through_a_real_broker(kafka_bootstrap: str) -> None:
    result = check_kafka(kafka_bootstrap)

    assert result.ok, result.detail
    assert result.name == "kafka"
    assert kafka_bootstrap in result.detail
    assert "streamhouse.smoke" in result.detail


def test_check_kafka_reads_back_each_run_from_the_offset_it_wrote(kafka_bootstrap: str) -> None:
    # The topic exists after the first run: the second finds it, and its message is the next one.
    first = check_kafka(kafka_bootstrap)
    second = check_kafka(kafka_bootstrap)

    assert first.ok, first.detail
    assert second.ok, second.detail
    assert _offset(second.detail) == _offset(first.detail) + 1


def test_check_kafka_fails_fast_when_nothing_listens_at_the_address() -> None:
    bootstrap = f"localhost:{reserve_free_port()}"

    result = check_kafka(bootstrap, timeout_s=2)

    assert not result.ok
    assert bootstrap in result.detail
    assert result.duration_ms < 10_000


# --- S3 -------------------------------------------------------------------------------------


def test_check_object_store_round_trips_an_object_through_seaweedfs(
    s3_settings: S3Settings,
) -> None:
    client = make_s3_client(s3_settings)

    result = check_object_store(client, s3_settings.buckets)

    assert result.ok, result.detail
    assert result.name == "s3"
    assert s3_settings.endpoint in result.detail
    assert all(bucket in result.detail for bucket in s3_settings.buckets)


def test_check_object_store_fails_for_a_bucket_that_does_not_exist(s3_settings: S3Settings) -> None:
    client = make_s3_client(s3_settings)

    result = check_object_store(client, (*s3_settings.buckets, "no-existe"))

    assert not result.ok
    assert "no-existe" in result.detail
    assert "404" in result.detail


def test_check_object_store_reports_wrong_credentials_without_leaking_them(
    s3_settings: S3Settings,
) -> None:
    wrong = s3_settings.model_copy(update={"secret_key": SecretStr(WRONG_SECRET)})

    result = check_object_store(make_s3_client(wrong), wrong.buckets)

    assert not result.ok
    assert "403" in result.detail
    assert WRONG_SECRET not in result.detail
    assert s3_settings.secret_key.get_secret_value() not in result.detail


def test_seaweedfs_only_serves_the_identity_of_the_entrypoint(s3_endpoint: str) -> None:
    # An unsigned request has no identity, so the S3 gateway refuses it: the identity file built by
    # deploy/seaweedfs/entrypoint.sh is in force.
    parts = urlsplit(s3_endpoint)
    connection = http.client.HTTPConnection(parts.hostname, parts.port, timeout=10)
    try:
        connection.request("PUT", "/lakehouse/anonymous", body=b"x")
        status = connection.getresponse().status
    finally:
        connection.close()

    assert status == 403


# --- Postgres -------------------------------------------------------------------------------


def test_check_postgres_connects_with_the_dsn_testcontainers_builds(pg_dsn: str) -> None:
    result = check_postgres(pg_dsn)

    assert result.ok, result.detail
    assert result.name == "postgres"
    assert "PostgreSQL 17" in result.detail


def test_check_postgres_connects_with_the_dsn_of_the_settings(
    db_settings: DatabaseSettings,
) -> None:
    # The password holds "/", ":" and "@": dsn() must percent-encode them or libpq misreads the URI.
    result = check_postgres(db_settings.dsn())

    assert result.ok, result.detail
    assert f"{db_settings.host}:{db_settings.port}/{db_settings.name}" in result.detail


def test_check_postgres_rejects_a_wrong_password_without_leaking_it(
    db_settings: DatabaseSettings,
) -> None:
    wrong = db_settings.model_copy(update={"password": SecretStr(WRONG_PASSWORD)})

    result = check_postgres(wrong.dsn())

    assert not result.ok
    assert "password authentication failed" in result.detail
    assert WRONG_PASSWORD not in result.detail
    assert quote(WRONG_PASSWORD, safe="") not in result.detail


# --- The whole platform ---------------------------------------------------------------------


def test_run_smoke_passes_against_the_real_platform(
    kafka_settings: KafkaSettings, s3_settings: S3Settings, db_settings: DatabaseSettings
) -> None:
    results = run_smoke(kafka_settings, s3_settings, db_settings)

    assert [(result.name, result.ok) for result in results] == [
        ("kafka", True),
        ("s3", True),
        ("postgres", True),
    ], [result.detail for result in results]


def test_ops_smoke_command_passes_with_the_settings_read_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
    kafka_settings: KafkaSettings,
    s3_settings: S3Settings,
    db_settings: DatabaseSettings,
) -> None:
    secrets = (s3_settings.secret_key.get_secret_value(), db_settings.password.get_secret_value())
    environment = {
        "STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS": kafka_settings.bootstrap_servers,
        "STREAMHOUSE_S3_ENDPOINT": s3_settings.endpoint,
        "STREAMHOUSE_S3_ACCESS_KEY": s3_settings.access_key.get_secret_value(),
        "STREAMHOUSE_S3_SECRET_KEY": secrets[0],
        "STREAMHOUSE_DB_HOST": db_settings.host,
        "STREAMHOUSE_DB_PORT": str(db_settings.port),
        "STREAMHOUSE_DB_NAME": db_settings.name,
        "STREAMHOUSE_DB_USER": db_settings.user,
        "STREAMHOUSE_DB_PASSWORD": secrets[1],
    }
    for name, value in environment.items():
        monkeypatch.setenv(name, value)

    result = CliRunner().invoke(app, ["ops", "smoke"])

    assert result.exit_code == 0, result.output
    assert [line.split()[0] for line in result.output.splitlines()] == ["OK", "OK", "OK"]
    assert not any(secret in result.output for secret in secrets)
