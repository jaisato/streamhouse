"""The S3 client factory: nothing here talks to the network (presigning is a local operation)."""

import boto3.session
import pytest

from streamhouse.config import S3Settings
from streamhouse.storage.s3 import make_s3_client


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch) -> S3Settings:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "clave-de-acceso")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "clave-secreta")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "http://almacen.local:9000")
    monkeypatch.setenv("STREAMHOUSE_S3_REGION", "eu-west-1")
    return S3Settings()


def test_client_targets_the_configured_endpoint_and_region(settings: S3Settings) -> None:
    client = make_s3_client(settings)

    assert client.meta.endpoint_url == "http://almacen.local:9000"
    assert client.meta.region_name == "eu-west-1"


def test_client_uses_path_style_addressing_and_signature_v4(settings: S3Settings) -> None:
    client = make_s3_client(settings)

    url = client.generate_presigned_url("get_object", Params={"Bucket": "lakehouse", "Key": "k"})

    assert url.startswith("http://almacen.local:9000/lakehouse/k?")
    assert "X-Amz-Algorithm=AWS4-HMAC-SHA256" in url
    assert "Credential=clave-de-acceso%2F" in url
    assert "clave-secreta" not in url


def test_each_client_comes_from_a_session_of_its_own(
    settings: S3Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """boto3's default session is not safe to make clients from in two threads at once, and the
    API makes them lazily in a request's thread and in the export worker's."""
    sessions: list[boto3.session.Session] = []
    real_session = boto3.session.Session

    def session() -> boto3.session.Session:
        sessions.append(real_session())
        return sessions[-1]

    monkeypatch.setattr(boto3.session, "Session", session)

    clients = [make_s3_client(settings), make_s3_client(settings)]

    assert len(sessions) == 2
    assert sessions[0] is not sessions[1]
    assert [client.meta.endpoint_url for client in clients] == ["http://almacen.local:9000"] * 2


def test_client_has_bounded_timeouts_and_standard_retries(settings: S3Settings) -> None:
    config = make_s3_client(settings).meta.config

    assert (config.connect_timeout, config.read_timeout) == (5, 30)
    # botocore reports "max_attempts=3" retries as four attempts in total.
    assert config.retries == {"mode": "standard", "total_max_attempts": 4}


def test_a_client_may_wait_less_and_try_once(settings: S3Settings) -> None:
    config = make_s3_client(settings, connect_timeout=2, read_timeout=5, retries=0).meta.config

    assert (config.connect_timeout, config.read_timeout) == (2, 5)
    assert config.retries == {"mode": "standard", "total_max_attempts": 1}
