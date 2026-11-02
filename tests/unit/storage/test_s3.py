"""The S3 client factory: nothing here talks to the network (presigning is a local operation)."""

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


def test_client_has_bounded_timeouts_and_standard_retries(settings: S3Settings) -> None:
    config = make_s3_client(settings).meta.config

    assert (config.connect_timeout, config.read_timeout) == (5, 30)
    # botocore reports "max_attempts=3" retries as four attempts in total.
    assert config.retries == {"mode": "standard", "total_max_attempts": 4}
