"""Presigned links to the files of an export: signing is local, nothing here reaches the store."""

from __future__ import annotations

import secrets
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

import pytest

from streamhouse.api.sharing import presign
from streamhouse.api.sharing.presign import Presigner
from streamhouse.config import S3Settings
from streamhouse.storage.s3 import make_s3_client
from tests.conftest import isolated_settings
from tests.unit.api.support import HOLDER

JOB = UUID("01a196c4-2780-7000-8000-5e5500000018")
PREFIX = f"s3://exports/holders/{HOLDER}/{JOB}/1/"
SECRET = secrets.token_hex(16)
STORE = isolated_settings(
    S3Settings,
    endpoint="http://objectstore:8333",
    access_key=secrets.token_hex(8),
    secret_key=SECRET,
)


def test_a_link_points_at_the_public_address_of_the_store_and_lives_the_ttl() -> None:
    presigner = Presigner(STORE, "http://localhost:8333", 900)

    urls = presigner.urls(PREFIX, ["sessions.parquet", "meter_values.parquet"])

    assert list(urls) == ["sessions.parquet", "meter_values.parquet"]
    for name, url in urls.items():
        parts = urlsplit(url)
        assert (parts.scheme, parts.netloc) == ("http", "localhost:8333")
        assert parts.path == f"/exports/holders/{HOLDER}/{JOB}/1/{name}"
        query = parse_qs(parts.query)
        assert query["X-Amz-Expires"] == ["900"]
        assert query["X-Amz-Algorithm"] == ["AWS4-HMAC-SHA256"]
        assert query["X-Amz-Signature"]
        assert SECRET not in url


def test_without_a_public_address_a_link_points_at_the_store_s_own() -> None:
    url = Presigner(STORE, None, 900).urls(PREFIX, ["sessions.csv"])["sessions.csv"]

    assert urlsplit(url).netloc == "objectstore:8333"


def test_a_link_may_live_less_than_the_ttl_and_never_more() -> None:
    presigner = Presigner(STORE, None, 900)

    url = presigner.urls(PREFIX, ["sessions.csv"], expires_in=60)["sessions.csv"]

    assert parse_qs(urlsplit(url).query)["X-Amz-Expires"] == ["60"]
    for seconds in (0, 901):
        with pytest.raises(ValueError, match="between 1 and 900 seconds"):
            presigner.urls(PREFIX, ["sessions.csv"], expires_in=seconds)


def test_only_an_object_of_the_store_gets_a_link() -> None:
    with pytest.raises(ValueError, match="s3://<bucket>/<key>"):
        Presigner(STORE, None, 900).urls("/tmp/holders/a/", ["sessions.csv"])  # noqa: S108


def test_only_an_object_of_the_exports_bucket_gets_a_link() -> None:
    presigner = Presigner(STORE, None, 900)

    assert presigner.bucket == STORE.exports_bucket
    with pytest.raises(ValueError, match="exports bucket"):
        presigner.urls("s3://lakehouse/silver/meter_values/", ["part-0.parquet"])


def test_the_client_is_made_once_and_only_when_a_link_is_asked_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    made: list[S3Settings] = []

    def make(settings: S3Settings) -> object:
        made.append(settings)
        return make_s3_client(settings)

    monkeypatch.setattr(presign, "make_s3_client", make)
    presigner = Presigner(STORE, "https://descargas.example.com", 900)
    assert made == []

    presigner.urls(PREFIX, ["a.csv"])
    presigner.urls(PREFIX, ["b.csv"])

    assert [settings.endpoint for settings in made] == ["https://descargas.example.com"]
    assert made[0].secret_key.get_secret_value() == SECRET  # the store's own credentials
    assert presigner.ttl_s == 900


def test_links_are_signed_with_the_signing_identity() -> None:
    signing_key = f"signer{secrets.token_hex(8)}"
    signing_secret = f"sigsec{secrets.token_hex(16)}"
    presigner = Presigner(
        STORE,
        "https://files.example.test",
        900,
        signing=(signing_key, signing_secret),
    )

    url = presigner.urls(PREFIX, ["sessions.parquet"])["sessions.parquet"]

    parts = urlsplit(url)
    assert (parts.scheme, parts.netloc) == ("https", "files.example.test")
    credential = parse_qs(parts.query)["X-Amz-Credential"][0]
    assert credential.startswith(f"{signing_key}/")
    assert not credential.startswith(f"{STORE.access_key.get_secret_value()}/")
    assert signing_secret not in url
    assert SECRET not in url

    default_url = Presigner(STORE, "https://files.example.test", 900, signing=None).urls(
        PREFIX, ["sessions.parquet"]
    )["sessions.parquet"]
    assert parse_qs(urlsplit(default_url).query)["X-Amz-Credential"][0].startswith(
        f"{STORE.access_key.get_secret_value()}/"
    )

    for bad_pair in (("", signing_secret), (signing_key, ""), ("   ", signing_secret)):
        with pytest.raises(ValueError, match="signing"):
            Presigner(STORE, "https://files.example.test", 900, signing=bad_pair)
