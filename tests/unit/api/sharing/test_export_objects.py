"""The objects of the exports in the store, through a stubbed boto3: no network is reached."""

from __future__ import annotations

import hashlib
import io
import secrets
from collections.abc import Iterator
from uuid import UUID

import pytest
from botocore.response import StreamingBody
from botocore.stub import Stubber

from streamhouse.api.sharing import export_objects
from streamhouse.api.sharing.export_objects import (
    READ_CHUNK_BYTES,
    S3ExportObjects,
    job_prefix,
    object_prefix,
    split_uri,
)
from streamhouse.config import S3Settings
from streamhouse.storage.s3 import make_s3_client
from tests.unit.api.support import HOLDER

JOB = UUID("01a196c4-2780-7000-8000-5e5500000018")
PREFIX = f"s3://exports/holders/{HOLDER}/{JOB}/2/"
KEY = f"holders/{HOLDER}/{JOB}/2/"


@pytest.fixture
def settings() -> S3Settings:
    return S3Settings(
        endpoint="http://objectstore:8333",
        access_key=secrets.token_hex(8),
        secret_key=secrets.token_hex(16),
        exports_bucket="exports",
        _env_file=None,
    )


@pytest.fixture
def stub(settings: S3Settings, monkeypatch: pytest.MonkeyPatch) -> Iterator[Stubber]:
    """The client the objects make, stubbed: each call must be one the test expects."""
    client = make_s3_client(settings)
    made: list[S3Settings] = []

    def make(given: S3Settings) -> object:
        made.append(given)
        return client

    monkeypatch.setattr(export_objects, "make_s3_client", make)
    with Stubber(client) as stubber:
        yield stubber
        stubber.assert_no_pending_responses()
    assert made in ([], [settings])  # made once, when first needed


def test_the_directory_of_a_job_holds_the_directory_of_each_of_its_attempts() -> None:
    directory = job_prefix("exports", HOLDER, JOB)

    assert directory == f"s3://exports/holders/{HOLDER}/{JOB}/"
    for attempt in (1, 2, 3):
        assert object_prefix("exports", HOLDER, JOB, attempt).startswith(directory)


def test_the_objects_of_an_attempt_go_under_its_holder_job_and_attempt() -> None:
    assert object_prefix("exports", HOLDER, JOB, 2) == PREFIX
    assert object_prefix("exports", HOLDER, JOB, 3) != PREFIX  # two attempts never share one


def test_an_attempt_s_prefix_is_in_the_exports_bucket_of_the_settings(
    settings: S3Settings,
) -> None:
    objects = S3ExportObjects(settings.model_copy(update={"exports_bucket": "descargas"}))

    assert objects.prefix(HOLDER, JOB, 2) == f"s3://descargas/holders/{HOLDER}/{JOB}/2/"


@pytest.mark.parametrize(
    ("uri", "parts"),
    [
        ("s3://exports/holders/a/manifest.json", ("exports", "holders/a/manifest.json")),
        ("s3://exports/holders/", ("exports", "holders/")),
    ],
)
def test_a_uri_names_a_bucket_and_a_key(uri: str, parts: tuple[str, str]) -> None:
    assert split_uri(uri) == parts


@pytest.mark.parametrize(
    "uri", ["exports/holders/a", "s3a://exports/k", "s3://exports", "s3://exports/", "s3:///k"]
)
def test_what_is_no_object_of_a_bucket_is_refused(uri: str) -> None:
    with pytest.raises(ValueError, match="s3://<bucket>/<key>"):
        split_uri(uri)


def test_nothing_is_asked_of_the_store_until_an_object_is(
    settings: S3Settings, stub: Stubber
) -> None:
    S3ExportObjects(settings)  # the stub fixture checks that no client was made


def test_put_writes_the_object(settings: S3Settings, stub: Stubber) -> None:
    body = b'{"types": {}}'
    stub.add_response(
        "put_object", {}, {"Bucket": "exports", "Key": f"{KEY}manifest.json", "Body": body}
    )

    S3ExportObjects(settings).put(f"{PREFIX}manifest.json", body)


def test_the_client_is_made_once_for_every_call(settings: S3Settings, stub: Stubber) -> None:
    objects = S3ExportObjects(settings)
    for _ in range(2):
        stub.add_response(
            "put_object", {}, {"Bucket": "exports", "Key": f"{KEY}manifest.json", "Body": b"{}"}
        )

    objects.put(f"{PREFIX}manifest.json", b"{}")
    objects.put(f"{PREFIX}manifest.json", b"{}")  # the stub fixture checks it was made once


def test_the_digest_of_an_object_is_read_back_from_the_store_a_chunk_at_a_time(
    settings: S3Settings, stub: Stubber
) -> None:
    data = secrets.token_bytes(2 * READ_CHUNK_BYTES + 17)
    stub.add_response(
        "get_object",
        {"Body": StreamingBody(io.BytesIO(data), len(data))},
        {"Bucket": "exports", "Key": f"{KEY}sessions.parquet"},
    )

    digest = S3ExportObjects(settings).sha256(f"{PREFIX}sessions.parquet")

    assert digest == hashlib.sha256(data).hexdigest()


def no_unfinished_uploads(stub: Stubber) -> None:
    """The store answers that no upload under the prefix is unfinished."""
    stub.add_response(
        "list_multipart_uploads", {"IsTruncated": False}, {"Bucket": "exports", "Prefix": KEY}
    )


def test_delete_under_aborts_the_unfinished_uploads_of_the_prefix_page_by_page(
    settings: S3Settings, stub: Stubber
) -> None:
    """A write that died half way leaves its parts in an upload that no listing of objects shows:
    personal data that no cleanup would reach."""
    listing = {"Bucket": "exports", "Prefix": KEY}
    first = [(f"{KEY}meter_values.parquet", "u1"), (f"{KEY}sessions.parquet", "u2")]
    second = [(f"{KEY}meter_values.parquet", "u3")]
    stub.add_response(
        "list_multipart_uploads",
        {
            "Uploads": [{"Key": key, "UploadId": upload} for key, upload in first],
            "IsTruncated": True,
            "NextKeyMarker": f"{KEY}sessions.parquet",
            "NextUploadIdMarker": "u2",
        },
        listing,
    )
    for key, upload in first:
        stub.add_response(
            "abort_multipart_upload", {}, {"Bucket": "exports", "Key": key, "UploadId": upload}
        )
    stub.add_response(
        "list_multipart_uploads",
        {
            "Uploads": [{"Key": key, "UploadId": upload} for key, upload in second],
            "IsTruncated": False,
        },
        {**listing, "KeyMarker": f"{KEY}sessions.parquet", "UploadIdMarker": "u2"},
    )
    for key, upload in second:
        stub.add_response(
            "abort_multipart_upload", {}, {"Bucket": "exports", "Key": key, "UploadId": upload}
        )
    stub.add_response("list_objects_v2", {"IsTruncated": False}, listing)

    assert S3ExportObjects(settings).delete_under(PREFIX) == 3


def test_delete_under_removes_every_object_of_the_prefix_page_by_page(
    settings: S3Settings, stub: Stubber
) -> None:
    first = [f"{KEY}{n}.parquet" for n in range(3)]
    second = [f"{KEY}manifest.json"]
    listing = {"Bucket": "exports", "Prefix": KEY}
    no_unfinished_uploads(stub)
    stub.add_response(
        "list_objects_v2",
        {
            "Contents": [{"Key": key} for key in first],
            "IsTruncated": True,
            "NextContinuationToken": "t",
        },
        listing,
    )
    stub.add_response(
        "delete_objects",
        {},
        {
            "Bucket": "exports",
            "Delete": {"Objects": [{"Key": key} for key in first], "Quiet": True},
        },
    )
    stub.add_response(
        "list_objects_v2",
        {"Contents": [{"Key": key} for key in second], "IsTruncated": False},
        {**listing, "ContinuationToken": "t"},
    )
    stub.add_response(
        "delete_objects",
        {},
        {
            "Bucket": "exports",
            "Delete": {"Objects": [{"Key": key} for key in second], "Quiet": True},
        },
    )

    assert S3ExportObjects(settings).delete_under(PREFIX) == 4


def test_delete_under_an_empty_prefix_deletes_nothing(settings: S3Settings, stub: Stubber) -> None:
    no_unfinished_uploads(stub)
    stub.add_response(
        "list_objects_v2", {"IsTruncated": False}, {"Bucket": "exports", "Prefix": KEY}
    )

    assert S3ExportObjects(settings).delete_under(PREFIX) == 0


def test_objects_the_store_would_not_delete_are_an_error_that_names_none(
    settings: S3Settings, stub: Stubber
) -> None:
    no_unfinished_uploads(stub)
    stub.add_response(
        "list_objects_v2",
        {"Contents": [{"Key": f"{KEY}sessions.parquet"}], "IsTruncated": False},
        {"Bucket": "exports", "Prefix": KEY},
    )
    stub.add_response(
        "delete_objects",
        {"Errors": [{"Key": f"{KEY}sessions.parquet", "Code": "AccessDenied"}]},
        {
            "Bucket": "exports",
            "Delete": {"Objects": [{"Key": f"{KEY}sessions.parquet"}], "Quiet": True},
        },
    )

    with pytest.raises(RuntimeError, match="1 object could not be deleted") as error:
        S3ExportObjects(settings).delete_under(PREFIX)

    assert HOLDER not in str(error.value)


@pytest.mark.parametrize(
    "prefix",
    [
        f"s3://exports/holders/{HOLDER}/{JOB}/2",  # an object, not a directory
        "s3://lakehouse/holders/a/",  # another bucket
    ],
)
def test_delete_under_refuses_what_is_no_directory_of_the_exports_bucket(
    settings: S3Settings, stub: Stubber, prefix: str
) -> None:
    with pytest.raises(ValueError, match="a directory of the exports bucket"):
        S3ExportObjects(settings).delete_under(prefix)


def test_the_objects_of_another_bucket_are_never_touched(
    settings: S3Settings, stub: Stubber
) -> None:
    objects = S3ExportObjects(settings)

    with pytest.raises(ValueError, match="not in the exports bucket"):
        objects.put("s3://lakehouse/silver/x.parquet", b"")
    with pytest.raises(ValueError, match="not in the exports bucket"):
        objects.sha256("s3://lakehouse/silver/x.parquet")
