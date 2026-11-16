"""Exports end to end against a real SeaweedFS and a real Postgres: written, then downloaded.

The tables of the fixtures of the lakehouse are copied to a streaming bucket of their own in the
store. ``streamhouse api exports run`` writes an export of holder A to
``s3://exports/holders/<A>/<job>/<attempt>/``; each presigned link, the presigner's and the API's,
is downloaded with urllib, signature checked by the store, and the SHA-256 of what comes is the
manifest's. The worker inside the API process does the same on its own for an export asked for
over HTTP, and the CSV it writes is the text of the route's. A table that is not in the store
fails its export with a line that names no place of it. Eight days on, ``streamhouse api sweep``
expires an export, deletes its objects and anchors the audit chain, which ``audit verify`` holds
until the tail of the chain is cut.
"""

from __future__ import annotations

import hashlib
import io
import json
import secrets
import time
import urllib.request
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import Engine
from typer.testing import CliRunner

from streamhouse.api import cli as api_cli
from streamhouse.api.app import create_app
from streamhouse.api.audit import AuditLog
from streamhouse.api.auth import Principal
from streamhouse.api.context import (
    assemble_context,
    duckdb_factory,
    export_connections,
    export_duckdb_factory,
)
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.sharing.export_objects import S3ExportObjects
from streamhouse.api.sharing.exports import ExportJob, ExportJobStore, ExportRequest
from streamhouse.api.sharing.presign import Presigner
from streamhouse.cli import app
from streamhouse.clock import SystemClock
from streamhouse.config import ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings
from streamhouse.storage.s3 import make_s3_client
from tests.integration.containers import SeaweedFSContainer
from tests.integration.test_api_postgres import (  # noqa: F401 - fixtures
    new_database,
    pg_engine,
    tamper_behind_the_triggers,
)

pytestmark = pytest.mark.integration

CLOCK = SystemClock()
LAKEHOUSE_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "lakehouse"
HOLDERS: dict[str, Any] = json.loads(
    (LAKEHOUSE_FIXTURES / "holders.json").read_text(encoding="utf-8")
)
HOLDER_A: str = HOLDERS["HOLDER_A"]
ACTOR = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER_A)
#: Seconds the worker of the API is given to write an export of the fixtures.
WORKER_BOUND_S = 120


@pytest.fixture(scope="module")
def streaming_bucket(seaweedfs_container: SeaweedFSContainer) -> str:
    """A bucket of its own holding the Silver tables and the sessions of the fixtures."""
    bucket = f"exports-it-{uuid.uuid4().hex[:8]}"
    seaweedfs_container.create_buckets([bucket])
    client = make_s3_client(seaweedfs_container.get_settings())
    for path in sorted(LAKEHOUSE_FIXTURES.rglob("*")):
        relative = path.relative_to(LAKEHOUSE_FIXTURES)
        if path.is_file() and relative.parts[0] in {"silver", "aggregates"}:
            client.upload_file(str(path), bucket, relative.as_posix())
    return bucket


def point_the_cli_at(
    database: DatabaseSettings, s3: S3Settings, bucket: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Give ``streamhouse api`` the database, the store and the streaming bucket: no pepper."""
    for name, value in {
        "DB_HOST": database.host,
        "DB_PORT": str(database.port),
        "DB_NAME": database.name,
        "DB_USER": database.user,
        "DB_PASSWORD": database.password.get_secret_value(),
        "S3_ENDPOINT": s3.endpoint,
        "S3_ACCESS_KEY": s3.access_key.get_secret_value(),
        "S3_SECRET_KEY": s3.secret_key.get_secret_value(),
        "S3_REGION": s3.region,
        "S3_EXPORTS_BUCKET": s3.exports_bucket,
        "STREAMING_BUCKET": bucket,
    }.items():
        monkeypatch.setenv(f"STREAMHOUSE_{name}", value)


def download(url: str) -> bytes:
    """What a client gets from a presigned link of the test's own store."""
    assert url.startswith("http://")
    with urllib.request.urlopen(url, timeout=30) as answer:  # noqa: S310 - http only, checked above
        body: bytes = answer.read()
    return body


def objects_of(s3: S3Settings, job: ExportJob) -> list[str]:
    """The keys of the exports bucket under the directory of ``job``."""
    listing = make_s3_client(s3).list_objects_v2(
        Bucket=s3.exports_bucket, Prefix=f"holders/{job.holder}/{job.id}/"
    )
    return sorted(obj["Key"] for obj in listing.get("Contents", []))


@pytest.fixture
def store(pg_engine: Engine) -> ExportJobStore:  # noqa: F811 - the fixture imported above
    return ExportJobStore(pg_engine, AuditLog(CLOCK), CLOCK)


def test_exports_run_writes_to_the_store_and_each_link_downloads_what_the_manifest_says(
    pg_engine: Engine,  # noqa: F811 - the fixture imported above
    new_database: DatabaseSettings,  # noqa: F811 - the fixture imported above
    s3_settings: S3Settings,
    streaming_bucket: str,
    store: ExportJobStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = store.request(HOLDER_A, ExportRequest(types=["sessions", "meter_values"]), ACTOR)
    point_the_cli_at(new_database, s3_settings, streaming_bucket, monkeypatch)

    result = CliRunner().invoke(app, ["api", "exports", "run"])

    assert result.exit_code == 0, result.output
    *logged, said = result.stdout.splitlines()  # the logs go to stdout, as in the containers
    assert said == "exports: 1 claimed, 1 succeeded, 0 failed"
    assert [json.loads(line)["event"] for line in logged] == ["export_succeeded"]
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert done.status == "succeeded"
    assert done.object_prefix == f"s3://exports/holders/{HOLDER_A}/{job.id}/1/"
    assert objects_of(s3_settings, job) == [
        f"holders/{HOLDER_A}/{job.id}/1/{name}"
        for name in ("manifest.json", "meter_values.parquet", "sessions.parquet")
    ]
    manifest = done.manifest
    assert manifest is not None
    files = [entry["object"] for entry in manifest["types"].values()]
    links = Presigner(s3_settings, None, 900).urls(done.object_prefix, ["manifest.json", *files])
    assert json.loads(download(links["manifest.json"])) == manifest
    expected = {
        "sessions": len(HOLDERS["sessions"][HOLDER_A]),
        "meter_values": HOLDERS["rows"][HOLDER_A]["meter_values"],
    }
    for name, entry in manifest["types"].items():
        data = download(links[entry["object"]])
        assert hashlib.sha256(data).hexdigest() == entry["sha256"], name
        table = pq.read_table(io.BytesIO(data))
        assert table.num_rows == entry["rows"] == expected[name], name
        assert set(table["driver_pseudo_id"].to_pylist()) == {HOLDER_A}, name

    # The holder's own route hands out a link that downloads the same file.
    settings = ApiSettings(key_pepper=SecretStr(secrets.token_hex(24)), _env_file=None)
    pool = DuckPool(duckdb_factory(settings, s3_settings), 1)
    location = StreamingLocationSettings(bucket=streaming_bucket, _env_file=None)
    ctx = assemble_context(
        settings,
        pg_engine,
        CLOCK,
        (),
        duck=pool,
        sources=DataSources.from_settings(location),
        s3=s3_settings,
    )
    key, _ = ctx.keys.create("holder", HOLDER_A, "phone")
    try:
        with TestClient(create_app(ctx)) as client:
            answer = client.get(f"/me/exports/{job.id}", headers={"Authorization": f"Bearer {key}"})
    finally:
        pool.close()
    assert answer.status_code == 200, answer.text
    link = answer.json()["files"]["sessions"]
    assert hashlib.sha256(download(link)).hexdigest() == manifest["types"]["sessions"]["sha256"]
    result_of_audit = AuditLog(CLOCK).verify(pg_engine)
    assert result_of_audit.ok
    actions = [row["action"] for row in reversed(AuditLog(CLOCK).recent(pg_engine, 10))]
    assert actions == [
        "export.requested",
        "export.succeeded",
        "key.created",
        "export.url_issued",
    ]


def test_an_export_of_tables_not_in_the_store_fails_with_a_line_that_names_no_place_of_it(
    new_database: DatabaseSettings,  # noqa: F811 - the fixture imported above
    s3_settings: S3Settings,
    store: ExportJobStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = store.request(HOLDER_A, ExportRequest(types=["meter_values"]), ACTOR)
    point_the_cli_at(new_database, s3_settings, s3_settings.quality_bucket, monkeypatch)

    result = CliRunner().invoke(app, ["api", "exports", "run"])

    assert result.exit_code == 0, result.output  # a failed job is the queue's to keep
    *logged, said = result.stdout.splitlines()
    assert said == "exports: 1 claimed, 0 succeeded, 1 failed"
    assert [json.loads(line)["event"] for line in logged] == ["export_failed"]
    assert s3_settings.endpoint.removeprefix("http://") not in result.stdout
    failed = store.get(job.id, HOLDER_A)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error
    host = s3_settings.endpoint.removeprefix("http://")
    for place in (host, host.split(":")[0], s3_settings.quality_bucket, "s3://", HOLDER_A):
        assert place not in failed.error, place
    assert objects_of(s3_settings, job) == []


def test_the_cleanup_of_an_attempt_takes_what_a_failed_write_left_and_unfinished_uploads(
    s3_settings: S3Settings,
) -> None:
    """A ``COPY`` that fails after its first parts completes its upload: what it wrote stays as an
    object. A writer that dies leaves its upload unfinished, its parts in no listing of objects.
    Deleting the attempt takes both, and nothing of another attempt."""
    attempt = f"s3://exports/holders/{HOLDER_A}/{uuid.uuid4()}/1/"
    other = f"holders/{HOLDER_A}/{uuid.uuid4()}/1/sessions.parquet"
    key = attempt.removeprefix("s3://exports/")
    con = export_connections(s3_settings, memory_limit="256MB", threads=1)()
    try:
        with pytest.raises(duckdb.InvalidInputException, match="half way"):
            con.execute(  # about 12 MB of text: several parts of 5 MiB before the error
                "COPY (SELECT range, md5(range::VARCHAR) || md5((range + 1)::VARCHAR) AS text,"
                " CASE WHEN range > 150000 THEN error('half way') END AS stop FROM range(300000))"
                " TO $1 (FORMAT csv)",
                [f"{attempt}meter_values.csv"],
            )
    finally:
        con.close()
    client = make_s3_client(s3_settings)
    for upload_key in (f"{key}sessions.parquet", other):
        upload = client.create_multipart_upload(Bucket="exports", Key=upload_key)
        client.upload_part(
            Bucket="exports",
            Key=upload_key,
            UploadId=upload["UploadId"],
            PartNumber=1,
            Body=secrets.token_bytes(5 * 1024 * 1024),
        )

    def under(prefix: str) -> tuple[list[str], list[str]]:
        objects = client.list_objects_v2(Bucket="exports", Prefix=prefix).get("Contents", [])
        uploads = client.list_multipart_uploads(Bucket="exports", Prefix=prefix).get("Uploads", [])
        return [obj["Key"] for obj in objects], [each["Key"] for each in uploads]

    assert under(key) == ([f"{key}meter_values.csv"], [f"{key}sessions.parquet"])

    assert S3ExportObjects(s3_settings).delete_under(attempt) == 2

    assert under(key) == ([], [])
    [left] = client.list_multipart_uploads(Bucket="exports", Prefix=other)["Uploads"]
    client.abort_multipart_upload(Bucket="exports", Key=other, UploadId=left["UploadId"])


@pytest.fixture
def worker_app(
    pg_engine: Engine,  # noqa: F811 - the fixture imported above
    s3_settings: S3Settings,
    streaming_bucket: str,
) -> Iterator[tuple[TestClient, str]]:
    """The API over the store, with its export worker looking for work every 0.2 s, and the key
    of holder A."""
    settings = ApiSettings(
        key_pepper=SecretStr(secrets.token_hex(24)), export_poll_seconds=0.2, _env_file=None
    )
    location = StreamingLocationSettings(bucket=streaming_bucket, _env_file=None)
    pool = DuckPool(duckdb_factory(settings, s3_settings), settings.max_concurrent_queries)
    ctx = assemble_context(
        settings,
        pg_engine,
        CLOCK,
        (),
        duck=pool,
        sources=DataSources.from_settings(location),
        s3=s3_settings,
        export_pool=DuckPool(export_duckdb_factory(settings, s3_settings), 1),
    )
    key, _ = ctx.keys.create("holder", HOLDER_A, "phone")
    try:
        with TestClient(create_app(ctx)) as client:
            yield client, str(key)
    finally:
        pool.close()


def test_the_worker_of_the_api_writes_an_export_asked_for_whose_csv_is_the_route_s(
    worker_app: tuple[TestClient, str],
    pg_engine: Engine,  # noqa: F811 - the fixture imported above
) -> None:
    client, key = worker_app
    headers = {"Authorization": f"Bearer {key}"}

    made = client.post(
        "/me/exports", json={"format": "csv", "types": ["sessions"]}, headers=headers
    )
    assert made.status_code == 202, made.text
    deadline = time.monotonic() + WORKER_BOUND_S
    while True:
        answer = client.get(f"/me/exports/{made.json()['id']}", headers=headers).json()
        if answer["status"] in {"succeeded", "failed"} or time.monotonic() > deadline:
            break
        time.sleep(0.2)
    route = client.get("/me/sessions", params={"format": "csv", "limit": 4_000}, headers=headers)

    assert answer["status"] == "succeeded", answer
    assert route.status_code == 200, route.text
    data = download(answer["files"]["sessions"])
    assert data == route.content
    assert hashlib.sha256(data).hexdigest() == answer["manifest"]["types"]["sessions"]["sha256"]
    assert AuditLog(CLOCK).verify(pg_engine).ok


class AheadClock(SystemClock):
    """The real clock, ``ahead`` of it."""

    def __init__(self, ahead: timedelta) -> None:
        self.ahead = ahead

    def now(self) -> datetime:
        return super().now() + self.ahead


def test_the_sweep_deletes_an_expired_export_from_the_store_and_anchors_what_verify_checks(
    pg_engine: Engine,  # noqa: F811 - the fixture imported above
    new_database: DatabaseSettings,  # noqa: F811 - the fixture imported above
    s3_settings: S3Settings,
    seaweedfs_container: SeaweedFSContainer,
    streaming_bucket: str,
    store: ExportJobStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Eight days on, ``api sweep`` marks a written export expired, deletes its objects from the
    bucket and records it, then anchors the chain in a quality bucket of the test's own. ``audit
    verify`` holds that anchor, until the chain loses its tail behind the triggers."""
    quality = f"quality-it-{uuid.uuid4().hex[:8]}"
    seaweedfs_container.create_buckets([quality])
    job = store.request(HOLDER_A, ExportRequest(types=["sessions"]), ACTOR)
    point_the_cli_at(new_database, s3_settings, streaming_bucket, monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_S3_QUALITY_BUCKET", quality)
    written = CliRunner().invoke(app, ["api", "exports", "run"])
    assert written.exit_code == 0, written.output
    assert len(objects_of(s3_settings, job)) == 2  # the sessions and the manifest
    ahead = AheadClock(timedelta(days=8))
    monkeypatch.setattr(api_cli, "SystemClock", lambda: ahead)

    swept = CliRunner().invoke(app, ["api", "sweep", "--json"])

    assert swept.exit_code == 0, swept.output
    *logged, said = swept.stdout.splitlines()
    assert logged == []
    summary = json.loads(said)
    assert (summary["ok"], summary["exports_expired"], summary["exports_cleaned"]) == (True, 1, 1)
    assert (summary["objects_deleted"], summary["cleanups_failed"]) == (2, 0)
    assert objects_of(s3_settings, job) == []
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert done.status == "expired"
    assert done.files_deleted_at is not None
    # The anchor: the day of the sweep in UTC, the chain up to the row the sweep itself wrote.
    day = summary["anchor"]["date"]  # the sweep's own: the clock may cross midnight meanwhile
    assert day in {
        ahead.now().date().isoformat(),
        (ahead.now() - timedelta(hours=1)).date().isoformat(),
    }
    key = f"audit/anchors/{day}.json"
    kept = make_s3_client(s3_settings).get_object(Bucket=quality, Key=key)
    anchor = json.loads(kept["Body"].read())
    assert anchor == summary["anchor"]
    [newest] = AuditLog(CLOCK).recent(pg_engine, 1)
    assert newest["action"] == "export.expired"
    assert (anchor["date"], anchor["rows"], anchor["head_id"], anchor["head_hash"]) == (
        day,
        3,  # requested, succeeded, expired
        newest["id"],
        newest["row_hash"],
    )

    verified = CliRunner().invoke(app, ["api", "audit", "verify", "--json"])

    assert verified.exit_code == 0, verified.output
    result = json.loads(verified.stdout)
    assert (result["ok"], result["rows"], result["anchor_date"], result["anchor_ok"]) == (
        True,
        3,
        day,
        True,
    )
    assert result["anchor_consulted"] is True

    tamper_behind_the_triggers(pg_engine, "DELETE FROM audit_log WHERE id = :id", id=newest["id"])
    cut = CliRunner().invoke(app, ["api", "audit", "verify", "--json"])

    assert cut.exit_code == 1
    result = json.loads(cut.stdout)
    assert (result["ok"], result["rows"], result["breaks"]) == (False, 2, 0)  # whole, shorter
    assert (result["reason"], result["first_broken_id"], result["anchor_ok"]) == (
        "anchor_mismatch",
        None,
        False,
    )

    # The next sweep does not anchor the chain it finds cut: it fails, and the cut stays seen.
    ahead.ahead += timedelta(hours=1)
    again = CliRunner().invoke(app, ["api", "sweep", "--json"])

    assert again.exit_code == 1
    *logged, said = again.stdout.splitlines()
    assert [json.loads(line)["error"] for line in logged] == ["AnchorNotHeld"]
    assert (json.loads(said)["failed"], json.loads(said)["anchor"]) == (["audit_anchor"], None)
    still = make_s3_client(s3_settings).get_object(Bucket=quality, Key=key)
    assert json.loads(still["Body"].read()) == anchor
    keys = make_s3_client(s3_settings).list_objects_v2(Bucket=quality, Prefix="audit/anchors/")
    assert [obj["Key"] for obj in keys["Contents"]] == [key]
    after = CliRunner().invoke(app, ["api", "audit", "verify", "--json"])
    assert after.exit_code == 1
    assert json.loads(after.stdout)["reason"] == "anchor_mismatch"


def test_a_presigned_link_of_the_signer_reads_one_export_and_nothing_else(
    seaweedfs_container: SeaweedFSContainer,
    s3_settings: S3Settings,
) -> None:
    from botocore.exceptions import ClientError

    admin = make_s3_client(s3_settings)
    export_key = f"holders/{HOLDER_A}/{uuid.uuid4()}/1/sessions.parquet"
    payload = b"PAR1-signer-test-payload"
    admin.put_object(Bucket=s3_settings.exports_bucket, Key=export_key, Body=payload)
    admin.put_object(
        Bucket=s3_settings.quality_bucket,
        Key="audit/anchors/signer-probe.json",
        Body=b"{}",
    )

    signer_pair = seaweedfs_container.identity_pair("signer")
    prefix = f"s3://{s3_settings.exports_bucket}/holders/{HOLDER_A}/"
    subpath = export_key.removeprefix(f"holders/{HOLDER_A}/")
    url = Presigner(s3_settings, None, 900, signing=signer_pair).urls(prefix, [subpath])[subpath]
    assert download(url) == payload

    signer_s3 = s3_settings.model_copy(
        update={
            "access_key": SecretStr(signer_pair[0]),
            "secret_key": SecretStr(signer_pair[1]),
        }
    )
    signer_client = make_s3_client(signer_s3)

    with pytest.raises(ClientError) as list_err:
        signer_client.list_objects_v2(Bucket=s3_settings.exports_bucket)
    assert list_err.value.response["Error"]["Code"] == "AccessDenied"

    with pytest.raises(ClientError) as put_err:
        signer_client.put_object(
            Bucket=s3_settings.exports_bucket,
            Key=f"holders/{HOLDER_A}/forged.txt",
            Body=b"nope",
        )
    assert put_err.value.response["Error"]["Code"] == "AccessDenied"

    with pytest.raises(ClientError) as quality_err:
        signer_client.get_object(
            Bucket=s3_settings.quality_bucket,
            Key="audit/anchors/signer-probe.json",
        )
    assert quality_err.value.response["Error"]["Code"] == "AccessDenied"


def test_the_api_identity_cannot_write_the_anchors_or_the_lakehouse(
    seaweedfs_container: SeaweedFSContainer,
    s3_settings: S3Settings,
) -> None:
    from botocore.exceptions import ClientError

    admin = make_s3_client(s3_settings)
    admin.put_object(
        Bucket=s3_settings.lakehouse_bucket,
        Key="silver/meter_values/probe.parquet",
        Body=b"lakehouse-bytes",
    )
    admin.put_object(
        Bucket=s3_settings.quality_bucket,
        Key="audit/anchors/2026-11-12.json",
        Body=b'{"rows": 1}',
    )

    api_client = make_s3_client(seaweedfs_container.identity_settings("api"))
    assert (
        api_client.get_object(
            Bucket=s3_settings.lakehouse_bucket,
            Key="silver/meter_values/probe.parquet",
        )["Body"].read()
        == b"lakehouse-bytes"
    )
    assert (
        api_client.get_object(
            Bucket=s3_settings.quality_bucket,
            Key="audit/anchors/2026-11-12.json",
        )["Body"].read()
        == b'{"rows": 1}'
    )

    export_key = f"holders/{HOLDER_A}/{uuid.uuid4()}/1/manifest.json"
    api_client.put_object(Bucket=s3_settings.exports_bucket, Key=export_key, Body=b"{}")
    assert (
        api_client.get_object(Bucket=s3_settings.exports_bucket, Key=export_key)["Body"].read()
        == b"{}"
    )

    with pytest.raises(ClientError) as anchor_write:
        api_client.put_object(
            Bucket=s3_settings.quality_bucket,
            Key="audit/anchors/2026-11-12.json",
            Body=b'{"forged": true}',
        )
    assert anchor_write.value.response["Error"]["Code"] == "AccessDenied"

    with pytest.raises(ClientError) as anchor_delete:
        api_client.delete_object(
            Bucket=s3_settings.quality_bucket,
            Key="audit/anchors/2026-11-12.json",
        )
    assert anchor_delete.value.response["Error"]["Code"] == "AccessDenied"

    with pytest.raises(ClientError) as lakehouse_write:
        api_client.put_object(
            Bucket=s3_settings.lakehouse_bucket,
            Key="silver/meter_values/forged.parquet",
            Body=b"nope",
        )
    assert lakehouse_write.value.response["Error"]["Code"] == "AccessDenied"


def test_the_dashboard_identity_only_reads(
    seaweedfs_container: SeaweedFSContainer,
    s3_settings: S3Settings,
) -> None:
    from botocore.exceptions import ClientError

    admin = make_s3_client(s3_settings)
    admin.put_object(
        Bucket=s3_settings.lakehouse_bucket,
        Key="gold/fact_probe.parquet",
        Body=b"gold-bytes",
    )
    admin.put_object(
        Bucket=s3_settings.quality_bucket,
        Key="art10/date=2026-11-12/report.json",
        Body=b'{"ok": true}',
    )
    admin.put_object(
        Bucket=s3_settings.exports_bucket,
        Key=f"holders/{HOLDER_A}/secret.parquet",
        Body=b"holder-export",
    )

    dash_client = make_s3_client(seaweedfs_container.identity_settings("dashboard"))
    assert (
        dash_client.get_object(
            Bucket=s3_settings.lakehouse_bucket,
            Key="gold/fact_probe.parquet",
        )["Body"].read()
        == b"gold-bytes"
    )
    assert (
        dash_client.get_object(
            Bucket=s3_settings.quality_bucket,
            Key="art10/date=2026-11-12/report.json",
        )["Body"].read()
        == b'{"ok": true}'
    )

    for bucket, key in (
        (s3_settings.lakehouse_bucket, "gold/forged.parquet"),
        (s3_settings.quality_bucket, "art10/forged.json"),
        (s3_settings.exports_bucket, f"holders/{HOLDER_A}/forged.parquet"),
    ):
        with pytest.raises(ClientError) as write_err:
            dash_client.put_object(Bucket=bucket, Key=key, Body=b"nope")
        assert write_err.value.response["Error"]["Code"] == "AccessDenied"

    with pytest.raises(ClientError) as exports_read:
        dash_client.get_object(
            Bucket=s3_settings.exports_bucket,
            Key=f"holders/{HOLDER_A}/secret.parquet",
        )
    assert exports_read.value.response["Error"]["Code"] == "AccessDenied"

    with pytest.raises(ClientError) as exports_list:
        dash_client.list_objects_v2(Bucket=s3_settings.exports_bucket)
    assert exports_list.value.response["Error"]["Code"] == "AccessDenied"


def test_the_tasks_identity_writes_the_anchors(
    seaweedfs_container: SeaweedFSContainer,
    s3_settings: S3Settings,
) -> None:
    tasks_client = make_s3_client(seaweedfs_container.identity_settings("tasks"))
    anchor_key = f"audit/anchors/tasks-{uuid.uuid4().hex[:8]}.json"
    tasks_client.put_object(
        Bucket=s3_settings.quality_bucket,
        Key=anchor_key,
        Body=b'{"rows": 42}',
    )
    assert (
        tasks_client.get_object(Bucket=s3_settings.quality_bucket, Key=anchor_key)["Body"].read()
        == b'{"rows": 42}'
    )

    lakehouse_key = f"gold/tasks-{uuid.uuid4().hex[:8]}.parquet"
    tasks_client.put_object(
        Bucket=s3_settings.lakehouse_bucket,
        Key=lakehouse_key,
        Body=b"gold-task",
    )
    assert (
        tasks_client.get_object(
            Bucket=s3_settings.lakehouse_bucket,
            Key=lakehouse_key,
        )["Body"].read()
        == b"gold-task"
    )
