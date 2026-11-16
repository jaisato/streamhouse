"""Public ``/quality/`` route: read-only static Data Docs and Art. 10 reports from ``quality``."""

from __future__ import annotations

import io
import secrets
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from streamhouse.api.app import create_app
from streamhouse.api.routes import quality as quality_mod
from streamhouse.api.routes.quality import (
    QUALITY_CSP,
    QUALITY_PREFIXES,
    QUALITY_TYPES,
    QualityObjectTooLarge,
    QualityStoreUnavailable,
    S3QualityObjects,
    _validated_key,
)
from streamhouse.config import S3Settings
from tests.conftest import isolated_settings
from tests.unit.api.support import FakeClock, api_context


class FakeQualityObjects:
    """In-memory stand-in for the ``quality`` bucket with recorded lookups and optional gate."""

    def __init__(self, files: dict[str, bytes] | None = None) -> None:
        self.files: dict[str, bytes] = dict(files or {})
        self.requested: list[tuple[str, int]] = []
        self.unavailable = False
        self.oversize_keys: set[str] = set()
        self.entered = threading.Barrier(4)
        self.release = threading.Event()
        self.block_reads = False

    def read(self, key: str, *, max_bytes: int) -> bytes | None:
        self.requested.append((key, max_bytes))
        if self.block_reads:
            self.entered.wait(timeout=5.0)
            self.release.wait(timeout=5.0)
        if self.unavailable:
            raise QualityStoreUnavailable
        if key in self.oversize_keys:
            raise QualityObjectTooLarge
        data = self.files.get(key)
        if data is None:
            return None
        if len(data) > max_bytes:
            raise QualityObjectTooLarge
        return data


def test_quality_serves_data_docs_and_art10_only(clock: FakeClock) -> None:
    assert QUALITY_PREFIXES == ("data_docs/", "art10/")
    assert {".html", ".css", ".js", ".json", ".md", ".png", ".svg", ".ico", ".woff2"} <= set(
        QUALITY_TYPES
    )
    store = FakeQualityObjects(
        {
            "data_docs/index.html": b"<!doctype html><title>GX</title>",
            "art10/date=2026-11-10/report.md": b"# Informe Art. 10\n",
            "gx/results/run.json": b'{"secret": true}',
            "audit/anchors/2026-11-10.json": b'{"head_id": 1}',
        }
    )
    with api_context(clock, quality_objects=store) as ctx, TestClient(create_app(ctx)) as client:
        index = client.get("/quality/data_docs/index.html")
        assert index.status_code == 200
        assert index.headers["content-type"] == "text/html; charset=utf-8"
        assert index.content == b"<!doctype html><title>GX</title>"

        report = client.get("/quality/art10/date=2026-11-10/report.md")
        assert report.status_code == 200
        assert report.headers["content-type"] == "text/markdown; charset=utf-8"
        assert report.content == b"# Informe Art. 10\n"

        for forbidden in (
            "/quality/gx/results/run.json",
            "/quality/audit/anchors/2026-11-10.json",
            "/quality/data_docs/missing.html",
        ):
            res = client.get(forbidden)
            assert res.status_code == 404, forbidden
            assert res.json()["error"] == "not_found"

        # Disallowed prefixes never even reach the object store.
        assert [key for key, _ in store.requested] == [
            "data_docs/index.html",
            "art10/date=2026-11-10/report.md",
            "data_docs/missing.html",
        ]

        store.unavailable = True
        down = client.get("/quality/data_docs/index.html")
        assert down.status_code == 503
        assert down.json()["error"] == "lakehouse_unavailable"


def test_quality_refuses_traversal_and_odd_paths(clock: FakeClock) -> None:
    store = FakeQualityObjects({"data_docs/x.html": b"ok"})
    with api_context(clock, quality_objects=store) as ctx, TestClient(create_app(ctx)) as client:
        odd_paths = (
            "/quality/data_docs/../audit/anchors/x.json",
            "/quality/data_docs//x.html",
            "/quality/data_docs/%2e%2e/x.html",
            "/quality/data_docs/..%2fx.html",
            "/quality/data_docs\\x.html",
            "/quality/data_docs/%5cx.html",
            "/quality/data_docs/x.exe",
            "/quality/data_docs/",
            "/quality/art10/",
        )
        for path in odd_paths:
            res = client.get(path, follow_redirects=False)
            assert res.status_code == 404, path
    assert store.requested == []


def test_quality_root_redirects_to_the_index(clock: FakeClock) -> None:
    store = FakeQualityObjects()
    with api_context(clock, quality_objects=store) as ctx, TestClient(create_app(ctx)) as client:
        res = client.get("/quality/", follow_redirects=False)
        assert res.status_code == 307
        assert res.headers["location"] == "/quality/data_docs/index.html"


def test_quality_refuses_objects_above_ten_mib(clock: FakeClock) -> None:
    ten_mib = 10 * 1024 * 1024
    store = FakeQualityObjects(
        {
            "data_docs/exact.json": b"a" * ten_mib,
            "data_docs/huge.json": b"a" * (ten_mib + 1),
        }
    )
    store.oversize_keys.add("data_docs/declared_huge.json")
    with api_context(clock, quality_objects=store) as ctx, TestClient(create_app(ctx)) as client:
        ok = client.get("/quality/data_docs/exact.json")
        assert ok.status_code == 200
        assert len(ok.content) == ten_mib

        for path in ("/quality/data_docs/huge.json", "/quality/data_docs/declared_huge.json"):
            refused = client.get(path)
            assert refused.status_code == 404, path
            assert refused.json()["error"] == "not_found"


def test_quality_is_busy_beyond_four(clock: FakeClock) -> None:
    store = FakeQualityObjects({"data_docs/index.html": b"<html/>"})
    store.block_reads = True
    with (
        api_context(clock, quality_objects=store) as ctx,
        TestClient(create_app(ctx)) as client,
        ThreadPoolExecutor(max_workers=5) as pool,
    ):
        holders = [pool.submit(client.get, "/quality/data_docs/index.html") for _ in range(4)]
        # Wait until all 4 slots are actively inside store.read().
        while len(store.requested) < 4:
            threading.Event().wait(0.005)
        fifth = client.get("/quality/data_docs/index.html")
        assert fifth.status_code == 503
        assert fifth.json()["error"] == "busy"
        assert "Retry-After" in fifth.headers

        # Health route is unaffected by the quality semaphore.
        assert client.get("/health").status_code == 200

        store.release.set()
        statuses = [fut.result(timeout=5.0).status_code for fut in holders]
        assert statuses == [200, 200, 200, 200]


def test_quality_sets_cache_csp_and_nosniff(clock: FakeClock) -> None:
    store = FakeQualityObjects({"data_docs/index.html": b"<!doctype html><p>ok</p>"})
    with api_context(clock, quality_objects=store) as ctx, TestClient(create_app(ctx)) as client:
        res = client.get("/quality/data_docs/index.html")
        assert res.status_code == 200
        assert res.headers["cache-control"] == "public, max-age=60"
        assert res.headers["x-content-type-options"] == "nosniff"
        assert res.headers["content-security-policy"] == QUALITY_CSP
        assert "default-src 'none'" in QUALITY_CSP
        assert "frame-ancestors 'none'" in QUALITY_CSP


def test_quality_is_not_in_the_openapi_document(clock: FakeClock) -> None:
    store = FakeQualityObjects()
    with api_context(clock, quality_objects=store) as ctx:
        schema: dict[str, Any] = create_app(ctx).openapi()
    assert not any(path.startswith("/quality") for path in schema["paths"])


def test_quality_answers_404_when_no_quality_store_is_wired(clock: FakeClock) -> None:
    with api_context(clock) as ctx, TestClient(create_app(ctx)) as client:
        assert client.get("/quality/data_docs/index.html").status_code == 404


def test_validated_key_covers_control_and_dot_segments() -> None:
    assert _validated_key(b"/quality/data_docs/a\x00b.html", "data_docs/a\x00b.html") is None
    assert _validated_key(b"/quality/data_docs/a//b.html", "data_docs/a//b.html") is None
    assert _validated_key(b"/quality/data_docs/./b.html", "data_docs/./b.html") is None
    assert _validated_key(b"/quality/data_docs/index.html?v=1", "data_docs/index.html") == (
        "data_docs/index.html",
        "text/html; charset=utf-8",
    )


def test_s3_quality_objects_bounds_reads_and_translates_store_errors(monkeypatch: Any) -> None:
    s3_settings = isolated_settings(
        S3Settings,
        endpoint="http://objectstore:8333",
        access_key=secrets.token_hex(8),
        secret_key=secrets.token_hex(16),
    )

    class _BrokenStream:
        def __init__(self) -> None:
            self.closed = False

        def read(self, _n: int) -> bytes:
            raise OSError("broken socket")

        def close(self) -> None:
            self.closed = True

    class _FakeS3:
        def __init__(self) -> None:
            self.mode = "ok"
            self.last_stream: Any = None

        def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
            assert Bucket == s3_settings.quality_bucket
            if self.mode == "missing":
                raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "no"}}, "GetObject")
            if self.mode == "denied":
                raise ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, "GetObject")
            if self.mode == "network":
                raise RuntimeError("socket timeout")
            if self.mode == "declared_big":
                stream = io.BytesIO(b"abc")
                self.last_stream = stream
                return {"ContentLength": 100, "Body": stream}
            if self.mode == "stream_big":
                stream = io.BytesIO(b"x" * 11)
                self.last_stream = stream
                return {"Body": stream}
            if self.mode == "broken_body":
                broken = _BrokenStream()
                self.last_stream = broken
                return {"ContentLength": 3, "Body": broken}
            return {"ContentLength": 2, "Body": io.BytesIO(b"hi")}

    fake = _FakeS3()
    created: list[Any] = []

    def fake_make_s3_client(*args: Any, **kwargs: Any) -> Any:
        created.append((args, kwargs))
        return fake

    monkeypatch.setattr(quality_mod, "make_s3_client", fake_make_s3_client)
    reader = S3QualityObjects(s3_settings)

    assert reader.read("data_docs/index.html", max_bytes=10) == b"hi"
    assert len(created) == 1
    # Subsequent calls reuse the cached client.
    fake.mode = "missing"
    assert reader.read("data_docs/missing.html", max_bytes=10) is None
    assert len(created) == 1

    fake.mode = "denied"
    with pytest.raises(QualityStoreUnavailable):
        reader.read("data_docs/index.html", max_bytes=10)

    fake.mode = "network"
    with pytest.raises(QualityStoreUnavailable):
        reader.read("data_docs/index.html", max_bytes=10)

    fake.mode = "declared_big"
    with pytest.raises(QualityObjectTooLarge):
        reader.read("data_docs/index.html", max_bytes=10)
    assert fake.last_stream.closed

    fake.mode = "stream_big"
    with pytest.raises(QualityObjectTooLarge):
        reader.read("data_docs/index.html", max_bytes=10)
    assert fake.last_stream.closed

    fake.mode = "broken_body"
    with pytest.raises(QualityStoreUnavailable):
        reader.read("data_docs/index.html", max_bytes=10)
    assert fake.last_stream.closed
