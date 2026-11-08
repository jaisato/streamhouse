"""``upload_directory`` writes each file under the prefix with a Content-Type by extension."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow.fs as pafs
import pytest

from streamhouse.config import S3Settings
from streamhouse.quality import docs

CONTENT = {
    "index.html": b"<html></html>",
    "static/styles/site.css": b"body{}",
    "validations/suite/run/result.json": b"{}",
    "static/images/logo.png": b"\x89PNG",
    "static/fonts/font.unknownext": b"\x00",
}


class _FakeS3:
    """A stand-in for ``pafs.S3FileSystem``: a ``LocalFileSystem`` rooted at ``base``."""

    def __init__(self, base: Path) -> None:
        self.base = base
        self.local = pafs.LocalFileSystem()
        self.metadata: dict[str, dict[str, str] | None] = {}

    def open_output_stream(
        self,
        path: str,
        *,
        compression: str | None = "detect",
        metadata: dict[str, str] | None = None,
    ) -> Any:
        target = self.base / path
        target.parent.mkdir(parents=True, exist_ok=True)
        self.metadata[path] = metadata
        return self.local.open_output_stream(str(target), compression=compression)


@pytest.fixture
def site(tmp_path: Path) -> Path:
    local = tmp_path / "site"
    for name, data in CONTENT.items():
        path = local / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    (local / "emptydir").mkdir()
    return local


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _FakeS3:
    target = _FakeS3(tmp_path / "bucket")
    monkeypatch.setattr(docs, "s3_filesystem", lambda _settings: target)
    return target


def test_upload_writes_every_file_under_the_prefix_with_its_relative_path(
    site: Path, fake: _FakeS3, s3_settings: S3Settings
) -> None:
    uploaded = docs.upload_directory(site, s3_settings, "quality", "data_docs")
    assert uploaded == len(CONTENT)
    for name, data in CONTENT.items():
        assert (fake.base / "quality" / "data_docs" / name).read_bytes() == data


def test_each_file_gets_the_content_type_of_its_extension(
    site: Path, fake: _FakeS3, s3_settings: S3Settings
) -> None:
    docs.upload_directory(site, s3_settings, "quality", "data_docs")
    content_type = {
        path.removeprefix("quality/data_docs/"): (metadata or {}).get("Content-Type")
        for path, metadata in fake.metadata.items()
    }
    assert content_type == {
        "index.html": "text/html",
        "static/styles/site.css": "text/css",
        "validations/suite/run/result.json": "application/json",
        "static/images/logo.png": "image/png",
        "static/fonts/font.unknownext": "application/octet-stream",
    }


@pytest.mark.parametrize("prefix", ["", "/", "data_docs/", "/data_docs"])
def test_the_prefix_is_normalised(
    site: Path, fake: _FakeS3, s3_settings: S3Settings, prefix: str
) -> None:
    docs.upload_directory(site, s3_settings, "quality", prefix)
    stripped = prefix.strip("/")
    expected = {f"quality/{stripped}/{name}" if stripped else f"quality/{name}" for name in CONTENT}
    assert set(fake.metadata) == expected


def test_the_filesystem_comes_from_the_s3_settings(
    site: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, s3_settings: S3Settings
) -> None:
    seen: list[S3Settings] = []

    def build(settings: S3Settings) -> _FakeS3:
        seen.append(settings)
        return _FakeS3(tmp_path / "bucket")

    monkeypatch.setattr(docs, "s3_filesystem", build)
    docs.upload_directory(site, s3_settings, "quality", "data_docs")
    assert seen == [s3_settings]


def test_symbolic_links_are_not_uploaded_and_not_followed(
    site: Path, fake: _FakeS3, s3_settings: S3Settings, tmp_path: Path
) -> None:
    """A link could point outside the site (a secret, a whole directory): it is skipped."""
    secret = tmp_path / "secret.txt"
    secret.write_text("secret")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "inside.txt").write_text("inside")
    (site / "link.txt").symlink_to(secret)
    (site / "static" / "dir-link").symlink_to(outside, target_is_directory=True)
    uploaded = docs.upload_directory(site, s3_settings, "quality", "data_docs")
    assert uploaded == len(CONTENT)
    assert set(fake.metadata) == {f"quality/data_docs/{name}" for name in CONTENT}
