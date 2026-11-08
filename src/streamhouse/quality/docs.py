"""Publish the Data Docs site, a local directory, to the object store."""

from __future__ import annotations

import mimetypes
from pathlib import Path

from streamhouse.config import S3Settings
from streamhouse.producer.manifest import s3_filesystem

_DEFAULT_CONTENT_TYPE = "application/octet-stream"


def upload_directory(local: Path, s3: S3Settings, bucket: str, prefix: str) -> int:
    """Upload every file under ``local`` to ``<bucket>/<prefix>``; return how many.

    Each key keeps the file's path relative to ``local`` and gets the ``Content-Type`` of its
    extension, so a browser opens the site directly from the store. Existing objects with the
    same key are replaced; others are left alone.
    """
    filesystem = s3_filesystem(s3)
    base = "/".join(part for part in (bucket, prefix.strip("/")) if part)
    files = sorted(path for path in local.rglob("*") if path.is_file())
    for path in files:
        key = f"{base}/{path.relative_to(local).as_posix()}"
        metadata = {"Content-Type": _content_type(path)}
        # compression=None: the object is the file as it is, even when it is named *.gz or *.bz2.
        with filesystem.open_output_stream(key, compression=None, metadata=metadata) as stream:
            stream.write(path.read_bytes())
    return len(files)


def _content_type(path: Path) -> str:
    guessed, _encoding = mimetypes.guess_type(path.name, strict=False)
    return guessed or _DEFAULT_CONTENT_TYPE
