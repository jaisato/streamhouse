"""Publish the Data Docs site, a local directory, to the object store."""

from __future__ import annotations

import mimetypes
import os
from collections.abc import Iterator
from pathlib import Path

from streamhouse.config import S3Settings
from streamhouse.producer.manifest import s3_filesystem

_DEFAULT_CONTENT_TYPE = "application/octet-stream"


def upload_directory(local: Path, s3: S3Settings, bucket: str, prefix: str) -> int:
    """Upload every file under ``local`` to ``<bucket>/<prefix>``; return how many.

    Each key keeps the file's path relative to ``local`` and gets the ``Content-Type`` of its
    extension, so a browser opens the site directly from the store. Existing objects with the
    same key are replaced; others are left alone. Symbolic links, to files or to directories, are
    skipped and never followed: a link could lead outside the site.
    """
    filesystem = s3_filesystem(s3)
    base = "/".join(part for part in (bucket, prefix.strip("/")) if part)
    files = sorted(_regular_files(local))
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


def _regular_files(local: Path) -> Iterator[Path]:
    # os.walk does not descend into linked directories, which it lists among the directories.
    for directory, _directories, names in os.walk(local, followlinks=False):
        for name in names:
            path = Path(directory) / name
            if not path.is_symlink():
                yield path
