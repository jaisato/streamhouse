"""The objects of the exports: where an attempt writes, and what is read back or deleted there.

The files of an export live in the exports bucket, under ``holders/<holder>/<job>/<attempt>/``
(:func:`object_prefix`): the attempt is in the path, so two attempts of one job never write the
same objects. DuckDB writes the data files there itself (``COPY ... TO``); the rest goes through
:class:`ExportObjects`: the manifest written beside them, the digest of each file read back from
the store, and the objects of an attempt deleted when the attempt is of no use, with the uploads
it left unfinished. (A ``COPY`` that fails half way completes its upload: what it wrote stays as
an object. A writer that dies, or a store that stops answering half way and never gets the
completion, leaves an upload unfinished.)
:class:`S3ExportObjects` is the store's, through boto3, and touches the exports bucket alone. An
object is named by its URI, ``s3://<bucket>/<key>``.
"""

from __future__ import annotations

import hashlib
import threading
from typing import TYPE_CHECKING, Protocol
from urllib.parse import urlsplit
from uuid import UUID

from streamhouse.config import S3Settings
from streamhouse.storage.s3 import make_s3_client

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client

#: How much of an object its digest reads into memory at a time: a file of any size costs this.
READ_CHUNK_BYTES = 1 << 20


def object_prefix(bucket: str, holder: str, job_id: UUID, attempt: int) -> str:
    """Where the attempt ``attempt`` of the export ``job_id`` of ``holder`` writes its objects:
    ``s3://<bucket>/holders/<holder>/<job>/<attempt>/``."""
    return f"s3://{bucket}/holders/{holder}/{job_id}/{attempt}/"


def job_prefix(bucket: str, holder: str, job_id: UUID) -> str:
    """The directory of the export ``job_id`` of ``holder``, every attempt's objects within it:
    ``s3://<bucket>/holders/<holder>/<job>/``, what the cleanup of an ended export deletes."""
    return f"s3://{bucket}/holders/{holder}/{job_id}/"


def split_uri(uri: str) -> tuple[str, str]:
    """The bucket and the key of ``s3://<bucket>/<key>``; :class:`ValueError` for anything else."""
    parts = urlsplit(uri)
    key = uri.removeprefix(f"s3://{parts.netloc}/")
    if parts.scheme != "s3" or not parts.netloc or not key or key == uri:
        raise ValueError("an object of the store is named s3://<bucket>/<key>")
    return parts.netloc, key


class ExportObjects(Protocol):
    """What the worker of the exports does with objects besides the files DuckDB writes."""

    def prefix(self, holder: str, job_id: UUID, attempt: int) -> str:
        """Where an attempt writes its objects, ending in ``/``."""
        ...

    def put(self, uri: str, body: bytes) -> None:
        """Write ``body`` as the object ``uri``."""
        ...

    def sha256(self, uri: str) -> str:
        """The SHA-256 of the object ``uri`` as the store holds it, in hexadecimal."""
        ...

    def delete_under(self, prefix: str) -> int:
        """Delete every object under ``prefix``, unfinished uploads too; return how many."""
        ...


class S3ExportObjects:
    """The objects of the exports bucket of ``s3``, through boto3; never another bucket's.

    The client is made on the first call, once.
    """

    def __init__(self, s3: S3Settings) -> None:
        self._settings = s3
        self.bucket = s3.exports_bucket
        self._client: S3Client | None = None
        self._lock = threading.Lock()

    def prefix(self, holder: str, job_id: UUID, attempt: int) -> str:
        """:func:`object_prefix` in the exports bucket."""
        return object_prefix(self.bucket, holder, job_id, attempt)

    def put(self, uri: str, body: bytes) -> None:
        """Write ``body`` as the object ``uri`` of the exports bucket."""
        self._s3().put_object(Bucket=self.bucket, Key=self._key(uri), Body=body)

    def sha256(self, uri: str) -> str:
        """The SHA-256 of the object ``uri`` read back from the store, :data:`READ_CHUNK_BYTES` at
        a time."""
        body = self._s3().get_object(Bucket=self.bucket, Key=self._key(uri))["Body"]
        digest = hashlib.sha256()
        for chunk in body.iter_chunks(READ_CHUNK_BYTES):
            digest.update(chunk)
        return digest.hexdigest()

    def delete_under(self, prefix: str) -> int:
        """Delete every object under the directory ``prefix`` of the exports bucket, and abort
        every upload under it left unfinished; return how many of both there were.

        An upload that a writer left half way (its process died) holds the parts it sent, which
        no listing of objects shows: they are aborted first, page by page. The objects go a
        listing page at a time, each deleted in one request (both hold up to 1 000 keys).
        :class:`ValueError` for a prefix that is no directory (ending in ``/``) of the exports
        bucket, and :class:`RuntimeError`, naming no key, for objects the store would not delete.
        """
        bucket, key = split_uri(prefix)
        if bucket != self.bucket or not key.endswith("/"):
            raise ValueError("only a directory of the exports bucket is deleted at once")
        client = self._s3()
        deleted = 0
        for unfinished in client.get_paginator("list_multipart_uploads").paginate(
            Bucket=self.bucket, Prefix=key
        ):
            for upload in unfinished.get("Uploads", []):
                client.abort_multipart_upload(
                    Bucket=self.bucket, Key=upload["Key"], UploadId=upload["UploadId"]
                )
                deleted += 1
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=key
        ):
            keys = [obj["Key"] for obj in page.get("Contents", [])]
            if not keys:
                continue
            answer = client.delete_objects(
                Bucket=self.bucket,
                Delete={"Objects": [{"Key": name} for name in keys], "Quiet": True},
            )
            refused = len(answer.get("Errors", []))
            if refused:
                raise RuntimeError(
                    f"{refused} object{'s' if refused > 1 else ''} could not be deleted"
                )
            deleted += len(keys)
        return deleted

    def _key(self, uri: str) -> str:
        bucket, key = split_uri(uri)
        if bucket != self.bucket:
            raise ValueError("the object is not in the exports bucket")
        return key

    def _s3(self) -> S3Client:
        with self._lock:
            if self._client is None:
                self._client = make_s3_client(self._settings)
            return self._client
