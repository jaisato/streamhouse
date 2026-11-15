"""Presigned links to the files of an export: a ``GET`` of one object, for a while.

A link is signed with the store's credentials for the address its client reaches the store at,
which the signature covers: the public one (``STREAMHOUSE_API_PUBLIC_S3_ENDPOINT``), where the
holder's client sees the store, or else the API's own. Signing is local: nothing reaches the store.
The links are made when a holder asks for their export and never kept, neither in the database
nor in the audit log nor in a log line.
"""

from __future__ import annotations

import threading
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from pydantic import SecretStr

from streamhouse.api.sharing.export_objects import split_uri
from streamhouse.config import S3Settings
from streamhouse.storage.s3 import make_s3_client

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client


class Presigner:
    """Links to objects of the exports bucket of ``s3`` (:attr:`bucket`), never another's, at
    ``public_endpoint`` if there is one, signed with ``signing`` ``(access_key, secret_key)`` when
    given, each good for ``ttl_s`` seconds at most. The client is made on the first link, once."""

    def __init__(
        self,
        s3: S3Settings,
        public_endpoint: str | None,
        ttl_s: int,
        *,
        signing: tuple[str, str] | None = None,
    ) -> None:
        updates: dict[str, Any] = {}
        if public_endpoint is not None:
            updates["endpoint"] = public_endpoint
        if signing is not None:
            access_key, secret_key = signing
            if not access_key.strip() or not secret_key.strip():
                raise ValueError("signing credentials must both be non-empty")
            updates["access_key"] = SecretStr(access_key)
            updates["secret_key"] = SecretStr(secret_key)
        self._settings = s3.model_copy(update=updates) if updates else s3
        self.bucket = s3.exports_bucket
        self.ttl_s = ttl_s
        self._client: S3Client | None = None
        self._lock = threading.Lock()

    def urls(
        self, prefix: str, keys: Sequence[str], *, expires_in: int | None = None
    ) -> dict[str, str]:
        """A link to each of ``keys`` under ``prefix`` (``s3://<bucket>/<key>/``), by key.

        Each is good for ``expires_in`` seconds, :attr:`ttl_s` without it; :class:`ValueError` for
        a lifetime below 1 s or above :attr:`ttl_s`, or a prefix that is no object of the exports
        bucket.
        """
        seconds = self.ttl_s if expires_in is None else expires_in
        if not 1 <= seconds <= self.ttl_s:
            raise ValueError(f"a link lives between 1 and {self.ttl_s} seconds")
        bucket, path = split_uri(prefix)
        if bucket != self.bucket:
            raise ValueError("only an object of the exports bucket gets a link")
        client = self._s3()
        return {
            key: client.generate_presigned_url(
                "get_object", Params={"Bucket": bucket, "Key": f"{path}{key}"}, ExpiresIn=seconds
            )
            for key in keys
        }

    def _s3(self) -> S3Client:
        with self._lock:
            if self._client is None:
                self._client = make_s3_client(self._settings)
            return self._client
