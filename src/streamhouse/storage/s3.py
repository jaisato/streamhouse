"""boto3 client for the S3-compatible object store (SeaweedFS locally, any S3 in production)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import boto3.session
from botocore.config import Config

from streamhouse.config import S3Settings

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client


def make_s3_client(
    settings: S3Settings,
    *,
    connect_timeout: float = 5,
    read_timeout: float = 30,
    retries: int = 3,
) -> S3Client:
    """Build an S3 client for ``settings``: SigV4, path-style addressing and bounded timeouts.

    Path-style addressing is what S3-compatible servers without wildcard DNS expect
    (``http://host:port/bucket/key``). The explicit timeouts (in seconds) and retries keep a dead
    endpoint from hanging the caller; ``retries`` counts the tries after the first, so 0 tries
    once. Each client comes from a session of its own: boto3's default session is not safe to
    make clients from in two threads at once, and a client, once made, is.
    """
    return boto3.session.Session().client(
        "s3",
        endpoint_url=settings.endpoint,
        aws_access_key_id=settings.access_key.get_secret_value(),
        aws_secret_access_key=settings.secret_key.get_secret_value(),
        region_name=settings.region,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": retries, "mode": "standard"},
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
        ),
    )
