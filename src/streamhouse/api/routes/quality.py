"""Public read-only ``/quality/`` route serving GX Data Docs and EU AI Act Art. 10 reports.

Only objects under :data:`QUALITY_PREFIXES` (``data_docs/`` and ``art10/``) in the ``quality``
bucket whose extension is in :data:`QUALITY_TYPES` and whose size does not exceed
``quality_max_object_bytes`` (10 MiB by default) are served; everything else—including raw GX
results and audit chain anchors—answers 404 without revealing whether the key exists. Concurrent
reads are bounded by ``ctx.quality_slots`` so public traffic cannot starve the API thread pool.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Mapping
from pathlib import PurePosixPath
from types import MappingProxyType
from typing import TYPE_CHECKING, Protocol

from botocore.exceptions import ClientError
from fastapi import APIRouter, Request, Response
from fastapi.responses import RedirectResponse

from streamhouse.api.audit_anchors import ANCHOR_CONNECT_TIMEOUT_S, ANCHOR_READ_TIMEOUT_S
from streamhouse.api.context import Ctx
from streamhouse.api.error_text import log_fields
from streamhouse.api.errors import ApiError
from streamhouse.config import S3Settings
from streamhouse.logging import get_logger
from streamhouse.storage.s3 import make_s3_client

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client

router = APIRouter()

#: Only these prefixes of the ``quality`` bucket may ever be read through ``/quality/``.
QUALITY_PREFIXES: tuple[str, ...] = ("data_docs/", "art10/")

#: Allowed file extensions and the exact ``Content-Type`` served for each.
QUALITY_TYPES: Mapping[str, str] = MappingProxyType(
    {
        ".html": "text/html; charset=utf-8",
        ".css": "text/css; charset=utf-8",
        ".js": "text/javascript; charset=utf-8",
        ".json": "application/json",
        ".md": "text/markdown; charset=utf-8",
        ".png": "image/png",
        ".svg": "image/svg+xml",
        ".ico": "image/x-icon",
        ".woff2": "font/woff2",
    }
)

#: Content-Security-Policy matching the measured CDN assets and inline scripts/styles of GX Data
#: Docs 1.15.x while blocking framing, base-URI hijacking and arbitrary network requests.
QUALITY_CSP = (
    "default-src 'none'; "
    "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://cdnjs.cloudflare.com "
    "https://code.jquery.com https://stackpath.bootstrapcdn.com https://unpkg.com; "
    "style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://cdnjs.cloudflare.com "
    "https://maxcdn.bootstrapcdn.com https://unpkg.com; "
    "font-src 'self' data: https://cdnjs.cloudflare.com; "
    "img-src 'self' data: https://great-expectations-web-assets.s3.us-east-2.amazonaws.com; "
    "frame-ancestors 'none'; "
    "base-uri 'none'"
)

_ENCODED_TRAVERSAL = re.compile(rb"%(?:2[ef]|5c|00)", re.IGNORECASE)
_NOT_FOUND_CODES = frozenset({"NoSuchKey", "404", "NotFound"})

_log = get_logger(__name__)


class QualityObjectTooLarge(Exception):
    """The requested object in the ``quality`` bucket exceeds ``max_bytes``."""


class QualityStoreUnavailable(Exception):
    """The object store could not be reached when reading from ``quality``."""


class QualityObjects(Protocol):
    """Read-only lookup of bounded objects in the ``quality`` bucket."""

    def read(self, key: str, *, max_bytes: int) -> bytes | None: ...


class S3QualityObjects:
    """Bounded ``GetObject`` reader over ``s3.quality_bucket`` with short timeouts and 0 retries."""

    def __init__(
        self,
        s3: S3Settings,
        *,
        client: S3Client | None = None,
    ) -> None:
        self._settings = s3
        self.bucket = s3.quality_bucket
        self._client: S3Client | None = client
        self._lock = threading.Lock()

    def read(self, key: str, *, max_bytes: int) -> bytes | None:
        try:
            response = self._s3().get_object(Bucket=self.bucket, Key=key)
        except ClientError as error:
            code = str(error.response.get("Error", {}).get("Code", ""))
            if code in _NOT_FOUND_CODES:
                return None
            _log.warning("quality_store_unavailable", **log_fields(error, self.bucket))
            raise QualityStoreUnavailable from None
        except Exception as error:
            _log.warning("quality_store_unavailable", **log_fields(error, self.bucket))
            raise QualityStoreUnavailable from None

        body = response["Body"]
        try:
            declared = response.get("ContentLength")
            if isinstance(declared, int) and declared > max_bytes:
                raise QualityObjectTooLarge
            data = body.read(max_bytes + 1)
        except QualityObjectTooLarge:
            raise
        except Exception as error:
            _log.warning("quality_store_unavailable", **log_fields(error, self.bucket))
            raise QualityStoreUnavailable from None
        finally:
            body.close()

        if len(data) > max_bytes:
            raise QualityObjectTooLarge
        return data

    def _s3(self) -> S3Client:
        with self._lock:
            if self._client is None:
                self._client = make_s3_client(
                    self._settings,
                    connect_timeout=ANCHOR_CONNECT_TIMEOUT_S,
                    read_timeout=ANCHOR_READ_TIMEOUT_S,
                    retries=0,
                )
            return self._client


def _validated_key(raw_path: bytes, path: str) -> tuple[str, str] | None:
    """Return ``(key, media_type)`` when ``raw_path`` and ``path`` name an allowed static asset."""
    raw_only = raw_path.split(b"?", 1)[0]
    if b"\\" in raw_only or b"//" in raw_only or _ENCODED_TRAVERSAL.search(raw_only):
        return None
    if not path.startswith(QUALITY_PREFIXES) or path.endswith("/"):
        return None
    if "\\" in path or "//" in path or any(ord(ch) <= 0x1F or ord(ch) == 0x7F for ch in path):
        return None
    segments = path.split("/")
    if any(not seg or seg in {".", ".."} for seg in segments):
        return None
    media_type = QUALITY_TYPES.get(PurePosixPath(segments[-1]).suffix.lower())
    if media_type is None:
        return None
    return path, media_type


@router.get("/quality/", include_in_schema=False)
def quality_root() -> RedirectResponse:
    """Redirect ``/quality/`` to the Great Expectations Data Docs index."""
    return RedirectResponse(url="/quality/data_docs/index.html", status_code=307)


@router.get("/quality/{path:path}", include_in_schema=False)
def quality_asset(path: str, request: Request, ctx: Ctx) -> Response:
    """Serve one allowlisted static asset from ``quality`` within ``quality_max_concurrent``."""
    raw_path: bytes = request.scope.get("raw_path", b"")
    validated = _validated_key(raw_path, path)
    if validated is None or ctx.quality_objects is None:
        raise ApiError(404, "not_found")
    key, media_type = validated

    if not ctx.quality_slots.acquire(blocking=False):
        raise ApiError(
            503,
            "busy",
            "too many concurrent quality reads; try again later",
            {"Retry-After": "1"},
        )
    try:
        data = ctx.quality_objects.read(key, max_bytes=ctx.settings.quality_max_object_bytes)
    except QualityObjectTooLarge:
        raise ApiError(404, "not_found") from None
    except QualityStoreUnavailable:
        raise ApiError(
            503,
            "lakehouse_unavailable",
            "the quality store did not answer; try again later",
            {"Retry-After": "5"},
        ) from None
    finally:
        ctx.quality_slots.release()

    if data is None:
        raise ApiError(404, "not_found")

    return Response(
        content=data,
        media_type=media_type,
        headers={
            "Cache-Control": "public, max-age=60",
            "Content-Security-Policy": QUALITY_CSP,
            "X-Content-Type-Options": "nosniff",
        },
    )
