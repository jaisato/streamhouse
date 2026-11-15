"""HTTPS client targeting Caddy on loopback with explicit ``Host`` and TLS SNI."""

from __future__ import annotations

import ssl
from collections.abc import Mapping
from pathlib import Path
from types import TracebackType
from typing import Any
from urllib.parse import urlsplit

import httpx


class E2EClient:
    """HTTPS client talking to ``127.0.0.1:<port>`` with explicit ``host`` in SNI and ``Host``."""

    def __init__(
        self,
        host: str,
        *,
        port: int = 18443,
        ca: Path,
        timeout: float = 30.0,
    ) -> None:
        self.host = host
        self.port = port
        self.ca = ca
        ssl_ctx = ssl.create_default_context(cafile=str(ca))
        self._client = httpx.Client(
            base_url=f"https://127.0.0.1:{port}",
            verify=ssl_ctx,
            trust_env=False,
            follow_redirects=False,
            timeout=timeout,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> E2EClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def _merged_headers(
        self, headers: Mapping[str, str] | None, *, host_override: str | None = None
    ) -> dict[str, str]:
        merged = dict(headers or {})
        if not any(k.lower() == "host" for k in merged):
            merged["Host"] = host_override or self.host
        return merged

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        content: bytes | str | None = None,
    ) -> httpx.Response:
        target_host = self.host
        merged = self._merged_headers(headers, host_override=target_host)
        sni_host = next(v for k, v in merged.items() if k.lower() == "host").split(":", 1)[0]
        return self._client.request(
            method,
            path,
            headers=merged,
            json=json,
            content=content,
            extensions={"sni_hostname": sni_host},
        )

    def stream_get(
        self,
        path: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> Any:
        merged = self._merged_headers(headers)
        sni_host = next(v for k, v in merged.items() if k.lower() == "host").split(":", 1)[0]
        return self._client.stream(
            "GET",
            path,
            headers=merged,
            extensions={"sni_hostname": sni_host},
        )

    def get(self, path: str, *, headers: Mapping[str, str] | None = None) -> httpx.Response:
        return self.request("GET", path, headers=headers)

    def head(self, path: str, *, headers: Mapping[str, str] | None = None) -> httpx.Response:
        return self.request("HEAD", path, headers=headers)

    def post(
        self,
        path: str,
        *,
        headers: Mapping[str, str] | None = None,
        json: Any = None,
        content: bytes | str | None = None,
    ) -> httpx.Response:
        return self.request("POST", path, headers=headers, json=json, content=content)

    def put(
        self,
        path: str,
        *,
        headers: Mapping[str, str] | None = None,
        content: bytes | str | None = None,
    ) -> httpx.Response:
        return self.request("PUT", path, headers=headers, content=content)

    def delete(self, path: str, *, headers: Mapping[str, str] | None = None) -> httpx.Response:
        return self.request("DELETE", path, headers=headers)

    def signed_get(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        """Fetch a presigned HTTPS URL by routing the TCP connection to ``127.0.0.1:<port>``."""
        parts = urlsplit(url)
        if parts.scheme != "https" or not parts.netloc or not parts.hostname:
            raise ValueError(f"expected an https:// presigned URL, got {parts.scheme!r}")
        path_and_query = parts.path + (f"?{parts.query}" if parts.query else "")
        merged = self._merged_headers(headers, host_override=parts.netloc)
        return self._client.request(
            "GET",
            path_and_query,
            headers=merged,
            extensions={"sni_hostname": parts.hostname},
        )
