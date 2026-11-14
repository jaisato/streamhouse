"""The portability demo's client of the API, with the standard library only, and its ``curl``.

:class:`DemoApiClient` makes one ``GET`` per call with the demo key as ``Authorization: Bearer``
and returns the status and the JSON as they came, error statuses included: the page shows what the
API answers, a 401 or a 429 too. Redirects are not followed (:func:`streamhouse.http.send`, the
same as the control plane's client: a ``Location`` could point anywhere, and the key would go with
it), so a 3xx comes back as an answer. A call that gets no answer (the
API is down, the time is up, the reply breaks off) is an :class:`ApiUnreachable` with a fixed text
that carries neither the key nor the URL, which could hold credentials.

:func:`masked_curl` writes the equivalent command for the page, with the key replaced by
:data:`MASKED_KEY`: it never receives the key, so it cannot show it.
"""

from __future__ import annotations

import http.client
import json
import shlex
import urllib.error
import urllib.request
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlencode
from uuid import uuid4

from pydantic import SecretStr

from streamhouse.http import header_safe, send, without_credentials
from streamhouse.logging import get_logger

_log = get_logger(__name__)

#: What the ``curl`` of the page shows in place of the key.
MASKED_KEY = "shk_…****"


class ApiUnreachable(Exception):
    """The API gave no answer: it is down, the time ran out or the reply broke off.

    The text is fixed, so a page can show it as it is: it never names the URL nor repeats the
    error's text. ``cause`` is the type name of the error.
    """

    MESSAGE = "No se ha podido llamar a la API de portabilidad."

    def __init__(self, cause: str) -> None:
        super().__init__(self.MESSAGE)
        self.cause = cause


class DemoApiClient:
    """``GET`` calls to the API at ``base_url`` with the demo ``key``, ``timeout_s`` each.

    The URL must be ASCII (urllib would encode the host of any other for the DNS), and the key
    printable ASCII without spaces or line breaks around it (:func:`streamhouse.http.header_safe`);
    otherwise the client is refused at once, with an error that repeats neither.
    """

    def __init__(self, base_url: str, key: SecretStr, timeout_s: float = 5.0) -> None:
        clean_base = _validated_base_url(base_url)
        if not key.get_secret_value().strip():
            raise ValueError("the demo API key must not be empty")
        if not header_safe(key.get_secret_value()):
            raise ValueError(
                "the demo API key must be printable ASCII, without spaces or line breaks around it"
            )
        self._base_url = clean_base
        self._key = key
        self._timeout_s = timeout_s

    def __repr__(self) -> str:
        return f"DemoApiClient(base_url={without_credentials(self._base_url)!r})"

    def get_json(self, path: str, params: Mapping[str, str] | None = None) -> tuple[int, Any]:
        """``GET <path>?<params>``: the status and the JSON body (``None`` if it is not JSON).

        ``path`` starts with ``/`` and is ASCII (what is not must be percent-encoded). Any status
        is an answer; no answer is an :class:`ApiUnreachable`.
        """
        if not path.startswith("/"):
            raise ValueError("the path must start with /")
        if not path.isascii():
            raise ValueError("the path must be ASCII")
        request_id = uuid4().hex
        request = urllib.request.Request(  # noqa: S310 - the scheme is checked in __init__
            _url(self._base_url, path, params),
            headers={
                "Authorization": f"Bearer {self._key.get_secret_value()}",
                "Accept": "application/json",
                "X-Request-ID": request_id,
            },
        )
        try:
            status, raw = send(request, self._timeout_s)
        except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
            # The type alone: the text of a URLError can quote the URL.
            _log.warning(
                "dashboard_api_unreachable",
                path=path,
                request_id=request_id,
                error=type(error).__name__,
            )
            raise ApiUnreachable(type(error).__name__) from None
        try:
            return status, json.loads(raw)
        except (ValueError, RecursionError):
            return status, None


def ready_status(base_url: str, timeout_s: float = 5.0) -> int | None:
    """``GET /ready`` of ``base_url``: HTTP status code, or ``None`` if unreachable."""
    clean_base = _validated_base_url(base_url)
    request = urllib.request.Request(  # noqa: S310 - scheme validated in _validated_base_url
        f"{clean_base}/ready",
        method="GET",
    )
    try:
        status, _ = send(request, timeout_s)
    except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
        _log.warning("dashboard_api_unreachable", path="/ready", error=type(error).__name__)
        return None
    return status


def read_metrics(base_url: str, token: SecretStr, timeout_s: float = 5.0) -> str:
    """``GET /metrics`` with ``token`` as ``Bearer``; raise :class:`ApiUnreachable` unless 200."""
    clean_base = _validated_base_url(base_url)
    raw_token = token.get_secret_value()
    if not raw_token.strip():
        raise ValueError("the API metrics token must not be empty")
    if not header_safe(raw_token):
        raise ValueError(
            "the API metrics token must be printable ASCII, without spaces or line breaks around it"
        )
    request = urllib.request.Request(  # noqa: S310 - scheme validated in _validated_base_url
        f"{clean_base}/metrics",
        method="GET",
        headers={"Authorization": f"Bearer {raw_token}"},
    )
    try:
        status, raw = send(request, timeout_s)
    except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
        _log.warning("dashboard_api_unreachable", path="/metrics", error=type(error).__name__)
        raise ApiUnreachable(type(error).__name__) from None
    if status != 200:
        _log.warning("dashboard_api_unreachable", path="/metrics", status=status, error="HTTPError")
        raise ApiUnreachable(f"HTTP_{status}") from None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as error:
        _log.warning("dashboard_api_unreachable", path="/metrics", error=type(error).__name__)
        raise ApiUnreachable(type(error).__name__) from None


def _validated_base_url(base_url: str) -> str:
    if not base_url.startswith(("http://", "https://")):
        raise ValueError("the API URL must be an http:// or https:// URL")
    if not base_url.isascii():
        raise ValueError("the API URL must be ASCII")
    return base_url.rstrip("/")


def masked_curl(base_url: str, path: str, params: Mapping[str, str] | None) -> str:
    """The ``curl`` of ``GET <path>?<params>``, with :data:`MASKED_KEY` and quoted for a shell.

    The credentials a URL might carry are left out too.
    """
    url = _url(without_credentials(base_url.rstrip("/")), path, params)
    header = f"Authorization: Bearer {MASKED_KEY}"
    return f"curl -H {shlex.quote(header)} {shlex.quote(url)}"


def _url(base_url: str, path: str, params: Mapping[str, str] | None) -> str:
    return base_url + path + (f"?{urlencode(params)}" if params else "")
