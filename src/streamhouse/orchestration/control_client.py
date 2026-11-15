"""HTTP client of the streaming driver's control plane, with the standard library only.

The control plane (:mod:`streamhouse.streaming.control`) answers JSON on ``GET /health``,
``GET /queries``, ``POST /maintenance/{optimize,compact,vacuum,retention}`` and ``POST /backfill``,
each behind ``Authorization: Bearer <token>``. :class:`ControlClient` makes one call per method and
returns the answer as a :class:`ControlResponse`; anything but a 2xx raises
:class:`ControlPlaneError` (:class:`ControlPlaneBusy` for a 409 while another operation runs),
except the 503 of ``/health``, which is an answer: the driver is up and says which query is not.

Bodies pass through untouched, so fields the client does not know (``max_offsets_behind_latest``,
``status`` of each query, ``silver_watermark_ms`` of a backfill) reach the caller as the driver
sent them, ``null`` included.

The token never leaves the ``Authorization`` header: redirects are not followed
(:func:`streamhouse.http.send`; a ``Location`` could point anywhere, so a 3xx is an error like any
other non-2xx), and neither the errors nor :func:`repr` mention it, nor the credentials a URL might
carry (:mod:`streamhouse.error_text`). Both the Airflow tasks
(:mod:`.tasks`) and ``streamhouse streaming control`` use this client with the full token
(:meth:`ControlClient.from_env`); the dashboard, with the read-only one
(:meth:`ControlClient.read_only_from_env`), which the control plane takes on its ``GET`` routes
only.
"""

from __future__ import annotations

import http.client
import json
import os
import urllib.error
import urllib.request
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any, NoReturn
from urllib.parse import urlencode

from streamhouse.error_text import describe, strip_url_credentials
from streamhouse.http import header_safe, send, without_credentials

#: Variable with the control plane's URL, as the scheduler reaches it.
CONTROL_URL_ENV = "STREAMHOUSE_ORCHESTRATION_CONTROL_URL"
#: Variable with the control plane's token (the driver reads the same one).
CONTROL_TOKEN_ENV = "STREAMHOUSE_STREAMING_CONTROL_TOKEN"  # noqa: S105 - a name, not a secret
#: Variable with the read-only token, which reads ``/health`` and ``/queries`` and runs nothing.
CONTROL_READ_TOKEN_ENV = "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN"  # noqa: S105 - a name
#: The streaming service on the compose network.
DEFAULT_CONTROL_URL = "http://streaming:8090"
#: ``retain_hours`` of a VACUUM when none is given: Delta's minimum.
DEFAULT_RETAIN_HOURS = 168


@dataclass(frozen=True)
class ControlResponse:
    """A control plane answer: its HTTP status and its JSON object."""

    status: int
    body: dict[str, Any]


class ControlPlaneError(RuntimeError):
    """The control plane failed, refused or could not be reached.

    ``status`` is the HTTP status, ``None`` when there was no answer (refused connection, timeout);
    ``body`` is the answer's JSON object, ``None`` without one.
    """

    def __init__(
        self, message: str, *, status: int | None = None, body: dict[str, Any] | None = None
    ) -> None:
        super().__init__(message)
        self.status = status
        self.body = body


class ControlPlaneBusy(ControlPlaneError):
    """409: another operation is running (``running`` names it); try again once it ends."""

    def __init__(self, message: str, *, body: dict[str, Any] | None = None) -> None:
        super().__init__(message, status=409, body=body)
        running = (body or {}).get("running")
        self.running: str | None = None if running is None else str(running)


class ControlClient:
    """One HTTP call per method to the control plane at ``base_url``.

    Reads (``health``, ``queries``) wait ``read_timeout_s`` for the answer; operations wait
    ``operation_timeout_s`` (an OPTIMIZE or a backfill takes minutes). Every method takes a
    ``timeout_s`` that overrides the default for that call. The URL must be ASCII (urllib would
    encode the host of any other for the DNS), and the token printable ASCII without spaces or line
    breaks around it (:func:`streamhouse.http.header_safe`); otherwise the client is refused at
    once, with an error that repeats neither.
    """

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        read_timeout_s: float = 30.0,
        operation_timeout_s: float = 3600.0,
    ) -> None:
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("the control plane URL must be an http:// or https:// URL")
        if not base_url.isascii():
            raise ValueError("the control plane URL must be ASCII")
        if not token.strip():
            raise ValueError("the control plane token must not be empty")
        if not header_safe(token):
            raise ValueError(
                "the control plane token must be printable ASCII, without spaces or line breaks "
                "around it"
            )
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._read_timeout_s = read_timeout_s
        self._operation_timeout_s = operation_timeout_s

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> ControlClient:
        """Build the client from ``STREAMHOUSE_ORCHESTRATION_CONTROL_URL`` and the token variable.

        The URL defaults to :data:`DEFAULT_CONTROL_URL`; a missing or empty token is a
        :class:`ValueError` that names its variable.
        """
        return cls._from_env(environ, CONTROL_TOKEN_ENV)

    @classmethod
    def read_only_from_env(cls, environ: Mapping[str, str] = os.environ) -> ControlClient:
        """As :meth:`from_env`, with the read-only token of :data:`CONTROL_READ_TOKEN_ENV`.

        The full token is never a fallback: without the read-only one, or with it empty, it is a
        :class:`ValueError` that names its variable. The control plane answers this client's
        ``health`` and ``queries`` and refuses its operations with a 403.
        """
        return cls._from_env(environ, CONTROL_READ_TOKEN_ENV)

    @classmethod
    def _from_env(cls, environ: Mapping[str, str], token_variable: str) -> ControlClient:
        token = environ.get(token_variable, "")
        if not token.strip():
            raise ValueError(f"{token_variable} is not set: the control plane needs its token")
        return cls(environ.get(CONTROL_URL_ENV) or DEFAULT_CONTROL_URL, token)

    @property
    def base_url(self) -> str:
        """The control plane's URL, without a trailing slash."""
        return self._base_url

    def __repr__(self) -> str:
        """Neither the token nor the credentials a URL might carry."""
        return (
            f"ControlClient(base_url={without_credentials(self._base_url)!r}, "
            f"read_timeout_s={self._read_timeout_s}, "
            f"operation_timeout_s={self._operation_timeout_s})"
        )

    def health(self, *, timeout_s: float | None = None) -> ControlResponse:
        """``GET /health``: 200 when every query is healthy, 503 (also returned) otherwise."""
        return self._call("GET", "/health", None, timeout_s, accept=(503,))

    def queries(self, *, timeout_s: float | None = None) -> ControlResponse:
        """``GET /queries``: the last progress and status of each started query."""
        return self._call("GET", "/queries", None, timeout_s)

    def metrics(self, *, timeout_s: float | None = None) -> str:
        """``GET /metrics``: Prometheus text exposition 0.0.4 of the driver."""
        status, raw, where = self._send("GET", "/metrics", None, timeout_s)
        if not 200 <= status < 300:
            self._raise_error("GET", where, status, _json_object(raw))
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            raise ControlPlaneError(
                f"the control plane answered {status} to GET {where} without valid UTF-8 text",
                status=status,
            ) from None

    def optimize(self, *, timeout_s: float | None = None) -> ControlResponse:
        """``POST /maintenance/optimize``."""
        return self._call("POST", "/maintenance/optimize", None, timeout_s)

    def compact(self, *, timeout_s: float | None = None) -> ControlResponse:
        """``POST /maintenance/compact``."""
        return self._call("POST", "/maintenance/compact", None, timeout_s)

    def vacuum(
        self, retain_hours: int = DEFAULT_RETAIN_HOURS, *, timeout_s: float | None = None
    ) -> ControlResponse:
        """``POST /maintenance/vacuum?retain_hours=<retain_hours>``."""
        return self._call("POST", "/maintenance/vacuum", {"retain_hours": retain_hours}, timeout_s)

    def retention(self, *, timeout_s: float | None = None) -> ControlResponse:
        """``POST /maintenance/retention``."""
        return self._call("POST", "/maintenance/retention", None, timeout_s)

    def backfill(self, hours: int, *, timeout_s: float | None = None) -> ControlResponse:
        """``POST /backfill?hours=<hours>``."""
        return self._call("POST", "/backfill", {"hours": hours}, timeout_s)

    def _send(
        self,
        method: str,
        path: str,
        params: Mapping[str, int] | None,
        timeout_s: float | None,
    ) -> tuple[int, bytes, str]:
        if timeout_s is None:
            timeout_s = self._read_timeout_s if method == "GET" else self._operation_timeout_s
        where = path + (f"?{urlencode(params)}" if params else "")
        request = urllib.request.Request(  # noqa: S310 - the scheme is checked in __init__
            self._base_url + where,
            method=method,
            headers={"Authorization": f"Bearer {self._token}"},
        )
        try:
            status, raw = send(request, timeout_s)
        except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
            reason = getattr(error, "reason", None) or error
            raise ControlPlaneError(
                f"cannot reach the control plane at {strip_url_credentials(self._base_url)} "
                f"({method} {where}): {describe(reason)}"
            ) from None
        return status, raw, where

    def _raise_error(
        self, method: str, where: str, status: int, body: dict[str, Any] | None
    ) -> NoReturn:
        if status == 409:
            running = (body or {}).get("running")
            which = "another operation" if running is None else f"another operation ({running})"
            raise ControlPlaneBusy(
                f"the control plane refused {method} {where}: {which} is running", body=body
            )
        if body is None:
            detail = " without a JSON object"
        else:
            detail = f": {body['error']}" if "error" in body else ""
        raise ControlPlaneError(
            f"the control plane answered {status} to {method} {where}{detail}",
            status=status,
            body=body,
        )

    def _call(
        self,
        method: str,
        path: str,
        params: Mapping[str, int] | None,
        timeout_s: float | None,
        *,
        accept: Collection[int] = (),
    ) -> ControlResponse:
        """Send one request; return the answer if it is 2xx or in ``accept``, raise otherwise."""
        status, raw, where = self._send(method, path, params, timeout_s)
        body = _json_object(raw)
        if 200 <= status < 300 or status in accept:
            if body is None:
                raise ControlPlaneError(
                    f"the control plane answered {status} to {method} {where} without a JSON "
                    "object",
                    status=status,
                )
            return ControlResponse(status=status, body=body)
        self._raise_error(method, where, status, body)


def _json_object(raw: bytes) -> dict[str, Any] | None:
    """``raw`` as a JSON object, or ``None`` if it is not one."""
    try:
        body = json.loads(raw)
    except (ValueError, RecursionError):  # not JSON, or nested past the recursion limit
        return None
    return body if isinstance(body, dict) else None
