"""One HTTP request that never follows a redirect, and what the clients that use it share.

The control plane's client (:mod:`streamhouse.orchestration.control_client`) and the dashboard's
client of the API (:mod:`streamhouse.dashboard.api_client`) send a bearer secret on every request,
so neither may follow a redirect: a ``Location`` could point anywhere, and the secret would go
with it. A 3xx answer therefore comes back like any other status. Standard library only: the
Airflow image imports the control plane's client without the package's dependencies
(``tests/unit/orchestration/test_stdlib_only.py``).
"""

from __future__ import annotations

import urllib.error
import urllib.request
from typing import Any
from urllib.parse import urlsplit, urlunsplit


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never follow a redirect: it would send the secret to wherever the ``Location`` points."""

    def redirect_request(self, *_args: Any, **_kwargs: Any) -> None:
        return None


#: urllib's opener without redirects: a 3xx answer is returned like any other status.
_OPENER = urllib.request.build_opener(_NoRedirect)


def header_safe(value: str) -> bool:
    """Whether ``value`` goes into a header as it is: printable ASCII, nothing blank around it.

    A secret read from a file often ends in a line break: ``http.client`` refuses such a header
    with an error that quotes it (and a line break in the middle would add a header of its own),
    and cannot encode a character outside latin-1. The clients check their secret with this when
    they are built, so the secret never reaches that error. Blank is the caller's to refuse.
    """
    return value == value.strip() and all(" " <= char <= "~" for char in value)


def without_credentials(url: str) -> str:
    """``url`` without the ``user:password@`` of its host, if any: for a ``repr`` or a page."""
    parts = urlsplit(url)
    host = parts.netloc.rpartition("@")[2]
    return urlunsplit(parts._replace(netloc=host))


def send(request: urllib.request.Request, timeout_s: float) -> tuple[int, bytes]:
    """Status and raw body of the answer, error statuses (and redirects) included.

    A failure to connect or to read, also while reading an error's body, raises
    :class:`urllib.error.URLError` or :class:`OSError` for the caller to wrap; a reply that
    breaks off (a server restarting mid-answer: a bad status line, a body shorter than its
    length) raises :class:`http.client.HTTPException`.
    """
    try:
        with _OPENER.open(request, timeout=timeout_s) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        with error:
            return error.code, error.read()
