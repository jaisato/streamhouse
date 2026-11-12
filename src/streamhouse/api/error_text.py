"""One line about an error: its type and the first line of its text, bounded.

The first line of some errors is a whole query, so the text is cut at :data:`MAX_ERROR_TEXT`. It
may also say where the error happened, naming a server, a bucket or a file. The server's logs (a
page that could not be read, a readiness probe that failed) take :func:`log_fields`, which cuts out
what is quoted, URLs, ``host:port`` and IPv4 addresses; a place in none of those forms (a path
without quotes, a host without a port) stays. The traceback of an internal error (a 500), which
the server logs, carries the whole text. The CLI, whose output the operator reads in their own
terminal, keeps every place with :func:`describe`; one line without them,
:func:`describe_without_locations`, is what a holder may read of an error.
"""

from __future__ import annotations

import re

from streamhouse.lakehouse.duck import DuckDBSetupError

#: The longest error text a line about an error carries.
MAX_ERROR_TEXT = 300
#: What in an error's text may say where it happened: a quoted path or name (DuckDB quotes the
#: files and tables it could not open, drivers the hosts), a URL, a ``host:port``, an IP address.
_LOCATION = re.compile(
    r"\"[^\"]*\"|'[^']*'"
    r"|\b[a-z][a-z0-9+.-]*://\S+"
    r"|\b[a-z][a-z0-9.-]*:\d{1,5}\b"
    r"|\b\d{1,3}(?:\.\d{1,3}){3}\b",
    re.IGNORECASE,
)


def describe(error: BaseException) -> str:
    """``<type>: <first line of its text>``, bounded; the type alone if it has no text."""
    first = _first_line(error)
    kind = type(error).__name__
    return (f"{kind}: {first}" if first else kind)[:MAX_ERROR_TEXT]


def without_locations(text: str, *known: str) -> str:
    """``text`` with each of ``known`` as ``<source>`` and any other place as ``<location>``."""
    for place in known:
        text = text.replace(place, "<source>")
    return _LOCATION.sub("<location>", text)


def log_fields(error: BaseException, *known: str) -> dict[str, str]:
    """What tells ``error`` apart in a server's log, never where it happened.

    ``error`` is its type and ``message`` the first line of its text without any place (``known``
    ones, such as the URI being read, first), bounded once the places are out, so a cut never
    leaves half of one. A connection that could not be set up gives the type of DuckDB's error
    under it as ``cause`` instead of a message: its text names the store.
    """
    if isinstance(error, DuckDBSetupError):
        return {"error": type(error).__name__, "cause": error.duckdb_error}
    message = without_locations(_first_line(error), *known)[:MAX_ERROR_TEXT]
    return {"error": type(error).__name__, "message": message}


def describe_without_locations(error: BaseException, *known: str) -> str:
    """``<type>: <first line>`` as :func:`describe`, without any place, bounded.

    For whoever must not learn where it happened, such as the holder of a failed export, and the
    logs that record the same failure: the fields of :func:`log_fields` in one line, so the places
    are out before the cut. The type alone if there is no text left.
    """
    fields = log_fields(error, *known)
    text = fields.get("message") or fields.get("cause")
    return (f"{fields['error']}: {text}" if text else fields["error"])[:MAX_ERROR_TEXT]


def _first_line(error: BaseException) -> str:
    lines = str(error).strip().splitlines()
    return lines[0] if lines else ""
