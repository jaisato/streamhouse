"""One line about an error: its type and the first line of its text, bounded, no URL's login.

The lines about an error that the services write in their logs or give in their answers (an
answer of the control plane, the failed export a holder reads) come from here, as do those of
``streamhouse ops`` and ``streamhouse api``. Some lines keep the error's own text: an error the
platform words itself (a parameter out of range), the DEBUG line of a DuckDB connection that
could not be set up, and what ``streamhouse lakehouse``, ``streamhouse quality`` and
``streamhouse produce`` (also the command of the ``producer`` service) print when they fail.

The first line of some errors is a whole query or a JVM's stack trace, so the line is cut at
:data:`MAX_ERROR_TEXT`, or at :data:`MAX_OPERATOR_ERROR_TEXT` where only the operator reads it.
That of an error raised in the JVM through py4j names only the call, so the line kept is the next
one: the JVM's error. Before anything else the login of every URL in it (``user:password@``) goes
(:func:`strip_url_credentials`), so a cut never keeps half of one. That is all it knows of
secrets: one in a query string (``?password=``, the signature of a signed URL) stays in what
:func:`describe` keeps, and goes only with the whole URL from the lines without places.

What it keeps may still say where the error happened, naming a server, a bucket or a file.
:func:`describe` keeps those places, for the operator, who reads the logs and the terminal of
their own stack. :func:`describe_without_locations` and :func:`log_fields` take out what looks like
one too, for whoever must not learn where it happened: each place the caller knows (the URI being
read) as ``<source>``, any other as ``<location>`` (:func:`without_locations`), over the whole
text before its first line is taken and cut, so a place across a line break or across the bound
goes whole. Patterns cannot tell every place from a word, so a place in some other form stays.

Standard library only: the Airflow image imports it, through the control plane's client, without
the package's dependencies (``tests/unit/orchestration/test_stdlib_only.py``).
"""

from __future__ import annotations

import re
from collections.abc import Iterable

#: The longest error text a line about an error carries.
MAX_ERROR_TEXT = 300
#: The longest one a line only the operator reads carries (the driver's logs and its record and
#: answer of a failed operation): Spark spends most of :data:`MAX_ERROR_TEXT` on the first line of
#: a ``StreamingQueryException`` before the class of its root cause.
MAX_OPERATOR_ERROR_TEXT = 1_000

#: How py4j begins the text of an error raised in the JVM (a ``Py4JJavaError``): a line that names
#: only the call (``An error occurred while calling o42.count.``), the same for any failure of it;
#: the JVM's error, with its cause, follows on the next line after ``: ``.
_PY4J_CALL = "An error occurred while calling"

#: The services of ``compose.yaml``. Inside the stack each one is the name of a host, which an
#: error may give bare (``host objectstore refused``) as well as with its port.
KNOWN_HOSTS: frozenset[str] = frozenset(
    {
        "airflow-apiserver",
        "airflow-dag-processor",
        "airflow-init",
        "airflow-scheduler",
        "api",
        "api-migrate",
        "dashboard",
        "docker-socket-proxy",
        "kafka",
        "kafka-ui",
        "objectstore",
        "objectstore-init",
        "postgres",
        "producer",
        "spark-master",
        "spark-worker",
        "streaming",
        "topics-init",
    }
)

#: The scheme of a URL and its ``://``: the whole run of the characters a scheme may hold that ends
#: there, if the run has a letter. Whatever stands before the run (the underscore of
#: ``sasl_ssl://``, a letter outside ASCII) and whatever the run begins with (``-http://``,
#: ``9s3a://``) do not matter. A match is tried only where a run starts, so each run is read once.
_SCHEME = r"(?<![a-z0-9+.-])[0-9+.-]*[a-z][a-z0-9+.-]*://"
#: The ``user:password@`` (or ``user@``) of a URL: from its ``://`` to the last ``@`` before its
#: path, query or fragment, as :func:`urllib.parse.urlsplit` splits it.
_URL_CREDENTIALS = re.compile("(" + _SCHEME + r")[^/?#\s]*@", re.IGNORECASE)

#: Where a path may start: at the start of the text or after a space, ``(``, ``[``, ``=`` or
#: ``,``; never inside a word, a fraction or a ``<source>``.
_PATH_START = r"(?<![^\s(\[=,])"
#: Where a host name may start: not inside a word or a dotted or hyphenated name. Each name is then
#: tried once, from its start, and not again from each of its parts.
_HOST_START = r"(?<![\w.-])"
#: The words before a colon and a number that count something in a text instead of naming a host.
_COUNTERS = r"(?!(?:line|col|column|row|pos|position|offset|char|byte|index):)"
#: A known host, longest first: as a whole name (``spark-worker``, not the ``api`` of
#: ``api-key``), with its port if it has one, in the case compose gives it (``Kafka`` is a product).
_KNOWN_HOST = (
    r"(?<![\w.-])(?-i:"
    + "|".join(re.escape(host) for host in sorted(KNOWN_HOSTS, key=len, reverse=True))
    + r"|localhost)(?::\d{1,5})?(?![\w-]|\.\w)"
)
#: What in an error's text may say where it happened. A name followed by a colon and a number is
#: a host and its port, unless the name is one of :data:`_COUNTERS` (``line:12``).
_LOCATION = re.compile(
    "|".join(
        (
            r"\"[^\"]*\"",  # double-quoted: DuckDB quotes the files and tables it cannot open
            # single-quoted, also as the repr of bytes (b'/x'), but not the apostrophe of "can't"
            r"(?<!\w)[bru]?'[^']*'(?!\w)",
            _SCHEME + r"\S+",  # a URL
            r"\[[0-9a-f:.]+\](?::\d{1,5})?",  # an IPv6 address in brackets, with its port
            r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d{1,5})?\b",  # an IPv4 address, with its port
            _HOST_START + r"[a-z0-9-]+(?:\.[a-z0-9-]+)+:\d{1,5}\b",  # a dotted host and its port
            _HOST_START + _COUNTERS + r"[a-z][a-z0-9-]*:\d{1,5}\b",  # any other name and its port
            _KNOWN_HOST,
            _PATH_START + r"/[\w.=*-]+(?:/[\w.=*-]*)*",  # an absolute path
            _PATH_START + r"[a-z_][\w.=*-]*(?:/[\w.=*-]+){2,}",  # a relative one, 3 parts or more
            _PATH_START + r"[a-z_][\w.=*-]*/[\w=*-][\w.=*-]*\.[a-z][a-z0-9]*\b",  # or to a file
        )
    ),
    re.IGNORECASE,
)


def strip_url_credentials(text: str) -> str:
    """``text`` with the ``user:password@`` of every URL in it taken out."""
    return _URL_CREDENTIALS.sub(r"\1", text)


def without_locations(text: str, *known: str) -> str:
    """``text`` with each of ``known`` as ``<source>`` and any other place as ``<location>``.

    The known places go first, wherever they are in the text, so that one the patterns would cut
    only in part (a path with a space or a line break in it) goes whole. An empty one is ignored.
    """
    for place in known:
        if place:
            text = text.replace(place, "<source>")
    return _LOCATION.sub("<location>", text)


def describe(error: BaseException | str, *, limit: int = MAX_ERROR_TEXT) -> str:
    """``<type>: <first line of its text>`` without credentials, bounded; the places stay.

    For the operator. A ``str`` (Spark's text of a failed query) gives its first line alone; an
    error without text, its type alone. Of an error raised in the JVM through py4j, the first line
    is that of the JVM's error, under py4j's own.
    """
    return _line(error, _first_line(strip_url_credentials(str(error))), limit)


def describe_without_locations(
    error: BaseException | str, *known: str, limit: int = MAX_ERROR_TEXT
) -> str:
    """As :func:`describe`, without any place either: ``known`` ones as ``<source>``.

    Credentials, then the known places, then the others, then the first line, then the cut.
    """
    return _line(error, _scrubbed(str(error), known), limit)


def log_fields(error: BaseException, *known: str) -> dict[str, str]:
    """What tells ``error`` apart in a log, never where it happened.

    ``error`` is its type, and ``message`` the first line of its text as
    :func:`describe_without_locations` leaves it, bounded.
    """
    return {"error": type(error).__name__, "message": _scrubbed(str(error), known)[:MAX_ERROR_TEXT]}


def _scrubbed(text: str, known: Iterable[str]) -> str:
    """The first line of ``text`` once its credentials and its places are out."""
    places = (strip_url_credentials(place) for place in known)
    return _first_line(without_locations(strip_url_credentials(text), *places))


def _line(error: BaseException | str, text: str, limit: int) -> str:
    if isinstance(error, str):
        return text[:limit]
    kind = type(error).__name__
    return (f"{kind}: {text}" if text else kind)[:limit]


def _first_line(text: str) -> str:
    """The first line of ``text``; of py4j's, the next one that is not empty, without its ``:``."""
    lines = text.strip().splitlines()
    if not lines:
        return ""
    if lines[0].startswith(_PY4J_CALL):
        for line in lines[1:]:
            cause = line.strip().removeprefix(":").strip()
            if cause:
                return cause
    return lines[0]
