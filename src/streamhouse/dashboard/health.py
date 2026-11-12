"""The health of the streaming platform as the dashboard shows it: ``GET /health`` of the driver.

The control plane (:mod:`streamhouse.streaming.control`) answers, per query it was asked to run,
whether it is healthy and active, its last progress and its status, and which maintenance
operation runs. The dashboard asks it with :func:`read_only_client`, the read-only token's
client: the control plane takes that token on its ``GET`` routes only, so the dashboard never
holds the token that runs the maintenance.

:func:`platform_health` never raises: a driver that cannot be reached, or that refuses, is a
snapshot that is not ``ok``, with a fixed text in ``error`` that carries neither the token nor
the URL (which could hold credentials), and a warning in the log with the error's type.

The page has no authentication, so a snapshot keeps less than the control plane says, which
stays whole for the operator's CLI: a query's status is the known phrase it starts with
(:data:`STATUS_PHRASES`), never its text, which can name a place of the store (``Getting offsets
from DeltaSource[s3a://…]``) or quote the error a query died of; and the names of the queries and
of the running operation, which a page writes into Markdown, are kept only if they are plain
names (:data:`UNKNOWN_NAME` instead).
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from streamhouse.http import header_safe
from streamhouse.logging import get_logger
from streamhouse.orchestration.control_client import (
    CONTROL_READ_TOKEN_ENV,
    CONTROL_URL_ENV,
    ControlClient,
    ControlPlaneError,
)

_log = get_logger(__name__)

#: What the page says without a usable read-only token, or with a URL the client refuses.
NOT_CONFIGURED = "Plano de control sin configurar."
#: What the page says when the control plane cannot be reached or does not answer.
UNREACHABLE = "No se ha podido consultar el plano de control."
#: Seconds to wait for ``/health``: a page cannot wait the client's half minute.
HEALTH_TIMEOUT_S = 5.0
#: The phrases Spark 4.1 starts the status of a micro-batch query with: the first one it reports
#: and those of ``StreamExecution`` and ``MicroBatchExecution``. A status is shown as the phrase it
#: starts with, never as it is: two of them go on with a place or an error's text.
STATUS_PHRASES = (
    "Initializing StreamExecution",
    "Initializing sources",
    "Waiting for next trigger",
    "Waiting for data to arrive",
    "Processing new data",
    "No new data but cleaning up state",
    "Getting offsets from",
    "Writing offsets to log",
    "Stopped",
    "Terminated with exception",
)
#: The phrases Spark goes on after, and what it puts in between: the source a query asks, or the
#: message of the exception it died of. The others are a whole status.
_GOES_ON = {"Getting offsets from": " ", "Terminated with exception": ": "}
#: What a page shows for the name of a query or of an operation that is not a plain one.
UNKNOWN_NAME = "(nombre no válido)"
#: A plain name of a query (the driver's are such as ``cp_metrics_1m``) and of an operation
#: (``optimize``, ``vacuum``...).
_QUERY_NAME = re.compile(r"[a-z0-9_]{1,32}")
_OPERATION_NAME = re.compile(r"[a-z_]{1,32}")


@dataclass(frozen=True)
class QueryRow:
    """A streaming query as ``/health`` reports it.

    ``healthy`` (it progressed within the health window) and ``active`` are ``False`` for a query
    not started yet. The rest comes from its last progress, and is ``None`` before the first one:
    when it was (``last_progress_at``), its batch, rows and duration, and how far the Kafka
    source is from the end of its topic (``max_offsets_behind_latest``, only for a Kafka source).
    ``message`` is the phrase of :data:`STATUS_PHRASES` its status started with at the time of the
    request, ``None`` if it started with none. ``name`` is :data:`UNKNOWN_NAME` if it was not a
    plain name.
    """

    name: str
    healthy: bool
    active: bool
    last_progress_at: datetime | None
    batch_id: int | None
    input_rows: int | None
    batch_duration_ms: int | None
    max_offsets_behind_latest: int | None
    message: str | None


@dataclass(frozen=True)
class HealthSnapshot:
    """``ok`` when the driver answered 200 (every query healthy).

    A 503 is not ``ok`` and still has the queries; a failure to ask has none, and its fixed text
    in ``error``. ``maintenance_running`` is the operation running now, if any (its name, or
    :data:`UNKNOWN_NAME` if it was not a plain one).
    """

    ok: bool
    queries: tuple[QueryRow, ...]
    maintenance_running: str | None
    error: str | None


def read_only_client(environ: Mapping[str, str] = os.environ) -> ControlClient | None:
    """The control plane's client with the read-only token; ``None`` if it is not configured.

    Not configured is without ``STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN`` (or with it empty),
    with a token that cannot go in a header as it is (a line break at its end, from a file, or a
    character that is not printable ASCII), or with a ``STREAMHOUSE_ORCHESTRATION_CONTROL_URL``
    the client refuses. It never raises, and the warning in the log names the variable (as
    ``missing`` or ``invalid``), never its value.
    """
    token = environ.get(CONTROL_READ_TOKEN_ENV, "")
    if not token.strip():
        _log.warning("dashboard_control_plane_not_configured", missing=CONTROL_READ_TOKEN_ENV)
        return None
    if not header_safe(token):
        _log.warning("dashboard_control_plane_not_configured", invalid=CONTROL_READ_TOKEN_ENV)
        return None
    try:
        return ControlClient.read_only_from_env(environ)
    except ValueError:  # the token is fine, so the URL; its text quotes it
        _log.warning("dashboard_control_plane_not_configured", invalid=CONTROL_URL_ENV)
        return None


def platform_health(
    client: ControlClient, *, timeout_s: float = HEALTH_TIMEOUT_S
) -> HealthSnapshot:
    """``GET /health`` of the driver, as a :class:`HealthSnapshot` (see the module docstring)."""
    try:
        response = client.health(timeout_s=timeout_s)
    except (ControlPlaneError, ValueError) as error:
        # ValueError: http.client's answer to a header it refuses, whose text quotes the token.
        # The client refuses such a token when it is built; this keeps the page up regardless.
        _log.warning(
            "dashboard_control_plane_unreachable",
            method="health",
            status=getattr(error, "status", None),
            error=type(error).__name__,
        )
        return HealthSnapshot(ok=False, queries=(), maintenance_running=None, error=UNREACHABLE)
    body = response.body
    maintenance = body.get("maintenance")
    running = maintenance.get("running") if isinstance(maintenance, dict) else None
    return HealthSnapshot(
        ok=response.status == 200,
        queries=_queries(body.get("queries")),
        maintenance_running=_plain(running, _OPERATION_NAME) if isinstance(running, str) else None,
        error=None,
    )


def _queries(queries: object) -> tuple[QueryRow, ...]:
    """The queries of a ``/health`` body, in its order; one that is not an object is left out."""
    if not isinstance(queries, dict):
        return ()
    return tuple(
        _query_row(_plain(str(name), _QUERY_NAME), entry)
        for name, entry in queries.items()
        if isinstance(entry, dict)
    )


def _query_row(name: str, entry: dict[str, Any]) -> QueryRow:
    progress = _object(entry.get("last_progress"))
    status = _object(entry.get("status"))
    return QueryRow(
        name=name,
        healthy=entry.get("healthy") is True,
        active=entry.get("active") is True,
        last_progress_at=_instant(progress.get("at")),
        batch_id=_whole(progress.get("batch_id")),
        input_rows=_whole(progress.get("input_rows")),
        batch_duration_ms=_whole(progress.get("batch_duration_ms")),
        max_offsets_behind_latest=_whole(progress.get("max_offsets_behind_latest")),
        message=_status_phrase(status.get("message")),
    )


def _status_phrase(message: object) -> str | None:
    """The phrase of :data:`STATUS_PHRASES` that ``message`` is, or starts with as Spark goes on
    after it; ``None`` for anything else."""
    if not isinstance(message, str):
        return None
    for phrase in STATUS_PHRASES:
        if message == phrase:
            return phrase
        between = _GOES_ON.get(phrase)
        if between is not None and message.startswith(phrase + between):
            return phrase
    return None


def _plain(name: str, pattern: re.Pattern[str]) -> str:
    """``name`` if ``pattern`` takes the whole of it; :data:`UNKNOWN_NAME` otherwise."""
    return name if pattern.fullmatch(name) else UNKNOWN_NAME


def _object(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _whole(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _instant(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None
