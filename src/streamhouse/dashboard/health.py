"""Platform health as the dashboard shows it: driver ``/health``, API ``/metrics`` and alerts.

The control plane (:mod:`streamhouse.streaming.control`) answers, per query it was asked to run,
whether it is healthy and active, its last progress and its status, which maintenance operation
runs, and the driver's JVM heap. The dashboard asks it with :func:`read_only_client`, the read-only
token's client: the control plane takes that token on its ``GET`` routes only, so the dashboard
never holds the token that runs the maintenance. It also reads ``GET /ready`` and ``GET /metrics``
of the portability API with ``STREAMHOUSE_API_METRICS_TOKEN``, and evaluates the same alert rules
and thresholds (:mod:`streamhouse.orchestration.alerts`) as the ``streaming_health`` DAG.

:func:`platform_health` and :func:`api_overview` never raise on unreachable or rejected endpoints:
a failure becomes a snapshot with a fixed text in ``error`` that carries neither tokens nor URLs.

The page has no authentication, so a snapshot keeps less than the control plane says, which stays
whole for the operator's CLI: a query's status is the known phrase it starts with
(:data:`STATUS_PHRASES`), never its text, which can name a place of the store (``Getting offsets
from DeltaSource[s3a://…]``) or quote the error a query died of; and the names of queries, topics
and operations written into Markdown or alert labels are kept only if they are plain names
(:data:`UNKNOWN_NAME` instead).
"""

from __future__ import annotations

import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from pydantic import SecretStr

from streamhouse.dashboard.api_client import ApiUnreachable, read_metrics, ready_status
from streamhouse.http import header_safe
from streamhouse.logging import get_logger
from streamhouse.observability.exposition import (
    Parsed,
    histogram_quantile,
    parse,
    sum_buckets,
)
from streamhouse.orchestration.alerts import (
    API_METRICS_TOKEN_ENV,
    Alert,
    AlertThresholds,
    Observation,
    evaluate,
)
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
#: Seconds to wait for ``/health`` and API ``/metrics``: a page cannot wait half a minute.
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
#: What a page shows for the name of a query, topic or operation that is not a plain one.
UNKNOWN_NAME = "(nombre no válido)"
#: Plain names for queries (``cp_metrics_1m``), operations (``optimize``) and Kafka topics.
_QUERY_NAME = re.compile(r"[a-z0-9_]{1,32}")
_OPERATION_NAME = re.compile(r"[a-z_]{1,32}")
_TOPIC_NAME = re.compile(r"[a-z0-9._-]{1,64}")

_LABEL_PATTERNS: Mapping[str, re.Pattern[str]] = {
    "query": _QUERY_NAME,
    "maintenance": _OPERATION_NAME,
    "op": _OPERATION_NAME,
    "cause": _OPERATION_NAME,
    "topic": _TOPIC_NAME,
}


@dataclass(frozen=True)
class QueryRow:
    """A streaming query as ``/health`` reports it."""

    name: str
    healthy: bool
    active: bool
    last_progress_at: datetime | None
    batch_id: int | None
    input_rows: int | None
    batch_duration_ms: int | None
    max_offsets_behind_latest: int | None
    message: str | None
    age_s: float | None = None
    state_memory_bytes: int | None = None
    state_rows: int | None = None


@dataclass(frozen=True)
class HealthSnapshot:
    """``ok`` when the driver answered 200 (every query healthy).

    A 503 is not ``ok`` and still has the queries; a failure to ask has none, and its fixed text
    in ``error``. ``body`` keeps the raw ``/health`` dictionary for :func:`platform_alerts` without
    exposing it in ``repr(snapshot)``.
    """

    ok: bool
    queries: tuple[QueryRow, ...]
    maintenance_running: str | None
    error: str | None
    kafka_lag: tuple[tuple[str, int], ...] = ()
    jvm_heap: tuple[int, int] | None = None
    body: Mapping[str, Any] | None = field(default=None, repr=False)


@dataclass(frozen=True)
class ApiOverview:
    """Summary of the portability API's ``/ready`` and ``/metrics`` since API startup."""

    requests: int
    error_ratio: float | None
    p95_ms: float | None
    auth_failures: Mapping[str, int]
    exports_pending: int | None
    oldest_pending_s: float | None
    anchor_age_s: float | None
    ready_status: int | None
    parsed: Parsed | None = field(default=None, repr=False)
    error: str | None = None


def read_only_client(environ: Mapping[str, str] = os.environ) -> ControlClient | None:
    """The control plane's client with the read-only token; ``None`` if it is not configured."""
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


def metrics_token(environ: Mapping[str, str] = os.environ) -> SecretStr | None:
    """The API's ``/metrics`` bearer token from ``environ``; ``None`` if missing or invalid."""
    token = environ.get(API_METRICS_TOKEN_ENV, "")
    if not token.strip():
        _log.warning("dashboard_api_metrics_not_configured", missing=API_METRICS_TOKEN_ENV)
        return None
    if not header_safe(token):
        _log.warning("dashboard_api_metrics_not_configured", invalid=API_METRICS_TOKEN_ENV)
        return None
    return SecretStr(token)


def platform_health(
    client: ControlClient, *, timeout_s: float = HEALTH_TIMEOUT_S
) -> HealthSnapshot:
    """``GET /health`` of the driver, as a :class:`HealthSnapshot` (see the module docstring)."""
    try:
        response = client.health(timeout_s=timeout_s)
    except (ControlPlaneError, ValueError) as error:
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
    raw_queries = body.get("queries")
    return HealthSnapshot(
        ok=response.status == 200,
        queries=_queries(raw_queries),
        maintenance_running=_plain(running, _OPERATION_NAME) if isinstance(running, str) else None,
        error=None,
        kafka_lag=_kafka_lag(raw_queries),
        jvm_heap=_jvm_heap(body.get("driver")),
        body=body,
    )


def api_overview(
    base_url: str, token: SecretStr, *, timeout_s: float = HEALTH_TIMEOUT_S
) -> ApiOverview:
    """Read ``/ready`` and ``/metrics`` of ``base_url`` and summarize API counters and gauges."""
    try:
        ready = ready_status(base_url, timeout_s=timeout_s)
        exposition = read_metrics(base_url, token, timeout_s=timeout_s)
        parsed = parse(exposition)
    except (ApiUnreachable, ValueError):
        return ApiOverview(
            requests=0,
            error_ratio=None,
            p95_ms=None,
            auth_failures={},
            exports_pending=None,
            oldest_pending_s=None,
            anchor_age_s=None,
            ready_status=ready if "ready" in locals() else None,
            parsed=None,
            error=ApiUnreachable.MESSAGE,
        )

    total_requests = 0
    five_xx = 0
    for labels, val in parsed.get("streamhouse_api_requests_total", ()):
        if math.isfinite(val) and val >= 0:
            count = round(val)
            total_requests += count
            status = labels.get("status", "")
            if len(status) == 3 and status.startswith("5") and status.isdigit():
                five_xx += count

    error_ratio = (five_xx / total_requests) if total_requests > 0 else None
    q95 = histogram_quantile(0.95, sum_buckets(parsed, "streamhouse_api_request_duration_seconds"))
    p95_ms = None if q95 is None else q95 * 1000.0

    failures: dict[str, int] = {}
    for labels, val in parsed.get("streamhouse_api_auth_failures_total", ()):
        if math.isfinite(val) and val >= 0:
            reason = _plain(labels.get("reason", ""), _OPERATION_NAME)
            failures[reason] = failures.get(reason, 0) + round(val)

    exports_pending: int | None = None
    for labels, val in parsed.get("streamhouse_api_export_jobs", ()):
        if labels.get("status") == "pending" and math.isfinite(val) and val >= 0:
            exports_pending = round(val)
            break

    return ApiOverview(
        requests=total_requests,
        error_ratio=error_ratio,
        p95_ms=p95_ms,
        auth_failures=dict(sorted(failures.items())),
        exports_pending=exports_pending,
        oldest_pending_s=_non_negative_gauge(
            parsed, "streamhouse_api_export_oldest_pending_age_seconds"
        ),
        anchor_age_s=_non_negative_gauge(parsed, "streamhouse_api_audit_anchor_age_seconds"),
        ready_status=ready,
        parsed=parsed,
        error=None,
    )


def platform_alerts(
    health: HealthSnapshot | None,
    api: ApiOverview | None,
    thresholds: AlertThresholds,
) -> tuple[Alert, ...]:
    """Evaluate platform alerts from ``health`` and ``api``, sanitizing labels and summaries."""
    if health is None:
        obs_health = None
        health_failed = False
    elif health.error is not None:
        obs_health = None
        health_failed = True
    else:
        obs_health = health.body
        health_failed = False

    if api is None:
        observation = Observation(
            health=obs_health,
            health_failed=health_failed,
            api_ready_status=None,
            api_watched=False,
            api_metrics=None,
            api_metrics_failed=False,
        )
    else:
        observation = Observation(
            health=obs_health,
            health_failed=health_failed,
            api_ready_status=api.ready_status,
            api_watched=True,
            api_metrics=api.parsed,
            api_metrics_failed=api.parsed is None,
        )

    sanitized = [_sanitize_alert(alert) for alert in evaluate(observation, thresholds)]
    return tuple(
        sorted(
            sanitized,
            key=lambda item: (
                0 if item.severity == "critical" else 1,
                item.rule,
                tuple(item.labels.items()),
            ),
        )
    )


def _sanitize_alert(alert: Alert) -> Alert:
    clean_labels = {
        key: _plain(val, _LABEL_PATTERNS.get(key, _TOPIC_NAME)) for key, val in alert.labels.items()
    }
    if clean_labels == dict(alert.labels):
        return alert
    summary = alert.summary
    for key, raw_val in alert.labels.items():
        clean_val = clean_labels[key]
        if raw_val and raw_val != clean_val:
            summary = summary.replace(raw_val, clean_val)
    return Alert(rule=alert.rule, severity=alert.severity, summary=summary, labels=clean_labels)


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
        age_s=_seconds(progress.get("age_s")),
        state_memory_bytes=_whole(progress.get("state_memory_bytes")),
        state_rows=_whole(progress.get("state_rows")),
    )


def _kafka_lag(queries: object) -> tuple[tuple[str, int], ...]:
    if not isinstance(queries, dict):
        return ()
    bronze = _object(queries.get("bronze"))
    progress = _object(bronze.get("last_progress"))
    lag_map = _object(progress.get("offsets_behind_by_topic"))
    items: list[tuple[str, int]] = []
    for raw_topic, raw_lag in lag_map.items():
        lag = _whole(raw_lag)
        if lag is not None and lag >= 0:
            items.append((_plain(str(raw_topic), _TOPIC_NAME), lag))
    return tuple(sorted(items, key=lambda pair: pair[0]))


def _jvm_heap(driver: object) -> tuple[int, int] | None:
    obj = _object(driver)
    used = _whole(obj.get("jvm_heap_used_bytes"))
    max_bytes = _whole(obj.get("jvm_heap_max_bytes"))
    if used is not None and max_bytes is not None and used >= 0 and max_bytes > 0:
        return (used, max_bytes)
    return None


def _non_negative_gauge(parsed: Parsed, name: str) -> float | None:
    samples = parsed.get(name)
    if not samples:
        return None
    val = samples[0][1]
    return float(val) if math.isfinite(val) and val >= 0.0 else None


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


def _seconds(value: object) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        return float(value)
    return None


def _instant(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None
