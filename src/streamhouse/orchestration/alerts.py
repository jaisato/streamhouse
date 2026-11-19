"""Platform health alerts, threshold parsing and signed webhook delivery (stdlib only).

Imported by the Airflow ``streaming_health`` DAG (where ``streamhouse`` is installed with
``--no-deps``) and by the Streamlit health page (:mod:`streamhouse.dashboard.health`), so both
evaluate the exact same rules and thresholds from ``x-alert-thresholds`` in ``compose.yaml``.
"""

from __future__ import annotations

import hashlib
import hmac
import http.client
import json
import logging
import math
import os
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any, Literal
from urllib.parse import urlsplit

from streamhouse.http import header_safe, send
from streamhouse.observability.exposition import Parsed, parse
from streamhouse.orchestration.control_client import ControlClient, ControlPlaneError

Severity = Literal["critical", "warning"]

MAX_OFFSETS_BEHIND_ENV = "STREAMHOUSE_ALERTS_MAX_OFFSETS_BEHIND"
MAX_IDLE_S_ENV = "STREAMHOUSE_ALERTS_MAX_IDLE_S"
MAX_EXPORT_WAIT_S_ENV = "STREAMHOUSE_ALERTS_MAX_EXPORT_WAIT_S"
MAX_ANCHOR_AGE_S_ENV = "STREAMHOUSE_ALERTS_MAX_ANCHOR_AGE_S"
MAX_EXPORT_BUCKET_BYTES_ENV = "STREAMHOUSE_ALERTS_MAX_EXPORT_BUCKET_BYTES"
MAX_DISK_USED_PCT_ENV = "STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT"
MAX_BACKUP_AGE_S_ENV = "STREAMHOUSE_ALERTS_MAX_BACKUP_AGE_S"
ALERTS_API_URL_ENV = "STREAMHOUSE_ALERTS_API_URL"
API_METRICS_TOKEN_ENV = "STREAMHOUSE_API_METRICS_TOKEN"  # noqa: S105 - env var name
WEBHOOK_URL_ENV = "STREAMHOUSE_ALERTS_WEBHOOK_URL"
WEBHOOK_SECRET_ENV = "STREAMHOUSE_ALERTS_WEBHOOK_SECRET"  # noqa: S105 - env var name
WEBHOOK_RELAY_ENV = "STREAMHOUSE_ALERTS_WEBHOOK_RELAY"

MIN_WEBHOOK_SECRET_LEN = 32
#: The disk use above which ``deploy.sh`` and ``backup.sh`` refuse to run: ``disk_high`` is
#: ``critical`` past it.
DISK_BLOCKING_PCT = 85.0

_log = logging.getLogger(__name__)


def _clean_label_value(raw: str) -> str:
    """Strip ASCII control characters so a label cannot inject newlines into logs or tags."""
    return "".join(ch if ch >= " " and ch != "\x7f" else " " for ch in raw).strip()


@dataclass(frozen=True)
class Alert:
    """One active platform alert with a fixed Spanish summary and immutable labels."""

    rule: str
    severity: Severity
    summary: str
    labels: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        ordered = {
            _clean_label_value(str(key)): _clean_label_value(str(val))
            for key, val in sorted(self.labels.items(), key=lambda item: str(item[0]))
        }
        object.__setattr__(self, "labels", MappingProxyType(ordered))

    def tag(self) -> str:
        """``rule`` with sorted ``{key=value}`` labels when present, and nothing else."""
        if not self.labels:
            return self.rule
        pairs = ",".join(f"{key}={val}" for key, val in self.labels.items())
        return f"{self.rule}{{{pairs}}}"

    def to_json(self) -> dict[str, Any]:
        """JSON-ready dictionary matching the webhook payload schema."""
        return {
            "rule": self.rule,
            "severity": self.severity,
            "summary": self.summary,
            "labels": dict(self.labels),
        }


@dataclass(frozen=True)
class AlertThresholds:
    """Numeric thresholds shared by the ``streaming_health`` DAG and the dashboard.

    ``0`` turns off ``ingest_idle``, ``export_bucket_large``, ``disk_high`` and ``backup_stale``.
    ``max_backup_age_s`` is 26 h: a nightly backup may run late, not miss a night.
    """

    max_offsets_behind: int = 100_000
    max_idle_s: float = 1800.0
    max_export_wait_s: float = 1800.0
    max_anchor_age_s: float = 7200.0
    max_export_bucket_bytes: int = 10_737_418_240
    max_disk_used_pct: float = 75.0
    max_backup_age_s: float = 93_600.0

    def __post_init__(self) -> None:
        for int_attr in ("max_offsets_behind", "max_export_bucket_bytes"):
            int_val = getattr(self, int_attr)
            if isinstance(int_val, bool) or int_val < 0:
                raise ValueError(f"{int_attr} must be a non-negative integer")
        for attr in (
            "max_idle_s",
            "max_export_wait_s",
            "max_anchor_age_s",
            "max_disk_used_pct",
            "max_backup_age_s",
        ):
            val = getattr(self, attr)
            if isinstance(val, bool) or not math.isfinite(val) or val < 0.0:
                raise ValueError(f"{attr} must be a finite non-negative number")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> AlertThresholds:
        """Parse thresholds from ``environ``; raise :class:`ValueError` naming any bad variable."""
        defaults = cls()
        return cls(
            max_offsets_behind=_parse_int_env(
                environ, MAX_OFFSETS_BEHIND_ENV, defaults.max_offsets_behind
            ),
            max_idle_s=_parse_float_env(environ, MAX_IDLE_S_ENV, defaults.max_idle_s),
            max_export_wait_s=_parse_float_env(
                environ, MAX_EXPORT_WAIT_S_ENV, defaults.max_export_wait_s
            ),
            max_anchor_age_s=_parse_float_env(
                environ, MAX_ANCHOR_AGE_S_ENV, defaults.max_anchor_age_s
            ),
            max_export_bucket_bytes=_parse_int_env(
                environ, MAX_EXPORT_BUCKET_BYTES_ENV, defaults.max_export_bucket_bytes
            ),
            max_disk_used_pct=_parse_float_env(
                environ, MAX_DISK_USED_PCT_ENV, defaults.max_disk_used_pct
            ),
            max_backup_age_s=_parse_float_env(
                environ, MAX_BACKUP_AGE_S_ENV, defaults.max_backup_age_s
            ),
        )


def _parse_int_env(environ: Mapping[str, str], name: str, default: int) -> int:
    raw = environ.get(name, "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be a non-negative integer") from None
    if parsed < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return parsed


def _parse_float_env(environ: Mapping[str, str], name: str, default: float) -> float:
    raw = environ.get(name, "").strip()
    if not raw:
        return default
    try:
        parsed = float(raw)
    except ValueError:
        raise ValueError(f"{name} must be a finite non-negative number") from None
    if not math.isfinite(parsed) or parsed < 0.0:
        raise ValueError(f"{name} must be a finite non-negative number")
    return parsed


@dataclass(frozen=True)
class Observation:
    """Point-in-time snapshot of driver health and API readiness/metrics for :func:`evaluate`."""

    health: Mapping[str, Any] | None
    health_failed: bool
    api_ready_status: int | None
    api_watched: bool
    api_metrics: Parsed | None
    api_metrics_failed: bool


class AlertsRaised(RuntimeError):
    """Raised by :func:`check_platform` when one or more platform alerts are active."""

    def __init__(self, alerts: Sequence[Alert]) -> None:
        self.alerts: tuple[Alert, ...] = tuple(alerts)
        tags = ", ".join(alert.tag() for alert in self.alerts)
        super().__init__(f"platform alerts active: {tags}")


class WebhookError(RuntimeError):
    """Webhook delivery failed or received a non-2xx HTTP status (never quotes URL or secret)."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


def collect(
    control: ControlClient,
    *,
    api_url: str | None,
    api_metrics_token: str | None,
    timeout_s: float = 10.0,
) -> Observation:
    """Gather driver ``/health`` and, when ``api_url`` is set, API ``/ready`` and ``/metrics``."""
    clean_api_url = api_url.strip().rstrip("/") if api_url and api_url.strip() else None
    if clean_api_url is not None:
        if not clean_api_url.startswith(("http://", "https://")):
            raise ValueError("the alert API URL must be an http:// or https:// URL")
        if not clean_api_url.isascii():
            raise ValueError("the alert API URL must be ASCII")

    has_token = bool(api_metrics_token and api_metrics_token.strip())
    if has_token and api_metrics_token is not None and not header_safe(api_metrics_token):
        raise ValueError(
            "the API metrics token must be printable ASCII, without spaces or line breaks around it"
        )

    health: Mapping[str, Any] | None
    try:
        health = control.health(timeout_s=timeout_s).body
        health_failed = False
    except ControlPlaneError:
        health = None
        health_failed = True

    if clean_api_url is None:
        return Observation(
            health=health,
            health_failed=health_failed,
            api_ready_status=None,
            api_watched=False,
            api_metrics=None,
            api_metrics_failed=False,
        )

    ready_req = urllib.request.Request(  # noqa: S310 - scheme validated above
        f"{clean_api_url}/ready", method="GET"
    )
    try:
        ready_status: int | None = send(ready_req, timeout_s)[0]
    except (urllib.error.URLError, OSError, http.client.HTTPException):
        ready_status = None

    if not has_token or api_metrics_token is None:
        return Observation(
            health=health,
            health_failed=health_failed,
            api_ready_status=ready_status,
            api_watched=True,
            api_metrics=None,
            api_metrics_failed=False,
        )

    metrics_req = urllib.request.Request(  # noqa: S310 - scheme validated above
        f"{clean_api_url}/metrics",
        method="GET",
        headers={"Authorization": f"Bearer {api_metrics_token}"},
    )
    try:
        m_status, raw = send(metrics_req, timeout_s)
        if m_status == 200:
            api_metrics: Parsed | None = parse(raw.decode("utf-8"))
            api_metrics_failed = False
        else:
            api_metrics = None
            api_metrics_failed = True
    except (
        urllib.error.URLError,
        OSError,
        http.client.HTTPException,
        UnicodeDecodeError,
        ValueError,
    ):
        api_metrics = None
        api_metrics_failed = True

    return Observation(
        health=health,
        health_failed=health_failed,
        api_ready_status=ready_status,
        api_watched=True,
        api_metrics=api_metrics,
        api_metrics_failed=api_metrics_failed,
    )


def _gauge_value(parsed: Parsed, name: str) -> float | None:
    samples = parsed.get(name)
    if not samples:
        return None
    val = samples[0][1]
    return val if math.isfinite(val) else None


def _evaluate_driver(
    health: Mapping[str, Any], thresholds: AlertThresholds, out: list[Alert]
) -> None:
    maint = health.get("maintenance")
    raw_running = maint.get("running") if isinstance(maint, Mapping) else None
    running = (
        _clean_label_value(raw_running)
        if isinstance(raw_running, str) and raw_running.strip()
        else None
    )

    queries = health.get("queries")
    if isinstance(queries, Mapping) and queries:
        for raw_name, info in queries.items():
            healthy = isinstance(info, Mapping) and info.get("healthy") is True
            if not healthy:
                name = _clean_label_value(str(raw_name))
                labels: dict[str, str] = {"query": name}
                if running is not None:
                    labels["maintenance"] = running
                    summary = f"La consulta {name} no está sana durante {running}."
                else:
                    summary = f"La consulta {name} no está sana."
                out.append(
                    Alert(
                        rule="query_unhealthy",
                        severity="critical",
                        summary=summary,
                        labels=labels,
                    )
                )

        bronze = queries.get("bronze")
        if isinstance(bronze, Mapping):
            raw_progress = bronze.get("last_progress")
            bronze_progress = raw_progress if isinstance(raw_progress, Mapping) else bronze
            lag_map = bronze_progress.get("offsets_behind_by_topic")
            if isinstance(lag_map, Mapping):
                for raw_topic, raw_lag in lag_map.items():
                    if (
                        isinstance(raw_lag, (int, float))
                        and not isinstance(raw_lag, bool)
                        and math.isfinite(raw_lag)
                        and raw_lag > thresholds.max_offsets_behind
                    ):
                        topic = _clean_label_value(str(raw_topic))
                        lag_int = int(raw_lag)
                        out.append(
                            Alert(
                                rule="kafka_lag_high",
                                severity="warning",
                                summary=(
                                    f"El topic {topic} acumula {lag_int} offsets de retraso "
                                    f"(umbral: {thresholds.max_offsets_behind})."
                                ),
                                labels={"topic": topic},
                            )
                        )
            last_input_age = bronze_progress.get("last_input_age_s")
            if (
                thresholds.max_idle_s > 0.0
                and isinstance(last_input_age, (int, float))
                and not isinstance(last_input_age, bool)
                and math.isfinite(last_input_age)
                and last_input_age > thresholds.max_idle_s
            ):
                out.append(
                    Alert(
                        rule="ingest_idle",
                        severity="warning",
                        summary=(
                            f"Bronze lleva {last_input_age:.0f} s sin recibir filas de Kafka "
                            f"(umbral: {thresholds.max_idle_s:.0f} s)."
                        ),
                    )
                )
    elif health.get("status") != "ok":
        labels = {"maintenance": running} if running is not None else {}
        summary = (
            f"El driver de streaming no tiene consultas sanas durante {running}."
            if running is not None
            else "El driver de streaming no tiene consultas sanas."
        )
        out.append(
            Alert(
                rule="query_unhealthy",
                severity="critical",
                summary=summary,
                labels=labels,
            )
        )

    last_by_op = maint.get("last_by_op") if isinstance(maint, Mapping) else None
    if isinstance(last_by_op, Mapping):
        for raw_op, record in last_by_op.items():
            if isinstance(record, Mapping) and record.get("error"):
                op = _clean_label_value(str(raw_op))
                out.append(
                    Alert(
                        rule="maintenance_failed",
                        severity="warning",
                        summary=f"La última ejecución de {op} falló.",
                        labels={"op": op},
                    )
                )


def _finite(value: object) -> float | None:
    """``value`` as a float if it is a finite number (a ``bool`` is not one), else ``None``."""
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        return float(value)
    return None


def _evaluate_host(
    health: Mapping[str, Any], thresholds: AlertThresholds, out: list[Alert]
) -> None:
    """``disk_high`` and ``backup_stale`` from ``host`` in the driver's ``/health``.

    A driver without ``host``, or with a disk it cannot read, says nothing of the disk. Above
    :data:`DISK_BLOCKING_PCT` the disk is ``critical`` whatever the warning threshold, since the
    scripts already refuse to run; the threshold ``0`` alone turns the rule off. Backups are
    watched only where ``host.backup`` is an object: there, an age that cannot be read alerts too,
    since it may hide a backup that never completes.
    """
    host = health.get("host")
    if not isinstance(host, Mapping):
        return
    disk = host.get("disk")
    used = _finite(disk.get("used_percent")) if isinstance(disk, Mapping) else None
    limit = thresholds.max_disk_used_pct
    if limit > 0.0 and used is not None:
        if used > DISK_BLOCKING_PCT:
            # A warning threshold above the blocking level is not the one that was crossed.
            shown = min(limit, DISK_BLOCKING_PCT)
            out.append(
                Alert(
                    rule="disk_high",
                    severity="critical",
                    summary=(
                        f"El disco del servidor está al {used:.1f} % de uso "
                        f"(umbral: {shown:.0f} %). Por encima del {DISK_BLOCKING_PCT:.0f} % "
                        "no se hacen copias ni despliegues."
                    ),
                )
            )
        elif used > limit:
            out.append(
                Alert(
                    rule="disk_high",
                    severity="warning",
                    summary=(
                        f"El disco del servidor está al {used:.1f} % de uso "
                        f"(umbral: {limit:.0f} %)."
                    ),
                )
            )

    backup = host.get("backup")
    max_age = thresholds.max_backup_age_s
    if max_age <= 0.0 or not isinstance(backup, Mapping):
        return
    age = _finite(backup.get("last_success_age_s"))
    if age is None:
        summary = "No se puede leer cuándo se completó la última copia nocturna."
    elif age > max_age:
        summary = (
            f"La última copia nocturna completada tiene {age / 3600:.1f} h "
            f"(umbral: {max_age / 3600:.1f} h)."
        )
    else:
        return
    out.append(Alert(rule="backup_stale", severity="warning", summary=summary))


def _evaluate_api(observation: Observation, thresholds: AlertThresholds, out: list[Alert]) -> None:
    if observation.api_ready_status != 200:
        summary = (
            "La API no responde en /ready."
            if observation.api_ready_status is None
            else f"La API no está lista (/ready devolvió {observation.api_ready_status})."
        )
        out.append(Alert(rule="api_not_ready", severity="critical", summary=summary))

    if observation.api_metrics_failed:
        out.append(
            Alert(
                rule="api_metrics_unreadable",
                severity="warning",
                summary="No se han podido leer las métricas de la API (/metrics).",
            )
        )

    if observation.api_metrics is None:
        return

    oldest_wait = _gauge_value(
        observation.api_metrics, "streamhouse_api_export_oldest_pending_age_seconds"
    )
    if oldest_wait is not None and oldest_wait > thresholds.max_export_wait_s:
        out.append(
            Alert(
                rule="export_queue_stalled",
                severity="warning",
                summary=(
                    f"La exportación pendiente más antigua espera desde hace {oldest_wait:.0f} s "
                    f"(umbral: {thresholds.max_export_wait_s:.0f} s)."
                ),
                labels={"cause": "wait"},
            )
        )

    worker_up = _gauge_value(observation.api_metrics, "streamhouse_api_export_worker_up")
    if worker_up is not None and worker_up <= 0.0:
        out.append(
            Alert(
                rule="export_queue_stalled",
                severity="warning",
                summary="El trabajador de exportaciones de la API está parado.",
                labels={"cause": "worker"},
            )
        )

    anchor_age = _gauge_value(observation.api_metrics, "streamhouse_api_audit_anchor_age_seconds")
    if anchor_age is not None and anchor_age > thresholds.max_anchor_age_s:
        out.append(
            Alert(
                rule="sweep_stale",
                severity="warning",
                summary=(
                    f"El ancla de la auditoría tiene {anchor_age:.0f} s de antigüedad "
                    f"(umbral: {thresholds.max_anchor_age_s:.0f} s)."
                ),
            )
        )

    anchor_ok = _gauge_value(observation.api_metrics, "streamhouse_api_audit_anchor_readable")
    if anchor_ok is not None and anchor_ok <= 0.0:
        out.append(
            Alert(
                rule="audit_anchor_unreadable",
                severity="critical",
                summary="No se ha podido leer o verificar el almacén del ancla de auditoría.",
            )
        )

    export_bytes = _gauge_value(observation.api_metrics, "streamhouse_api_export_bucket_bytes")
    if (
        thresholds.max_export_bucket_bytes > 0
        and export_bytes is not None
        and export_bytes > thresholds.max_export_bucket_bytes
    ):
        out.append(
            Alert(
                rule="export_bucket_large",
                severity="warning",
                summary="El bucket exports supera el umbral configurado de tamaño.",
            )
        )


def evaluate(observation: Observation, thresholds: AlertThresholds) -> list[Alert]:
    """Pure alert evaluation in stable order: ``critical`` first, then ``rule`` and ``labels``."""
    alerts: list[Alert] = []
    if observation.health_failed:
        alerts.append(
            Alert(
                rule="driver_unreachable",
                severity="critical",
                summary="El plano de control del driver de streaming no responde.",
            )
        )
    elif observation.health is not None:
        _evaluate_driver(observation.health, thresholds, alerts)
        _evaluate_host(observation.health, thresholds, alerts)

    if observation.api_watched:
        _evaluate_api(observation, thresholds, alerts)

    return sorted(
        alerts,
        key=lambda item: (
            0 if item.severity == "critical" else 1,
            item.rule,
            tuple(item.labels.items()),
        ),
    )


class WebhookNotifier:
    """Stateless HMAC-SHA256 webhook client that never follows redirects or logs its URL/secret."""

    def __init__(
        self,
        url: str,
        secret: str,
        *,
        timeout_s: float = 10.0,
        allow_http: bool = False,
        relay_url: str | None = None,
    ) -> None:
        if not url.isascii():
            raise ValueError("the alert webhook URL must be ASCII")
        parts = urlsplit(url)
        allowed_schemes = ("https", "http") if allow_http else ("https",)
        if parts.scheme not in allowed_schemes or not parts.hostname:
            raise ValueError("the alert webhook URL must use https://")
        if parts.username is not None or parts.password is not None or "@" in parts.netloc:
            raise ValueError("the alert webhook URL must not carry credentials")
        if secret != secret.strip() or len(secret) < MIN_WEBHOOK_SECRET_LEN:
            raise ValueError(
                f"the alert webhook secret must be at least {MIN_WEBHOOK_SECRET_LEN} characters "
                "without surrounding whitespace"
            )
        if not math.isfinite(timeout_s) or timeout_s <= 0.0:
            raise ValueError("timeout_s must be positive")
        self._url = _build_delivery_url(url, parts, relay_url)
        self._secret = secret
        self._timeout_s = timeout_s

    def __repr__(self) -> str:
        """Omit both the webhook URL (which often carries a path token) and the HMAC secret."""
        return f"WebhookNotifier(timeout_s={self._timeout_s})"

    def send(self, alerts: Sequence[Alert], *, now: datetime) -> int:
        """Deliver ``alerts`` once; return ``0`` with no HTTP call when ``alerts`` is empty."""
        if not alerts:
            return 0
        now_utc = now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC)
        timestamp = str(int(now_utc.timestamp()))
        payload = {
            "source": "streamhouse",
            "sent_at": now_utc.isoformat(),
            "alerts": [alert.to_json() for alert in alerts],
        }
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        digest = hmac.new(
            self._secret.encode("utf-8"),
            timestamp.encode("ascii") + b"." + body,
            hashlib.sha256,
        ).hexdigest()
        request = urllib.request.Request(  # noqa: S310 - scheme checked in __init__
            self._url,
            data=body,
            method="POST",
            headers={
                "Content-Type": "application/json; charset=utf-8",
                "X-Streamhouse-Timestamp": timestamp,
                "X-Streamhouse-Signature": f"sha256={digest}",
            },
        )
        try:
            status, _ = send(request, self._timeout_s)
        except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
            cause = getattr(error, "reason", None) or error
            raise WebhookError(
                f"alert webhook delivery failed ({type(cause).__name__})", status=None
            ) from None
        if not 200 <= status < 300:
            raise WebhookError(f"alert webhook answered {status}", status=status)
        return len(alerts)


def _build_delivery_url(url: str, url_parts: Any, relay_url: str | None) -> str:
    """Return ``url`` or rewrite its scheme+authority onto an internal ``relay_url`` origin."""
    if relay_url is None:
        return url
    if not relay_url.isascii():
        raise ValueError("the alert webhook relay URL must be ASCII")
    relay_parts = urlsplit(relay_url)
    if relay_parts.scheme not in ("http", "https") or not relay_parts.hostname:
        raise ValueError("the alert webhook relay URL must use http:// or https://")
    if (
        relay_parts.username is not None
        or relay_parts.password is not None
        or "@" in relay_parts.netloc
    ):
        raise ValueError("the alert webhook relay URL must not carry credentials")
    if relay_parts.path not in ("", "/") or relay_parts.query or relay_parts.fragment:
        raise ValueError("the alert webhook relay URL must be a bare origin without path or query")
    path = url_parts.path or "/"
    suffix = f"{path}?{url_parts.query}" if url_parts.query else path
    return f"{relay_parts.scheme}://{relay_parts.netloc}{suffix}"


def notifier_from_env(
    environ: Mapping[str, str] = os.environ, *, allow_http: bool = False
) -> WebhookNotifier | None:
    """Build :class:`WebhookNotifier` from ``environ``, or return ``None`` when URL is unset."""
    url = environ.get(WEBHOOK_URL_ENV, "").strip()
    if not url:
        return None
    secret = environ.get(WEBHOOK_SECRET_ENV, "")
    if not secret.strip() or secret != secret.strip() or len(secret) < MIN_WEBHOOK_SECRET_LEN:
        raise ValueError(
            f"{WEBHOOK_SECRET_ENV} must be set to at least {MIN_WEBHOOK_SECRET_LEN} characters "
            f"when {WEBHOOK_URL_ENV} is configured"
        )
    relay = environ.get(WEBHOOK_RELAY_ENV, "").strip() or None
    return WebhookNotifier(url, secret, allow_http=allow_http, relay_url=relay)


def _collect_and_evaluate(
    client: ControlClient, environ: Mapping[str, str]
) -> tuple[Observation, list[Alert]]:
    thresholds = AlertThresholds.from_env(environ)
    observation = collect(
        client,
        api_url=environ.get(ALERTS_API_URL_ENV),
        api_metrics_token=environ.get(API_METRICS_TOKEN_ENV),
    )
    return observation, evaluate(observation, thresholds)


def check_platform(client: ControlClient, environ: Mapping[str, str]) -> dict[str, Any]:
    """Return ``/health`` when no alert is active; otherwise raise :class:`AlertsRaised`."""
    observation, alerts = _collect_and_evaluate(client, environ)
    if alerts:
        raise AlertsRaised(alerts)
    return dict(observation.health) if observation.health is not None else {}


def notify(
    client: ControlClient,
    environ: Mapping[str, str],
    *,
    now: datetime,
    notifier: WebhookNotifier | None = None,
) -> list[dict[str, Any]]:
    """Re-evaluate platform alerts, log ``alerts_evaluated``, and send to the webhook if active."""
    active_notifier = notifier_from_env(environ) if notifier is None else notifier
    _, alerts = _collect_and_evaluate(client, environ)
    tags = [alert.tag() for alert in alerts]
    if alerts:
        _log.warning("alerts_evaluated count=%d alerts=%s", len(alerts), tags)
        if active_notifier is not None:
            sent = active_notifier.send(alerts, now=now)
            _log.info("alerts_webhook_sent count=%d", sent)
    else:
        _log.info("alerts_evaluated count=0 alerts=[]")
    return [alert.to_json() for alert in alerts]
