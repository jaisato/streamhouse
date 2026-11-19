"""Unit tests for platform alert evaluation, observation collection and signed webhook delivery."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import re
import secrets
import socket
import subprocess
import sys
import time
import traceback
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from streamhouse.observability.exposition import parse
from streamhouse.orchestration.alerts import (
    ALERTS_API_URL_ENV,
    API_METRICS_TOKEN_ENV,
    DISK_BLOCKING_PCT,
    MAX_ANCHOR_AGE_S_ENV,
    MAX_BACKUP_AGE_S_ENV,
    MAX_DISK_USED_PCT_ENV,
    MAX_EXPORT_BUCKET_BYTES_ENV,
    MAX_EXPORT_WAIT_S_ENV,
    MAX_IDLE_S_ENV,
    MAX_OFFSETS_BEHIND_ENV,
    WEBHOOK_SECRET_ENV,
    WEBHOOK_URL_ENV,
    Alert,
    AlertsRaised,
    AlertThresholds,
    Observation,
    WebhookError,
    WebhookNotifier,
    check_platform,
    collect,
    evaluate,
    notifier_from_env,
    notify,
)
from streamhouse.orchestration.control_client import ControlClient
from tests.unit.orchestration.stub_server import TOKEN, Stub, closed_url, stub
from tests.unit.orchestration.webhook_receiver import WebhookReceiver, verify_signature

__all__ = ["closed_url", "stub"]

ROOT = Path(__file__).resolve().parents[3]
SECRET = secrets.token_hex(24)  # 48 hex chars >= 32, generated at runtime
API_TOKEN = secrets.token_hex(16)
NOW = datetime(2026, 11, 14, 18, 30, 0, tzinfo=UTC)

HEALTHY_API_METRICS = """\
# HELP streamhouse_api_export_oldest_pending_age_seconds Age in seconds of oldest pending export.
# TYPE streamhouse_api_export_oldest_pending_age_seconds gauge
streamhouse_api_export_oldest_pending_age_seconds 12
# HELP streamhouse_api_export_worker_up 1 while the export worker is alive.
# TYPE streamhouse_api_export_worker_up gauge
streamhouse_api_export_worker_up 1
# HELP streamhouse_api_audit_anchor_readable 1 when the audit anchor store is readable.
# TYPE streamhouse_api_audit_anchor_readable gauge
streamhouse_api_audit_anchor_readable 1
# HELP streamhouse_api_audit_anchor_age_seconds Seconds since the newest audit anchor was written.
# TYPE streamhouse_api_audit_anchor_age_seconds gauge
streamhouse_api_audit_anchor_age_seconds 600
"""


def _healthy_driver(
    *,
    lag_by_topic: dict[str, int] | None = None,
    last_input_age_s: float | None = 4.2,
    running: str | None = None,
    last_by_op: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "status": "ok",
        "queries": {
            "bronze": {
                "healthy": True,
                "age_s": 2.0,
                "last_input_age_s": last_input_age_s,
                "offsets_behind_by_topic": (
                    {"ev.telemetry.meter_values": 120, "ev.sessions.started": 0}
                    if lag_by_topic is None
                    else lag_by_topic
                ),
            },
            "silver": {"healthy": True, "age_s": 3.0},
        },
        "maintenance": {
            "running": running,
            "last": None,
            "last_by_op": {} if last_by_op is None else last_by_op,
        },
    }


def _healthy_observation(**overrides: Any) -> Observation:
    defaults: dict[str, Any] = {
        "health": _healthy_driver(),
        "health_failed": False,
        "api_ready_status": 200,
        "api_watched": True,
        "api_metrics": parse(HEALTHY_API_METRICS),
        "api_metrics_failed": False,
    }
    defaults.update(overrides)
    return Observation(**defaults)


@pytest.fixture
def receiver() -> Iterator[WebhookReceiver]:
    srv = WebhookReceiver(secret=SECRET).start()
    try:
        yield srv
    finally:
        srv.stop()


# --- Pure rule evaluation ----------------------------------------------------------------------


def test_a_healthy_platform_has_no_alert() -> None:
    assert evaluate(_healthy_observation(), AlertThresholds()) == []
    # Also healthy when bronze has not reported offsets yet, or queries lack bronze / are empty ok.
    no_lag_yet = _healthy_driver()
    no_lag_yet["queries"]["bronze"]["offsets_behind_by_topic"] = None
    assert evaluate(_healthy_observation(health=no_lag_yet), AlertThresholds()) == []
    assert (
        evaluate(
            _healthy_observation(health={"status": "ok", "queries": {"silver": {"healthy": True}}}),
            AlertThresholds(),
        )
        == []
    )
    assert (
        evaluate(_healthy_observation(health={"status": "ok", "queries": {}}), AlertThresholds())
        == []
    )


def test_an_unconfigured_driver_emits_no_driver_alert() -> None:
    obs = _healthy_observation(health=None, health_failed=False)
    assert evaluate(obs, AlertThresholds()) == []


def test_an_unhealthy_query_is_one_critical_alert() -> None:
    body = _healthy_driver()
    body["status"] = "unhealthy"
    body["queries"]["silver"] = {
        "healthy": False,
        "status": {"message": "java.io.IOException: boom"},
    }
    alerts = evaluate(_healthy_observation(health=body), AlertThresholds())

    assert len(alerts) == 1
    alert = alerts[0]
    assert alert.rule == "query_unhealthy"
    assert alert.severity == "critical"
    assert dict(alert.labels) == {"query": "silver"}
    assert alert.tag() == "query_unhealthy{query=silver}"
    assert "IOException" not in alert.summary
    assert "boom" not in alert.summary


def test_an_unhealthy_query_during_maintenance_carries_the_running_operation() -> None:
    body = _healthy_driver(running="optimize")
    body["status"] = "unhealthy"
    body["queries"]["silver"] = {"healthy": False}
    alerts = evaluate(_healthy_observation(health=body), AlertThresholds())

    assert [(a.rule, dict(a.labels)) for a in alerts] == [
        ("query_unhealthy", {"maintenance": "optimize", "query": "silver"})
    ]
    assert "durante optimize" in alerts[0].summary


def test_a_503_without_queries_is_one_alert_without_labels() -> None:
    obs = _healthy_observation(health={"status": "starting", "queries": {}})
    alerts = evaluate(obs, AlertThresholds())

    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("query_unhealthy", "critical", {})
    ]
    assert alerts[0].tag() == "query_unhealthy"

    obs_maint = _healthy_observation(
        health={"status": "unhealthy", "queries": {}, "maintenance": {"running": "compact"}}
    )
    alerts_maint = evaluate(obs_maint, AlertThresholds())
    assert dict(alerts_maint[0].labels) == {"maintenance": "compact"}
    assert "durante compact" in alerts_maint[0].summary


def test_kafka_lag_is_one_alert_per_topic() -> None:
    body = _healthy_driver(
        lag_by_topic={
            "ev.telemetry.meter_values": 150_000,
            "ev.sessions.started": 100_000,
            "ev.sessions.ended": 100_001,
        }
    )
    alerts = evaluate(_healthy_observation(health=body), AlertThresholds())

    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("kafka_lag_high", "warning", {"topic": "ev.sessions.ended"}),
        ("kafka_lag_high", "warning", {"topic": "ev.telemetry.meter_values"}),
    ]
    assert "ev.telemetry.meter_values" in alerts[1].summary
    assert "150000" in alerts[1].summary


def test_ingest_idle_reads_the_monotonic_age_from_the_driver() -> None:
    thresholds = AlertThresholds(max_idle_s=1800)

    idle = _healthy_observation(health=_healthy_driver(last_input_age_s=1900.0))
    alerts = evaluate(idle, thresholds)
    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("ingest_idle", "warning", {})
    ]

    recent = _healthy_observation(health=_healthy_driver(last_input_age_s=1700.0))
    assert evaluate(recent, thresholds) == []

    no_batches_yet = _healthy_observation(health=_healthy_driver(last_input_age_s=None))
    assert evaluate(no_batches_yet, thresholds) == []

    disabled = AlertThresholds(max_idle_s=0)
    assert evaluate(idle, disabled) == []


def test_bronze_lag_and_idle_are_read_from_nested_last_progress_too() -> None:
    body = {
        "status": "ok",
        "queries": {
            "bronze": {
                "healthy": True,
                "active": True,
                "last_progress": {
                    "offsets_behind_by_topic": {"ev.telemetry.meter_values": 150_000},
                    "last_input_age_s": 1950.0,
                },
                "status": {"message": "Waiting for next trigger"},
            }
        },
        "maintenance": {"running": None, "last_by_op": {}},
    }
    alerts = evaluate(_healthy_observation(health=body), AlertThresholds())
    assert [(a.rule, dict(a.labels)) for a in alerts] == [
        ("ingest_idle", {}),
        ("kafka_lag_high", {"topic": "ev.telemetry.meter_values"}),
    ]


def _on_host(host: Any) -> Observation:
    """A healthy platform whose driver reports ``host`` in its ``/health``."""
    body = _healthy_driver()
    body["host"] = host
    return _healthy_observation(health=body)


def _disk(used_percent: Any) -> dict[str, Any]:
    disk = {"total_bytes": 1000, "available_bytes": 100, "used_percent": used_percent}
    return {"disk": disk, "backup": None}


def _backup(age_s: Any) -> dict[str, Any]:
    return {"disk": None, "backup": {"last_success_age_s": age_s}}


def _alerts(observation: Observation, thresholds: AlertThresholds) -> list[tuple[str, str, str]]:
    """Each alert as ``(rule, severity, summary)``; the host rules carry no labels."""
    alerts = evaluate(observation, thresholds)
    assert all(not alert.labels for alert in alerts)
    return [(alert.rule, alert.severity, alert.summary) for alert in alerts]


def test_disk_high_warns_above_its_threshold_and_is_critical_above_the_blocking_level() -> None:
    thresholds = AlertThresholds()
    assert (thresholds.max_disk_used_pct, DISK_BLOCKING_PCT) == (75.0, 85.0)

    assert evaluate(_on_host(_disk(74.9)), thresholds) == []
    assert _alerts(_on_host(_disk(75.1)), thresholds) == [
        ("disk_high", "warning", "El disco del servidor está al 75.1 % de uso (umbral: 75 %).")
    ]
    assert _alerts(_on_host(_disk(85.0)), thresholds) == [
        ("disk_high", "warning", "El disco del servidor está al 85.0 % de uso (umbral: 75 %).")
    ]
    assert _alerts(_on_host(_disk(85.2)), thresholds) == [
        (
            "disk_high",
            "critical",
            "El disco del servidor está al 85.2 % de uso (umbral: 75 %). "
            "Por encima del 85 % no se hacen copias ni despliegues.",
        )
    ]

    assert evaluate(_on_host(_disk(99.0)), AlertThresholds(max_disk_used_pct=0)) == []
    # No `host` (a driver older than the rule) or a disk that cannot be read: nothing to say.
    assert evaluate(_healthy_observation(), thresholds) == []
    assert evaluate(_on_host({"disk": None, "backup": None}), thresholds) == []
    for host in (
        "full",
        {"disk": "90 %"},
        {"disk": {}},
        {"disk": {"used_percent": "90"}},
        {"disk": {"used_percent": True}},
        {"disk": {"used_percent": float("nan")}},
    ):
        assert evaluate(_on_host(host), thresholds) == [], host


def test_disk_high_is_critical_whenever_the_scripts_refuse_even_with_a_higher_threshold() -> None:
    # A warning threshold above the blocking level must not hide that backups and deploys stop.
    lenient = AlertThresholds(max_disk_used_pct=90)

    assert _alerts(_on_host(_disk(87.0)), lenient) == [
        (
            "disk_high",
            "critical",
            "El disco del servidor está al 87.0 % de uso (umbral: 85 %). "
            "Por encima del 85 % no se hacen copias ni despliegues.",
        )
    ]
    assert evaluate(_on_host(_disk(84.0)), lenient) == []
    assert evaluate(_on_host(_disk(99.0)), AlertThresholds(max_disk_used_pct=0)) == []


def test_the_blocking_level_is_the_one_the_deploy_and_backup_scripts_refuse_at() -> None:
    # The deploy and the backup call `disk-check.sh <path> <max % used>` and stop above it, and
    # `status.sh` reports against that same level: the critical summary must quote it.
    scripts = ROOT / "deploy" / "scripts"
    levels = {
        name: set(
            re.findall(
                r'disk-check\.sh"\s+"\$\{?[A-Z_]+\}?"\s+(\d+)', (scripts / name).read_text("utf-8")
            )
        )
        for name in ("deploy.sh", "backup.sh", "status.sh")
    }

    assert levels == {name: {f"{DISK_BLOCKING_PCT:.0f}"} for name in levels}
    assert float(next(iter(levels["deploy.sh"]))) == DISK_BLOCKING_PCT


def test_backup_stale_fires_only_where_backups_are_watched() -> None:
    thresholds = AlertThresholds()
    assert thresholds.max_backup_age_s == 93_600.0  # 26 h: one nightly backup may be late

    # `backup: null` is a driver that watches no backup (the local stack).
    assert evaluate(_on_host({"disk": None, "backup": None}), thresholds) == []
    assert evaluate(_on_host({"disk": None, "backup": "nightly"}), thresholds) == []
    assert evaluate(_on_host(_backup(93_599.0)), thresholds) == []
    stale = "La última copia nocturna completada tiene 26.0 h (umbral: 26.0 h)."
    assert _alerts(_on_host(_backup(93_601.0)), thresholds) == [("backup_stale", "warning", stale)]

    # Watched, but the age cannot be read: as bad as an old backup, with its own summary.
    unreadable = "No se puede leer cuándo se completó la última copia nocturna."
    for backup in (
        _backup(None),
        _backup("yesterday"),
        _backup(True),
        _backup(float("inf")),
        {"disk": None, "backup": {}},
    ):
        expected = [("backup_stale", "warning", unreadable)]
        assert _alerts(_on_host(backup), thresholds) == expected, backup

    disabled = AlertThresholds(max_backup_age_s=0)
    assert evaluate(_on_host(_backup(200_000.0)), disabled) == []
    assert evaluate(_on_host(_backup(None)), disabled) == []


def test_maintenance_failed_emits_one_warning_per_failed_op_without_raw_error_text() -> None:
    body = _healthy_driver(
        last_by_op={
            "optimize": {
                "op": "optimize",
                "started_at": "2026-11-14T02:30:00+00:00",
                "duration_ms": 1200,
                "error": "Py4JJavaError: s3a://lakehouse/silver_meter_values refused",
            },
            "compact": {
                "op": "compact",
                "started_at": "2026-11-14T03:05:00+00:00",
                "duration_ms": 400,
                "result": {},
            },
        }
    )
    alerts = evaluate(_healthy_observation(health=body), AlertThresholds())

    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("maintenance_failed", "warning", {"op": "optimize"})
    ]
    assert "optimize" in alerts[0].summary
    assert "Py4JJavaError" not in alerts[0].summary
    assert "lakehouse" not in alerts[0].summary


def test_an_unreachable_driver_hides_the_other_driver_rules() -> None:
    noisy_body = _healthy_driver(
        lag_by_topic={"ev.telemetry.meter_values": 999_999},
        last_input_age_s=9999.0,
        last_by_op={"optimize": {"op": "optimize", "error": "boom"}},
    )
    noisy_body["queries"]["silver"]["healthy"] = False
    obs = _healthy_observation(health=noisy_body, health_failed=True)

    alerts = evaluate(obs, AlertThresholds())
    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("driver_unreachable", "critical", {})
    ]


def test_api_not_ready() -> None:
    for status in (503, None):
        obs = _healthy_observation(api_ready_status=status)
        alerts = evaluate(obs, AlertThresholds())
        assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
            ("api_not_ready", "critical", {})
        ]


def test_the_api_is_not_watched_without_its_url() -> None:
    obs = _healthy_observation(
        api_watched=False,
        api_ready_status=None,
        api_metrics=None,
        api_metrics_failed=True,
    )
    assert evaluate(obs, AlertThresholds()) == []


def test_export_queue_stalled_by_wait_and_by_worker() -> None:
    parsed = parse(
        """\
streamhouse_api_export_oldest_pending_age_seconds 2400
streamhouse_api_export_worker_up 0
streamhouse_api_audit_anchor_readable 1
streamhouse_api_audit_anchor_age_seconds 60
"""
    )
    alerts = evaluate(_healthy_observation(api_metrics=parsed), AlertThresholds())

    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("export_queue_stalled", "warning", {"cause": "wait"}),
        ("export_queue_stalled", "warning", {"cause": "worker"}),
    ]


def test_sweep_stale() -> None:
    parsed = parse(
        """\
streamhouse_api_export_oldest_pending_age_seconds 0
streamhouse_api_export_worker_up 1
streamhouse_api_audit_anchor_readable 1
streamhouse_api_audit_anchor_age_seconds 7300
"""
    )
    alerts = evaluate(_healthy_observation(api_metrics=parsed), AlertThresholds())

    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("sweep_stale", "warning", {})
    ]


def test_audit_anchor_unreadable() -> None:
    parsed = parse(
        """\
streamhouse_api_export_oldest_pending_age_seconds 0
streamhouse_api_export_worker_up 1
streamhouse_api_audit_anchor_readable 0
"""
    )
    alerts = evaluate(_healthy_observation(api_metrics=parsed), AlertThresholds())

    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("audit_anchor_unreadable", "critical", {})
    ]


def test_metrics_that_cannot_be_read_are_an_alert_only_with_a_token() -> None:
    without_token = _healthy_observation(api_metrics=None, api_metrics_failed=False)
    assert evaluate(without_token, AlertThresholds()) == []

    with_token_failed = _healthy_observation(api_metrics=None, api_metrics_failed=True)
    alerts = evaluate(with_token_failed, AlertThresholds())
    assert [(a.rule, a.severity, dict(a.labels)) for a in alerts] == [
        ("api_metrics_unreadable", "warning", {})
    ]


def test_export_bucket_large_fires_above_its_threshold() -> None:
    from prometheus_client import CollectorRegistry, Gauge, generate_latest

    ten_gib = 10 * 1024**3
    assert AlertThresholds().max_export_bucket_bytes == ten_gib
    assert MAX_EXPORT_BUCKET_BYTES_ENV == "STREAMHOUSE_ALERTS_MAX_EXPORT_BUCKET_BYTES"

    def rendered_metrics(size_bytes: int) -> Any:
        registry = CollectorRegistry()
        gauge = Gauge(
            "streamhouse_api_export_bucket_bytes",
            "Total bytes stored in the exports bucket.",
            registry=registry,
        )
        gauge.set(size_bytes)
        exposition = HEALTHY_API_METRICS + generate_latest(registry).decode("utf-8")
        return parse(exposition)

    at_limit = evaluate(
        _healthy_observation(api_metrics=rendered_metrics(ten_gib)),
        AlertThresholds(),
    )
    assert at_limit == []

    above_limit = evaluate(
        _healthy_observation(api_metrics=rendered_metrics(ten_gib + 1)),
        AlertThresholds(),
    )
    assert [(a.rule, a.severity, dict(a.labels)) for a in above_limit] == [
        ("export_bucket_large", "warning", {})
    ]
    assert "exports" in above_limit[0].summary

    # Setting max_export_bucket_bytes=0 disables the rule; env parsing reads the variable.
    assert (
        evaluate(
            _healthy_observation(api_metrics=rendered_metrics(ten_gib + 1)),
            AlertThresholds.from_env({MAX_EXPORT_BUCKET_BYTES_ENV: "0"}),
        )
        == []
    )
    assert (
        AlertThresholds.from_env({MAX_EXPORT_BUCKET_BYTES_ENV: "2048"}).max_export_bucket_bytes
        == 2048
    )
    with pytest.raises(ValueError, match=MAX_EXPORT_BUCKET_BYTES_ENV):
        AlertThresholds.from_env({MAX_EXPORT_BUCKET_BYTES_ENV: "-1"})


def test_the_order_is_stable() -> None:
    body = _healthy_driver(
        lag_by_topic={"ev.b": 200_000, "ev.a": 200_000},
        last_input_age_s=3600.0,
    )
    body["status"] = "unhealthy"
    body["queries"]["silver"] = {"healthy": False}
    parsed = parse(
        """\
streamhouse_api_export_oldest_pending_age_seconds 3000
streamhouse_api_export_worker_up 0
streamhouse_api_audit_anchor_readable 0
streamhouse_api_audit_anchor_age_seconds 9000
"""
    )
    obs = Observation(
        health=body,
        health_failed=False,
        api_ready_status=503,
        api_watched=True,
        api_metrics=parsed,
        api_metrics_failed=False,
    )
    alerts = evaluate(obs, AlertThresholds())

    assert [(a.severity, a.rule, dict(a.labels)) for a in alerts] == [
        ("critical", "api_not_ready", {}),
        ("critical", "audit_anchor_unreadable", {}),
        ("critical", "query_unhealthy", {"query": "silver"}),
        ("warning", "export_queue_stalled", {"cause": "wait"}),
        ("warning", "export_queue_stalled", {"cause": "worker"}),
        ("warning", "ingest_idle", {}),
        ("warning", "kafka_lag_high", {"topic": "ev.a"}),
        ("warning", "kafka_lag_high", {"topic": "ev.b"}),
        ("warning", "sweep_stale", {}),
    ]


# --- Threshold parsing --------------------------------------------------------------------------


def test_thresholds_from_the_environment() -> None:
    assert MAX_DISK_USED_PCT_ENV == "STREAMHOUSE_ALERTS_MAX_DISK_USED_PCT"
    assert MAX_BACKUP_AGE_S_ENV == "STREAMHOUSE_ALERTS_MAX_BACKUP_AGE_S"
    assert AlertThresholds.from_env({}) == AlertThresholds(
        max_offsets_behind=100_000,
        max_idle_s=1800.0,
        max_export_wait_s=1800.0,
        max_anchor_age_s=7200.0,
        max_disk_used_pct=75.0,
        max_backup_age_s=93_600.0,
    )
    assert AlertThresholds.from_env({MAX_OFFSETS_BEHIND_ENV: "  "}) == AlertThresholds()
    assert AlertThresholds.from_env(
        {
            MAX_OFFSETS_BEHIND_ENV: "5000",
            MAX_IDLE_S_ENV: "0",
            MAX_EXPORT_WAIT_S_ENV: "600.5",
            MAX_ANCHOR_AGE_S_ENV: "3600",
            MAX_DISK_USED_PCT_ENV: "80.5",
            MAX_BACKUP_AGE_S_ENV: "0",
        }
    ) == AlertThresholds(
        max_offsets_behind=5000,
        max_idle_s=0.0,
        max_export_wait_s=600.5,
        max_anchor_age_s=3600.0,
        max_disk_used_pct=80.5,
        max_backup_age_s=0.0,
    )

    for variable, bad in (
        (MAX_OFFSETS_BEHIND_ENV, "x"),
        (MAX_OFFSETS_BEHIND_ENV, "-1"),
        (MAX_IDLE_S_ENV, "x"),
        (MAX_IDLE_S_ENV, "-5"),
        (MAX_EXPORT_WAIT_S_ENV, "nan"),
        (MAX_ANCHOR_AGE_S_ENV, "inf"),
        (MAX_DISK_USED_PCT_ENV, "75 %"),
        (MAX_BACKUP_AGE_S_ENV, "-1"),
    ):
        with pytest.raises(ValueError, match=variable):
            AlertThresholds.from_env({variable: bad})

    with pytest.raises(ValueError, match="max_offsets_behind"):
        AlertThresholds(max_offsets_behind=-1)
    with pytest.raises(ValueError, match="max_offsets_behind"):
        AlertThresholds(max_offsets_behind=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="max_idle_s"):
        AlertThresholds(max_idle_s=float("nan"))
    with pytest.raises(ValueError, match="max_idle_s"):
        AlertThresholds(max_idle_s=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="max_disk_used_pct"):
        AlertThresholds(max_disk_used_pct=-1.0)
    with pytest.raises(ValueError, match="max_backup_age_s"):
        AlertThresholds(max_backup_age_s=float("nan"))


# --- Observation collection ---------------------------------------------------------------------


def test_collect_reads_health_ready_and_metrics(stub: Stub, closed_url: str) -> None:
    control = ControlClient(stub.url, TOKEN)

    # 1. 503 of /health is a valid driver observation; API unwatched when url is None/blank.
    stub.status = 503
    stub.body = {"status": "unhealthy", "queries": {"silver": {"healthy": False}}}
    obs = collect(control, api_url="  ", api_metrics_token=None)
    assert obs.health_failed is False
    assert obs.health == stub.body
    assert obs.api_watched is False
    assert obs.api_ready_status is None
    assert obs.api_metrics is None
    assert obs.api_metrics_failed is False
    assert [r["path"] for r in stub.requests] == ["/health"]

    # 2. With API URL and no metrics token: /ready is read, /metrics is NOT requested.
    stub.requests.clear()
    stub.status = 200
    stub.body = _healthy_driver()
    obs_no_token = collect(control, api_url=stub.url, api_metrics_token="")
    assert obs_no_token.api_watched is True
    assert obs_no_token.api_ready_status == 200
    assert obs_no_token.api_metrics is None
    assert obs_no_token.api_metrics_failed is False
    assert [r["path"] for r in stub.requests] == ["/health", "/ready"]

    # 3. With API URL and token: /metrics carries Bearer token and parses exposition text.
    stub.requests.clear()
    stub.status = 200
    stub.body = _healthy_driver()
    # Use a second stub-like server for the API so /health gets JSON and /metrics gets text.
    api_receiver = WebhookReceiver(
        secret=SECRET,
        status=200,
        response_body=HEALTHY_API_METRICS.encode("utf-8"),
    ).start()
    try:
        api_base = api_receiver.url.rsplit("/", 1)[0]
        obs_ok = collect(control, api_url=api_base, api_metrics_token=API_TOKEN)
        assert obs_ok.api_watched is True
        assert obs_ok.api_ready_status == 200
        assert obs_ok.api_metrics_failed is False
        assert obs_ok.api_metrics is not None
        assert "streamhouse_api_audit_anchor_readable" in obs_ok.api_metrics
        paths = [d.path for d in api_receiver.deliveries]
        assert paths == ["/ready", "/metrics"]
        assert api_receiver.deliveries[1].headers.get("Authorization") == f"Bearer {API_TOKEN}"

        # 4. 401 on /metrics sets api_metrics_failed=True.
        api_receiver.deliveries.clear()
        api_receiver.status = 401
        obs_401 = collect(control, api_url=api_base, api_metrics_token=API_TOKEN)
        assert obs_401.api_ready_status == 401
        assert obs_401.api_metrics is None
        assert obs_401.api_metrics_failed is True

        # 5. Corrupt exposition body on 200 sets api_metrics_failed=True.
        api_receiver.status = 200
        api_receiver.response_body = b"not valid exposition line ==="
        obs_bad = collect(control, api_url=api_base, api_metrics_token=API_TOKEN)
        assert obs_bad.api_metrics is None
        assert obs_bad.api_metrics_failed is True
    finally:
        api_receiver.stop()

    # 6. Closed port for both driver and API records failures cleanly without raising.
    dead_control = ControlClient(closed_url, TOKEN)
    obs_dead = collect(dead_control, api_url=closed_url, api_metrics_token=API_TOKEN, timeout_s=1.0)
    assert obs_dead.health_failed is True
    assert obs_dead.health is None
    assert obs_dead.api_ready_status is None
    assert obs_dead.api_metrics_failed is True

    # 7. Invalid API URL or unsafe metrics token raises ValueError without leaking secrets.
    bad_token = f"{API_TOKEN}\n"
    with pytest.raises(ValueError, match="http://") as url_err:
        collect(control, api_url="ftp://user:secretpass@api:8000", api_metrics_token=None)
    assert "secretpass" not in str(url_err.value)

    with pytest.raises(ValueError, match="ASCII"):
        collect(control, api_url="http://api-\u00f1:8000", api_metrics_token=None)

    with pytest.raises(ValueError, match="printable ASCII") as tok_err:
        collect(control, api_url=stub.url, api_metrics_token=bad_token)
    assert API_TOKEN not in str(tok_err.value)


# --- Signed WebhookNotifier ---------------------------------------------------------------------


def test_the_signature_is_the_hmac_of_timestamp_and_body(receiver: WebhookReceiver) -> None:
    notifier = WebhookNotifier(receiver.url, SECRET, allow_http=True)
    alert = Alert(
        rule="kafka_lag_high",
        severity="warning",
        summary=(
            "El topic ev.telemetry.meter_values acumula 150000 offsets de retraso (umbral: 100000)."
        ),
        labels={"topic": "ev.telemetry.meter_values"},
    )

    sent = notifier.send([alert], now=NOW)

    assert sent == 1
    assert len(receiver.deliveries) == 1
    delivery = receiver.deliveries[0]
    assert delivery.signature_ok is True
    ts = delivery.headers["X-Streamhouse-Timestamp"]
    sig = delivery.headers["X-Streamhouse-Signature"]
    expected = hmac.new(
        SECRET.encode("utf-8"),
        ts.encode("utf-8") + b"." + delivery.body,
        hashlib.sha256,
    ).hexdigest()
    assert sig == f"sha256={expected}"


def test_the_body_has_the_fixed_keys(receiver: WebhookReceiver) -> None:
    notifier = WebhookNotifier(receiver.url, SECRET, allow_http=True)
    alert = Alert(
        rule="driver_unreachable",
        severity="critical",
        summary="El plano de control del driver de streaming no responde.",
        labels={},
    )
    notifier.send([alert], now=datetime(2026, 11, 14, 18, 30, 0))  # naive treated as UTC

    payload = json.loads(receiver.deliveries[0].body.decode("utf-8"))
    assert set(payload) == {"source", "sent_at", "alerts"}
    assert payload["source"] == "streamhouse"
    assert payload["sent_at"] == "2026-11-14T18:30:00+00:00"
    assert payload["alerts"] == [
        {
            "rule": "driver_unreachable",
            "severity": "critical",
            "summary": "El plano de control del driver de streaming no responde.",
            "labels": {},
        }
    ]


def test_a_redirect_is_not_followed(receiver: WebhookReceiver) -> None:
    other = WebhookReceiver(secret=SECRET).start()
    try:
        receiver.status = 302
        receiver.response_headers = {"Location": other.url}
        notifier = WebhookNotifier(receiver.url, SECRET, allow_http=True)
        alert = Alert(rule="api_not_ready", severity="critical", summary="API no lista.")

        with pytest.raises(WebhookError) as exc_info:
            notifier.send([alert], now=NOW)
        assert exc_info.value.status == 302
        assert other.deliveries == []
    finally:
        other.stop()


def test_a_500_is_an_error_with_its_status(receiver: WebhookReceiver) -> None:
    receiver.status = 500
    notifier = WebhookNotifier(receiver.url, SECRET, allow_http=True)
    alert = Alert(rule="api_not_ready", severity="critical", summary="API no lista.")

    with pytest.raises(WebhookError, match="500") as exc_info:
        notifier.send([alert], now=NOW)
    assert exc_info.value.status == 500


def test_http_needs_allow_http() -> None:
    with pytest.raises(ValueError, match="https"):
        WebhookNotifier("http://hooks.example.test/alerts", SECRET)

    with pytest.raises(ValueError, match="https"):
        WebhookNotifier("ftp://hooks.example.test/alerts", SECRET, allow_http=True)

    with pytest.raises(ValueError, match="https"):
        WebhookNotifier("https:///missing-host", SECRET)

    with pytest.raises(ValueError, match="ASCII"):
        WebhookNotifier("https://hooks-\u00f1.example.test/alerts", SECRET)

    with pytest.raises(ValueError, match="timeout_s"):
        WebhookNotifier("https://hooks.example.test/alerts", SECRET, timeout_s=0)


def test_credentials_in_the_url_are_refused() -> None:
    for url in (
        "https://user:pass@hooks.example.test/alerts",
        "https://token@hooks.example.test/alerts",
    ):
        with pytest.raises(ValueError, match="credentials") as exc_info:
            WebhookNotifier(url, SECRET)
        assert "pass" not in str(exc_info.value)
        assert "token" not in str(exc_info.value)
        assert "hooks.example.test" not in str(exc_info.value)


def test_a_short_secret_is_refused() -> None:
    short = "x" * 31
    with pytest.raises(ValueError, match="32") as exc_info:
        WebhookNotifier("https://hooks.example.test/alerts", short)
    assert short not in str(exc_info.value)

    padded = f" {SECRET} "
    with pytest.raises(ValueError, match="32") as pad_err:
        WebhookNotifier("https://hooks.example.test/alerts", padded)
    assert SECRET not in str(pad_err.value)


def test_neither_the_url_nor_the_secret_reach_a_log_or_an_error(
    receiver: WebhookReceiver, closed_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    secret_url = f"{receiver.url}?hook_token=supersecretpath"
    notifier = WebhookNotifier(secret_url, SECRET, allow_http=True)

    assert "supersecretpath" not in repr(notifier)
    assert receiver.url not in repr(notifier)
    assert SECRET not in repr(notifier)

    receiver.status = 502
    alert = Alert(rule="driver_unreachable", severity="critical", summary="Caído.")
    with pytest.raises(WebhookError) as http_err:
        notifier.send([alert], now=NOW)
    assert "supersecretpath" not in str(http_err.value)
    assert receiver.url not in str(http_err.value)
    assert SECRET not in str(http_err.value)
    assert http_err.value.__cause__ is None
    assert http_err.value.__context__ is None

    dead_url = f"{closed_url}/hook/secret-path-id"
    dead_notifier = WebhookNotifier(dead_url, SECRET, timeout_s=1.0, allow_http=True)
    with pytest.raises(WebhookError) as net_err:
        dead_notifier.send([alert], now=NOW)
    assert net_err.value.status is None
    assert "secret-path-id" not in str(net_err.value)
    assert closed_url not in str(net_err.value)
    assert SECRET not in str(net_err.value)
    assert net_err.value.__cause__ is None
    assert net_err.value.__suppress_context__ is True
    formatted = "".join(traceback.format_exception(net_err.value))
    assert "secret-path-id" not in formatted
    assert closed_url not in formatted
    assert SECRET not in formatted

    # Exercise notify() both without a webhook and with a live delivery.
    dead_control = ControlClient(closed_url, TOKEN)
    assert notify(dead_control, {}, now=NOW, notifier=None)[0]["rule"] == "driver_unreachable"
    receiver.status = 204
    ok_notifier = WebhookNotifier(secret_url, SECRET, allow_http=True)
    notify(dead_control, {}, now=NOW, notifier=ok_notifier)

    logged = "\n".join(caplog.messages)
    assert "alerts_evaluated" in logged
    assert "supersecretpath" not in logged
    assert receiver.url not in logged
    assert SECRET not in logged


def test_no_alert_no_request(receiver: WebhookReceiver) -> None:
    notifier = WebhookNotifier(receiver.url, SECRET, allow_http=True)

    assert notifier.send([], now=NOW) == 0
    assert receiver.deliveries == []


def test_notifier_from_env() -> None:
    assert notifier_from_env({}) is None
    assert notifier_from_env({WEBHOOK_URL_ENV: "   "}) is None

    with pytest.raises(ValueError, match=WEBHOOK_SECRET_ENV):
        notifier_from_env({WEBHOOK_URL_ENV: "https://hooks.example.test/alerts"})

    with pytest.raises(ValueError, match=WEBHOOK_SECRET_ENV):
        notifier_from_env(
            {WEBHOOK_URL_ENV: "https://hooks.example.test/alerts", WEBHOOK_SECRET_ENV: "short"}
        )

    built = notifier_from_env(
        {
            WEBHOOK_URL_ENV: "https://hooks.example.test/alerts",
            WEBHOOK_SECRET_ENV: SECRET,
        }
    )
    assert isinstance(built, WebhookNotifier)

    relayed = notifier_from_env(
        {
            WEBHOOK_URL_ENV: "https://hooks.example.test/v1/streamhouse?team=ops",
            WEBHOOK_SECRET_ENV: SECRET,
            "STREAMHOUSE_ALERTS_WEBHOOK_RELAY": "http://caddy:8099",
        }
    )
    assert isinstance(relayed, WebhookNotifier)
    assert "hooks.example.test" not in repr(relayed)
    assert "caddy" not in repr(relayed)


def test_webhook_notifier_routes_through_internal_relay_preserving_path_and_query(
    receiver: WebhookReceiver,
) -> None:
    from urllib.parse import urlsplit

    relay_origin = f"http://{urlsplit(receiver.url).netloc}"
    notifier = WebhookNotifier(
        "https://hooks.example.test/v1/notify?channel=ops",
        SECRET,
        relay_url=relay_origin,
    )
    sample = Alert(rule="api_not_ready", severity="critical", summary="La API no responde.")

    assert notifier.send([sample], now=NOW) == 1
    assert len(receiver.deliveries) == 1
    assert receiver.deliveries[0].path == "/v1/notify?channel=ops"

    root_notifier = WebhookNotifier(
        "https://hooks.example.test",
        SECRET,
        relay_url=relay_origin + "/",
    )
    assert root_notifier.send([sample], now=NOW) == 1
    assert receiver.deliveries[1].path == "/"

    for bad_relay in (
        "http://caddy-\u00f1:8099",
        "ftp://caddy:8099",
        "http:///missing-host",
        "http://user:pw@caddy:8099",
        "http://caddy:8099/extra",
        "http://caddy:8099?q=1",
        "http://caddy:8099#frag",
    ):
        with pytest.raises(ValueError, match="relay"):
            WebhookNotifier(
                "https://hooks.example.test/alerts",
                SECRET,
                relay_url=bad_relay,
            )


# --- Task entry points: check_platform & notify -------------------------------------------------


def test_check_platform_and_notify(
    stub: Stub, receiver: WebhookReceiver, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    control = ControlClient(stub.url, TOKEN)

    # Healthy platform: returns /health body; notify logs count=0 and sends nothing.
    stub.status = 200
    stub.body = _healthy_driver()
    assert check_platform(control, {}) == stub.body
    out_ok = notify(
        control,
        {},
        now=NOW,
        notifier=WebhookNotifier(receiver.url, SECRET, allow_http=True),
    )
    assert out_ok == []
    assert receiver.deliveries == []

    # Unhealthy platform: check_platform raises AlertsRaised with rule{k=v} and nothing else.
    stub.status = 503
    stub.body = _healthy_driver(lag_by_topic={"ev.telemetry.meter_values": 200_000})
    stub.body["status"] = "unhealthy"
    stub.body["queries"]["silver"] = {
        "healthy": False,
        "status": {"message": "org.apache.spark.SparkException: secret_host"},
    }
    with pytest.raises(AlertsRaised) as raised:
        check_platform(control, {ALERTS_API_URL_ENV: "", API_METRICS_TOKEN_ENV: ""})
    text = str(raised.value)
    assert "query_unhealthy{query=silver}" in text
    assert "kafka_lag_high{topic=ev.telemetry.meter_values}" in text
    assert "SparkException" not in text
    assert "secret_host" not in text

    # notify() evaluates, logs alerts_evaluated with tags, and posts to the webhook.
    out_alerts = notify(
        control,
        {},
        now=NOW,
        notifier=WebhookNotifier(receiver.url, SECRET, allow_http=True),
    )
    assert [item["rule"] for item in out_alerts] == ["query_unhealthy", "kafka_lag_high"]
    assert len(receiver.deliveries) == 1
    assert receiver.deliveries[0].signature_ok is True
    assert receiver.deliveries[0].rules == ["query_unhealthy", "kafka_lag_high"]
    assert any("alerts_evaluated" in record.getMessage() for record in caplog.records)


# --- Standalone webhook_receiver.py CLI ---------------------------------------------------------


def test_webhook_receiver_cli_prints_signature_verdict_and_rules(tmp_path: Path) -> None:
    assert verify_signature("", "1", "sha256=abc", b"{}") is False
    assert verify_signature(SECRET, None, "sha256=abc", b"{}") is False
    assert verify_signature(SECRET, "1", "md5=abc", b"{}") is False

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    secret_file = tmp_path / "webhook.secret"
    secret_file.write_text(SECRET + "\n", encoding="utf-8")
    script = Path(__file__).resolve().parent / "webhook_receiver.py"

    proc = subprocess.Popen(
        [
            sys.executable,
            str(script),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--secret-file",
            str(secret_file),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        url = f"http://127.0.0.1:{port}/alerts"
        notifier = WebhookNotifier(url, SECRET, timeout_s=2.0, allow_http=True)
        alert = Alert(rule="driver_unreachable", severity="critical", summary="Caído.")
        deadline = time.monotonic() + 5.0
        while True:
            try:
                notifier.send([alert], now=NOW)
                break
            except WebhookError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)

        assert proc.stdout is not None
        line = proc.stdout.readline().strip()
        assert json.loads(line) == {"signature_ok": True, "rules": ["driver_unreachable"]}
    finally:
        proc.terminate()
        proc.wait(timeout=5)
