"""The health of the streaming platform as the dashboard shows it, from the control plane.

``platform_health`` is fed a fake client that answers what a test sets (the shapes are those of
``GET /health`` in :mod:`streamhouse.streaming.control`), and once the real client against a port
nobody listens on.
"""

from __future__ import annotations

import secrets
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from streamhouse.dashboard.api_client import ApiUnreachable
from streamhouse.dashboard.health import (
    NOT_CONFIGURED,
    STATUS_PHRASES,
    UNKNOWN_NAME,
    UNREACHABLE,
    ApiOverview,
    HealthSnapshot,
    QueryRow,
    api_overview,
    metrics_token,
    platform_alerts,
    platform_health,
    read_only_client,
)
from streamhouse.orchestration.alerts import API_METRICS_TOKEN_ENV, AlertThresholds
from streamhouse.orchestration.control_client import (
    CONTROL_READ_TOKEN_ENV,
    CONTROL_TOKEN_ENV,
    CONTROL_URL_ENV,
    ControlClient,
    ControlPlaneError,
    ControlResponse,
)
from tests.unit.orchestration.stub_server import Stub

TOKEN = secrets.token_hex(16)  # runtime-generated: no credential-shaped literal in the repository


class FakeClient:
    """``health`` answers ``answer``, or raises it; the timeouts it was given are kept."""

    def __init__(self, answer: ControlResponse | Exception) -> None:
        self.answer = answer
        self.timeouts: list[float | None] = []

    def health(self, *, timeout_s: float | None = None) -> ControlResponse:
        self.timeouts.append(timeout_s)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def _health(client: FakeClient) -> HealthSnapshot:
    return platform_health(cast(ControlClient, client))


def _query(
    *, healthy: bool = True, behind: int | None = None, status: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "healthy": healthy,
        "active": True,
        "last_progress": {
            "at": "2026-11-12T10:00:05.250000+00:00",
            "batch_id": 41,
            "input_rows": 120,
            "batch_duration_ms": 950,
            "max_offsets_behind_latest": behind,
            "healthy": healthy,
        },
        "status": status,
    }


HEALTHY = {
    "status": "ok",
    "queries": {
        "bronze": _query(
            behind=3,
            status={
                "is_trigger_active": False,
                "is_data_available": True,
                "message": "Waiting for next trigger",
            },
        ),
        "silver": _query(),
    },
    "maintenance": {"running": None, "last": {"op": "vacuum", "duration_ms": 9}},
}


def test_a_200_is_ok_with_each_query_in_the_order_the_driver_gives() -> None:
    client = FakeClient(ControlResponse(200, HEALTHY))

    snapshot = _health(client)

    assert snapshot.ok is True
    assert snapshot.error is None
    assert snapshot.maintenance_running is None
    assert snapshot.queries == (
        QueryRow(
            name="bronze",
            healthy=True,
            active=True,
            last_progress_at=datetime(2026, 11, 12, 10, 0, 5, 250000, tzinfo=UTC),
            batch_id=41,
            input_rows=120,
            batch_duration_ms=950,
            max_offsets_behind_latest=3,
            message="Waiting for next trigger",
        ),
        QueryRow(
            name="silver",
            healthy=True,
            active=True,
            last_progress_at=datetime(2026, 11, 12, 10, 0, 5, 250000, tzinfo=UTC),
            batch_id=41,
            input_rows=120,
            batch_duration_ms=950,
            max_offsets_behind_latest=None,
            message=None,
        ),
    )


def test_the_answer_is_awaited_five_seconds_unless_told_otherwise() -> None:
    # The client's own default for a read is half a minute: too long for a page.
    client = FakeClient(ControlResponse(200, HEALTHY))

    _health(client)
    platform_health(cast(ControlClient, client), timeout_s=1.5)

    assert client.timeouts == [5.0, 1.5]


def test_a_503_is_not_ok_but_keeps_the_queries_and_the_running_operation() -> None:
    body = {
        "status": "unhealthy",
        "queries": {
            "bronze": _query(healthy=False),
            # Requested but not started: no handle, no progress.
            "silver": {"healthy": False, "active": False, "last_progress": None, "status": None},
        },
        "maintenance": {"running": "optimize", "last": None},
    }

    snapshot = _health(FakeClient(ControlResponse(503, body)))

    assert snapshot.ok is False
    assert snapshot.error is None
    assert snapshot.maintenance_running == "optimize"
    assert [(q.name, q.healthy, q.active) for q in snapshot.queries] == [
        ("bronze", False, True),
        ("silver", False, False),
    ]
    silver = snapshot.queries[1]
    assert (silver.last_progress_at, silver.batch_id, silver.message) == (None, None, None)


@pytest.mark.parametrize(
    "error",
    [
        # What the real client says when the driver is down: its URL, here with credentials.
        ControlPlaneError(
            f"cannot reach the control plane at http://dashboard:{TOKEN}@streaming:8090 "
            f"(GET /health): [Errno 111] Connection refused {TOKEN}"
        ),
        ControlPlaneError(
            f"the control plane answered 401 to GET /health: unauthorized {TOKEN}",
            status=401,
            body={"error": "unauthorized"},
        ),
    ],
    ids=["unreachable", "refused"],
)
def test_a_control_plane_that_fails_is_not_ok_with_a_fixed_text_and_no_secret(
    error: ControlPlaneError,
) -> None:
    with capture_logs() as logs:
        snapshot = _health(FakeClient(error))

    assert snapshot == HealthSnapshot(
        ok=False, queries=(), maintenance_running=None, error=UNREACHABLE
    )
    assert UNREACHABLE == "No se ha podido consultar el plano de control."
    assert TOKEN not in f"{snapshot!r}{logs!r}"
    assert "streaming:8090" not in repr(logs)
    [warning] = [entry for entry in logs if entry["log_level"] == "warning"]
    assert warning["event"] == "dashboard_control_plane_unreachable"
    assert (warning["method"], warning["error"]) == ("health", "ControlPlaneError")
    assert warning["status"] == error.status


def test_the_real_client_against_a_driver_that_is_down_gives_the_same_text(
    closed_url: str,
) -> None:
    snapshot = platform_health(ControlClient(closed_url, TOKEN))

    assert (snapshot.ok, snapshot.queries, snapshot.error) == (False, (), UNREACHABLE)


def test_a_body_with_unexpected_values_gives_what_it_can_and_never_raises() -> None:
    body = {
        "queries": {
            "bronze": "not an object",
            "silver": {
                "healthy": "yes",
                "active": 1,
                "last_progress": {
                    "at": "yesterday",
                    "batch_id": "41",
                    "input_rows": True,
                    "max_offsets_behind_latest": 2.5,
                },
                "status": {"message": 7},
            },
        },
        "maintenance": "busy",
    }

    snapshot = _health(FakeClient(ControlResponse(200, body)))

    assert snapshot.ok is True
    assert snapshot.maintenance_running is None
    assert snapshot.queries == (
        QueryRow(
            name="silver",
            healthy=False,
            active=False,
            last_progress_at=None,
            batch_id=None,
            input_rows=None,
            batch_duration_ms=None,
            max_offsets_behind_latest=None,
            message=None,
        ),
    )


@pytest.mark.parametrize("body", [{}, {"queries": []}, {"queries": None, "maintenance": None}])
def test_a_body_without_queries_has_none(body: dict[str, Any]) -> None:
    snapshot = _health(FakeClient(ControlResponse(503, body)))

    assert (snapshot.ok, snapshot.queries, snapshot.maintenance_running) == (False, (), None)


# --- what of the status and of the names reaches a page ----------------------------------------

#: A place and an error's text, as Spark puts them after two of its phrases: neither may reach a
#: page, which has no authentication.
PLACE = f"s3a://lakehouse-{secrets.token_hex(6)}/silver/meter_values"
FAILURE = f"java.io.IOException: refused by objectstore:8333 {secrets.token_hex(6)}"


def _with_status(message: object) -> dict[str, Any]:
    return {"queries": {"silver": _query(status={"message": message})}}


@pytest.mark.parametrize(
    ("message", "shown"),
    [
        (f"Getting offsets from DeltaSource[{PLACE}]", "Getting offsets from"),
        (f"Terminated with exception: {FAILURE}", "Terminated with exception"),
        *((phrase, phrase) for phrase in STATUS_PHRASES),
    ],
    ids=["with-a-place", "with-an-error", *STATUS_PHRASES],
)
def test_a_status_is_shown_as_the_known_phrase_it_starts_with(message: str, shown: str) -> None:
    snapshot = _health(FakeClient(ControlResponse(200, _with_status(message))))

    [query] = snapshot.queries
    assert query.message == shown
    assert PLACE not in repr(snapshot)
    assert FAILURE not in repr(snapshot)


def test_the_known_phrases_are_those_of_spark_s_micro_batch_queries() -> None:
    # Spark 4.1's literals (StreamExecution, MicroBatchExecution and the first status it reports):
    # a closed list, so a status that starts otherwise is never shown.
    assert STATUS_PHRASES == (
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


@pytest.mark.parametrize(
    "message",
    [
        f"Reading {PLACE}",
        FAILURE,
        "waiting for next trigger",  # the phrases as Spark writes them, not some other case
        "Stopped at once",
        "StoppedAt",
        f"Getting offsets from{PLACE}",
        "",
        7,
        None,
    ],
    ids=[
        "a-place",
        "an-error",
        "lower-case",
        "a-whole-phrase-that-goes-on",
        "a-longer-word",
        "no-space-before-the-place",
        "empty",
        "not-a-string",
        "none",
    ],
)
def test_a_status_that_starts_with_no_known_phrase_is_not_shown(message: object) -> None:
    snapshot = _health(FakeClient(ControlResponse(200, _with_status(message))))

    [query] = snapshot.queries
    assert query.message is None


@pytest.mark.parametrize(
    ("running", "shown"),
    [
        ("optimize", "optimize"),
        ("retention", "retention"),
        ("optimize **x** [link](http://evil.example)", UNKNOWN_NAME),
        ("vacuum\n# heading", UNKNOWN_NAME),
        ("optimize_1", UNKNOWN_NAME),
        ("x" * 33, UNKNOWN_NAME),
        ("", UNKNOWN_NAME),
        (3, None),
    ],
)
def test_the_running_operation_is_shown_only_as_a_plain_name(running: object, shown: str) -> None:
    # A page writes it into Markdown (st.info), where a link or an emphasis would render.
    body = {"queries": {}, "maintenance": {"running": running}}

    snapshot = _health(FakeClient(ControlResponse(503, body)))

    assert snapshot.maintenance_running == shown


@pytest.mark.parametrize(
    ("name", "shown"),
    [
        ("cp_metrics_1m", "cp_metrics_1m"),
        ("site_power_15m", "site_power_15m"),
        ("silver **x** [link](http://evil.example)", UNKNOWN_NAME),
        ("Silver", UNKNOWN_NAME),
        ("q" * 33, UNKNOWN_NAME),
    ],
)
def test_a_query_is_shown_by_its_name_only_if_it_is_a_plain_one(name: str, shown: str) -> None:
    # The names of the queries that are not healthy go into Markdown too (st.error).
    body = {"queries": {name: _query(healthy=False)}}

    snapshot = _health(FakeClient(ControlResponse(503, body)))

    assert [query.name for query in snapshot.queries] == [shown]
    assert UNKNOWN_NAME == "(nombre no válido)"


# --- the read-only client --------------------------------------------------------------------


def test_the_client_is_built_with_the_read_only_token_and_the_url() -> None:
    client = read_only_client(
        {CONTROL_READ_TOKEN_ENV: TOKEN, CONTROL_URL_ENV: "http://streaming:8090"}
    )

    assert isinstance(client, ControlClient)
    assert client.base_url == "http://streaming:8090"


@pytest.mark.parametrize(
    "environ",
    [{}, {CONTROL_READ_TOKEN_ENV: ""}, {CONTROL_READ_TOKEN_ENV: "  "}, {CONTROL_TOKEN_ENV: TOKEN}],
    ids=["unset", "empty", "blank", "only-the-full-token"],
)
def test_without_the_read_only_token_there_is_no_client_and_nothing_raises(
    environ: dict[str, str],
) -> None:
    with capture_logs() as logs:
        assert read_only_client(environ) is None

    assert NOT_CONFIGURED == "Plano de control sin configurar."
    assert TOKEN not in repr(logs)
    assert [entry["missing"] for entry in logs] == [CONTROL_READ_TOKEN_ENV]


@pytest.mark.parametrize(
    "suffix",
    ["\n", "\r", "\nX-Evil: 1", "é", "€", " "],
    ids=["newline", "carriage-return", "injected-header", "not-ascii", "not-latin-1", "space"],
)
def test_a_read_only_token_that_cannot_go_in_a_header_is_not_configured(suffix: str) -> None:
    # A secret mounted from a file often ends in a newline: http.client would refuse it in the
    # header with an error that quotes it, and a page would show that error.
    environ = {CONTROL_READ_TOKEN_ENV: TOKEN + suffix, CONTROL_URL_ENV: "http://streaming:8090"}

    with capture_logs() as logs:
        assert read_only_client(environ) is None

    assert [entry["invalid"] for entry in logs] == [CONTROL_READ_TOKEN_ENV]
    assert TOKEN not in repr(logs)


@pytest.mark.parametrize(
    "error",
    [
        ValueError(f"Invalid header value b'Bearer {TOKEN}\\n'"),
        UnicodeEncodeError("latin-1", f"Bearer {TOKEN}€", 40, 41, "ordinal not in range(256)"),
    ],
    ids=["invalid-header", "unencodable-header"],
)
def test_platform_health_never_raises_even_on_an_error_that_quotes_the_token(
    error: ValueError,
) -> None:
    # What http.client raises for a header value it refuses; the client is built so it cannot
    # happen, and the page must not fall over, nor show the token, if it ever did.
    with capture_logs() as logs:
        snapshot = _health(FakeClient(error))

    assert snapshot == HealthSnapshot(
        ok=False, queries=(), maintenance_running=None, error=UNREACHABLE
    )
    assert TOKEN not in f"{snapshot!r}{logs!r}"
    assert [(entry["event"], entry["error"]) for entry in logs] == [
        ("dashboard_control_plane_unreachable", type(error).__name__)
    ]


def test_a_url_the_client_refuses_is_not_configured_and_is_not_logged() -> None:
    url = f"streaming:8090/{TOKEN}"  # no scheme: refused, and it would carry the token

    with capture_logs() as logs:
        assert read_only_client({CONTROL_READ_TOKEN_ENV: TOKEN, CONTROL_URL_ENV: url}) is None

    assert [entry["invalid"] for entry in logs] == [CONTROL_URL_ENV]
    assert TOKEN not in repr(logs)


def test_the_client_reads_the_process_environment_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, TOKEN)

    client = read_only_client()

    assert client is not None
    assert TOKEN not in repr(client)


# --- progress age, state, Kafka lag, JVM heap, API overview and alerts -----------------------


def test_platform_health_reads_age_state_kafka_lag_jvm_heap_and_keeps_the_body() -> None:
    body = {
        "status": "ok",
        "queries": {
            "bronze": {
                "healthy": True,
                "active": True,
                "last_progress": {
                    "at": "2026-11-12T10:00:05.250000+00:00",
                    "age_s": 2.5,
                    "batch_id": 41,
                    "input_rows": 120,
                    "batch_duration_ms": 950,
                    "max_offsets_behind_latest": 25,
                    "offsets_behind_by_topic": {
                        "ev.telemetry.meter_values": 20,
                        "ev.sessions.started": 5,
                        "bad **topic** [x](http://evil.example)": 2,
                        "ev.ignored.negative": -1,
                        "ev.ignored.boolean": True,
                    },
                    "state_memory_bytes": None,
                    "state_rows": None,
                    "healthy": True,
                },
                "status": {"message": "Waiting for next trigger"},
            },
            "silver": {
                "healthy": True,
                "active": True,
                "last_progress": {
                    "at": "2026-11-12T10:00:06+00:00",
                    "age_s": 1,
                    "batch_id": 19,
                    "input_rows": 80,
                    "batch_duration_ms": 400,
                    "max_offsets_behind_latest": None,
                    "state_memory_bytes": 10_485_760,
                    "state_rows": 4200,
                    "healthy": True,
                },
                "status": {"message": "Waiting for next trigger"},
            },
        },
        "maintenance": {"running": None, "last_by_op": {}},
        "driver": {
            "jvm_heap_used_bytes": 536_870_912,
            "jvm_heap_max_bytes": 1_073_741_824,
        },
    }

    snapshot = _health(FakeClient(ControlResponse(200, body)))

    assert snapshot.body == body
    bronze, silver = snapshot.queries
    assert (bronze.age_s, bronze.state_memory_bytes, bronze.state_rows) == (2.5, None, None)
    assert (silver.age_s, silver.state_memory_bytes, silver.state_rows) == (1.0, 10_485_760, 4200)
    assert snapshot.kafka_lag == (
        (UNKNOWN_NAME, 2),
        ("ev.sessions.started", 5),
        ("ev.telemetry.meter_values", 20),
    )
    assert snapshot.jvm_heap == (536_870_912, 1_073_741_824)


def test_metrics_token_reads_and_validates_the_env_variable_without_logging_the_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = secrets.token_hex(16)

    with capture_logs() as missing_logs:
        assert metrics_token({}) is None
    assert [entry["missing"] for entry in missing_logs] == [API_METRICS_TOKEN_ENV]

    with capture_logs() as invalid_logs:
        assert metrics_token({API_METRICS_TOKEN_ENV: f"{secret}\n"}) is None
    assert [entry["invalid"] for entry in invalid_logs] == [API_METRICS_TOKEN_ENV]
    assert secret not in repr(invalid_logs)

    monkeypatch.setenv(API_METRICS_TOKEN_ENV, secret)
    found = metrics_token()
    assert found is not None
    assert found.get_secret_value() == secret
    assert secret not in repr(found)


FIXED_API_METRICS = """\
# TYPE streamhouse_api_requests_total counter
streamhouse_api_requests_total{method="GET",route="/me",status="200"} 58
streamhouse_api_requests_total{method="GET",route="/me/sessions",status="200"} 37
streamhouse_api_requests_total{method="GET",route="/me/sessions",status="503"} 5
# TYPE streamhouse_api_request_duration_seconds histogram
streamhouse_api_request_duration_seconds_bucket{le="0.1",route="/me"} 30
streamhouse_api_request_duration_seconds_bucket{le="0.5",route="/me"} 55
streamhouse_api_request_duration_seconds_bucket{le="1.0",route="/me"} 60
streamhouse_api_request_duration_seconds_bucket{le="+Inf",route="/me"} 60
streamhouse_api_request_duration_seconds_bucket{le="0.1",route="/me/sessions"} 20
streamhouse_api_request_duration_seconds_bucket{le="0.5",route="/me/sessions"} 35
streamhouse_api_request_duration_seconds_bucket{le="1.0",route="/me/sessions"} 40
streamhouse_api_request_duration_seconds_bucket{le="+Inf",route="/me/sessions"} 40
# TYPE streamhouse_api_auth_failures_total counter
streamhouse_api_auth_failures_total{reason="missing"} 4
streamhouse_api_auth_failures_total{reason="revoked"} 1
# TYPE streamhouse_api_export_jobs gauge
streamhouse_api_export_jobs{status="pending"} 2
streamhouse_api_export_jobs{status="running"} 1
# TYPE streamhouse_api_export_oldest_pending_age_seconds gauge
streamhouse_api_export_oldest_pending_age_seconds 145.5
# TYPE streamhouse_api_audit_anchor_age_seconds gauge
streamhouse_api_audit_anchor_age_seconds 612.0
# TYPE streamhouse_api_audit_anchor_readable gauge
streamhouse_api_audit_anchor_readable 1
"""


def test_api_overview_computes_requests_5xx_ratio_p95_750ms_401s_exports_and_anchor(
    stub: Stub, closed_url: str
) -> None:
    api_token = secrets.token_hex(16)
    stub.routes = {
        "/ready": (200, {"status": "ok"}),
        "/metrics": (200, FIXED_API_METRICS),
    }

    overview = api_overview(stub.url, SecretStr(api_token))

    assert overview.error is None
    assert overview.ready_status == 200
    assert overview.requests == 100
    assert overview.error_ratio == pytest.approx(0.05)
    assert overview.p95_ms == pytest.approx(750.0)
    assert dict(overview.auth_failures) == {"missing": 4, "revoked": 1}
    assert overview.exports_pending == 2
    assert overview.oldest_pending_s == pytest.approx(145.5)
    assert overview.anchor_age_s == pytest.approx(612.0)
    assert overview.parsed is not None

    # Zero requests and non-finite/negative or non-pending samples are ignored cleanly.
    stub.routes["/metrics"] = (
        200,
        'streamhouse_api_requests_total{status="200"} NaN\n'
        'streamhouse_api_auth_failures_total{reason="missing"} -1\n'
        'streamhouse_api_export_jobs{status="completed"} 7\n'
        "streamhouse_api_audit_anchor_readable 1\n",
    )
    empty = api_overview(stub.url, SecretStr(api_token))
    assert (empty.requests, empty.error_ratio, empty.p95_ms) == (0, None, None)
    assert empty.auth_failures == {}
    assert empty.exports_pending is None

    # API down -> fixed error text and empty fields.
    down = api_overview(closed_url, SecretStr(api_token))
    assert down == ApiOverview(
        requests=0,
        error_ratio=None,
        p95_ms=None,
        auth_failures={},
        exports_pending=None,
        oldest_pending_s=None,
        anchor_age_s=None,
        ready_status=None,
        parsed=None,
        error=ApiUnreachable.MESSAGE,
    )


def test_platform_alerts_evaluates_rules_and_sanitizes_every_label_with_plain(
    stub: Stub,
) -> None:
    thresholds = AlertThresholds()
    # Unconfigured sources produce no alerts.
    assert platform_alerts(None, None, thresholds) == ()

    # Unreachable driver produces driver_unreachable.
    down_health = HealthSnapshot(ok=False, queries=(), maintenance_running=None, error=UNREACHABLE)
    assert [a.rule for a in platform_alerts(down_health, None, thresholds)] == [
        "driver_unreachable"
    ]

    # Malicious names in queries, topics, running maintenance and last_by_op are sanitized.
    marker = secrets.token_hex(6)
    hostile_body = {
        "status": "unhealthy",
        "queries": {
            "bronze": {
                "healthy": True,
                "active": True,
                "last_progress": {
                    "offsets_behind_by_topic": {
                        f"ev.bad **{marker}**": 250_000,
                        "ev.telemetry.meter_values": 150_000,
                    }
                },
            },
            f"silver [{marker}](http://evil.example)": {"healthy": False},
        },
        "maintenance": {
            "running": f"optimize **{marker}**",
            "last_by_op": {
                f"backfill **{marker}**": {
                    "error": f"Py4JJavaError: s3a://lakehouse/{marker} objectstore:8333"
                }
            },
        },
    }
    hostile_health = _health(FakeClient(ControlResponse(503, hostile_body)))
    stub.routes = {"/ready": (503, {"status": "down"}), "/metrics": (200, FIXED_API_METRICS)}
    api = api_overview(stub.url, SecretStr(secrets.token_hex(16)))

    alerts = platform_alerts(hostile_health, api, thresholds)
    assert [(a.rule, dict(a.labels)) for a in alerts] == [
        ("api_not_ready", {}),
        ("query_unhealthy", {"maintenance": UNKNOWN_NAME, "query": UNKNOWN_NAME}),
        ("kafka_lag_high", {"topic": UNKNOWN_NAME}),
        ("kafka_lag_high", {"topic": "ev.telemetry.meter_values"}),
        ("maintenance_failed", {"op": UNKNOWN_NAME}),
    ]
    for alert in alerts:
        assert marker not in alert.summary
        assert marker not in alert.tag()
        assert "s3a" not in alert.summary
        assert "objectstore" not in alert.summary


def test_platform_alerts_show_the_disk_and_backup_rules() -> None:
    body = {
        "status": "ok",
        "queries": {"bronze": _query(healthy=True)},
        "maintenance": {"running": None, "last": None, "last_by_op": {}},
        "host": {
            "disk": {"total_bytes": 1000, "available_bytes": 100, "used_percent": 90.0},
            "backup": {"last_success_age_s": 100_000.0},
        },
    }
    health = HealthSnapshot(
        ok=True, queries=(), maintenance_running=None, error=None, kafka_lag=(), body=body
    )

    alerts = platform_alerts(health, None, AlertThresholds())

    assert [alert.tag() for alert in alerts] == ["disk_high", "backup_stale"]
    # Numbers only: the page is public, and neither the paths nor the errors of the host reach it.
    assert [alert.summary for alert in alerts] == [
        "El disco del servidor está al 90.0 % de uso (umbral: 75 %). "
        "Por encima del 85 % no se hacen copias ni despliegues.",
        "La última copia nocturna completada tiene 27.8 h (umbral: 26.0 h).",
    ]
