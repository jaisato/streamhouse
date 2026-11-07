"""The control plane: a real HTTP server on an ephemeral port with fake operations and listener.

No JVM: the listener, the query handles and the maintenance operations are fakes, so every test
talks HTTP to the real :class:`~streamhouse.streaming.control.ControlServer` in milliseconds.
"""

from __future__ import annotations

import json
import secrets
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
from streamhouse.streaming import control
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.control import ControlServer, control_plane
from streamhouse.streaming.maintenance import BackfillResult, MaintenanceBusyError, MaintenanceOps

WITHIN = timedelta(seconds=15)


class FakeListener:
    """``last_progress`` from a dict; records the window it is asked about."""

    def __init__(self, progress: dict[str, dict[str, Any] | None]) -> None:
        self.progress = progress
        self.windows: list[timedelta | None] = []

    def last_progress(self, name: str, within: timedelta | None = None) -> dict[str, Any] | None:
        self.windows.append(within)
        return self.progress.get(name)


def progress(*, healthy: bool = True) -> dict[str, Any]:
    return {
        "at": "2026-11-07T10:00:00+00:00",
        "batch_id": 3,
        "input_rows": 7,
        "batch_duration_ms": 120,
        "healthy": healthy,
    }


@dataclass
class FakeOps:
    """The operations, recorded; ``hold`` makes the next one wait until it is set."""

    calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    hold: threading.Event | None = None
    entered: threading.Event = field(default_factory=threading.Event)
    error: Exception | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _running: str | None = None

    @property
    def running(self) -> str | None:
        return self._running

    @property
    def last(self) -> dict[str, Any] | None:
        return {"op": "vacuum", "started_at": "2026-11-07T03:00:00+00:00", "duration_ms": 9}

    def _run(self, op: str, result: Any, **kwargs: Any) -> Any:
        if not self._lock.acquire(blocking=False):
            raise MaintenanceBusyError(cast(str, self._running))
        try:
            self._running = op
            self.calls.append((op, kwargs))
            self.entered.set()
            if self.hold is not None:
                self.hold.wait(10)
            if self.error is not None:
                raise self.error
            return result
        finally:
            self._running = None
            self._lock.release()

    def optimize(self) -> dict[str, Any]:
        return cast(
            dict[str, Any],
            self._run("optimize", {"bronze_events": {"files_added": 1, "files_removed": 9}}),
        )

    def vacuum(self, *, retain_hours: int) -> dict[str, Any]:
        result = {"bronze_events": {"vacuumed": True}}
        return cast(dict[str, Any], self._run("vacuum", result, retain_hours=retain_hours))

    def retention(self) -> dict[str, Any]:
        return cast(dict[str, Any], self._run("retention", {"bronze_events": {"rows_deleted": 4}}))

    def backfill(self, hours: int) -> BackfillResult:
        result = BackfillResult(
            scanned=10, inserted_by_type={"Heartbeat": 2}, quarantined=1, duration_ms=50
        )
        return cast(BackfillResult, self._run("backfill", result, hours=hours))


TOKEN = secrets.token_hex(16)  # runtime-generated: no credential-shaped literal in the repository


@dataclass
class Plane:
    server: ControlServer
    ops: FakeOps
    listener: FakeListener
    handles: dict[str, Any]

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.server.port}"


@pytest.fixture
def ctx(streaming_settings: StreamingSettings, s3_settings: S3Settings) -> StreamingContext:
    return StreamingContext(
        settings=streaming_settings,
        kafka=KafkaSettings(bootstrap_servers="broker:9092", _env_file=None),
        s3=s3_settings,
    )


@pytest.fixture
def plane(ctx: StreamingContext) -> Iterator[Plane]:
    listener = FakeListener({"bronze": progress(), "silver": progress()})
    handles: dict[str, Any] = {
        "bronze": SimpleNamespace(isActive=True),
        "silver": SimpleNamespace(isActive=True),
    }
    ops = FakeOps()
    server = ControlServer(
        ctx,
        MagicMock(name="spark"),
        cast(Any, listener),
        cast(Any, handles),
        cast(Any, ops),
        TOKEN,
        WITHIN,
        host="127.0.0.1",
        port=0,
    )
    server.start()
    yield Plane(server, ops, listener, handles)
    server.stop()


def call(
    plane: Plane,
    method: str,
    path: str,
    *,
    token: str | None = TOKEN,
    scheme: str = "Bearer",
) -> tuple[int, dict[str, Any], Any]:
    """Send one request; return the status, the JSON body and the headers."""
    headers = {} if token is None else {"Authorization": f"{scheme} {token}"}
    request = urllib.request.Request(  # noqa: S310 - http to the local test server
        plane.base + path, method=method, headers=headers
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310 - local http
            return response.status, json.loads(response.read()), response.headers
    except urllib.error.HTTPError as error:
        with error:
            return error.code, json.loads(error.read()), error.headers


# --- authentication --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("token", "scheme"),
    [(None, "Bearer"), ("not-the-token", "Bearer"), (TOKEN, "Basic"), ("", "Bearer")],
)
def test_a_request_without_the_right_bearer_token_is_401_json(
    plane: Plane, token: str | None, scheme: str
) -> None:
    for method, path in (("GET", "/health"), ("POST", "/maintenance/optimize"), ("GET", "/x")):
        status, body, headers = call(plane, method, path, token=token, scheme=scheme)

        assert status == 401
        assert body == {"error": "unauthorized"}
        assert headers["WWW-Authenticate"] == "Bearer"
        assert headers["Content-Type"] == "application/json"
    assert plane.ops.calls == []


def test_the_token_is_compared_in_constant_time(
    plane: Plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    compared: list[tuple[bytes, bytes]] = []
    real = control.hmac.compare_digest

    def spy(a: bytes, b: bytes) -> bool:
        compared.append((a, b))
        return real(a, b)

    monkeypatch.setattr(control.hmac, "compare_digest", spy)

    status, _, _ = call(plane, "GET", "/queries")

    assert status == 200
    assert compared == [(TOKEN.encode(), TOKEN.encode())]


def test_an_empty_token_is_refused(ctx: StreamingContext) -> None:
    with pytest.raises(ValueError, match="token"):
        ControlServer(ctx, MagicMock(), MagicMock(), {}, MagicMock(), "", WITHIN)


# --- routing ---------------------------------------------------------------------------------


def test_an_unknown_path_is_404_json(plane: Plane) -> None:
    status, body, headers = call(plane, "GET", "/nope")

    assert status == 404
    assert body == {"error": "not_found"}
    assert headers["Content-Type"] == "application/json"


@pytest.mark.parametrize(
    ("method", "path", "allowed"),
    [
        ("POST", "/health", "GET"),
        ("DELETE", "/queries", "GET"),
        ("GET", "/maintenance/optimize", "POST"),
        ("PUT", "/backfill", "POST"),
        ("PATCH", "/maintenance/vacuum", "POST"),
    ],
)
def test_a_known_path_with_another_method_is_405_json(
    plane: Plane, method: str, path: str, allowed: str
) -> None:
    status, body, headers = call(plane, method, path)

    assert status == 405
    assert body == {"error": "method_not_allowed", "allowed": [allowed]}
    assert headers["Allow"] == allowed
    assert plane.ops.calls == []


def test_an_unknown_path_with_any_method_is_404(plane: Plane) -> None:
    assert call(plane, "DELETE", "/nope")[0] == 404


# --- health and queries ----------------------------------------------------------------------


def test_health_is_200_with_each_query_and_the_maintenance_state(plane: Plane) -> None:
    status, body, _ = call(plane, "GET", "/health")

    assert status == 200
    assert body == {
        "status": "ok",
        "queries": {
            "bronze": {"healthy": True, "active": True, "last_progress": progress()},
            "silver": {"healthy": True, "active": True, "last_progress": progress()},
        },
        "maintenance": {"running": None, "last": plane.ops.last},
    }
    assert set(plane.listener.windows) == {WITHIN}


def test_health_is_503_when_a_query_made_no_recent_progress(plane: Plane) -> None:
    plane.listener.progress["silver"] = progress(healthy=False)

    status, body, _ = call(plane, "GET", "/health")

    assert status == 503
    assert body["status"] == "unhealthy"
    assert body["queries"]["silver"]["healthy"] is False
    assert body["queries"]["bronze"]["healthy"] is True


def test_health_is_503_when_a_query_stopped_even_with_recent_progress(plane: Plane) -> None:
    plane.handles["bronze"] = SimpleNamespace(isActive=False)

    status, body, _ = call(plane, "GET", "/health")

    assert status == 503
    assert body["queries"]["bronze"] == {
        "healthy": False,
        "active": False,
        "last_progress": progress(),
    }


def test_health_is_503_for_a_query_the_listener_does_not_know(plane: Plane) -> None:
    plane.listener.progress.pop("silver")

    status, body, _ = call(plane, "GET", "/health")

    assert status == 503
    assert body["queries"]["silver"] == {"healthy": False, "active": True, "last_progress": None}


def test_health_is_503_while_no_query_has_started(plane: Plane) -> None:
    plane.handles.clear()

    status, body, _ = call(plane, "GET", "/health")

    assert status == 503
    assert body["queries"] == {}


def test_a_handle_whose_state_cannot_be_read_counts_as_stopped(plane: Plane) -> None:
    class Broken:
        @property
        def isActive(self) -> bool:
            raise RuntimeError("py4j gateway is gone")

    plane.handles["bronze"] = Broken()

    status, body, _ = call(plane, "GET", "/health")

    assert status == 503
    assert body["queries"]["bronze"]["active"] is False


def test_health_shows_the_running_operation(plane: Plane) -> None:
    plane.ops.hold = threading.Event()
    worker = threading.Thread(target=call, args=(plane, "POST", "/maintenance/retention"))
    worker.start()
    try:
        assert plane.ops.entered.wait(5)
        _, body, _ = call(plane, "GET", "/health")
        assert body["maintenance"]["running"] == "retention"
    finally:
        plane.ops.hold.set()
        worker.join(10)


def test_queries_returns_the_last_progress_of_each_query(plane: Plane) -> None:
    plane.listener.progress["silver"] = None

    status, body, _ = call(plane, "GET", "/queries")

    assert status == 200
    assert body == {"queries": {"bronze": progress(), "silver": None}}


# --- operations ------------------------------------------------------------------------------


def test_optimize_runs_the_operation_and_returns_its_counts_and_duration(plane: Plane) -> None:
    status, body, _ = call(plane, "POST", "/maintenance/optimize")

    assert status == 200
    assert body["op"] == "optimize"
    assert body["result"] == {"bronze_events": {"files_added": 1, "files_removed": 9}}
    assert isinstance(body["duration_ms"], int)
    assert plane.ops.calls == [("optimize", {})]


def test_vacuum_keeps_seven_days_unless_told_otherwise(plane: Plane) -> None:
    assert call(plane, "POST", "/maintenance/vacuum")[0] == 200
    assert call(plane, "POST", "/maintenance/vacuum?retain_hours=200")[0] == 200

    assert plane.ops.calls == [("vacuum", {"retain_hours": 168}), ("vacuum", {"retain_hours": 200})]


def test_retention_runs_and_returns_the_rows_deleted(plane: Plane) -> None:
    status, body, _ = call(plane, "POST", "/maintenance/retention")

    assert status == 200
    assert body["result"] == {"bronze_events": {"rows_deleted": 4}}


def test_backfill_takes_the_hours_and_returns_the_result_as_json(plane: Plane) -> None:
    status, body, _ = call(plane, "POST", "/backfill?hours=6")

    assert status == 200
    assert body["op"] == "backfill"
    assert body["result"] == {
        "scanned": 10,
        "inserted_by_type": {"Heartbeat": 2},
        "quarantined": 1,
        "duration_ms": 50,
    }
    assert plane.ops.calls == [("backfill", {"hours": 6})]
    assert call(plane, "POST", "/backfill")[0] == 200
    assert plane.ops.calls[-1] == ("backfill", {"hours": 24})


@pytest.mark.parametrize(
    "path",
    [
        "/backfill?hours=0",
        "/backfill?hours=-1",
        "/backfill?hours=abc",
        "/backfill?hours=",
        "/backfill?hours=1&hours=2",
        "/backfill?hours=721",  # beyond the 30 days Bronze keeps
        "/backfill?days=1",
        "/maintenance/vacuum?retain_hours=0",  # below the 7 days Delta's own check enforces
        "/maintenance/vacuum?retain_hours=167",
        "/maintenance/vacuum?retain_hours=1e3",
        "/maintenance/optimize?table=bronze_events",
        "/maintenance/retention?days=1",
    ],
)
def test_bad_parameters_are_400_and_run_nothing(plane: Plane, path: str) -> None:
    status, body, _ = call(plane, "POST", path)

    assert status == 400
    assert body["error"] == "invalid_parameter"
    assert body["detail"]
    assert plane.ops.calls == []


def test_a_second_operation_while_one_runs_is_409_with_the_running_one(plane: Plane) -> None:
    plane.ops.hold = threading.Event()
    first: list[int] = []
    worker = threading.Thread(
        target=lambda: first.append(call(plane, "POST", "/maintenance/optimize")[0])
    )
    worker.start()
    try:
        assert plane.ops.entered.wait(5)
        status, body, _ = call(plane, "POST", "/backfill?hours=1")
        # health is a read: it never waits for the operation
        assert call(plane, "GET", "/health")[0] == 200
    finally:
        plane.ops.hold.set()
        worker.join(10)

    assert status == 409
    assert body == {"error": "busy", "running": "optimize"}
    assert first == [200]
    assert [op for op, _ in plane.ops.calls] == ["optimize"]


def test_a_failing_operation_is_500_with_its_error_class_only(plane: Plane) -> None:
    plane.ops.error = RuntimeError("s3a://lakehouse/bronze/events is gone\n\tat org.apache...")

    status, body, _ = call(plane, "POST", "/maintenance/retention")

    assert status == 500
    assert body == {
        "error": "operation_failed",
        "detail": "RuntimeError: s3a://lakehouse/bronze/events is gone",
    }


# --- logging ---------------------------------------------------------------------------------


def test_each_request_is_logged_once_without_the_token(plane: Plane) -> None:
    with capture_logs() as logs:
        call(plane, "GET", "/health")
        call(plane, "POST", "/backfill?hours=2")
        call(plane, "GET", "/health", token="wrong")

    lines = [entry for entry in logs if entry["event"] == "control_request"]
    assert [(e["method"], e["path"], e["status"]) for e in lines] == [
        ("GET", "/health", 200),
        ("POST", "/backfill", 200),
        ("GET", "/health", 401),
    ]
    assert all(isinstance(e["duration_ms"], int) for e in lines)
    assert TOKEN not in repr(logs)
    assert "wrong" not in repr(logs)


def test_the_default_access_log_of_the_stdlib_is_silenced(
    plane: Plane, capsys: pytest.CaptureFixture[str]
) -> None:
    call(plane, "GET", "/health")

    captured = capsys.readouterr()
    assert "GET /health" not in captured.err
    assert TOKEN not in captured.err + captured.out


def test_the_server_does_not_announce_the_python_version(plane: Plane) -> None:
    _, _, headers = call(plane, "GET", "/health")

    assert headers["Server"] == "streamhouse-control"


# --- life cycle ------------------------------------------------------------------------------


def test_stop_closes_the_port_and_is_safe_twice_or_before_start(ctx: StreamingContext) -> None:
    server = ControlServer(
        ctx, MagicMock(), MagicMock(), {}, MagicMock(), TOKEN, WITHIN, host="127.0.0.1", port=0
    )
    server.stop()  # never started
    server.start()
    port = server.port
    server.stop()
    server.stop()

    with pytest.raises(urllib.error.URLError):
        urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2)


def test_the_server_binds_every_interface_and_the_configured_port_by_default(
    ctx: StreamingContext,
) -> None:
    server = ControlServer(ctx, MagicMock(), MagicMock(), {}, MagicMock(), TOKEN, WITHIN)

    assert (server.host, server.port) == ("0.0.0.0", ctx.settings.control_port)  # noqa: S104


def test_control_plane_wires_the_real_operations_and_the_token_of_the_settings(
    ctx: StreamingContext,
) -> None:
    token = secrets.token_hex(8)
    settings = ctx.settings.model_copy(update={"control_token": SecretStr(token)})
    ctx = StreamingContext(settings, ctx.kafka, ctx.s3)
    spark, listener, handles = MagicMock(), MagicMock(), {"bronze": MagicMock()}

    server = control_plane(ctx, spark, listener, handles, WITHIN)

    assert isinstance(server.ops, MaintenanceOps)
    assert server.ops.spark is spark
    assert server.listener is listener
    assert server.handles is handles
    assert server._token == token
    assert server.within == WITHIN
    assert server.port == ctx.settings.control_port
    assert token not in repr(server)
