"""The control plane: a real HTTP server on an ephemeral port with fake operations and listener.

No JVM: the listener, the query handles and the maintenance operations are fakes, so every test
talks HTTP to the real :class:`~streamhouse.streaming.control.ControlServer` in milliseconds.
"""

from __future__ import annotations

import json
import os
import secrets
import socket
import threading
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
from streamhouse.error_text import MAX_OPERATOR_ERROR_TEXT
from streamhouse.observability.exposition import CONTENT_TYPE, parse
from streamhouse.streaming import control
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.control import ControlServer, control_plane
from streamhouse.streaming.host import BACKUP_MARKER, DiskUsage
from streamhouse.streaming.maintenance import BackfillResult, MaintenanceBusyError, MaintenanceOps
from streamhouse.streaming.metrics import JvmMemory

WITHIN = timedelta(seconds=15)


class FakeListener:
    """``last_progress`` from a dict; records the window it is asked about."""

    def __init__(self, progress: dict[str, dict[str, Any] | None]) -> None:
        self.progress = progress
        self.windows: list[timedelta | None] = []
        self.heartbeats_withheld = 0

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

    @property
    def last_by_op(self) -> dict[str, dict[str, Any]]:
        failed = {"op": "backfill", "started_at": "2026-11-07T02:10:00+00:00", "error": "OSError"}
        return {"backfill": failed | {"duration_ms": 4}, "vacuum": cast(dict[str, Any], self.last)}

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

    def compact(self) -> dict[str, Any]:
        counts = {"files_added": 1, "files_removed": 12, "files_considered": 13}
        return cast(dict[str, Any], self._run("compact", {"silver_meter_values": counts}))

    def vacuum(self, *, retain_hours: int) -> dict[str, Any]:
        result = {"bronze_events": {"vacuumed": True}}
        return cast(dict[str, Any], self._run("vacuum", result, retain_hours=retain_hours))

    def retention(self) -> dict[str, Any]:
        return cast(dict[str, Any], self._run("retention", {"bronze_events": {"rows_deleted": 4}}))

    def backfill(self, hours: int) -> BackfillResult:
        result = BackfillResult(
            scanned=10,
            inserted_by_type={"Heartbeat": 2},
            quarantined=1,
            duration_ms=50,
            silver_watermark_ms=1_700_000_000_000,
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


def call_text(
    plane: Plane,
    method: str,
    path: str,
    *,
    token: str | None = TOKEN,
    scheme: str = "Bearer",
) -> tuple[int, str, Any]:
    """Send one request; return the status, the UTF-8 text body and the headers."""
    headers = {} if token is None else {"Authorization": f"{scheme} {token}"}
    request = urllib.request.Request(  # noqa: S310 - http to the local test server
        plane.base + path, method=method, headers=headers
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310 - local http
            return response.status, response.read().decode("utf-8"), response.headers
    except urllib.error.HTTPError as error:
        with error:
            return error.code, error.read().decode("utf-8"), error.headers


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
        ControlServer(ctx, MagicMock(), {}, MagicMock(), "", WITHIN)


# --- the read-only token ---------------------------------------------------------------------

READ_TOKEN = secrets.token_hex(16)  # runtime-generated, as TOKEN
#: Every route of an operation, and one of them asked with GET: none is open to the read token.
OPERATION_REQUESTS = [
    ("POST", "/maintenance/optimize"),
    ("POST", "/maintenance/compact"),
    ("POST", "/maintenance/vacuum"),
    ("POST", "/maintenance/retention"),
    ("POST", "/backfill"),
    ("POST", "/backfill?hours=0"),  # refused before its parameter is even looked at
    ("GET", "/maintenance/optimize"),
]


@pytest.fixture
def read_plane(ctx: StreamingContext) -> Iterator[Plane]:
    """The plane with a read-only token besides the full one."""
    listener = FakeListener({"bronze": progress(), "silver": progress()})
    handles: dict[str, Any] = {
        "bronze": SimpleNamespace(isActive=True),
        "silver": SimpleNamespace(isActive=True),
    }
    ops = FakeOps()
    server = ControlServer(
        ctx,
        cast(Any, listener),
        cast(Any, handles),
        cast(Any, ops),
        TOKEN,
        WITHIN,
        read_token=READ_TOKEN,
        host="127.0.0.1",
        port=0,
    )
    server.start()
    yield Plane(server, ops, listener, handles)
    server.stop()


@pytest.mark.parametrize("path", ["/health", "/queries"])
def test_the_read_only_token_reads_what_the_full_one_reads(read_plane: Plane, path: str) -> None:
    status, body, _ = call(read_plane, "GET", path, token=READ_TOKEN)

    assert status == 200
    assert (status, body) == call(read_plane, "GET", path)[:2]


@pytest.mark.parametrize(("method", "path"), OPERATION_REQUESTS)
def test_the_read_only_token_cannot_run_an_operation_403_json(
    read_plane: Plane, method: str, path: str
) -> None:
    status, body, headers = call(read_plane, method, path, token=READ_TOKEN)

    assert status == 403
    assert body["error"] == "forbidden"
    assert headers["Content-Type"] == "application/json"
    assert "WWW-Authenticate" not in headers
    assert read_plane.ops.calls == []


def test_the_full_token_still_runs_the_operations_beside_a_read_only_one(
    read_plane: Plane,
) -> None:
    status, body, _ = call(read_plane, "POST", "/maintenance/optimize")

    assert status == 200
    assert body["op"] == "optimize"
    assert read_plane.ops.calls == [("optimize", {})]


@pytest.mark.parametrize(
    ("token", "scheme"),
    [(None, "Bearer"), ("not-the-token", "Bearer"), (READ_TOKEN, "Basic"), ("", "Bearer")],
)
def test_beside_a_read_only_token_any_other_credential_is_still_401(
    read_plane: Plane, token: str | None, scheme: str
) -> None:
    for method, path in (("GET", "/health"), ("POST", "/maintenance/optimize")):
        status, body, headers = call(read_plane, method, path, token=token, scheme=scheme)

        assert (status, body) == (401, {"error": "unauthorized"})
        assert headers["WWW-Authenticate"] == "Bearer"
    assert read_plane.ops.calls == []


@pytest.mark.parametrize("token", [TOKEN, READ_TOKEN, "not-the-token"])
def test_both_tokens_are_compared_in_constant_time_on_every_request(
    read_plane: Plane, monkeypatch: pytest.MonkeyPatch, token: str
) -> None:
    compared: list[tuple[bytes, bytes]] = []
    real = control.hmac.compare_digest

    def spy(a: bytes, b: bytes) -> bool:
        compared.append((a, b))
        return real(a, b)

    monkeypatch.setattr(control.hmac, "compare_digest", spy)

    call(read_plane, "GET", "/queries", token=token)

    # The second comparison runs whatever the first one gave: neither token is learnt from timing.
    assert compared == [(token.encode(), TOKEN.encode()), (token.encode(), READ_TOKEN.encode())]


def test_a_refused_operation_is_logged_as_403_without_either_token(read_plane: Plane) -> None:
    with capture_logs() as logs:
        call(read_plane, "POST", "/backfill?hours=2", token=READ_TOKEN)

    lines = [entry for entry in logs if entry["event"] == "control_request"]
    assert [(e["method"], e["path"], e["status"]) for e in lines] == [("POST", "/backfill", 403)]
    assert TOKEN not in repr(logs)
    assert READ_TOKEN not in repr(logs)


@pytest.mark.parametrize("read_token", ["", "   "])
def test_an_empty_read_only_token_is_refused(ctx: StreamingContext, read_token: str) -> None:
    with pytest.raises(ValueError, match="read-only token"):
        ControlServer(ctx, MagicMock(), {}, MagicMock(), TOKEN, WITHIN, read_token=read_token)


def test_a_read_only_token_equal_to_the_full_one_is_refused(ctx: StreamingContext) -> None:
    with pytest.raises(ValueError, match="read-only token") as excinfo:
        ControlServer(ctx, MagicMock(), {}, MagicMock(), TOKEN, WITHIN, read_token=TOKEN)

    assert TOKEN not in str(excinfo.value)


METHODS = ("GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS")
READ_ROUTES = ("/health", "/queries", "/metrics")
OPERATION_ROUTES = (
    "/maintenance/optimize",
    "/maintenance/compact",
    "/maintenance/vacuum",
    "/maintenance/retention",
    "/backfill",
)


def _status(plane: Plane, method: str, path: str, token: str) -> int:
    """The status alone: a HEAD answer has no body to parse."""
    request = urllib.request.Request(  # noqa: S310 - http to the local test server
        plane.base + path, method=method, headers={"Authorization": f"Bearer {token}"}
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310 - local http
            return int(response.status)
    except urllib.error.HTTPError as error:
        with error:
            return error.code


@pytest.mark.parametrize("method", METHODS)
@pytest.mark.parametrize("path", [*READ_ROUTES, *OPERATION_ROUTES, "/nope"])
def test_with_the_read_only_token_each_method_on_each_route_reads_or_is_refused(
    read_plane: Plane, method: str, path: str
) -> None:
    # A read route: GET answers and any other method is a 405, as with the full token. A route of
    # an operation: 403 with any method. An unknown one: 404. Nothing ever runs.
    if path in READ_ROUTES:
        expected = 200 if method == "GET" else 405
    elif path in OPERATION_ROUTES:
        expected = 403
    else:
        expected = 404

    assert _status(read_plane, method, path, READ_TOKEN) == expected
    assert read_plane.ops.calls == []


def test_the_routes_of_the_server_are_exactly_those_the_read_only_token_is_tried_on(
    plane: Plane,
) -> None:
    # The read-only token is let through on any GET route: one added to the server without being
    # added here would be open to it, and no test above would try it.
    routes = {path: route.method for path, route in plane.server._routes.items()}

    assert routes == {
        **dict.fromkeys(READ_ROUTES, "GET"),
        **dict.fromkeys(OPERATION_ROUTES, "POST"),
    }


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
        ("GET", "/maintenance/compact", "POST"),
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
            "bronze": {
                "healthy": True,
                "active": True,
                "last_progress": progress(),
                "status": None,
            },
            "silver": {
                "healthy": True,
                "active": True,
                "last_progress": progress(),
                "status": None,
            },
        },
        "maintenance": {
            "running": None,
            "last": plane.ops.last,
            "last_by_op": plane.ops.last_by_op,
        },
        "driver": {
            "jvm_heap_used_bytes": None,
            "jvm_heap_max_bytes": None,
        },
        "host": {"disk": None, "backup": None},
    }
    assert set(plane.listener.windows) == {WITHIN}


def test_health_reports_the_host_disk_and_the_backup_age(ctx: StreamingContext) -> None:
    def served(
        disk: Callable[[], DiskUsage | None], backup_age_s: Callable[[], float | None]
    ) -> dict[str, Any]:
        listener = FakeListener({"bronze": progress()})
        handles: dict[str, Any] = {"bronze": SimpleNamespace(isActive=True)}
        server = ControlServer(
            ctx,
            cast(Any, listener),
            cast(Any, handles),
            cast(Any, FakeOps()),
            TOKEN,
            WITHIN,
            disk=disk,
            backup_age_s=backup_age_s,
            host="127.0.0.1",
            port=0,
        )
        server.start()
        try:
            status, health, _ = call(Plane(server, FakeOps(), listener, handles), "GET", "/health")
        finally:
            server.stop()
        assert status == 200  # what the host shows never changes the health of the queries
        return cast(dict[str, Any], health["host"])

    def broken_disk() -> DiskUsage | None:
        raise OSError("statvfs failed")

    def broken_backup() -> float | None:
        raise PermissionError("denied")

    assert served(lambda: DiskUsage(1000, 250, 75.0), lambda: 120.0) == {
        "disk": {"total_bytes": 1000, "available_bytes": 250, "used_percent": 75.0},
        "backup": {"last_success_age_s": 120.0},
    }
    # A source that raises is unknown, like the heap of a JVM that does not answer; a watched
    # backup stays an object, so its rule can say that the age cannot be read.
    assert served(broken_disk, broken_backup) == {
        "disk": None,
        "backup": {"last_success_age_s": None},
    }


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
        "status": None,
    }


def test_health_is_503_for_a_query_the_listener_does_not_know(plane: Plane) -> None:
    plane.listener.progress.pop("silver")

    status, body, _ = call(plane, "GET", "/health")

    assert status == 503
    assert body["queries"]["silver"] == {
        "healthy": False,
        "active": True,
        "last_progress": None,
        "status": None,
    }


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
    assert body == {"queries": {"bronze": {**progress(), "status": None}, "silver": None}}


def spark_status(*, trigger: bool, data: bool, message: str) -> dict[str, Any]:
    """What ``StreamingQuery.status`` returns: Spark's camelCase keys."""
    return {"message": message, "isDataAvailable": data, "isTriggerActive": trigger}


def test_queries_and_health_show_the_status_of_each_query_read_at_request_time(
    plane: Plane,
) -> None:
    plane.handles["bronze"] = SimpleNamespace(
        isActive=True, status=spark_status(trigger=True, data=True, message="Processing new data")
    )
    plane.handles["silver"] = SimpleNamespace(
        isActive=True,
        status=spark_status(trigger=False, data=False, message="Waiting for data to arrive"),
    )

    _, body, _ = call(plane, "GET", "/queries")

    assert body["queries"]["bronze"] == {
        **progress(),
        "status": {
            "is_trigger_active": True,
            "is_data_available": True,
            "message": "Processing new data",
        },
    }
    assert body["queries"]["silver"]["status"] == {
        "is_trigger_active": False,
        "is_data_available": False,
        "message": "Waiting for data to arrive",
    }
    assert body["queries"]["silver"]["batch_id"] == 3  # the existing fields stay

    plane.handles["bronze"].status = spark_status(
        trigger=False, data=False, message="Waiting for data to arrive"
    )
    _, health, _ = call(plane, "GET", "/health")
    assert health["queries"]["bronze"]["status"]["is_trigger_active"] is False  # read anew


def test_a_status_that_cannot_be_read_is_null(plane: Plane) -> None:
    class Gone:
        isActive = True

        @property
        def status(self) -> dict[str, Any]:
            raise RuntimeError("py4j gateway is gone")

    plane.handles["bronze"] = Gone()
    plane.handles["silver"] = SimpleNamespace(isActive=True, status={"message": "no flags"})

    _, body, _ = call(plane, "GET", "/queries")

    assert body["queries"]["bronze"]["status"] is None
    assert body["queries"]["silver"]["status"] is None


# --- operations ------------------------------------------------------------------------------


def test_optimize_runs_the_operation_and_returns_its_counts_and_duration(plane: Plane) -> None:
    status, body, _ = call(plane, "POST", "/maintenance/optimize")

    assert status == 200
    assert body["op"] == "optimize"
    assert body["result"] == {"bronze_events": {"files_added": 1, "files_removed": 9}}
    assert body["tables_skipped"] == 0
    assert isinstance(body["duration_ms"], int)
    assert plane.ops.calls == [("optimize", {})]


def test_compact_runs_the_operation_and_returns_its_counts_and_duration(plane: Plane) -> None:
    status, body, _ = call(plane, "POST", "/maintenance/compact")

    assert status == 200
    assert body["op"] == "compact"
    assert body["result"] == {
        "silver_meter_values": {"files_added": 1, "files_removed": 12, "files_considered": 13}
    }
    assert isinstance(body["duration_ms"], int)
    assert plane.ops.calls == [("compact", {})]


def test_an_operation_on_tables_answers_how_many_it_skipped(
    plane: Plane, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = {
        "bronze_events": {"skipped": "missing", "duration_ms": 0},
        "silver_heartbeats": {"vacuumed": True, "duration_ms": 3},
    }
    monkeypatch.setattr(plane.ops, "vacuum", lambda *, retain_hours: result)

    status, body, _ = call(plane, "POST", "/maintenance/vacuum")

    assert (status, body["result"], body["tables_skipped"]) == (200, result, 1)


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
        "skipped_by_txn": {},
        "note": None,
        "silver_watermark_ms": 1_700_000_000_000,
    }
    assert "tables_skipped" not in body  # a backfill works on no table of its own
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
        "/maintenance/compact?hours=1",
        "/maintenance/retention?days=1",
    ],
)
def test_bad_parameters_are_400_and_run_nothing(plane: Plane, path: str) -> None:
    status, body, _ = call(plane, "POST", path)

    assert status == 400
    assert body["error"] == "invalid_parameter"
    assert body["detail"]
    assert plane.ops.calls == []


@pytest.mark.parametrize(
    ("running", "second"),
    [
        ("optimize", "/backfill?hours=1"),
        ("optimize", "/maintenance/compact"),
        ("compact", "/maintenance/optimize"),
    ],
)
def test_a_second_operation_while_one_runs_is_409_with_the_running_one(
    plane: Plane, running: str, second: str
) -> None:
    plane.ops.hold = threading.Event()
    first: list[int] = []
    worker = threading.Thread(
        target=lambda: first.append(call(plane, "POST", f"/maintenance/{running}")[0]),
        daemon=True,
    )
    worker.start()
    try:
        assert plane.ops.entered.wait(5)
        status, body, _ = call(plane, "POST", second)
        # health is a read: it never waits for the operation
        assert call(plane, "GET", "/health")[0] == 200
    finally:
        plane.ops.hold.set()
        worker.join(10)

    assert not worker.is_alive()
    assert status == 409
    assert body == {"error": "busy", "running": running}
    assert first == [200]
    assert [op for op, _ in plane.ops.calls] == [running]


def test_a_failing_operation_is_500_with_its_error_class_only(plane: Plane) -> None:
    plane.ops.error = RuntimeError("s3a://lakehouse/bronze/events is gone\n\tat org.apache...")

    status, body, _ = call(plane, "POST", "/maintenance/retention")

    assert status == 500
    assert body == {
        "error": "operation_failed",
        "detail": "RuntimeError: s3a://lakehouse/bronze/events is gone",
    }


def test_the_detail_of_a_failure_keeps_what_the_operator_needs_past_a_public_line(
    plane: Plane,
) -> None:
    # Only the full token reads it. Spark spends most of a public line before the root cause.
    cause = "x" * 400 + " Caused by: java.io.FileNotFoundException: gone"
    plane.ops.error = RuntimeError(cause)
    _, body, _ = call(plane, "POST", "/maintenance/retention")
    plane.ops.error = RuntimeError("y" * 2_000)
    _, longest, _ = call(plane, "POST", "/maintenance/retention")

    assert body["detail"] == f"RuntimeError: {cause}"
    assert len(longest["detail"]) == MAX_OPERATOR_ERROR_TEXT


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
        ctx, MagicMock(), {}, MagicMock(), TOKEN, WITHIN, host="127.0.0.1", port=0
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
    server = ControlServer(ctx, MagicMock(), {}, MagicMock(), TOKEN, WITHIN)

    assert (server.host, server.port) == ("0.0.0.0", ctx.settings.control_port)  # noqa: S104


def test_control_plane_wires_the_real_operations_and_the_token_of_the_settings(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    measured: list[Path] = []

    def disk_usage(path: Path) -> DiskUsage:
        measured.append(path)
        return DiskUsage(total_bytes=1000, available_bytes=400, used_percent=60.0)

    monkeypatch.setattr(control, "disk_usage", disk_usage)
    token = secrets.token_hex(8)
    settings = ctx.settings.model_copy(update={"control_token": SecretStr(token)})
    ctx = StreamingContext(settings, ctx.kafka, ctx.s3)
    spark, listener, handles = MagicMock(), MagicMock(), {"bronze": MagicMock()}

    server = control_plane(ctx, spark, listener, handles, WITHIN, ["bronze", "silver"])

    assert isinstance(server.ops, MaintenanceOps)
    assert server.ops.spark is spark
    assert server.listener is listener
    assert server.handles is handles
    assert server._token == token
    assert server.within == WITHIN
    assert server.queries == ("bronze", "silver")
    assert server.port == ctx.settings.control_port
    assert token not in repr(server)
    assert server._read_token is None
    # The disk of the heartbeat's directory (in the containers, the driver's /tmp volume, on the
    # host's disk); no backup is watched without the state directory.
    _, body, _ = server.handle("GET", "/health", f"Bearer {token}")
    assert cast(dict[str, Any], body)["host"] == {
        "disk": {"total_bytes": 1000, "available_bytes": 400, "used_percent": 60.0},
        "backup": None,
    }
    assert settings.heartbeat_path is not None
    assert measured == [settings.heartbeat_path.parent]


def test_control_plane_wires_the_read_only_token_of_the_settings(
    ctx: StreamingContext, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    watched: list[Path] = []

    def backup_age_s(state_dir: Path) -> float:
        watched.append(state_dir)
        return 42.0

    monkeypatch.setattr(control, "backup_age_s", backup_age_s)
    read_token = secrets.token_hex(8)
    settings = ctx.settings.model_copy(
        update={
            "control_read_token": SecretStr(read_token),
            "heartbeat_path": None,
            "backup_state_dir": tmp_path,
        }
    )
    ctx = StreamingContext(settings, ctx.kafka, ctx.s3)

    server = control_plane(ctx, MagicMock(), MagicMock(), {}, WITHIN, ["bronze"])

    assert server._read_token == read_token
    assert read_token not in repr(server)
    # With the state directory the backups are watched; without a heartbeat, no disk is read.
    _, body, _ = server.handle("GET", "/health", f"Bearer {read_token}")
    assert cast(dict[str, Any], body)["host"] == {
        "disk": None,
        "backup": {"last_success_age_s": 42.0},
    }
    assert watched == [tmp_path]


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a directory without permissions")
def test_a_backup_state_the_driver_cannot_read_is_an_unreadable_age(
    ctx: StreamingContext, tmp_path: Path
) -> None:
    # The real reading of the state, refused by the file system: /health keeps watching the
    # backup and says its age cannot be read, so backup_stale tells the operator.
    state = tmp_path / "state"
    state.mkdir()
    (state / BACKUP_MARKER).write_text("{}", encoding="utf-8")
    settings = ctx.settings.model_copy(update={"heartbeat_path": None, "backup_state_dir": state})
    server = control_plane(
        StreamingContext(settings, ctx.kafka, ctx.s3), MagicMock(), MagicMock(), {}, WITHIN, []
    )
    token = settings.control_token.get_secret_value()

    state.chmod(0)
    try:
        status, body, _ = server.handle("GET", "/health", f"Bearer {token}")
    finally:
        state.chmod(0o755)

    assert status == 503  # no query started: only the queries decide the status
    assert cast(dict[str, Any], body)["host"] == {
        "disk": None,
        "backup": {"last_success_age_s": None},
    }


# --- edges: the scheme, methods and requests that are not served, health at start ------------


@pytest.mark.parametrize("scheme", ["bearer", "BEARER", "BeArEr"])
def test_the_bearer_scheme_ignores_case(plane: Plane, scheme: str) -> None:
    assert call(plane, "GET", "/queries", scheme=scheme)[0] == 200


def test_health_is_503_until_every_requested_query_has_started(ctx: StreamingContext) -> None:
    listener = FakeListener({"bronze": progress()})
    handles: dict[str, Any] = {"bronze": SimpleNamespace(isActive=True)}
    server = ControlServer(
        ctx,
        cast(Any, listener),
        cast(Any, handles),
        cast(Any, FakeOps()),
        TOKEN,
        WITHIN,
        queries=["bronze", "silver"],
        host="127.0.0.1",
        port=0,
    )
    server.start()
    try:
        plane = Plane(server, FakeOps(), listener, handles)
        status, body, _ = call(plane, "GET", "/health")
        assert status == 503
        assert body["queries"]["silver"] == {
            "healthy": False,
            "active": False,
            "last_progress": None,
            "status": None,  # not started: no handle to ask
        }
        assert body["queries"]["bronze"]["healthy"] is True

        listener.progress["silver"] = progress()
        handles["silver"] = SimpleNamespace(isActive=True)
        assert call(plane, "GET", "/health")[0] == 200
    finally:
        server.stop()


def test_head_and_options_get_a_json_405_head_without_a_body(plane: Plane) -> None:
    status, body, headers = call(plane, "OPTIONS", "/health")
    assert (status, body, headers["Allow"]) == (
        405,
        {"error": "method_not_allowed", "allowed": ["GET"]},
        "GET",
    )

    request = urllib.request.Request(  # noqa: S310 - http to the local test server
        plane.base + "/health", method="HEAD", headers={"Authorization": f"Bearer {TOKEN}"}
    )
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        urllib.request.urlopen(request, timeout=10)  # noqa: S310 - local http
    with excinfo.value as error:
        assert error.code == 405
        assert error.headers["Content-Type"] == "application/json"
        assert int(error.headers["Content-Length"]) > 0
        assert error.read() == b""


def raw_answer(plane: Plane, data: bytes) -> bytes:
    with socket.create_connection(("127.0.0.1", plane.server.port), timeout=10) as sock:
        sock.sendall(data)
        answer = b""
        while chunk := sock.recv(65536):
            answer += chunk
    return answer


def raw_request(plane: Plane, data: bytes) -> tuple[int, dict[str, Any]]:
    """Send raw bytes; return the status and the JSON body of the answer."""
    head, _, payload = raw_answer(plane, data).partition(b"\r\n\r\n")
    status = int(head.split(b" ", 2)[1])
    assert b"Content-Type: application/json" in head
    return status, json.loads(payload)


def test_malformed_requests_and_unknown_methods_get_json_too(plane: Plane) -> None:
    # A request line without a valid version is answered the HTTP/0.9 way, body only: JSON.
    body = json.loads(raw_answer(plane, b"GET /health HTTP/x.y\r\n\r\n"))
    assert body["error"] == "bad_request"
    assert "version" in body["detail"]
    status, body = raw_request(plane, b"GET /health HTTP/1.1\r\n" + b"X: y\r\n" * 101 + b"\r\n")
    assert status == 431
    assert body["error"] == "request_header_fields_too_large"

    status, body = raw_request(plane, b"TRACE /health HTTP/1.1\r\nHost: x\r\n\r\n")
    assert status == 501
    assert body["error"] == "not_implemented"


def test_an_error_outside_an_operation_is_a_json_500(plane: Plane) -> None:
    def broken(name: str, within: timedelta | None = None) -> dict[str, Any] | None:
        raise RuntimeError("the listener is gone")

    plane.listener.last_progress = broken  # type: ignore[method-assign]

    with capture_logs() as logs:
        status, body, _ = call(plane, "GET", "/health")

    assert (status, body) == (500, {"error": "internal_error"})
    assert any(e["event"] == "control_request_failed" for e in logs)
    assert any(e["event"] == "control_request" and e["status"] == 500 for e in logs)


# --- /metrics and driver JVM heap ------------------------------------------------------------


def test_metrics_answers_the_text_format_with_the_read_only_token(read_plane: Plane) -> None:
    read_plane.listener.heartbeats_withheld = 4
    status, text, headers = call_text(read_plane, "GET", "/metrics", token=READ_TOKEN)

    assert status == 200
    assert headers["Content-Type"] == CONTENT_TYPE
    parsed = parse(text)
    assert parsed["streamhouse_query_healthy"] == [
        ({"query": "bronze"}, 1.0),
        ({"query": "silver"}, 1.0),
    ]
    assert parsed["streamhouse_driver_heartbeat_withheld_total"] == [({}, 4.0)]
    assert parsed["streamhouse_sessions_merge_lock_waits_total"] == [({}, 0.0)]
    assert parsed["streamhouse_maintenance_last_failed"] == [
        ({"op": "vacuum"}, 0.0),
        ({"op": "backfill"}, 1.0),
    ]


def test_metrics_needs_a_token(plane: Plane) -> None:
    status, body, headers = call(plane, "GET", "/metrics", token=None)

    assert status == 401
    assert body == {"error": "unauthorized"}
    assert headers["WWW-Authenticate"] == "Bearer"


def test_metrics_is_get_only(read_plane: Plane) -> None:
    for token in (TOKEN, READ_TOKEN):
        status, body, headers = call(read_plane, "POST", "/metrics", token=token)
        assert status == 405
        assert body == {"error": "method_not_allowed", "allowed": ["GET"]}
        assert headers["Allow"] == "GET"


def test_the_read_only_token_still_cannot_run_an_operation(read_plane: Plane) -> None:
    for path in ("/maintenance/optimize", "/maintenance/compact"):
        status, body, _ = call(read_plane, "POST", path, token=READ_TOKEN)
        assert status == 403
        assert body["error"] == "forbidden"
    assert read_plane.ops.calls == []


def test_metrics_answers_200_while_health_is_503(plane: Plane) -> None:
    plane.listener.progress["silver"] = progress(healthy=False)

    assert call(plane, "GET", "/health")[0] == 503
    status, text, headers = call_text(plane, "GET", "/metrics")
    assert status == 200
    assert headers["Content-Type"] == CONTENT_TYPE
    assert parse(text)["streamhouse_query_healthy"] == [
        ({"query": "bronze"}, 1.0),
        ({"query": "silver"}, 0.0),
    ]


def test_metrics_without_a_jvm_leaves_the_heap_out(ctx: StreamingContext) -> None:
    def broken_jvm() -> JvmMemory | None:
        raise RuntimeError("py4j gateway gone")

    listener = FakeListener({"bronze": progress()})
    handles: dict[str, Any] = {"bronze": SimpleNamespace(isActive=True)}
    server = ControlServer(
        ctx,
        cast(Any, listener),
        cast(Any, handles),
        cast(Any, FakeOps()),
        TOKEN,
        WITHIN,
        jvm=broken_jvm,
        host="127.0.0.1",
        port=0,
    )
    server.start()
    try:
        plane = Plane(server, FakeOps(), listener, handles)
        status, text, _ = call_text(plane, "GET", "/metrics")
        assert status == 200
        parsed = parse(text)
        assert "streamhouse_driver_jvm_heap_used_bytes" not in parsed
        assert "streamhouse_driver_jvm_heap_max_bytes" not in parsed
        _, health, _ = call(plane, "GET", "/health")
        assert health["driver"] == {
            "jvm_heap_used_bytes": None,
            "jvm_heap_max_bytes": None,
        }
    finally:
        server.stop()


def test_health_reports_the_driver_heap(ctx: StreamingContext) -> None:
    listener = FakeListener({"bronze": progress()})
    handles: dict[str, Any] = {"bronze": SimpleNamespace(isActive=True)}
    server = ControlServer(
        ctx,
        cast(Any, listener),
        cast(Any, handles),
        cast(Any, FakeOps()),
        TOKEN,
        WITHIN,
        jvm=lambda: JvmMemory(used_bytes=120_000_000, max_bytes=512_000_000),
        merge_lock_waits=lambda: 7,
        host="127.0.0.1",
        port=0,
    )
    server.start()
    try:
        plane = Plane(server, FakeOps(), listener, handles)
        status, health, _ = call(plane, "GET", "/health")
        assert status == 200
        assert health["driver"] == {
            "jvm_heap_used_bytes": 120_000_000,
            "jvm_heap_max_bytes": 512_000_000,
        }
        _, text, _ = call_text(plane, "GET", "/metrics")
        parsed = parse(text)
        assert parsed["streamhouse_driver_jvm_heap_used_bytes"] == [({}, 120_000_000.0)]
        assert parsed["streamhouse_driver_jvm_heap_max_bytes"] == [({}, 512_000_000.0)]
        assert parsed["streamhouse_sessions_merge_lock_waits_total"] == [({}, 7.0)]
    finally:
        server.stop()


def test_the_log_line_of_metrics_carries_no_header(read_plane: Plane) -> None:
    with capture_logs() as logs:
        status, _, _ = call_text(read_plane, "GET", "/metrics", token=READ_TOKEN)

    assert status == 200
    lines = [entry for entry in logs if entry["event"] == "control_request"]
    assert [(e["method"], e["path"], e["status"]) for e in lines] == [("GET", "/metrics", 200)]
    assert TOKEN not in repr(logs)
    assert READ_TOKEN not in repr(logs)
