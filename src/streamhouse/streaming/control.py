"""The driver's control plane: health of the queries and the maintenance operations over HTTP.

:class:`ControlServer` is a stdlib :class:`~http.server.ThreadingHTTPServer` in a daemon thread of
the driver, on ``control_port`` (every interface inside the container; compose publishes it on
the host's loopback only). Every request needs ``Authorization: Bearer <control_token>``, compared
in constant time; every answer is JSON, errors included. If ``control_read_token`` is set, that
token is taken too, but only on the ``GET`` routes: on the routes of an operation it is a 403
``{"error": "forbidden"}`` (the token is known, it just cannot run anything). The dashboard reads
the health with it and never holds the token that runs the maintenance.

- ``GET /health``: per requested query ``healthy`` (started, active and progressing within the
  heartbeat's window), ``active``, ``last_progress`` and ``status``, plus ``maintenance.running``,
  ``maintenance.last`` and ``maintenance.last_by_op`` (the last run of each operation),
  ``driver`` (``jvm_heap_used_bytes``, ``jvm_heap_max_bytes``) and ``host``: ``disk``
  (``total_bytes``, ``available_bytes``, ``used_percent``, or ``null`` if unreadable) and
  ``backup`` (``null`` where no backup is watched, else ``last_success_age_s``, ``null`` if
  unreadable; see :mod:`streamhouse.streaming.host`). 200 when every requested query has started
  and is healthy, 503 otherwise (so also during start-up, until the last one is up): the host
  never changes the status.
- ``GET /queries``: the ``last_progress`` of each started query, with its ``status``.
- ``GET /metrics``: Prometheus text exposition 0.0.4 of the driver's queries, Kafka lag per topic,
  maintenance state, withheld heartbeats, session merge lock waits and JVM heap; 200 even when
  ``/health`` answers 503.

``status`` is :attr:`StreamingQuery.status` read at request time: ``is_trigger_active``,
``is_data_available`` and ``message``; ``null`` for a query not started yet or whose status cannot
be read. Unlike the progress, which only changes when a batch ends, it shows a batch in flight.
- ``POST /maintenance/optimize``, ``POST /maintenance/compact``,
  ``POST /maintenance/vacuum[?retain_hours=168]``, ``POST /maintenance/retention``,
  ``POST /backfill[?hours=24]``: run the operation in the request's thread and answer 200 with
  ``op``, ``result``, ``duration_ms`` and, for an operation on tables, ``tables_skipped``; 409
  ``{"error": "busy", "running": <op>}`` while another one runs, 400 on a bad parameter, 500 with
  the error class and first line if it fails.
  ``compact`` gathers the small files of the recent partitions without Z-order (see
  :mod:`streamhouse.streaming.maintenance`).

It never blocks the queries: health only reads the listener's state, and an operation holds only
the operations' own lock. One line per request is logged (method, path, status, duration); never a
header, so never the token.
"""

from __future__ import annotations

import hmac
import json
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import timedelta
from enum import Enum
from functools import partial
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Protocol
from urllib.parse import parse_qs, urlsplit

from pyspark.sql import SparkSession
from pyspark.sql.streaming.query import StreamingQuery

from streamhouse.error_text import MAX_OPERATOR_ERROR_TEXT, describe
from streamhouse.logging import get_logger
from streamhouse.observability.exposition import CONTENT_TYPE, render
from streamhouse.streaming.aggregations.sessions import merge_lock_waits
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.host import DiskUsage, backup_age_s, disk_usage
from streamhouse.streaming.maintenance import (
    DEFAULT_RETAIN_HOURS,
    BackfillResult,
    MaintenanceBusyError,
    MaintenanceOps,
    tables_skipped,
)
from streamhouse.streaming.metrics import JvmMemory, driver_families, jvm_memory

#: Largest ``retain_hours`` accepted: a year.
MAX_RETAIN_HOURS = 24 * 365
#: ``hours`` of a backfill when none is given.
DEFAULT_BACKFILL_HOURS = 24
_INTEGER = re.compile(r"[0-9]{1,7}")

_log = get_logger(__name__)

Answer = tuple[int, dict[str, Any] | str, dict[str, str]]


class ProgressSource(Protocol):
    """What the control plane reads of the driver's progress listener."""

    @property
    def heartbeats_withheld(self) -> int:
        """How many heartbeat ticks were withheld because at least one query was stale."""

    def last_progress(self, name: str, within: timedelta | None = None) -> dict[str, Any] | None:
        """The JSON-ready last progress of ``name``, with ``healthy``; ``None`` if untracked."""


class Operations(Protocol):
    """What the control plane runs: :class:`~streamhouse.streaming.maintenance.MaintenanceOps`."""

    @property
    def running(self) -> str | None:
        """The operation running now, if any."""

    @property
    def last(self) -> dict[str, Any] | None:
        """The last finished operation, JSON-ready."""

    @property
    def last_by_op(self) -> dict[str, dict[str, Any]]:
        """The last finished run of each operation, by its name, JSON-ready."""

    def optimize(self) -> Mapping[str, Any]:
        """Compact the tables."""

    def compact(self) -> Mapping[str, Any]:
        """Compact the small files of the recent partitions of the tables."""

    def vacuum(self, *, retain_hours: int) -> Mapping[str, Any]:
        """Vacuum the tables."""

    def retention(self) -> Mapping[str, Any]:
        """Delete the expired partitions."""

    def backfill(self, hours: int) -> BackfillResult:
        """Backfill the late events of the last ``hours``."""


class _Access(Enum):
    """What a request's token may do: everything, or only the ``GET`` routes."""

    ALL = "all"
    READ = "read"


class _BadParameter(ValueError):
    """A query parameter the route does not take, or out of its range."""


@dataclass(frozen=True)
class _Param:
    default: int
    minimum: int
    maximum: int


@dataclass(frozen=True)
class _Route:
    method: str
    action: Callable[[dict[str, int]], Answer]
    params: Mapping[str, _Param]
    text: bool = False


class ControlServer:
    """The HTTP control plane of one driver run; :meth:`start` serves it, :meth:`stop` ends it.

    ``running_handles`` is the driver's live map of the started queries; it is copied on every
    read. ``queries`` are the names the driver was asked to run: ``/health`` reports each of them,
    started or not. ``within`` is the health window (the heartbeat's). ``port`` 0 picks a free port
    (tests); by default it is ``control_port``. It takes no Spark session: health reads only the
    listener and the handles, and the operations hold their own. ``read_token``, if given, is the
    read-only token: not blank, and not ``token``. ``disk`` and ``backup_age_s`` read the host on
    each ``/health``; without ``backup_age_s`` no backup is watched (``host.backup`` is ``null``).
    """

    def __init__(
        self,
        ctx: StreamingContext,
        listener: ProgressSource,
        running_handles: Mapping[str, StreamingQuery],
        ops: Operations,
        token: str,
        within: timedelta,
        *,
        queries: Sequence[str] = (),
        host: str = "0.0.0.0",  # noqa: S104 - inside the container; compose publishes loopback
        port: int | None = None,
        read_token: str | None = None,
        jvm: Callable[[], JvmMemory | None] = lambda: None,
        merge_lock_waits: Callable[[], int] = lambda: 0,
        disk: Callable[[], DiskUsage | None] = lambda: None,
        backup_age_s: Callable[[], float | None] | None = None,
    ) -> None:
        if not token.strip():
            raise ValueError("the control token must not be empty")
        if read_token is not None and not read_token.strip():
            raise ValueError("the read-only token must not be empty")
        if read_token == token:
            raise ValueError("the read-only token must differ from the control token")
        self.ctx = ctx
        self.queries = tuple(queries)
        self.listener = listener
        self.handles = running_handles
        self.ops = ops
        self.within = within
        self.host = host
        self.port = ctx.settings.control_port if port is None else port
        self._token = token
        self._read_token = read_token
        self._jvm = jvm
        self._merge_lock_waits = merge_lock_waits
        self._disk = disk
        self._backup_age_s = backup_age_s
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        retain = _Param(DEFAULT_RETAIN_HOURS, DEFAULT_RETAIN_HOURS, MAX_RETAIN_HOURS)
        # A backfill cannot reach further back than Bronze keeps.
        hours = _Param(DEFAULT_BACKFILL_HOURS, 1, 24 * ctx.settings.bronze_retention_days)
        self._routes: dict[str, _Route] = {
            "/health": _Route("GET", self._health, {}),
            "/queries": _Route("GET", self._queries, {}),
            "/metrics": _Route("GET", self._metrics, {}, text=True),
            "/maintenance/optimize": _Route("POST", self._optimize, {}),
            "/maintenance/compact": _Route("POST", self._compact, {}),
            "/maintenance/vacuum": _Route("POST", self._vacuum, {"retain_hours": retain}),
            "/maintenance/retention": _Route("POST", self._retention, {}),
            "/backfill": _Route("POST", self._backfill, {"hours": hours}),
        }

    # --- life cycle ------------------------------------------------------------------------

    def start(self) -> None:
        """Bind the port and serve from a daemon thread."""
        server = ThreadingHTTPServer((self.host, self.port), _handler_for(self))
        server.daemon_threads = True
        self.port = int(server.server_address[1])
        self._server = server
        self._thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.1}, name="control-plane"
        )
        self._thread.daemon = True
        self._thread.start()
        _log.info("control_plane_listening", host=self.host, port=self.port)

    def stop(self) -> None:
        """Stop serving and free the port; a no-op if it is not serving."""
        server, thread = self._server, self._thread
        if server is None or thread is None:
            return
        self._server = self._thread = None
        server.shutdown()
        server.server_close()
        thread.join()
        _log.info("control_plane_stopped")

    # --- requests --------------------------------------------------------------------------

    def handle(self, method: str, target: str, authorization: str | None) -> Answer:
        """Answer one request: status, JSON body and extra headers."""
        access = self._access(authorization)
        if access is None:
            return 401, {"error": "unauthorized"}, {"WWW-Authenticate": "Bearer"}
        parsed = urlsplit(target)
        route = self._routes.get(parsed.path)
        if route is None:
            return 404, {"error": "not_found"}, {}
        if access is _Access.READ and route.method != "GET":
            return 403, {"error": "forbidden", "detail": "read-only token"}, {}
        if method != route.method:
            return (
                405,
                {"error": "method_not_allowed", "allowed": [route.method]},
                {"Allow": route.method},
            )
        try:
            params = _parse(parsed.query, route.params)
        except _BadParameter as error:
            return 400, {"error": "invalid_parameter", "detail": str(error)}, {}
        return route.action(params)

    def _access(self, authorization: str | None) -> _Access | None:
        """What the bearer token may do; ``None`` without one, or with one that is not known.

        With a read-only token configured, both comparisons always run, in constant time: the
        outcome of the first never skips the second, so the timing tells neither token apart.
        """
        scheme, _, provided = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not provided:  # RFC 7235: schemes ignore case
            return None
        given = provided.encode()
        full = hmac.compare_digest(given, self._token.encode())
        if self._read_token is None:
            return _Access.ALL if full else None
        read = hmac.compare_digest(given, self._read_token.encode())
        if full:
            return _Access.ALL
        return _Access.READ if read else None

    def _read_jvm(self) -> JvmMemory | None:
        try:
            return self._jvm()
        except Exception:
            return None

    def _read_host(self) -> dict[str, Any]:
        """The disk and the age of the last backup; a source that raises reads as unknown."""
        try:
            usage = self._disk()
        except Exception:
            usage = None
        backup: dict[str, float | None] | None = None
        if self._backup_age_s is not None:
            try:
                age = self._backup_age_s()
            except Exception:
                age = None
            backup = {"last_success_age_s": age}
        return {"disk": None if usage is None else asdict(usage), "backup": backup}

    def _query_snapshots(self) -> dict[str, dict[str, Any]]:
        queries: dict[str, dict[str, Any]] = {}
        handles = dict(self.handles)
        for name in dict.fromkeys([*self.queries, *handles]):
            progress = self.listener.last_progress(name, self.within)
            query = handles.get(name)
            active = query is not None and _is_active(query)
            healthy = active and progress is not None and bool(progress["healthy"])
            queries[name] = {
                "healthy": healthy,
                "active": active,
                "last_progress": progress,
                "status": _status(query),
            }
        return queries

    def _health(self, _params: dict[str, int]) -> Answer:
        queries = self._query_snapshots()
        heap = self._read_jvm()
        ok = bool(queries) and all(query["healthy"] for query in queries.values())
        body = {
            "status": "ok" if ok else "unhealthy",
            "queries": queries,
            "maintenance": {
                "running": self.ops.running,
                "last": self.ops.last,
                "last_by_op": self.ops.last_by_op,
            },
            "driver": {
                "jvm_heap_used_bytes": None if heap is None else heap.used_bytes,
                "jvm_heap_max_bytes": None if heap is None else heap.max_bytes,
            },
            "host": self._read_host(),
        }
        return (200 if ok else 503), body, {}

    def _metrics(self, _params: dict[str, int]) -> Answer:
        families = driver_families(
            self._query_snapshots(),
            running=self.ops.running,
            last_by_op=self.ops.last_by_op,
            jvm=self._read_jvm(),
            heartbeats_withheld=self.listener.heartbeats_withheld,
            merge_lock_waits=self._merge_lock_waits(),
        )
        return 200, render(families), {}

    def _queries(self, _params: dict[str, int]) -> Answer:
        handles = dict(self.handles)
        answer: dict[str, dict[str, Any] | None] = {}
        for name, query in handles.items():
            progress = self.listener.last_progress(name, self.within)
            answer[name] = None if progress is None else {**progress, "status": _status(query)}
        return 200, {"queries": answer}, {}

    def _optimize(self, _params: dict[str, int]) -> Answer:
        return _operation("optimize", self.ops.optimize)

    def _compact(self, _params: dict[str, int]) -> Answer:
        return _operation("compact", self.ops.compact)

    def _vacuum(self, params: dict[str, int]) -> Answer:
        return _operation("vacuum", lambda: self.ops.vacuum(retain_hours=params["retain_hours"]))

    def _retention(self, _params: dict[str, int]) -> Answer:
        return _operation("retention", self.ops.retention)

    def _backfill(self, params: dict[str, int]) -> Answer:
        return _operation("backfill", lambda: self.ops.backfill(params["hours"]))


def _parse(query: str, accepted: Mapping[str, _Param]) -> dict[str, int]:
    """The route's integer parameters, with their defaults; anything else is a bad parameter."""
    given = parse_qs(query, keep_blank_values=True)
    unknown = sorted(set(given) - set(accepted))
    if unknown:
        raise _BadParameter(f"unknown parameter {', '.join(unknown)}")
    values: dict[str, int] = {}
    for name, spec in accepted.items():
        if name not in given:
            values[name] = spec.default
            continue
        if len(given[name]) != 1 or not _INTEGER.fullmatch(given[name][0]):
            raise _BadParameter(f"{name} must be one whole number")
        value = int(given[name][0])
        if not spec.minimum <= value <= spec.maximum:
            raise _BadParameter(f"{name} must be between {spec.minimum} and {spec.maximum}")
        values[name] = value
    return values


def _operation(op: str, call: Callable[[], Mapping[str, Any] | BackfillResult]) -> Answer:
    start = time.monotonic()
    try:
        result = call()
    except MaintenanceBusyError as busy:
        return 409, {"error": "busy", "running": busy.running}, {}
    except Exception as error:
        detail = describe(error, limit=MAX_OPERATOR_ERROR_TEXT)
        _log.error("control_operation_failed", op=op, error=detail)
        return 500, {"error": "operation_failed", "detail": detail}, {}
    if isinstance(result, BackfillResult):
        body: dict[str, Any] = {"op": op, "result": asdict(result)}
    else:  # one result per table
        body = {"op": op, "result": result, "tables_skipped": tables_skipped(result)}
    return 200, body | {"duration_ms": _ms_since(start)}, {}


def _is_active(query: StreamingQuery) -> bool:
    """Whether the query runs; one whose state cannot be read (the JVM is going) does not."""
    try:
        return bool(query.isActive)
    except Exception:
        return False


def _status(query: StreamingQuery | None) -> dict[str, Any] | None:
    """:attr:`StreamingQuery.status` now, JSON-ready; ``None`` without a handle or if unreadable."""
    if query is None:
        return None
    try:
        status = query.status
        return {
            "is_trigger_active": bool(status["isTriggerActive"]),
            "is_data_available": bool(status["isDataAvailable"]),
            "message": str(status["message"]),
        }
    except Exception:  # the JVM is going, or a status without the flags
        return None


def _ms_since(start: float) -> int:
    return int((time.monotonic() - start) * 1000)


def _handler_for(plane: ControlServer) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "streamhouse-control"

        def version_string(self) -> str:
            return self.server_version  # not the Python version

        def _serve(self) -> None:
            start = time.monotonic()
            try:
                status, body, headers = plane.handle(
                    self.command, self.path, self.headers.get("Authorization")
                )
            except Exception as error:  # the listener, the ops' state: still a JSON answer
                _log.error(
                    "control_request_failed", error=describe(error, limit=MAX_OPERATOR_ERROR_TEXT)
                )
                status, body, headers = 500, {"error": "internal_error"}, {}
            # Logged before the answer is written, not after: once a client has the response, the
            # request's log record already exists (a test, or an operator tailing the log, never
            # sees the answer first). The duration therefore stops before the bytes are sent.
            _log.info(
                "control_request",
                method=self.command,
                path=urlsplit(self.path).path,
                status=status,
                duration_ms=_ms_since(start),
            )
            # The state is recorded before it is sent: a client that cuts the connection
            # (BrokenPipe) leaves a recorded state that was never delivered.
            self._answer(status, body, headers)

        def _answer(
            self, status: int, body: dict[str, Any] | str, headers: Mapping[str, str]
        ) -> None:
            if isinstance(body, str):
                payload = body.encode("utf-8")
                content_type = CONTENT_TYPE
            else:
                payload = json.dumps(body).encode()
                content_type = "application/json"
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            for key, value in headers.items():
                self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":  # a HEAD answer has the headers of the body, not the body
                self.wfile.write(payload)

        def send_error(
            self, code: int, message: str | None = None, explain: str | None = None
        ) -> None:
            """The stdlib's errors (a malformed request line, an unknown method) as JSON too."""
            self.close_connection = True
            phrase = HTTPStatus(code).phrase  # the stdlib only sends standard codes
            self._answer(code, {"error": phrase.lower().replace(" ", "_"), "detail": message}, {})

        do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = do_HEAD = do_OPTIONS = _serve

        def log_message(self, format: str, *args: Any) -> None:
            """Silenced: :meth:`_serve` logs each request once, as structured data."""

    return Handler


def control_plane(
    ctx: StreamingContext,
    spark: SparkSession,
    listener: ProgressSource,
    running_handles: Mapping[str, StreamingQuery],
    within: timedelta,
    queries: Sequence[str],
) -> ControlServer:
    """The control plane of a driver run: the real operations and the tokens of the settings.

    The disk it reports is that of the heartbeat's directory: in the containers, the driver's
    ``/tmp`` volume, on the host's disk. The backups are watched only with ``backup_state_dir``.
    """
    ops = MaintenanceOps(spark, ctx)
    token = ctx.settings.control_token.get_secret_value()
    read = ctx.settings.control_read_token
    heartbeat = ctx.settings.heartbeat_path
    state_dir = ctx.settings.backup_state_dir
    return ControlServer(
        ctx,
        listener,
        running_handles,
        ops,
        token,
        within,
        queries=queries,
        read_token=None if read is None else read.get_secret_value(),
        jvm=partial(jvm_memory, spark),
        merge_lock_waits=merge_lock_waits,
        disk=(lambda: None) if heartbeat is None else partial(disk_usage, heartbeat.parent),
        backup_age_s=None if state_dir is None else partial(backup_age_s, state_dir),
    )
