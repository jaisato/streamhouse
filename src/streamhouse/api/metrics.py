"""Prometheus metrics of the portability API: isolated registry, process stats and collectors."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

import pyarrow
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    Metric,
    ProcessCollector,
    disable_created_metrics,
    generate_latest,
)
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from prometheus_client.registry import Collector

from streamhouse.api.audit import (
    AnchorSource,
    AnchorsUnavailable,
    UnreadableAnchor,
    VerifyResult,
)
from streamhouse.api.audit_anchors import ANCHOR_CONNECT_TIMEOUT_S, ANCHOR_READ_TIMEOUT_S
from streamhouse.api.db import as_utc
from streamhouse.api.errors import KNOWN_ERROR_CODES
from streamhouse.api.keys import AuthFailure
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.sharing.export_worker import ExportWorker
from streamhouse.api.sharing.exports import ExportJobStore, QueueState
from streamhouse.clock import Clock
from streamhouse.config import S3Settings
from streamhouse.logging import get_logger
from streamhouse.storage.s3 import make_s3_client

disable_created_metrics()  # type: ignore[no-untyped-call]

KNOWN_METHODS: frozenset[str] = frozenset(
    {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}
)
REQUEST_DURATION_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)
AUDIT_DURATION_BUCKETS: tuple[float, ...] = (
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)

_log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class AnchorState:
    """Last background observation of the audit chain's anchor store."""

    readable: bool
    written_at: datetime | None


class _SafeCollector(Collector):
    """Wraps a collector so a failing source logs its exception type and omits its families."""

    def __init__(self, source: str, inner: Collector) -> None:
        self._source = source
        self._inner = inner

    def describe(self) -> Iterable[Metric]:
        """Defer querying the underlying source until ``collect()`` runs on a scrape."""
        return ()

    def collect(self) -> Iterable[Metric]:
        try:
            return list(self._inner.collect())
        except Exception as error:
            _log.warning(
                "api_metrics_source_failed",
                source=self._source,
                error=type(error).__name__,
            )
            return ()


class DuckPoolCollector(Collector):
    """Exposes capacity, slots in use and ``PoolBusy`` count for each named :class:`DuckPool`."""

    def __init__(self, pools: Mapping[str, DuckPool]) -> None:
        self._pools = dict(pools)

    def collect(self) -> Iterable[Metric]:
        slots = GaugeMetricFamily(
            "streamhouse_api_duckdb_slots",
            "Configured slots in each DuckDB pool.",
            labels=["pool"],
        )
        in_use = GaugeMetricFamily(
            "streamhouse_api_duckdb_slots_in_use",
            "Slots currently held in each DuckDB pool.",
            labels=["pool"],
        )
        busy = CounterMetricFamily(
            "streamhouse_api_duckdb_busy",
            "Requests refused because every slot in the DuckDB pool stayed busy.",
            labels=["pool"],
        )
        for name, pool in self._pools.items():
            slots.add_metric([name], pool.capacity)
            in_use.add_metric([name], pool.in_use)
            busy.add_metric([name], pool.busy_count)
        return (slots, in_use, busy)


class ArrowCollector(Collector):
    """Exposes bytes currently allocated in PyArrow's default memory pool."""

    def collect(self) -> Iterable[Metric]:
        allocated = pyarrow.default_memory_pool().bytes_allocated()
        return (
            GaugeMetricFamily(
                "streamhouse_api_arrow_allocated_bytes",
                "Bytes currently allocated in the default Arrow memory pool.",
                value=allocated,
            ),
        )


class ExportQueueCollector(Collector):
    """Exposes pending/running export counts, oldest pending age and worker liveness."""

    def __init__(
        self,
        store: ExportJobStore,
        clock: Clock,
        worker: ExportWorker | None,
        ttl_s: float = 15.0,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._store = store
        self._clock = clock
        self._worker = worker
        self._ttl_s = ttl_s
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._cached: tuple[float, QueueState] | None = None

    def _read_state(self) -> QueueState:
        with self._lock:
            now_mono = self._monotonic()
            if self._cached is not None and (now_mono - self._cached[0]) < self._ttl_s:
                return self._cached[1]
            state = self._store.queue_state()
            self._cached = (now_mono, state)
            return state

    def collect(self) -> Iterable[Metric]:
        state = self._read_state()
        jobs = GaugeMetricFamily(
            "streamhouse_api_export_jobs",
            "Export jobs currently pending or running in the database queue.",
            labels=["status"],
        )
        jobs.add_metric(["pending"], state.pending)
        jobs.add_metric(["running"], state.running)
        oldest_age_s = (
            0.0
            if state.oldest_pending_created_at is None
            else max(
                0.0, (as_utc(self._clock.now()) - state.oldest_pending_created_at).total_seconds()
            )
        )
        oldest = GaugeMetricFamily(
            "streamhouse_api_export_oldest_pending_age_seconds",
            "Age in seconds of the oldest pending export job, or 0 when none waits.",
            value=oldest_age_s,
        )
        families: list[Metric] = [jobs, oldest]
        if self._worker is not None:
            families.append(
                GaugeMetricFamily(
                    "streamhouse_api_export_worker_up",
                    "1 while the in-process export worker thread is alive, 0 otherwise.",
                    value=1 if self._worker.alive else 0,
                )
            )
        return families


class AnchorWatch(Collector):
    """Refreshes the newest audit anchor in a daemon thread so scrapes never block on S3."""

    def __init__(
        self,
        source: AnchorSource,
        clock: Clock,
        *,
        refresh_s: float = 300.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._source = source
        self._clock = clock
        self._refresh_s = refresh_s
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._state: AnchorState | None = None
        self._last_refresh_at: float | None = None
        self._in_flight = False

    def state(self) -> AnchorState | None:
        """Return the latest known :class:`AnchorState` without blocking; start a refresh if due."""
        spawn = False
        with self._lock:
            now_mono = self._monotonic()
            due = (
                self._last_refresh_at is None
                or (now_mono - self._last_refresh_at) >= self._refresh_s
            )
            if due and not self._in_flight:
                self._in_flight = True
                spawn = True
            current = self._state
        if spawn:
            threading.Thread(
                target=self._refresh,
                name="audit-anchor-watch",
                daemon=True,
            ).start()
        return current

    def _refresh(self) -> None:
        try:
            today = as_utc(self._clock.now()).date()
            anchor = self._source.latest(today)
            next_state: AnchorState | None = AnchorState(
                readable=True,
                written_at=None if anchor is None else as_utc(anchor.written_at),
            )
        except (AnchorsUnavailable, UnreadableAnchor):
            next_state = AnchorState(readable=False, written_at=None)
        except Exception as error:
            _log.warning(
                "api_metrics_source_failed",
                source="audit_anchor",
                error=type(error).__name__,
            )
            next_state = None
        with self._lock:
            self._state = next_state
            self._last_refresh_at = self._monotonic()
            self._in_flight = False

    def collect(self) -> Iterable[Metric]:
        current = self.state()
        if current is None:
            return ()
        families: list[Metric] = [
            GaugeMetricFamily(
                "streamhouse_api_audit_anchor_readable",
                "1 when the audit anchor store answered with a valid anchor or none yet, else 0.",
                value=1 if current.readable else 0,
            )
        ]
        if current.written_at is not None:
            age_s = max(0.0, (as_utc(self._clock.now()) - current.written_at).total_seconds())
            families.append(
                GaugeMetricFamily(
                    "streamhouse_api_audit_anchor_age_seconds",
                    "Seconds since the newest audit anchor was written.",
                    value=age_s,
                )
            )
        return families


class ExportBucketSource(Protocol):
    """Computes the current total byte size of the exports bucket."""

    def total_bytes(self) -> int: ...


class S3ExportBucketSizer:
    """Sums object sizes in ``bucket`` via paginated ``ListObjectsV2`` with anchor timeouts."""

    def __init__(
        self,
        bucket: str,
        *,
        s3: S3Settings | None = None,
        client_factory: Callable[[], Any] | None = None,
    ) -> None:
        if client_factory is not None:
            self._client_factory: Callable[[], Any] = client_factory
        elif s3 is not None:
            self._client_factory = lambda: make_s3_client(
                s3,
                connect_timeout=ANCHOR_CONNECT_TIMEOUT_S,
                read_timeout=ANCHOR_READ_TIMEOUT_S,
                retries=0,
            )
        else:
            raise ValueError("either s3 or client_factory is required")
        self.bucket = bucket
        self._client: Any = None
        self._lock = threading.Lock()

    def total_bytes(self) -> int:
        client = self._s3()
        total = 0
        kwargs: dict[str, Any] = {"Bucket": self.bucket}
        while True:
            page = client.list_objects_v2(**kwargs)
            for obj in page.get("Contents", ()):
                total += int(obj.get("Size", 0))
            if not page.get("IsTruncated"):
                return total
            kwargs["ContinuationToken"] = page["NextContinuationToken"]

    def _s3(self) -> Any:
        with self._lock:
            if self._client is None:
                self._client = self._client_factory()
            return self._client


class ExportBucketWatch(Collector):
    """Refreshes the exports bucket byte total in a daemon thread so scrapes never block on S3."""

    def __init__(
        self,
        source: ExportBucketSource,
        *,
        refresh_s: float = 300.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._source = source
        self._refresh_s = refresh_s
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._bytes: int | None = None
        self._last_refresh_at: float | None = None
        self._in_flight = False

    def bytes(self) -> int | None:
        """Return the latest known byte total without blocking; start a refresh if due."""
        spawn = False
        with self._lock:
            now_mono = self._monotonic()
            due = (
                self._last_refresh_at is None
                or (now_mono - self._last_refresh_at) >= self._refresh_s
            )
            if due and not self._in_flight:
                self._in_flight = True
                spawn = True
            current = self._bytes
        if spawn:
            threading.Thread(
                target=self._refresh,
                name="export-bucket-watch",
                daemon=True,
            ).start()
        return current

    def _refresh(self) -> None:
        try:
            next_bytes: int | None = self._source.total_bytes()
        except Exception as error:
            _log.warning(
                "api_metrics_source_failed",
                source="export_bucket",
                error=type(error).__name__,
            )
            next_bytes = None
        with self._lock:
            self._bytes = next_bytes
            self._last_refresh_at = self._monotonic()
            self._in_flight = False

    def collect(self) -> Iterable[Metric]:
        current = self.bytes()
        if current is None:
            return ()
        return (
            GaugeMetricFamily(
                "streamhouse_api_export_bucket_bytes",
                "Total bytes stored in the exports bucket.",
                value=current,
            ),
        )


class ApiMetrics:
    """Isolated Prometheus registry and instruments for one portability API instance."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = CollectorRegistry(auto_describe=True) if registry is None else registry
        ProcessCollector(registry=self.registry)
        self._requests = Counter(
            "streamhouse_api_requests_total",
            "HTTP requests answered by the portability API.",
            labelnames=("method", "route", "status"),
            registry=self.registry,
        )
        self._request_duration = Histogram(
            "streamhouse_api_request_duration_seconds",
            "HTTP request duration in seconds by route template.",
            labelnames=("route",),
            buckets=REQUEST_DURATION_BUCKETS,
            registry=self.registry,
        )
        self._errors = Counter(
            "streamhouse_api_errors_total",
            "Error responses emitted by the portability API by error code.",
            labelnames=("code",),
            registry=self.registry,
        )
        self._auth_failures = Counter(
            "streamhouse_api_auth_failures_total",
            "Refused API key authentications by cause.",
            labelnames=("reason",),
            registry=self.registry,
        )
        self._audit_append = Histogram(
            "streamhouse_api_audit_append_seconds",
            "Duration in seconds of AuditLog.append.",
            buckets=AUDIT_DURATION_BUCKETS,
            registry=self.registry,
        )
        self._audit_lock_wait = Histogram(
            "streamhouse_api_audit_lock_wait_seconds",
            "Duration in seconds spent acquiring the audit chain advisory lock.",
            buckets=AUDIT_DURATION_BUCKETS,
            registry=self.registry,
        )
        self._verifications = Counter(
            "streamhouse_api_audit_verifications_total",
            "Completed audit chain verifications by outcome.",
            labelnames=("result",),
            registry=self.registry,
        )

    def register(self, source: str, collector: Collector) -> None:
        """Register ``collector`` wrapped so source errors log and omit its families."""
        self.registry.register(_SafeCollector(source, collector))

    def observe_request(
        self, method: str, route: str | None, status: int, duration_s: float
    ) -> None:
        method_label = method if method in KNOWN_METHODS else "other"
        route_label = "unmatched" if route is None else route
        self._requests.labels(method=method_label, route=route_label, status=str(status)).inc()
        self._request_duration.labels(route=route_label).observe(max(0.0, duration_s))

    def error(self, code: str) -> None:
        label = code if code in KNOWN_ERROR_CODES else "other"
        self._errors.labels(code=label).inc()

    def auth_failed(self, reason: AuthFailure) -> None:
        self._auth_failures.labels(reason=reason).inc()

    def observe_append(self, lock_wait_s: float, total_s: float) -> None:
        self._audit_lock_wait.observe(max(0.0, lock_wait_s))
        self._audit_append.observe(max(0.0, total_s))

    def verified(self, result: VerifyResult) -> None:
        if result.breaks > 0:
            outcome = "broken"
        elif result.reason == "anchor_mismatch":
            outcome = "anchor_mismatch"
        elif result.reason == "anchor_unreadable":
            outcome = "anchor_unreadable"
        elif not result.anchor_consulted:
            outcome = "anchor_unconsulted"
        else:
            outcome = "ok"
        self._verifications.labels(result=outcome).inc()

    def render(self) -> tuple[bytes, str]:
        """Render the registry in Prometheus text exposition format."""
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
