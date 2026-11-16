"""``/metrics`` of the API: token-guarded Prometheus exposition, 401 causes, audit, DuckDB, exports
and anchor watch."""

from __future__ import annotations

import json
import logging
import re
import secrets
import sqlite3
import string
import threading
import time
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, update
from structlog.testing import capture_logs

from streamhouse.api.app import create_app
from streamhouse.api.audit import (
    Anchor,
    AnchorsUnavailable,
    AuditAction,
    UnreadableAnchor,
)
from streamhouse.api.auth import Principal
from streamhouse.api.db import audit_log
from streamhouse.api.metrics import (
    AnchorWatch,
    ApiMetrics,
    ArrowCollector,
    DuckPoolCollector,
    ExportBucketWatch,
    ExportQueueCollector,
    S3ExportBucketSizer,
)
from streamhouse.api.portability.duckpool import DuckPool, PoolBusy
from streamhouse.api.security import ApiKey, generate_key
from streamhouse.api.sharing.exports import ExportRequest
from streamhouse.config import S3Settings
from streamhouse.lakehouse import duck
from streamhouse.logging import configure_logging
from streamhouse.observability.exposition import parse
from tests.unit.api.support import (
    HOLDER,
    HOLDERS,
    START,
    FakeClock,
    KeptAnchors,
    api_context,
    bearer,
    holder_key,
    operator_key,
)

METRICS_TOKEN = "metrics-token-" + secrets.token_hex(16)
HEX_64 = re.compile(r"\b[0-9a-f]{64}\b")


def _sample(
    parsed: dict[str, list[tuple[dict[str, str], float]]],
    family: str,
    **labels: str,
) -> float | None:
    for sample_labels, value in parsed.get(family, []):
        if sample_labels == labels:
            return value
    return None


def _with_secret_changed(key: ApiKey) -> str:
    alphabet = string.ascii_letters + string.digits + "-_"
    other = alphabet[(alphabet.index(key.secret[0]) + 1) % len(alphabet)]
    return str(ApiKey(key_id=key.key_id, secret=other + key.secret[1:]))


@pytest.fixture
def json_logs(capsys: pytest.CaptureFixture[str]) -> Iterator[Callable[[], list[dict[str, Any]]]]:
    configure_logging(level="INFO", json_output=True)
    client_log = logging.getLogger("httpx2")
    previous = client_log.level
    client_log.setLevel(logging.WARNING)
    try:
        yield lambda: [
            json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()
        ]
    finally:
        client_log.setLevel(previous)


# --- request counters, histograms and labels -----------------------------------------------------


def test_requests_are_counted_by_method_route_template_and_status(clock: FakeClock) -> None:
    holder_a = HOLDERS["HOLDER_A"]
    with (
        api_context(clock, metrics_token=METRICS_TOKEN) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        key, _ = ctx.keys.create("holder", holder_a, "holder a")
        first = client.get("/me/data?type=meter_values&limit=1", headers=bearer(key))
        assert first.status_code == 200
        cursor = first.json()["next_cursor"]
        assert isinstance(cursor, str)

        second = client.get(
            f"/me/data?type=meter_values&limit=1&cursor={cursor}&abc=1",
            headers=bearer(key),
        )
        scraped = client.get("/metrics", headers=bearer(METRICS_TOKEN))
        bad_cursor = client.get("/me/data?type=meter_values&cursor=abc", headers=bearer(key))
        scraped_after_error = client.get("/metrics", headers=bearer(METRICS_TOKEN))

    assert (second.status_code, scraped.status_code, bad_cursor.status_code) == (200, 200, 400)
    text = scraped.text
    for forbidden in ("cursor", "abc", cursor, "shk_", key.secret, holder_a):
        assert forbidden not in text
    assert HEX_64.search(text) is None

    parsed = parse(scraped_after_error.text)
    assert (
        _sample(
            parsed, "streamhouse_api_requests_total", method="GET", route="/me/data", status="200"
        )
        == 2.0
    )
    assert (
        _sample(
            parsed, "streamhouse_api_requests_total", method="GET", route="/me/data", status="400"
        )
        == 1.0
    )
    assert _sample(parsed, "streamhouse_api_errors_total", code="invalid_cursor") == 1.0
    assert (
        _sample(parsed, "streamhouse_api_request_duration_seconds_count", route="/me/data") == 3.0
    )


def test_an_unmatched_path_and_an_unknown_method_have_fixed_labels(clock: FakeClock) -> None:
    with (
        api_context(clock, metrics_token=METRICS_TOKEN) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        missing = client.get("/nada")
        brew = client.request("BREW", "/health")
        scraped = client.get("/metrics", headers=bearer(METRICS_TOKEN))

    assert (missing.status_code, brew.status_code, scraped.status_code) == (404, 405, 200)
    assert "/nada" not in scraped.text
    assert "BREW" not in scraped.text
    parsed = parse(scraped.text)
    assert (
        _sample(
            parsed, "streamhouse_api_requests_total", method="GET", route="unmatched", status="404"
        )
        == 1.0
    )
    assert (
        _sample(
            parsed, "streamhouse_api_requests_total", method="other", route="/health", status="405"
        )
        == 1.0
    )
    assert _sample(parsed, "streamhouse_api_errors_total", code="not_found") == 1.0
    assert _sample(parsed, "streamhouse_api_errors_total", code="other") == 1.0


# --- /metrics token, OpenAPI exclusion, process metrics and rate limit ---------------------------


def test_metrics_needs_its_token_and_is_not_in_the_document(clock: FakeClock) -> None:
    with api_context(clock, metrics_token=None) as disabled_ctx:
        disabled_app = create_app(disabled_ctx)
        with TestClient(disabled_app) as disabled_client:
            disabled = disabled_client.get("/metrics", headers=bearer(METRICS_TOKEN))
            assert disabled.status_code == 404
            assert disabled.json() == {"error": "not_found", "detail": None}

    with api_context(clock, metrics_token=METRICS_TOKEN) as ctx:
        app = create_app(ctx)
        assert "/metrics" not in app.openapi()["paths"]
        with TestClient(app) as client:
            no_token = client.get("/metrics")
            basic = client.get("/metrics", headers={"Authorization": f"Basic {METRICS_TOKEN}"})
            empty_bearer = client.get("/metrics", headers={"Authorization": "Bearer   "})
            wrong = client.get("/metrics", headers=bearer("wrong-token"))
            non_ascii = client.get("/metrics", headers={"Authorization": b"Bearer caf\xe9"})
            ok = client.get("/metrics", headers=bearer(METRICS_TOKEN))

    for refused in (no_token, basic, empty_bearer, wrong, non_ascii):
        assert refused.status_code == 401
        assert refused.headers["www-authenticate"] == "Bearer"
        assert refused.json()["error"] == "unauthorized"
    assert ok.status_code == 200
    assert ok.headers["content-type"].startswith("text/plain;")
    assert ok.headers.get("cache-control") is None
    assert "_created " not in ok.text
    parsed = parse(ok.text)
    assert _sample(parsed, "process_resident_memory_bytes") is not None
    assert _sample(parsed, "process_open_fds") is not None
    assert _sample(parsed, "streamhouse_api_arrow_allocated_bytes") is not None


def test_metrics_never_spends_a_key_s_limit(clock: FakeClock) -> None:
    with (
        api_context(clock, burst=1, metrics_token=METRICS_TOKEN) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        key = holder_key(ctx)
        statuses = [
            client.get("/metrics", headers=bearer(METRICS_TOKEN)).status_code for _ in range(50)
        ]
        assert statuses == [200] * 50
        assert ctx.limiter.bucket_count() == 0

        data = client.get("/me/data?type=meter_values", headers=bearer(key))
        assert data.status_code == 200
        assert ctx.limiter.bucket_count() == 1


# --- 401 causes in metrics and logs --------------------------------------------------------------


def test_a_refused_key_is_counted_by_reason_and_answered_the_same(
    clock: FakeClock,
    json_logs: Callable[[], list[dict[str, Any]]],
) -> None:
    with (
        api_context(clock, metrics_token=METRICS_TOKEN) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        valid = holder_key(ctx)
        revoked = holder_key(ctx)
        ctx.keys.revoke(revoked.key_id)
        expired, _ = ctx.keys.create(
            "holder", HOLDER, "expiring", expires_at=START + timedelta(seconds=10)
        )
        clock.advance(timedelta(seconds=10))
        unknown = generate_key()
        bad_secret = _with_secret_changed(valid)
        json_logs()  # discard any setup output

        cases: list[tuple[str, dict[str, str], str | None]] = [
            ("missing", {}, None),
            ("malformed", bearer("shk_not-a-valid-key"), None),
            ("unknown", bearer(unknown), unknown.key_id),
            ("bad_secret", bearer(bad_secret), valid.key_id),
            ("revoked", bearer(revoked), revoked.key_id),
            ("expired", bearer(expired), expired.key_id),
        ]
        responses = []
        for reason, headers, _ in cases:
            responses.append(
                client.get("/me", headers={**headers, "X-Request-ID": "same-req-id-0001"})
            )
            assert responses[-1].status_code == 401, reason

        logs = [line for line in json_logs() if line["event"] == "api_request"]
        scraped = client.get("/metrics", headers=bearer(METRICS_TOKEN))

    first = responses[0]
    for response in responses[1:]:
        assert response.status_code == first.status_code == 401
        assert response.content == first.content
        assert dict(response.headers) == dict(first.headers)

    assert len(logs) == 6
    raw_logs = json.dumps(logs)
    for key in (valid, revoked, expired, unknown):
        assert key.secret not in raw_logs
        assert str(key) not in raw_logs

    for line, (reason, _, expected_key_id) in zip(logs, cases, strict=True):
        assert line["auth"] == reason
        assert line["key_id"] is None
        if expected_key_id is None:
            assert "presented_key_id" not in line
        else:
            assert line["presented_key_id"] == expected_key_id

    parsed = parse(scraped.text)
    for reason, _, _ in cases:
        assert _sample(parsed, "streamhouse_api_auth_failures_total", reason=reason) == 1.0


# --- audit append timings & verify counter -------------------------------------------------------


def test_the_audit_append_is_timed_with_its_lock_wait(clock: FakeClock) -> None:
    calls: list[tuple[float, float]] = []

    class Recorder:
        def observe_append(self, lock_wait_s: float, total_s: float) -> None:
            calls.append((lock_wait_s, total_s))

    with (
        api_context(clock, metrics_token=METRICS_TOKEN) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        holder = holder_key(ctx)
        assert client.get("/me/sessions", headers=bearer(holder)).status_code == 200
        scraped = client.get("/metrics", headers=bearer(METRICS_TOKEN))

        timed_log = type(ctx.audit)(clock, timings=Recorder())
        with ctx.engine.begin() as conn:
            timed_log.append(conn, timed_log.entry(AuditAction.DATA_READ, "allowed"))

    assert len(calls) == 1
    lock_wait_s, total_s = calls[0]
    assert lock_wait_s == 0.0
    assert total_s >= lock_wait_s
    parsed = parse(scraped.text)
    # Two appends on ctx.audit: key.created from holder_key(ctx) and data.read from /me/sessions.
    assert _sample(parsed, "streamhouse_api_audit_append_seconds_count") == 2.0
    assert _sample(parsed, "streamhouse_api_audit_lock_wait_seconds_count") == 2.0


def test_verifications_are_counted_by_result(clock: FakeClock) -> None:
    anchors = KeptAnchors()
    with (
        api_context(clock, anchors=anchors, metrics_token=METRICS_TOKEN) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        operator = bearer(operator_key(ctx))

        # 1. ok (consulted store, intact chain)
        assert client.post("/admin/audit/verify", headers=operator).status_code == 200

        # 2. anchor_unconsulted (store unreachable)
        anchors.unavailable = True
        unconsulted = client.post("/admin/audit/verify", headers=operator)
        assert unconsulted.status_code == 200
        assert unconsulted.json()["anchor_consulted"] is False
        anchors.unavailable = False

        # 3. anchor_unreadable
        anchors.unreadable = START.date()
        unreadable = client.post("/admin/audit/verify", headers=operator)
        assert unreadable.status_code == 200
        assert unreadable.json()["reason"] == "anchor_unreadable"
        anchors.unreadable = None

        # 4. anchor_mismatch (anchor expects more rows than the chain has)
        anchors.write(
            Anchor(
                date=START.date(),
                written_at=START,
                rows=999,
                head_id=999,
                head_hash="00" * 32,
            )
        )
        mismatch = client.post("/admin/audit/verify", headers=operator)
        assert mismatch.status_code == 200
        assert mismatch.json()["reason"] == "anchor_mismatch"

        # 5. broken chain
        with ctx.engine.begin() as conn:
            conn.execute(update(audit_log).values(action="grant.revoked"))
        broken = client.post("/admin/audit/verify", headers=operator)
        assert broken.status_code == 200
        assert broken.json()["breaks"] >= 1

        scraped = client.get("/metrics", headers=bearer(METRICS_TOKEN))

    parsed = parse(scraped.text)
    for expected in ("ok", "anchor_unconsulted", "anchor_unreadable", "anchor_mismatch", "broken"):
        assert _sample(parsed, "streamhouse_api_audit_verifications_total", result=expected) == 1.0


# --- export queue collector ----------------------------------------------------------------------


def test_the_export_queue_comes_from_the_database(clock: FakeClock) -> None:
    now_mono = [100.0]

    class FakeWorker:
        def __init__(self, alive: bool) -> None:
            self.alive = alive

    with api_context(clock) as ctx:
        actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER)
        # Empty queue, no worker -> 0 age, no export_worker_up
        without_worker = ApiMetrics()
        without_worker.register(
            "export_queue",
            ExportQueueCollector(
                ctx.exports, clock, None, ttl_s=15.0, monotonic=lambda: now_mono[0]
            ),
        )
        empty_parsed = parse(without_worker.render()[0].decode())
        assert _sample(empty_parsed, "streamhouse_api_export_jobs", status="pending") == 0.0
        assert _sample(empty_parsed, "streamhouse_api_export_jobs", status="running") == 0.0
        assert _sample(empty_parsed, "streamhouse_api_export_oldest_pending_age_seconds") == 0.0
        assert "streamhouse_api_export_worker_up" not in empty_parsed

        # Create one job that becomes running, then two pending at T-40 min and T-5 min.
        clock.set(START - timedelta(minutes=50))
        ctx.exports.request(HOLDER, ExportRequest(types=["sessions"]), actor)
        claimed = ctx.exports.claim_next()
        assert claimed is not None

        clock.set(START - timedelta(minutes=40))
        ctx.exports.request(HOLDER, ExportRequest(types=["sessions"]), actor)
        clock.set(START - timedelta(minutes=5))
        ctx.exports.request(HOLDER, ExportRequest(types=["meter_values"]), actor)
        clock.set(START)

        worker = FakeWorker(alive=False)
        metrics = ApiMetrics()
        metrics.register(
            "export_queue",
            ExportQueueCollector(
                ctx.exports,
                clock,
                worker,
                ttl_s=15.0,
                monotonic=lambda: now_mono[0],  # type: ignore[arg-type]
            ),
        )
        parsed = parse(metrics.render()[0].decode())
        assert _sample(parsed, "streamhouse_api_export_jobs", status="pending") == 2.0
        assert _sample(parsed, "streamhouse_api_export_jobs", status="running") == 1.0
        assert _sample(parsed, "streamhouse_api_export_oldest_pending_age_seconds") == 2400.0
        assert _sample(parsed, "streamhouse_api_export_worker_up") == 0.0

        # Within the 15 s TTL, queue counts are cached, while worker_up follows the thread live.
        ctx.exports.claim_next()
        worker.alive = True
        now_mono[0] = 110.0
        cached_parsed = parse(metrics.render()[0].decode())
        assert _sample(cached_parsed, "streamhouse_api_export_jobs", status="pending") == 2.0
        assert _sample(cached_parsed, "streamhouse_api_export_worker_up") == 1.0

        # Past the 15 s TTL, the collector refreshes from the database.
        now_mono[0] = 116.0
        refreshed_parsed = parse(metrics.render()[0].decode())
        assert _sample(refreshed_parsed, "streamhouse_api_export_jobs", status="pending") == 1.0
        assert _sample(refreshed_parsed, "streamhouse_api_export_jobs", status="running") == 2.0
        assert (
            _sample(refreshed_parsed, "streamhouse_api_export_oldest_pending_age_seconds") == 300.0
        )


# --- anchor watch --------------------------------------------------------------------------------


def test_the_anchor_watch_never_blocks_a_scrape(clock: FakeClock) -> None:
    entered = threading.Event()
    release = threading.Event()
    calls = 0
    mode = "slow_anchor"
    written_at = START - timedelta(minutes=25)
    now_mono = [0.0]

    class ControlledAnchors:
        def latest(self, today: date) -> Anchor | None:
            nonlocal calls
            calls += 1
            if mode == "slow_anchor":
                entered.set()
                release.wait(timeout=2.0)
                return Anchor(
                    date=today,
                    written_at=written_at,
                    rows=10,
                    head_id=10,
                    head_hash="ab" * 32,
                )
            if mode == "unavailable":
                raise AnchorsUnavailable
            if mode == "unreadable":
                raise UnreadableAnchor(today)
            if mode == "empty":
                return None
            raise RuntimeError("unexpected store failure")

    watch = AnchorWatch(ControlledAnchors(), clock, refresh_s=300.0, monotonic=lambda: now_mono[0])
    metrics = ApiMetrics()
    metrics.register("audit_anchor", watch)

    t0 = time.perf_counter()
    first = parse(metrics.render()[0].decode())
    elapsed = time.perf_counter() - t0
    assert elapsed < 0.5
    assert "streamhouse_api_audit_anchor_age_seconds" not in first
    assert "streamhouse_api_audit_anchor_readable" not in first
    assert entered.wait(timeout=1.0)

    # A second scrape while the refresh is still in flight does not start another thread.
    second = parse(metrics.render()[0].decode())
    assert "streamhouse_api_audit_anchor_readable" not in second
    assert calls == 1

    release.set()
    deadline = time.monotonic() + 2.0
    while watch.state() is None and time.monotonic() < deadline:
        time.sleep(0.005)
    assert watch.state() is not None

    ready = parse(metrics.render()[0].decode())
    assert _sample(ready, "streamhouse_api_audit_anchor_readable") == 1.0
    assert _sample(ready, "streamhouse_api_audit_anchor_age_seconds") == 1500.0

    # Before refresh_s passes, no new call is made; wall-clock age advances with the clock.
    clock.advance(timedelta(seconds=60))
    now_mono[0] = 100.0
    aged = parse(metrics.render()[0].decode())
    assert _sample(aged, "streamhouse_api_audit_anchor_age_seconds") == 1560.0
    assert calls == 1

    # AnchorsUnavailable -> readable 0
    mode = "unavailable"
    now_mono[0] = 301.0
    metrics.render()
    deadline = time.monotonic() + 2.0
    while calls < 2 and time.monotonic() < deadline:
        time.sleep(0.005)
    while watch.state() is not None and watch.state().readable and time.monotonic() < deadline:  # type: ignore[union-attr]
        time.sleep(0.005)
    unavailable = parse(metrics.render()[0].decode())
    assert _sample(unavailable, "streamhouse_api_audit_anchor_readable") == 0.0
    assert "streamhouse_api_audit_anchor_age_seconds" not in unavailable

    # UnreadableAnchor -> readable 0
    mode = "unreadable"
    now_mono[0] = 602.0
    metrics.render()
    deadline = time.monotonic() + 2.0
    while calls < 3 and time.monotonic() < deadline:
        time.sleep(0.005)
    time.sleep(0.01)
    unreadable = parse(metrics.render()[0].decode())
    assert _sample(unreadable, "streamhouse_api_audit_anchor_readable") == 0.0

    # Empty anchor store (None) -> readable 1, no age_seconds
    mode = "empty"
    now_mono[0] = 903.0
    metrics.render()
    deadline = time.monotonic() + 2.0
    while (watch.state() is None or not watch.state().readable) and time.monotonic() < deadline:  # type: ignore[union-attr]
        time.sleep(0.005)
    empty = parse(metrics.render()[0].decode())
    assert _sample(empty, "streamhouse_api_audit_anchor_readable") == 1.0
    assert "streamhouse_api_audit_anchor_age_seconds" not in empty

    # Unexpected exception -> logs api_metrics_source_failed and omits the family
    with capture_logs() as logs:
        mode = "boom"
        now_mono[0] = 1204.0
        metrics.render()
        deadline = time.monotonic() + 2.0
        while watch.state() is not None and time.monotonic() < deadline:
            time.sleep(0.005)
        failed = parse(metrics.render()[0].decode())
    assert "streamhouse_api_audit_anchor_readable" not in failed
    assert any(
        entry["event"] == "api_metrics_source_failed" and entry["error"] == "RuntimeError"
        for entry in logs
    )


def test_export_bucket_bytes_is_read_in_the_background() -> None:
    class ThreePageClient:
        def __init__(self) -> None:
            self.calls: list[dict[str, Any]] = []

        def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
            self.calls.append(kwargs)
            token = kwargs.get("ContinuationToken")
            if token is None:
                return {
                    "Contents": [{"Size": 1_000} for _ in range(1_000)],
                    "IsTruncated": True,
                    "NextContinuationToken": "page-2",
                }
            if token == "page-2":
                return {
                    "Contents": [{"Size": 1_000} for _ in range(1_000)],
                    "IsTruncated": True,
                    "NextContinuationToken": "page-3",
                }
            assert token == "page-3"
            return {
                "Contents": [{"Size": 1_000} for _ in range(1_000)],
                "IsTruncated": False,
            }

    with pytest.raises(ValueError, match="either s3 or client_factory"):
        S3ExportBucketSizer("exports")

    fake_s3 = ThreePageClient()
    made_clients: list[Any] = []

    def fake_make_s3_client(s3_cfg: Any, **kwargs: Any) -> Any:
        made_clients.append((s3_cfg, kwargs))
        return fake_s3

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("streamhouse.api.metrics.make_s3_client", fake_make_s3_client)
        s3_settings = S3Settings(access_key="ak", secret_key="sk")
        settings_sizer = S3ExportBucketSizer("exports", s3=s3_settings)
        assert settings_sizer.total_bytes() == 3_000_000
        assert settings_sizer.total_bytes() == 3_000_000
        assert len(made_clients) == 1

    fake_s3.calls.clear()
    sizer = S3ExportBucketSizer("exports", client_factory=lambda: fake_s3)
    assert sizer.total_bytes() == 3_000_000
    assert len(fake_s3.calls) == 3
    assert all(call["Bucket"] == "exports" for call in fake_s3.calls)

    entered = threading.Event()
    release = threading.Event()
    now_mono = [0.0]
    mode = "slow_ok"
    bg_calls = 0

    class ControlledBucket:
        def total_bytes(self) -> int:
            nonlocal bg_calls
            bg_calls += 1
            if mode == "slow_ok":
                entered.set()
                release.wait(timeout=2.0)
                return sizer.total_bytes()
            raise RuntimeError("s3 unavailable")

    watch = ExportBucketWatch(ControlledBucket(), refresh_s=300.0, monotonic=lambda: now_mono[0])
    metrics = ApiMetrics()
    metrics.register("export_bucket", watch)

    # First scrape starts the background refresh and returns immediately without blocking.
    first = parse(metrics.render()[0].decode())
    assert "streamhouse_api_export_bucket_bytes" not in first
    assert entered.wait(timeout=1.0)
    assert bg_calls == 1

    # Second scrape while in flight does not spawn a duplicate thread.
    second = parse(metrics.render()[0].decode())
    assert "streamhouse_api_export_bucket_bytes" not in second
    assert bg_calls == 1

    release.set()
    deadline = time.monotonic() + 2.0
    while watch.bytes() is None and time.monotonic() < deadline:
        time.sleep(0.005)
    assert watch.bytes() == 3_000_000

    ready_text = metrics.render()[0].decode()
    parsed = parse(ready_text)
    assert _sample(parsed, "streamhouse_api_export_bucket_bytes") == 3_000_000.0

    # Cached before refresh_s=300 expires.
    now_mono[0] = 299.0
    assert (
        _sample(parse(metrics.render()[0].decode()), "streamhouse_api_export_bucket_bytes")
        == 3_000_000.0
    )
    assert bg_calls == 1

    # Failure logs api_metrics_source_failed and omits the metric cleanly.
    with capture_logs() as logs:
        mode = "fail"
        now_mono[0] = 301.0
        metrics.render()
        deadline = time.monotonic() + 2.0
        while watch.bytes() is not None and time.monotonic() < deadline:
            time.sleep(0.005)
        failed = parse(metrics.render()[0].decode())
    assert "streamhouse_api_export_bucket_bytes" not in failed
    assert any(
        entry["event"] == "api_metrics_source_failed"
        and entry["source"] == "export_bucket"
        and entry["error"] == "RuntimeError"
        for entry in logs
    )


# --- DuckPool slots & busy counter ---------------------------------------------------------------


def test_the_duckdb_slots_follow_both_pools(clock: FakeClock) -> None:
    queries = DuckPool(duck.connect, max_concurrent=4)
    exports = DuckPool(duck.connect, max_concurrent=1)
    try:
        metrics = ApiMetrics()
        metrics.register("duckdb", DuckPoolCollector({"queries": queries, "exports": exports}))

        idle = parse(metrics.render()[0].decode())
        assert _sample(idle, "streamhouse_api_duckdb_slots", pool="queries") == 4.0
        assert _sample(idle, "streamhouse_api_duckdb_slots", pool="exports") == 1.0
        assert _sample(idle, "streamhouse_api_duckdb_slots_in_use", pool="queries") == 0.0
        assert _sample(idle, "streamhouse_api_duckdb_slots_in_use", pool="exports") == 0.0

        with queries.cursor():
            active = parse(metrics.render()[0].decode())
            assert _sample(active, "streamhouse_api_duckdb_slots_in_use", pool="queries") == 1.0
            assert _sample(active, "streamhouse_api_duckdb_slots_in_use", pool="exports") == 0.0

        after = parse(metrics.render()[0].decode())
        assert _sample(after, "streamhouse_api_duckdb_slots_in_use", pool="queries") == 0.0
    finally:
        queries.close()
        exports.close()


def test_a_busy_pool_is_counted() -> None:
    pool = DuckPool(duck.connect, max_concurrent=1, wait_s=0.01)
    try:
        metrics = ApiMetrics()
        metrics.register("duckdb", DuckPoolCollector({"queries": pool}))
        with pool.cursor(), pytest.raises(PoolBusy), pool.cursor():
            pass

        assert pool.busy_count == 1
        parsed = parse(metrics.render()[0].decode())
        assert _sample(parsed, "streamhouse_api_duckdb_busy_total", pool="queries") == 1.0
    finally:
        pool.close()


# --- failing metric sources ----------------------------------------------------------------------


def test_a_failing_source_leaves_its_family_out_and_metrics_still_answers(
    clock: FakeClock,
) -> None:
    def refuse() -> sqlite3.Connection:
        raise sqlite3.OperationalError("database unreachable")

    broken_engine = create_engine("sqlite://", creator=refuse)
    with (
        api_context(clock, engine=broken_engine, metrics_token=METRICS_TOKEN) as ctx,
        TestClient(create_app(ctx)) as client,
        capture_logs() as logs,
    ):
        response = client.get("/metrics", headers=bearer(METRICS_TOKEN))

    assert response.status_code == 200
    parsed = parse(response.text)
    assert "streamhouse_api_export_jobs" not in parsed
    assert "streamhouse_api_export_oldest_pending_age_seconds" not in parsed
    assert _sample(parsed, "streamhouse_api_duckdb_slots", pool="queries") == 4.0
    assert _sample(parsed, "streamhouse_api_arrow_allocated_bytes") is not None
    assert any(
        entry["event"] == "api_metrics_source_failed"
        and entry["source"] == "export_queue"
        and entry["error"] == "OperationalError"
        for entry in logs
    )


def test_any_registered_collector_that_raises_logs_its_type_and_is_omitted() -> None:
    class BrokenCollector:
        def collect(self) -> Iterator[Any]:
            raise ValueError("broken collector")

    metrics = ApiMetrics()
    metrics.register("broken", BrokenCollector())
    metrics.register("arrow", ArrowCollector())

    with capture_logs() as logs:
        body, _ = metrics.render()

    parsed = parse(body.decode())
    assert _sample(parsed, "streamhouse_api_arrow_allocated_bytes") is not None
    assert any(
        entry["event"] == "api_metrics_source_failed"
        and entry["source"] == "broken"
        and entry["error"] == "ValueError"
        for entry in logs
    )
