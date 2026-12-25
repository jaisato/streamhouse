"""The app: its assembly, its errors as JSON, /health, /me, the operator's audit and the context."""

import ctypes
import json
import secrets
import shutil
import sqlite3
import sys
import threading
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path
from typing import Any, get_args

import _duckdb
import anyio.to_thread
import duckdb
import pyarrow
import pytest
from fastapi import HTTPException
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import Engine, create_engine, select, update
from sqlalchemy.exc import (
    IntegrityError,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    SQLAlchemyError,
)
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from structlog.testing import capture_logs

import streamhouse
from streamhouse.api import context as context_module
from streamhouse.api import health
from streamhouse.api.app import create_app
from streamhouse.api.audit import AuditAction, AuditLog, VerifyResult
from streamhouse.api.audit_anchors import S3AuditAnchors, write_anchor
from streamhouse.api.auth import Principal
from streamhouse.api.context import (
    ApiContext,
    build_context,
    duckdb_factory,
    export_duckdb_factory,
)
from streamhouse.api.db import audit_log
from streamhouse.api.errors import ApiError
from streamhouse.api.health import PROBE_TIMEOUT_S, ProbeResult
from streamhouse.api.keys import KeyStore
from streamhouse.api.migrate import HEAD
from streamhouse.api.personal import answers_personal_data
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.routes import admin
from streamhouse.api.security import LABEL_API_KEY, derive_subkey, generate_key
from streamhouse.api.sharing.exports import ExportRequest, TooManyExports
from streamhouse.api.sharing.grants import GrantRequest
from streamhouse.clock import SystemClock
from streamhouse.config import ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings
from streamhouse.lakehouse import duck
from tests.unit.api.support import (
    HOLDER,
    LAKEHOUSE_FIXTURES,
    ORGANISATION,
    FakeClock,
    FakeProbe,
    KeptAnchors,
    LockNotAvailable,
    api_context,
    bearer,
    holder_key,
    operator_key,
    third_party_key,
    thread_safe_engine,
)

# --- the app ----------------------------------------------------------------------------------


def test_the_app_is_named_versioned_and_holds_its_context(ctx: ApiContext) -> None:
    app = create_app(ctx)

    assert app.title == "streamhouse API"
    assert app.version == streamhouse.__version__
    assert app.state.ctx is ctx


def test_the_docs_are_swagger_ui_without_redoc(client: TestClient) -> None:
    docs = client.get("/docs")

    assert docs.status_code == 200
    assert "swagger-ui" in docs.text
    assert client.get("/redoc").status_code == 404
    assert client.get("/docs/oauth2-redirect").status_code == 404


def test_the_schema_declares_bearer_keys_on_the_routes_that_need_one(client: TestClient) -> None:
    response = client.get("/openapi.json")
    schema = response.json()

    assert "shk_" not in response.text
    assert schema["info"] == {"title": "streamhouse API", "version": streamhouse.__version__}
    assert schema["components"]["securitySchemes"]["HTTPBearer"]["scheme"] == "bearer"
    secured = {
        (path, method)
        for path, operations in schema["paths"].items()
        for method, operation in operations.items()
        if operation.get("security")
    }
    assert secured == {
        ("/me", "get"),
        ("/me/data", "get"),
        ("/me/data/schema", "get"),
        ("/me/sessions", "get"),
        ("/me/grants", "get"),
        ("/me/grants", "post"),
        ("/me/grants/{grant_id}", "delete"),
        ("/grants", "get"),
        ("/grants/{grant_id}/data", "get"),
        ("/grants/{grant_id}/sessions", "get"),
        ("/me/exports", "get"),
        ("/me/exports", "post"),
        ("/me/exports/{export_id}", "get"),
        ("/admin/audit", "get"),
        ("/admin/audit/verify", "post"),
    }
    assert {"/health", "/ready"} <= schema["paths"].keys()


def test_every_route_with_personal_data_answers_no_store_and_no_other_route_does(
    ctx: ApiContext,
) -> None:
    """The mark of a route with personal data sends ``no-store`` on each successful answer; an
    error carries no data, and the other routes none either, the schema included, which states a
    legal basis but holds no personal data."""
    app = create_app(ctx)
    marked = {
        (method, rc.route.path)
        for rc in iter_route_contexts(app.routes)
        if isinstance(rc.route, APIRoute) and answers_personal_data(rc.route) and rc.route.methods
        for method in rc.route.methods
    }
    holder, operator = bearer(holder_key(ctx)), bearer(operator_key(ctx))
    third_party = bearer(third_party_key(ctx))
    grant = ctx.grants.create(
        HOLDER,
        GrantRequest(grantee=ORGANISATION, scope=["sessions"], purpose="Gestión de la flota"),
        Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER),
    )
    revoked = ctx.grants.create(
        HOLDER,
        GrantRequest(grantee=ORGANISATION, scope=["sessions"], purpose="Gestión de la flota"),
        Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER),
    )
    new_grant = {"grantee": ORGANISATION, "scope": ["sessions"], "purpose": "Gestión de la flota"}
    export = ctx.exports.request(
        HOLDER,
        ExportRequest(types=["sessions"]),
        Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER),
    )
    bodies = {("POST", "/me/grants"): new_grant, ("POST", "/me/exports"): {}}
    personal = {
        ("GET", "/me"): ("/me", holder),
        ("GET", "/me/data"): ("/me/data?type=meter_values", holder),
        ("GET", "/me/sessions"): ("/me/sessions", holder),
        ("GET", "/me/grants"): ("/me/grants", holder),
        ("POST", "/me/grants"): ("/me/grants", holder),
        ("GET", "/grants"): ("/grants", third_party),
        ("GET", "/grants/{grant_id}/sessions"): (f"/grants/{grant.id}/sessions", third_party),
        ("GET", "/me/exports"): ("/me/exports", holder),
        ("POST", "/me/exports"): ("/me/exports", holder),
        ("GET", "/me/exports/{export_id}"): (f"/me/exports/{export.id}", holder),
        ("GET", "/admin/audit"): ("/admin/audit", operator),
    }

    with TestClient(app) as client:
        answers = {
            key: client.request(key[0], url, headers=headers, json=bodies.get(key))
            for key, (url, headers) in personal.items()
        }
        granted_records = client.get(
            f"/grants/{grant.id}/data?type=meter_values", headers=third_party
        )  # an error of a marked route: out of the grant's scope
        others = [
            client.get("/health"),
            client.get("/ready"),
            client.get("/metrics"),
            client.post("/admin/audit/verify", headers=operator),
            client.get("/me/data/schema", headers=holder),
            client.delete(f"/me/grants/{revoked.id}", headers=holder),
            client.get("/me"),  # an error of a marked route
            granted_records,
        ]

    assert {*personal, ("GET", "/grants/{grant_id}/data")} == marked
    for key, answer in answers.items():
        assert answer.status_code in {200, 201, 202}, key
        assert answer.headers.get("cache-control") == "no-store", key
    assert [answer.status_code for answer in others] == [200, 200, 404, 200, 200, 204, 401, 403]
    assert [answer.headers.get("cache-control") for answer in others] == [None] * 8


# --- /health ----------------------------------------------------------------------------------


def test_health_answers_without_asking_the_database_or_the_probes(clock: FakeClock) -> None:
    connections: list[None] = []

    def refuse() -> sqlite3.Connection:
        connections.append(None)
        raise sqlite3.OperationalError("the database is down")

    probe = FakeProbe("postgres", ok=False)
    broken = create_engine("sqlite://", creator=refuse)
    with (
        api_context(clock, engine=broken, probes=[probe]) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "version": streamhouse.__version__}
    assert connections == []
    assert probe.calls == []


def test_health_answers_head_with_its_status_and_no_body(client: TestClient) -> None:
    """``curl -I`` and many monitors ask with HEAD."""
    response = client.head("/health")

    assert response.status_code == 200
    assert response.content == b""


def _one_thread_in_the_pool() -> None:
    """Leave the pool of threads that runs the synchronous routes and dependencies one thread."""
    anyio.to_thread.current_default_thread_limiter().total_tokens = 1


def _threads_of_the_pool() -> int:
    return int(anyio.to_thread.current_default_thread_limiter().total_tokens)


@pytest.mark.parametrize("threads", [4, 16, 64])
def test_the_synchronous_routes_run_in_as_many_threads_as_the_settings_say(
    clock: FakeClock, threads: int
) -> None:
    """The threads that may hold a page at once are a setting, not anyio's 40."""
    with api_context(clock, request_threads=threads) as ctx, TestClient(create_app(ctx)) as client:
        assert client.portal is not None
        assert client.portal.call(_threads_of_the_pool) == threads


def test_the_app_logs_at_start_the_memory_pool_arrow_writes_with(clock: FakeClock) -> None:
    """compose asks for jemalloc; without it, Arrow would warn on stderr and fall back
    to mimalloc, and the memory measured would no longer hold: the log says which one is in use."""
    with capture_logs() as logs, api_context(clock) as ctx, TestClient(create_app(ctx)):
        pass

    (line,) = [log for log in logs if log["event"] == "api_arrow_memory_pool"]
    assert line["backend"] == pyarrow.default_memory_pool().backend_name


def test_the_installed_arrow_has_the_jemalloc_pool_compose_asks_for() -> None:
    """ARROW_DEFAULT_MEMORY_POOL=jemalloc (compose.yaml) needs a pyarrow built with jemalloc."""
    assert pyarrow.jemalloc_memory_pool().backend_name == "jemalloc"


def test_the_export_worker_starts_and_stops_with_the_app(clock: FakeClock) -> None:
    connections: list[duckdb.DuckDBPyConnection] = []

    def connect() -> duckdb.DuckDBPyConnection:
        connections.append(duck.connect())
        return connections[-1]

    pool = DuckPool(connect, 1)
    with pool.cursor():  # its connection made, to see it closed
        pass

    with api_context(clock, export_pool=pool) as ctx:
        worker = ctx.export_worker
        assert worker is not None
        assert not worker.alive

        with TestClient(create_app(ctx)) as client:
            assert worker.alive
            assert client.get("/health").status_code == 200
            assert worker.alive

        assert not worker.alive
        [con] = connections
        with pytest.raises(duckdb.ConnectionException):
            con.execute("SELECT 1")


def test_an_app_without_an_export_worker_starts_none(ctx: ApiContext) -> None:
    before = {thread.name for thread in threading.enumerate()}

    with TestClient(create_app(ctx)):
        running = {thread.name for thread in threading.enumerate()}

    assert ctx.export_worker is None
    assert "export-worker" not in running - before


def test_health_answers_while_the_pool_of_threads_is_busy(clock: FakeClock) -> None:
    """/ready waits for its probes in a thread of the pool, as every synchronous route does;
    /health takes none, so slow probes cannot make the healthcheck of compose time out."""
    release = threading.Event()
    held = FakeProbe("postgres", release=release)
    answered: list[int] = []
    with (
        capture_logs(),
        api_context(clock, probes=[held], probe_timeout_s=30) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        assert client.portal is not None
        client.portal.call(_one_thread_in_the_pool)
        busy = threading.Thread(target=client.get, args=("/ready",))
        busy.start()
        try:
            assert held.entered.wait(5)  # /ready holds the only thread of the pool
            health = threading.Thread(
                target=lambda: answered.append(client.get("/health").status_code)
            )
            health.start()
            health.join(2)
            waiting = health.is_alive()
        finally:
            release.set()
            busy.join(10)
            health.join(10)

    assert waiting is False
    assert answered == [200]


# --- /me --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("key_of", "role", "subject"),
    [
        (holder_key, "holder", HOLDER),
        (third_party_key, "third_party", ORGANISATION),
        (operator_key, "operator", None),
    ],
)
def test_me_describes_the_key_of_any_role_and_its_rate_limit(
    client: TestClient,
    ctx: ApiContext,
    key_of: Callable[[ApiContext], Any],
    role: str,
    subject: str | None,
) -> None:
    key = key_of(ctx)

    response = client.get("/me", headers=bearer(key))

    assert response.status_code == 200
    assert response.json() == {
        "key_id": key.key_id,
        "role": role,
        "subject": subject,
        "rate_limit": {"per_minute": 120, "burst": 30},
    }


# --- /admin/audit -----------------------------------------------------------------------------


def test_the_operator_reads_the_newest_audit_rows(client: TestClient, ctx: ApiContext) -> None:
    holder_key(ctx)
    third_party_key(ctx)
    key = operator_key(ctx)  # three keys created: three rows

    newest_two = client.get("/admin/audit", params={"limit": 2}, headers=bearer(key))
    every_row = client.get("/admin/audit", headers=bearer(key))

    assert newest_two.status_code == 200
    assert newest_two.json() == ctx.audit.recent(ctx.engine, 2)
    assert newest_two.json()[0]["details"] == {"key_id": key.key_id, "role": "operator"}
    assert [row["id"] for row in every_row.json()] == [3, 2, 1]


def test_the_operator_filters_the_audit_rows_and_pages_back_through_them(
    client: TestClient, ctx: ApiContext
) -> None:
    """Each filter keeps the rows equal to it, all of them at once, and ``before_id`` (the oldest id
    of a page) gives the page after it."""
    holder = holder_key(ctx)  # 1: key.created, about the holder
    third_party = third_party_key(ctx)  # 2: key.created
    key = operator_key(ctx)  # 3: key.created
    assert client.get("/me/sessions", headers=bearer(holder)).status_code == 200  # 4
    assert client.get("/me/sessions", headers=bearer(third_party)).status_code == 403  # 5

    def ids(**params: Any) -> list[int]:
        response = client.get("/admin/audit", params=params, headers=bearer(key))
        assert response.status_code == 200, response.text
        return [row["id"] for row in response.json()]

    assert ids() == [5, 4, 3, 2, 1]
    assert ids(action="key.created") == [3, 2, 1]
    assert ids(action="access.denied") == [5]
    assert ids(holder=HOLDER) == [4, 1]
    assert ids(actor_key_id=holder.key_id) == [4]
    assert ids(actor_key_id=third_party.key_id, action="access.denied") == [5]
    assert ids(actor_key_id=third_party.key_id, action="sessions.read") == []
    assert ids(action="key.created", before_id=3) == [2, 1]
    assert ids(before_id=1) == []
    # A walk back through the log, two rows a page, each from the oldest id of the one before.
    pages, before = [], None
    while page := ids(limit=2, **({} if before is None else {"before_id": before})):
        pages.append(page)
        before = page[-1]
    assert pages == [[5, 4], [3, 2], [1]]


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("action", "key.deleted"),
        ("action", "KEY.CREATED"),
        ("actor_key_id", "0123456789ABCDEF"),
        ("actor_key_id", "0123"),
        ("holder", "a" * 63),
        ("holder", "acme-fleet"),
        ("before_id", "0"),
        ("before_id", "the-last"),
    ],
)
def test_an_audit_filter_out_of_its_values_is_an_invalid_request_that_does_not_echo_it(
    client: TestClient, ctx: ApiContext, name: str, value: str
) -> None:
    response = client.get("/admin/audit", params={name: value}, headers=bearer(operator_key(ctx)))

    assert (response.status_code, response.json()["error"]) == (422, "invalid_request")
    [problem] = response.json()["detail"]
    assert problem["loc"] == ["query", name]
    assert "input" not in problem


def test_the_actions_of_the_audit_filter_are_every_action_of_the_log() -> None:
    assert get_args(admin.AuditActionName) == tuple(AuditAction)


@pytest.mark.parametrize("limit", ["0", "501", "-7777", "999999", "lots-of-rows"])
def test_an_audit_limit_out_of_range_is_an_invalid_request_that_does_not_echo_it(
    client: TestClient, ctx: ApiContext, limit: str
) -> None:
    response = client.get(
        "/admin/audit", params={"limit": limit}, headers=bearer(operator_key(ctx))
    )

    assert response.status_code == 422
    body = response.json()
    assert body["error"] == "invalid_request"
    [problem] = body["detail"]
    assert problem["loc"] == ["query", "limit"]
    assert "input" not in problem
    if len(limit) > 3:
        assert limit not in response.text


def test_the_operator_verifies_the_chain(client: TestClient, ctx: ApiContext) -> None:
    holder_key(ctx)
    key = operator_key(ctx)

    response = client.post("/admin/audit/verify", headers=bearer(key))

    assert response.status_code == 200
    assert response.json() == asdict(ctx.audit.verify(ctx.engine))
    assert (response.json()["ok"], response.json()["rows"], response.json()["breaks"]) == (
        True,
        2,
        0,
    )


def test_the_operator_sees_every_break_of_the_chain(client: TestClient, ctx: ApiContext) -> None:
    holder_key(ctx)
    third_party_key(ctx)
    key = operator_key(ctx)
    with ctx.engine.begin() as conn:
        first, _, third = conn.execute(select(audit_log.c.id).order_by(audit_log.c.id)).scalars()
        conn.execute(
            update(audit_log).where(audit_log.c.id.in_([first, third])).values(outcome="error")
        )

    response = client.post("/admin/audit/verify", headers=bearer(key))

    assert response.status_code == 200
    assert response.json() == {
        "ok": False,
        "rows": 0,
        "head_hash": None,
        "first_broken_id": first,
        "reason": "row_hash_mismatch",
        "breaks": 2,
        "anchor_date": None,
        "anchor_ok": None,
        "anchor_consulted": False,  # a context without anchors to read
    }


def test_the_operator_verifies_the_chain_against_its_newest_anchor(clock: FakeClock) -> None:
    kept = KeptAnchors()
    with api_context(clock, anchors=kept) as ctx, TestClient(create_app(ctx)) as client:
        key = operator_key(ctx)
        holder_key(ctx)
        write_anchor(ctx.audit, ctx.engine, kept, clock.now())
        third_party_key(ctx)  # after the anchor: the tail it does not cover

        response = client.post("/admin/audit/verify", headers=bearer(key))

    assert response.status_code == 200
    answer = response.json()
    assert (answer["ok"], answer["rows"], answer["reason"]) == (True, 3, None)
    assert (answer["anchor_date"], answer["anchor_ok"]) == ("2026-11-10", True)
    assert answer["anchor_consulted"] is True


@pytest.mark.parametrize(
    ("unavailable", "consulted"), [(False, True), (True, False)], ids=["none-yet", "store-down"]
)
def test_the_operator_sees_whether_the_anchors_could_be_consulted(
    clock: FakeClock, unavailable: bool, consulted: bool
) -> None:
    """No anchor yet and a store that did not answer both leave the chain checked alone, and ok;
    the answer tells them apart."""
    kept = KeptAnchors()
    kept.unavailable = unavailable
    with api_context(clock, anchors=kept) as ctx, TestClient(create_app(ctx)) as client:
        key = operator_key(ctx)

        response = client.post("/admin/audit/verify", headers=bearer(key))

    assert response.status_code == 200
    answer = response.json()
    assert (answer["ok"], answer["anchor_date"], answer["anchor_ok"]) == (True, None, None)
    assert answer["anchor_consulted"] is consulted


def test_the_operator_sees_an_anchor_that_holds_no_anchor_as_a_failed_verification(
    clock: FakeClock,
) -> None:
    kept = KeptAnchors()
    kept.unreadable = clock.now().date()
    with api_context(clock, anchors=kept) as ctx, TestClient(create_app(ctx)) as client:
        key = operator_key(ctx)

        response = client.post("/admin/audit/verify", headers=bearer(key))

    assert response.status_code == 200
    answer = response.json()
    assert (answer["ok"], answer["reason"], answer["first_broken_id"], answer["breaks"]) == (
        False,
        "anchor_unreadable",
        None,
        0,
    )
    assert (answer["anchor_date"], answer["anchor_ok"]) == ("2026-11-10", False)


def test_the_operator_sees_a_chain_cut_from_its_end_past_its_anchor(clock: FakeClock) -> None:
    kept = KeptAnchors()
    with api_context(clock, anchors=kept) as ctx, TestClient(create_app(ctx)) as client:
        key = operator_key(ctx)
        holder_key(ctx)
        anchor = write_anchor(ctx.audit, ctx.engine, kept, clock.now())
        assert anchor is not None
        with ctx.engine.begin() as conn:
            conn.execute(audit_log.delete().where(audit_log.c.id >= anchor.head_id))
        head = ctx.audit.verify(ctx.engine).head_hash  # whole, one row shorter

        response = client.post("/admin/audit/verify", headers=bearer(key))

    assert response.status_code == 200
    assert head is not None
    assert response.json() == {
        "ok": False,
        "rows": 1,
        "head_hash": head,
        "first_broken_id": None,
        "reason": "anchor_mismatch",
        "breaks": 0,
        "anchor_date": "2026-11-10",
        "anchor_ok": False,
        "anchor_consulted": True,
    }


@pytest.mark.parametrize("tampered", ["[1, 2]", '"edited"', "7", "null"])
def test_a_row_edited_so_that_its_details_are_no_object_is_still_shown(
    client: TestClient, ctx: ApiContext, tampered: str
) -> None:
    """The operator reads the log when something is wrong with it: a row edited by hand must not
    turn the read into a 500."""
    key = operator_key(ctx)
    with ctx.engine.begin() as conn:
        conn.exec_driver_sql("UPDATE audit_log SET details = ?", (tampered,))

    response = client.get("/admin/audit", headers=bearer(key))

    assert response.status_code == 200
    assert response.json()[0]["details"] == json.loads(tampered)


def test_a_row_edited_so_that_its_actor_role_is_no_role_is_still_shown(
    client: TestClient, ctx: ApiContext
) -> None:
    """The column takes any text (no constraint holds it, unlike ``outcome``), and so do the model
    and the document: a row edited by hand is still shown as it is."""
    key = operator_key(ctx)
    with ctx.engine.begin() as conn:
        conn.exec_driver_sql("UPDATE audit_log SET actor_role = 'root'")

    response = client.get("/admin/audit", headers=bearer(key))

    assert response.status_code == 200
    assert response.json()[0]["actor_role"] == "root"


def _spy_on_verify(ctx: ApiContext, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Record the batch of each verification of ``ctx``'s log, which still walks the chain."""
    batches: list[int] = []
    verify = ctx.audit.verify

    def spy(engine: Engine, *, batch: int = 10_000, **options: Any) -> VerifyResult:
        batches.append(batch)
        return verify(engine, batch=batch, **options)

    monkeypatch.setattr(ctx.audit, "verify", spy)
    return batches


def test_the_verification_over_http_reads_a_thousand_rows_at_a_time(
    client: TestClient, ctx: ApiContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tenth of the CLI's batch: about 3 MB at the peak instead of 33, in the process that
    serves the API's requests."""
    batches = _spy_on_verify(ctx, monkeypatch)

    response = client.post("/admin/audit/verify", headers=bearer(operator_key(ctx)))

    assert response.status_code == 200
    assert batches == [1_000]


def test_a_verification_while_another_runs_is_refused_as_busy(
    client: TestClient, ctx: ApiContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One at a time: each holds a connection and memory for as long as the chain is long."""
    headers = bearer(operator_key(ctx))
    entered, release = threading.Event(), threading.Event()
    verify = ctx.audit.verify

    def slow_verify(engine: Engine, *, batch: int = 10_000, **options: Any) -> VerifyResult:
        entered.set()
        release.wait(5)
        return verify(engine, batch=batch, **options)

    monkeypatch.setattr(ctx.audit, "verify", slow_verify)
    first: list[int] = []
    running = threading.Thread(
        target=lambda: first.append(client.post("/admin/audit/verify", headers=headers).status_code)
    )
    running.start()
    try:
        assert entered.wait(5)
        second = client.post("/admin/audit/verify", headers=headers)
    finally:
        release.set()
        running.join(10)
    after = client.post("/admin/audit/verify", headers=headers)

    assert second.status_code == 503
    assert second.headers["retry-after"] == "5"
    assert second.json()["error"] == "busy"
    assert first == [200]
    assert after.status_code == 200  # the first let go of its turn


def test_a_verification_that_fails_lets_go_of_its_turn(
    client: TestClient, ctx: ApiContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    headers = bearer(operator_key(ctx))
    verify = ctx.audit.verify
    calls: list[None] = []

    def failing_once(engine: Engine, *, batch: int = 10_000, **options: Any) -> VerifyResult:
        calls.append(None)
        if len(calls) == 1:
            raise PoolTimeoutError("QueuePool limit of size 5 overflow 10 reached")
        return verify(engine, batch=batch, **options)

    monkeypatch.setattr(ctx.audit, "verify", failing_once)

    with capture_logs():
        failed = client.post("/admin/audit/verify", headers=headers)
    again = client.post("/admin/audit/verify", headers=headers)

    assert (failed.status_code, failed.json()["error"]) == (503, "database_unavailable")
    assert again.status_code == 200


# --- errors -----------------------------------------------------------------------------------


def test_a_route_that_does_not_exist_is_not_found(client: TestClient) -> None:
    response = client.get("/nowhere")

    assert response.status_code == 404
    assert response.json() == {"error": "not_found", "detail": None}


def test_a_path_with_a_trailing_slash_is_not_found_rather_than_redirected(
    client: TestClient, ctx: ApiContext
) -> None:
    """A redirect would come before authentication, without the API's error body, and behind a
    misconfigured proxy would send the client to repeat its key over plain HTTP."""
    response = client.get("/me/", headers=bearer(holder_key(ctx)), follow_redirects=False)

    assert response.status_code == 404
    assert response.json() == {"error": "not_found", "detail": None}
    assert "location" not in response.headers


@pytest.mark.parametrize(("path", "allowed"), [("/ready", {"GET"}), ("/health", {"GET", "HEAD"})])
def test_a_method_the_route_lacks_is_not_allowed(
    client: TestClient, path: str, allowed: set[str]
) -> None:
    """The 405 lists every method the route takes: /health takes HEAD too (RFC 9110)."""
    response = client.delete(path)

    assert response.status_code == 405
    assert response.json() == {"error": "method_not_allowed", "detail": None}
    assert {method.strip() for method in response.headers["allow"].split(",")} == allowed


def test_an_http_exception_keeps_a_detail_of_its_own(ctx: ApiContext) -> None:
    app = create_app(ctx)

    @app.get("/taken")
    def taken() -> None:
        raise HTTPException(409, detail="that name is taken")

    response = TestClient(app).get("/taken")

    assert response.status_code == 409
    assert response.json() == {"error": "conflict", "detail": "that name is taken"}


def test_an_api_error_answers_with_its_status_code_detail_and_headers(ctx: ApiContext) -> None:
    app = create_app(ctx)

    @app.get("/teapot")
    def teapot() -> None:
        raise ApiError(418, "teapot", {"brews": ["tea"]}, headers={"X-Brew": "tea"})

    response = TestClient(app).get("/teapot")

    assert response.status_code == 418
    assert response.json() == {"error": "teapot", "detail": {"brews": ["tea"]}}
    assert response.headers["x-brew"] == "tea"


def test_an_unexpected_error_is_a_500_that_tells_nothing_but_the_request_id(
    ctx: ApiContext,
) -> None:
    app = create_app(ctx)

    @app.get("/boom")
    def boom() -> None:
        raise RuntimeError("secreto")

    with capture_logs() as logs:
        response = TestClient(app, raise_server_exceptions=False).get("/boom")

    request_id = response.headers["x-request-id"]
    assert response.status_code == 500
    assert response.json() == {"error": "internal_error", "detail": {"request_id": request_id}}
    assert "secreto" not in response.text
    [error] = [log for log in logs if log["event"] == "api_internal_error"]
    assert (error["request_id"], error["error"], error["log_level"]) == (
        request_id,
        "RuntimeError",
        "error",
    )
    [line] = [log for log in logs if log["event"] == "api_request"]
    assert (line["status"], line["request_id"]) == (500, request_id)


# --- a database that does not answer ----------------------------------------------------------


def test_a_database_that_does_not_answer_is_unavailable_even_to_authenticate(
    clock: FakeClock,
) -> None:
    def refuse() -> sqlite3.Connection:
        raise sqlite3.OperationalError("could not connect to db.internal:5432 as streamhouse")

    broken = create_engine("sqlite://", creator=refuse)
    with (
        api_context(clock, engine=broken) as ctx,
        TestClient(create_app(ctx)) as client,
        capture_logs() as logs,
    ):
        me = client.get("/me", headers=bearer(generate_key()))
        health = client.get("/health")

    assert me.status_code == 503
    assert me.headers["retry-after"] == "5"
    assert me.json()["error"] == "database_unavailable"
    assert "db.internal" not in me.text
    assert "Error" not in me.text
    [unavailable] = [log for log in logs if log["event"] == "api_database_unavailable"]
    assert (unavailable["error"], unavailable["cause"], unavailable["request_id"]) == (
        "OperationalError",
        "OperationalError",  # the driver's own: sqlite3's here, psycopg's in production
        me.headers["x-request-id"],
    )
    assert "sqlstate" not in unavailable  # SQLite's errors have none
    assert "db.internal" not in str(unavailable)
    assert health.status_code == 200


@pytest.mark.parametrize(
    ("error", "fields"),
    [
        (
            OperationalError(
                "SELECT pg_advisory_xact_lock(7243)",
                {},
                LockNotAvailable("canceling statement due to lock timeout"),
            ),
            {"error": "OperationalError", "cause": "LockNotAvailable", "sqlstate": "55P03"},
        ),
        (
            PoolTimeoutError("QueuePool limit of size 5 overflow 10 reached"),
            {"error": "TimeoutError"},
        ),
    ],
    ids=["lock_timeout", "pool_timeout"],
)
def test_the_log_of_an_unavailable_database_tells_the_causes_apart_without_their_text(
    ctx: ApiContext, error: SQLAlchemyError, fields: dict[str, str]
) -> None:
    """A wrong password, a DNS failure, a connect timeout and a held lock are one 503 to the
    client; the log line tells them apart by the driver's type and SQLSTATE."""
    app = create_app(ctx)

    @app.get("/query")
    def query() -> None:
        raise error

    with capture_logs() as logs:
        response = TestClient(app).get("/query")

    assert response.status_code == 503
    [unavailable] = [log for log in logs if log["event"] == "api_database_unavailable"]
    told = {key: unavailable[key] for key in ("error", "cause", "sqlstate") if key in unavailable}
    assert told == fields
    for text in ("lock timeout", "QueuePool", "pg_advisory"):
        assert text not in str(unavailable)


@pytest.mark.parametrize(
    ("error", "status", "code"),
    [
        (
            InterfaceError("SELECT 1", {}, Exception("connection already closed")),
            503,
            "database_unavailable",
        ),
        (
            PoolTimeoutError("QueuePool limit of size 5 overflow 10 reached"),
            503,
            "database_unavailable",
        ),
        (
            ProgrammingError("SELECT nope", {}, Exception("syntax error at nope")),
            500,
            "internal_error",
        ),
        (IntegrityError("INSERT", {}, Exception("duplicate key")), 500, "internal_error"),
    ],
    ids=["interface", "pool_timeout", "programming", "integrity"],
)
def test_only_the_errors_of_a_database_that_does_not_answer_are_unavailable(
    ctx: ApiContext, error: SQLAlchemyError, status: int, code: str
) -> None:
    app = create_app(ctx)

    @app.get("/query")
    def query() -> None:
        raise error

    with capture_logs():
        response = TestClient(app, raise_server_exceptions=False).get("/query")

    assert response.status_code == status
    assert response.json()["error"] == code
    assert ("Retry-After" in response.headers) is (status == 503)
    for text in ("connection already closed", "QueuePool", "syntax error", "duplicate key"):
        assert text not in response.text


# --- the context ------------------------------------------------------------------------------


@pytest.fixture
def settings() -> tuple[ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings]:
    return (
        ApiSettings(
            key_pepper=SecretStr(secrets.token_hex(24)),
            rate_limit_per_minute=60,
            rate_limit_burst=2,
            duckdb_memory_limit="128MB",
            duckdb_threads=1,
            export_duckdb_memory_limit="64MB",
            export_poll_seconds=2.5,
            max_open_exports=2,
        ),
        DatabaseSettings(host="db.internal", password=SecretStr(secrets.token_hex(12))),
        S3Settings(
            access_key=SecretStr(secrets.token_hex(8)), secret_key=SecretStr(secrets.token_hex(16))
        ),
        StreamingLocationSettings(bucket="streaming-bucket"),
    )


def test_the_context_reaches_postgres_through_psycopg(
    settings: tuple[ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings],
) -> None:
    ctx = build_context(*settings)
    try:
        assert ctx.engine.url.drivername == "postgresql+psycopg"
        assert ctx.engine.url.host == "db.internal"
    finally:
        ctx.engine.dispose()


def test_the_context_is_built_from_the_settings(
    settings: tuple[ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    api, db, s3, location = settings
    engine = thread_safe_engine()
    monkeypatch.setattr(
        context_module, "make_engine", lambda given: engine if given is db else None
    )
    connected: list[S3Settings | None] = []
    read: list[tuple[str, list[Any]]] = []

    def connect(given: S3Settings | None = None) -> duckdb.DuckDBPyConnection:
        connected.append(given)
        con = duckdb.connect()
        con.execute("INSTALL httpfs")  # as the real one does with a store: the settings below are
        con.execute("LOAD httpfs")  # its own, and INSTALL first, or a clean machine has none
        return con

    def read_log(con: duckdb.DuckDBPyConnection, uri: str) -> None:
        limits = (
            "SELECT current_setting('TimeZone'), current_setting('memory_limit'),"
            " current_setting('threads'), current_setting('httpfs_connection_caching'),"
            " current_setting('http_timeout'), current_setting('http_retries')"
        )
        read.append((uri, list(con.execute(limits).fetchone() or ())))

    monkeypatch.setattr(duck, "connect", connect)
    monkeypatch.setattr(health, "read_log", read_log)
    pools: list[DuckPool] = []
    slots: list[int] = []

    def pool(factory: Callable[[], duckdb.DuckDBPyConnection], max_concurrent: int) -> DuckPool:
        slots.append(max_concurrent)
        pools.append(DuckPool(factory, max_concurrent))
        return pools[-1]

    monkeypatch.setattr(context_module, "DuckPool", pool)

    ctx = build_context(api, db, s3, location)

    assert ctx.settings is api
    # The pool of the queries, and the export worker's own of one slot.
    assert slots == [api.max_concurrent_queries, 1]
    assert ctx.sources == DataSources.from_settings(location)
    assert ctx.engine is engine
    assert isinstance(ctx.clock, SystemClock)
    assert isinstance(ctx.audit, AuditLog)
    assert ctx.audit.clock is ctx.clock
    # The chain is verified against its anchors in the quality bucket (none read yet).
    assert isinstance(ctx.anchors, S3AuditAnchors)
    assert ctx.anchors.bucket == s3.quality_bucket
    # The grants are kept in the same database and audited in the same log.
    made = ctx.grants.create(
        HOLDER,
        GrantRequest(grantee=ORGANISATION, scope=["sessions"], purpose="Gestión de la flota"),
        Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER),
    )
    assert ctx.audit.recent(engine, 1)[0]["grant_id"] == str(made.id)
    assert ctx.probe_timeout_s == PROBE_TIMEOUT_S
    assert (ctx.readiness.probes, ctx.readiness.timeout_s) == (tuple(ctx.probes), PROBE_TIMEOUT_S)
    # The keys are hashed with the subkey of the pepper, as the CLI's keys are.
    key, record = ctx.keys.create("operator", None, "on call")
    same_pepper = KeyStore(engine, derive_subkey(api.key_pepper, LABEL_API_KEY), ctx.clock)
    assert same_pepper.authenticate(str(key)) == record
    # The limiter follows the settings: a burst of 2.
    assert [ctx.limiter.check("k").allowed for _ in range(3)] == [True, True, False]
    # The probes: the database at the head revision, then the sessions in the streaming bucket,
    # read on the connection of the pool of the queries, made once.
    assert [probe() for probe in [*ctx.probes, ctx.probes[1]]] == [
        ProbeResult("postgres", True, f"revision {HEAD}"),
        ProbeResult("lakehouse", False, "no Delta table"),
        ProbeResult("lakehouse", False, "no Delta table"),
    ]
    with ctx.duck.cursor():
        pass
    assert connected == [s3]
    # In UTC, within the API's limits of DuckDB (128MB is 122.0 MiB to DuckDB), reusing its
    # connections to the store from one file to the next, and giving up on a store
    # that does not answer after 3 s and one retry.
    limits = ["UTC", "122.0 MiB", 1, True, 3, 1]
    assert read == [("s3://streaming-bucket/aggregates/charging_sessions", limits)] * 2
    # The exports are queued in the same database and audited in the same log.
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER)
    queued = ctx.exports.request(HOLDER, ExportRequest(types=["sessions"]), actor)
    assert ctx.audit.recent(engine, 1)[0]["details"]["export_id"] == str(queued.id)
    ctx.exports.request(HOLDER, ExportRequest(), actor)
    with pytest.raises(TooManyExports, match="2 exports"):  # max_open_exports of the settings
        ctx.exports.request(HOLDER, ExportRequest(), actor)
    # The worker: not started yet, polling as the settings say, on a DuckDB of its own made by
    # the same factory (in UTC, the same network settings) within its own memory limit (64MB is
    # 61.0 MiB to DuckDB), with nowhere to spill and uploads in parts of about 5 MiB, four at most
    # in flight.
    worker = ctx.export_worker
    assert worker is not None
    assert (worker.alive, worker.poll_seconds) == (False, 2.5)
    with pools[1].cursor() as con:
        read_log(con, "worker")
        own = con.execute(
            "SELECT current_setting('temp_directory'), current_setting('s3_uploader_max_filesize'),"
            " current_setting('s3_uploader_thread_limit')"
        ).fetchone()
    assert read[-1] == ("worker", ["UTC", "61.0 MiB", 1, True, 3, 1])
    assert own == ("", "50GB", 4)
    assert connected == [s3, s3]
    worker.stop()
    ctx.duck.close()
    engine.dispose()


def test_a_context_without_the_export_worker_has_no_pool_for_it(
    settings: tuple[ApiSettings, DatabaseSettings, S3Settings, StreamingLocationSettings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    api, db, s3, location = settings
    slots: list[int] = []

    def pool(factory: Callable[[], duckdb.DuckDBPyConnection], max_concurrent: int) -> DuckPool:
        slots.append(max_concurrent)
        return DuckPool(factory, max_concurrent)

    monkeypatch.setattr(context_module, "DuckPool", pool)

    ctx = build_context(api.model_copy(update={"export_worker_enabled": False}), db, s3, location)

    assert ctx.export_worker is None
    assert slots == [api.max_concurrent_queries]
    ctx.engine.dispose()


def test_a_connection_of_the_pool_sees_a_new_commit_on_its_next_query(tmp_path: Path) -> None:
    """A table copied without its last commit has no rows; once the commit is back, the next query
    on the same connection of the pool reads them. The table is local, so neither
    ``httpfs_connection_caching`` nor any cache of HTTP takes part: this only guards
    against a cache of a table's snapshot in DuckDB or delta-kernel. That the store's new files are
    read on the next query is shown by the measure in the stack: docs/api.md, «Lo verificado en el
    acceso a los datos (PR 14)», row «`live` con una sesión en curso» (12 samples with the final
    image, 1.5-16.9 s)."""
    source = LAKEHOUSE_FIXTURES / "silver" / "meter_values"
    table = tmp_path / "meter_values"
    shutil.copytree(source, table)
    last = sorted((table / "_delta_log").glob("*.json"))[-1]
    hidden = tmp_path / last.name
    last.rename(hidden)
    settings = ApiSettings(key_pepper=SecretStr(secrets.token_hex(24)))
    store = S3Settings(
        endpoint="http://127.0.0.1:1",  # nothing listens: the table is local
        access_key=SecretStr(secrets.token_hex(8)),
        secret_key=SecretStr(secrets.token_hex(16)),
    )
    pool = DuckPool(duckdb_factory(settings, store), max_concurrent=1)
    query = "SELECT count(*) FROM delta_scan(?)"
    try:
        with pool.cursor() as con:
            before = con.execute(query, [str(table)]).fetchone()
        hidden.rename(last)
        with pool.cursor() as con:
            after = con.execute(query, [str(table)]).fetchone()
    finally:
        pool.close()

    plain = duck.connect()
    try:
        expected = duck.count_rows(plain, str(source))
    finally:
        plain.close()
    assert before == (0,)
    assert after == (expected,)


def _allocator_purges_in_the_background() -> bool:
    """Whether the jemalloc built into DuckDB has its background thread on, read from it.

    The thread is the process's, not a connection's: ``background_thread`` through the
    ``duckdb_je_mallctl`` that DuckDB's library exports.
    """
    mallctl = ctypes.CDLL(_duckdb.__file__).duckdb_je_mallctl
    mallctl.argtypes = [
        ctypes.c_char_p,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.c_void_p,
        ctypes.c_size_t,
    ]
    mallctl.restype = ctypes.c_int
    value, size = ctypes.c_bool(), ctypes.c_size_t(ctypes.sizeof(ctypes.c_bool))
    assert mallctl(b"background_thread", ctypes.byref(value), ctypes.byref(size), None, 0) == 0
    return value.value


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="duckdb_je_mallctl is only there where DuckDB is built with its jemalloc: Linux",
)
@pytest.mark.parametrize("first", ["queries", "exports"])
def test_each_duckdb_of_the_service_leaves_the_allocator_purging_in_the_background(
    first: str,
) -> None:
    """DuckDB's jemalloc gives back to the system what DuckDB lets go only while its background
    thread runs, which ``allocator_background_threads`` starts. Each new instance of DuckDB
    applies its own value of the setting to the whole process as it opens (``false`` unless set),
    and the export worker's opens whenever the first export comes: both instances of the service
    set it, so it holds whichever opens last."""
    settings = ApiSettings(key_pepper=SecretStr(secrets.token_hex(24)), _env_file=None)
    store = S3Settings(
        endpoint="http://127.0.0.1:1",  # nothing listens, and nothing here asks the store
        access_key=SecretStr(secrets.token_hex(8)),
        secret_key=SecretStr(secrets.token_hex(16)),
        _env_file=None,
    )
    pools = {
        "queries": DuckPool(duckdb_factory(settings, store), max_concurrent=1),
        "exports": DuckPool(export_duckdb_factory(settings, store), max_concurrent=1),
    }
    try:
        for name in sorted(pools, key=lambda name: name != first):
            with pools[name].cursor() as con:
                con.execute("SELECT 1").fetchall()  # opens the instance
        purging = _allocator_purges_in_the_background()
        each: dict[str, Any] = {}
        for name, pool in pools.items():
            with pool.cursor() as con:
                each[name] = con.execute(
                    "SELECT current_setting('allocator_background_threads')"
                ).fetchone()
    finally:
        for pool in pools.values():
            pool.close()

    assert each == {"queries": (True,), "exports": (True,)}
    assert purging is True
