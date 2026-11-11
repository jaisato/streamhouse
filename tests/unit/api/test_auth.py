"""Keys by role: Bearer only, 401 for anything else, then the rate limit, then 403 audited."""

import sqlite3
from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import Annotated, Any

import pytest
from fastapi import Depends
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event, func, insert, select
from structlog.testing import capture_logs

from streamhouse.api.app import create_app
from streamhouse.api.auth import Principal, require_role
from streamhouse.api.context import ApiContext
from streamhouse.api.db import audit_log
from streamhouse.api.security import generate_key
from tests.unit.api.conftest import START, FakeClock
from tests.unit.api.support import (
    LockNotAvailable,
    api_context,
    bearer,
    holder_key,
    operator_key,
    third_party_key,
)


@pytest.fixture
def ctx(clock: FakeClock) -> Iterator[ApiContext]:
    with api_context(clock) as ctx:
        yield ctx


@pytest.fixture
def client(ctx: ApiContext) -> Iterator[TestClient]:
    with TestClient(create_app(ctx)) as client:
        yield client


def audit_rows(engine: Engine) -> int:
    with engine.connect() as conn:
        rows: int = conn.execute(select(func.count()).select_from(audit_log)).scalar_one()
    return rows


# --- 401 --------------------------------------------------------------------------------------


def no_header(ctx: ApiContext) -> dict[str, str]:
    return {}


def basic_scheme(ctx: ApiContext) -> dict[str, str]:
    return {"Authorization": f"Basic {holder_key(ctx)}"}


def empty_bearer(ctx: ApiContext) -> dict[str, str]:
    return {"Authorization": "Bearer "}


def unknown_key(ctx: ApiContext) -> dict[str, str]:
    return bearer(generate_key())


def malformed_key(ctx: ApiContext) -> dict[str, str]:
    return bearer("shk_not-a-key")


def revoked_key(ctx: ApiContext) -> dict[str, str]:
    key = holder_key(ctx)
    ctx.keys.revoke(key.key_id)
    return bearer(key)


@pytest.mark.parametrize(
    "headers_of",
    [no_header, basic_scheme, empty_bearer, unknown_key, malformed_key, revoked_key],
)
def test_a_request_without_a_valid_key_is_unauthorized_and_not_told_why(
    client: TestClient, ctx: ApiContext, headers_of: Callable[[ApiContext], dict[str, str]]
) -> None:
    headers = headers_of(ctx)
    rows_before = audit_rows(ctx.engine)

    response = client.get("/me", headers=headers)
    without_any_key = client.get("/me")

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert response.json()["error"] == "unauthorized"
    assert response.json() == without_any_key.json()
    assert audit_rows(ctx.engine) == rows_before  # a 401 is only logged
    assert len(ctx.limiter) == 0  # and a key that did not authenticate never gets a bucket


@pytest.mark.parametrize("scheme", ["Bearer", "bearer", "BEARER", "bEaReR"])
def test_the_scheme_is_bearer_in_any_case(client: TestClient, ctx: ApiContext, scheme: str) -> None:
    key = holder_key(ctx)

    response = client.get("/me", headers={"Authorization": f"{scheme} {key}"})

    assert response.status_code == 200
    assert response.json()["key_id"] == key.key_id


# --- 403 --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("role", "key_of"), [("holder", holder_key), ("third_party", third_party_key)]
)
def test_a_role_that_may_not_use_a_route_is_forbidden_and_audited(
    client: TestClient, ctx: ApiContext, role: str, key_of: Callable[[ApiContext], Any]
) -> None:
    key = key_of(ctx)

    response = client.get("/admin/audit", headers=bearer(key))

    assert response.status_code == 403
    assert response.json()["error"] == "forbidden"
    [denied] = ctx.audit.recent(ctx.engine, 1)
    assert denied["action"] == "access.denied"
    assert denied["outcome"] == "denied"
    assert (denied["actor_key_id"], denied["actor_role"]) == (key.key_id, role)
    assert denied["request_id"] == response.headers["x-request-id"]
    assert denied["occurred_at"] == "2026-11-10T12:00:00.000000Z"  # the context's clock
    assert denied["holder"] is None
    assert denied["details"] == {
        "method": "GET",
        "path": "/admin/audit",
        "required_roles": ["operator"],
    }
    assert ctx.audit.verify(ctx.engine).ok


def test_a_route_open_to_several_roles_lets_each_of_them_in(ctx: ApiContext) -> None:
    app = create_app(ctx)

    @app.get("/fleet")
    def fleet(
        principal: Annotated[Principal, Depends(require_role("holder", "operator"))],
    ) -> dict[str, Any]:
        return {"role": principal.role, "subject": principal.subject}

    with TestClient(app) as client:
        holder = client.get("/fleet", headers=bearer(holder_key(ctx)))
        operator = client.get("/fleet", headers=bearer(operator_key(ctx)))
        third_party = client.get("/fleet", headers=bearer(third_party_key(ctx)))

    assert (holder.status_code, holder.json()["role"]) == (200, "holder")
    assert (operator.status_code, operator.json()) == (200, {"role": "operator", "subject": None})
    assert third_party.status_code == 403
    assert ctx.audit.recent(ctx.engine, 1)[0]["details"]["required_roles"] == [
        "holder",
        "operator",
    ]


# --- an access that cannot be audited is refused -------------------------------------------------


def fail_audit_inserts(engine: Engine) -> None:
    """Make every append to the audit log fail as a database that went away would."""

    @event.listens_for(engine, "do_execute")
    def _fail(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        if statement.startswith("INSERT INTO audit_log"):
            raise sqlite3.OperationalError("disk I/O error")


def fork_the_chain(engine: Engine) -> None:
    """Leave a row that already follows the head, as an append that read a stale head would."""
    head = b"\x0a" * 32
    row = {"occurred_at": START, "action": "data.read", "outcome": "allowed", "details": {}}
    with engine.begin() as conn:
        conn.execute(
            insert(audit_log).values(id=1000, prev_hash=b"\x01" * 32, row_hash=head, **row)
        )
        conn.execute(insert(audit_log).values(id=999, prev_hash=head, row_hash=b"\x0b" * 32, **row))


def time_out_on_the_chain_lock(engine: Engine) -> None:
    """Make every append fail as Postgres does when another transaction holds the chain's lock
    past the deadline (on SQLite there is no lock: the read of the head stands in for it)."""

    @event.listens_for(engine, "do_execute")
    def _fail(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        if statement.startswith("SELECT audit_log.row_hash"):
            raise LockNotAvailable("canceling statement due to lock timeout")


@pytest.mark.parametrize(
    ("break_the_audit", "error", "cause", "sqlstate"),
    [
        (fail_audit_inserts, "OperationalError", "OperationalError", None),
        (fork_the_chain, "IntegrityError", "IntegrityError", None),
        (time_out_on_the_chain_lock, "OperationalError", "LockNotAvailable", "55P03"),
    ],
    ids=["database_gone", "forked_chain", "chain_lock_timeout"],
)
def test_a_denial_that_cannot_be_audited_is_refused_as_unavailable(
    client: TestClient,
    ctx: ApiContext,
    break_the_audit: Callable[[Engine], None],
    error: str,
    cause: str,
    sqlstate: str | None,
) -> None:
    """Neither a 403 left unaudited nor a 500 with a trace: a 503 the client may retry."""
    key = holder_key(ctx)
    break_the_audit(ctx.engine)
    rows_before = audit_rows(ctx.engine)

    with capture_logs() as logs:
        response = client.get("/admin/audit", headers=bearer(key))

    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert response.json()["error"] == "audit_unavailable"
    assert "Error" not in response.text
    assert audit_rows(ctx.engine) == rows_before
    [failed] = [log for log in logs if log["event"] == "audit_append_failed"]
    assert (failed["action"], failed["error"], failed["cause"]) == ("access.denied", error, cause)
    assert failed.get("sqlstate") == sqlstate
    for text in ("disk I/O", "UNIQUE", "lock timeout"):  # the driver's text stays out of the log
        assert text not in str(failed)


# --- the rate limit ---------------------------------------------------------------------------


def test_the_31st_request_of_a_key_in_the_same_second_is_rate_limited(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    """120 a minute with a burst of 30: the 31st waits half a second, so it is told 1 s."""
    headers = bearer(holder_key(ctx))

    statuses = [client.get("/me", headers=headers).status_code for _ in range(30)]
    refused = client.get("/me", headers=headers)
    clock.advance(timedelta(milliseconds=500))
    later = client.get("/me", headers=headers)

    assert statuses == [200] * 30
    assert refused.status_code == 429
    assert refused.headers["retry-after"] == "1"
    assert refused.headers["x-ratelimit-remaining"] == "0"
    assert refused.json()["error"] == "rate_limited"
    assert later.status_code == 200


def test_each_key_has_a_limit_of_its_own(clock: FakeClock) -> None:
    with api_context(clock, burst=1) as ctx, TestClient(create_app(ctx)) as client:
        holder, operator = bearer(holder_key(ctx)), bearer(operator_key(ctx))

        assert client.get("/me", headers=holder).status_code == 200
        assert client.get("/me", headers=holder).status_code == 429
        assert client.get("/me", headers=operator).status_code == 200


@pytest.mark.parametrize("path", ["/health", "/ready", "/docs", "/openapi.json"])
def test_the_open_routes_need_no_key_and_spend_no_limit(clock: FakeClock, path: str) -> None:
    with api_context(clock, burst=1) as ctx, TestClient(create_app(ctx)) as client:
        statuses = [client.get(path).status_code for _ in range(3)]
        with_a_key = client.get(path, headers=bearer(holder_key(ctx)))

        assert statuses == [200] * 3
        assert with_a_key.status_code == 200
        assert len(ctx.limiter) == 0
