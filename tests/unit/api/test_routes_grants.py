"""Grants under ``/me/grants`` and a third party's reads under ``/grants``, over the fixtures.

A holder grants an organisation some of their data for a while, lists their grants with the state
of each and revokes them. The organisation lists the grants in force made to it and reads, under
each, the holder's records of its scope and their sessions, from its ``data_since`` on, with the
parameters and formats of the holder's own routes. The holder of a page is always the grant's, and
the grant is read again on every request: one revoked or expired stops serving at the next
request, a walk under way included. A grant that is another organisation's, revoked, expired or
unknown is a 404, the four alike and unaudited; a type outside the scope is a 403, audited as a
refusal. Every page read under a grant is audited as such, and its cursor continues no other walk.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import Engine, event
from structlog.testing import capture_logs

from streamhouse.api.app import create_app
from streamhouse.api.auth import Principal
from streamhouse.api.context import ApiContext
from streamhouse.api.portability.records import GRANT_SCOPES, SESSIONS, RecordType
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.routes import data as data_module
from streamhouse.api.security import ApiKey
from streamhouse.api.sharing.grants import Grant, GrantRequest
from tests.unit.api.support import (
    HOLDERS,
    LARGEST_PAGE,
    ORGANISATION,
    START,
    FakeClock,
    api_context,
    bearer,
    operator_key,
    stored_grant,
)

HOLDER_A: str = HOLDERS["HOLDER_A"]
HOLDER_B: str = HOLDERS["HOLDER_B"]
ROWS: dict[str, dict[str, int]] = HOLDERS["rows"]
SESSIONS_OF: dict[str, list[str]] = HOLDERS["sessions"]
RECORD_TYPES = [str(record_type) for record_type in RecordType]
OTHER_ORGANISATION = "otra-org"
PURPOSE = "Gestión de la flota: recargas, sesiones y pagos de los conductores"
#: The start of 2026-11-02 in UTC: before it, A has one session of 2026-11-01 (seven readings).
SECOND_DAY = "2026-11-02T00:00:00.000000Z"
#: A page that holds every row of a holder of the fixtures.
ALL = LARGEST_PAGE
MICROSECOND = timedelta(microseconds=1)


# --- helpers ----------------------------------------------------------------------------------


def holder_key(ctx: ApiContext, holder: str = HOLDER_A) -> ApiKey:
    key, _ = ctx.keys.create("holder", holder, "phone")
    return key


def organisation_key(ctx: ApiContext, organisation: str = ORGANISATION) -> ApiKey:
    key, _ = ctx.keys.create("third_party", organisation, "fleet manager")
    return key


def grant(
    ctx: ApiContext,
    holder: str = HOLDER_A,
    *,
    grantee: str = ORGANISATION,
    scope: tuple[str, ...] = GRANT_SCOPES,
    **changes: Any,
) -> Grant:
    """A grant of ``holder``'s, made through the store as the route makes it."""
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=holder)
    request = GrantRequest(grantee=grantee, scope=list(scope), purpose=PURPOSE, **changes)
    return ctx.grants.create(holder, request, actor)


def data_of(grant_id: UUID) -> str:
    return f"/grants/{grant_id}/data"


def sessions_of(grant_id: UUID) -> str:
    return f"/grants/{grant_id}/sessions"


def audit_rows(ctx: ApiContext, action: str | None = None) -> list[dict[str, Any]]:
    """The audit rows of ``action`` (all of them if ``None``), oldest first."""
    rows = reversed(ctx.audit.recent(ctx.engine, 500))
    return [row for row in rows if action is None or row["action"] == action]


def walk(client: TestClient, path: str, key: ApiKey, **params: Any) -> list[dict[str, Any]]:
    """The JSON pages of ``path`` for ``key``, from the first to the last by their cursors."""
    pages: list[dict[str, Any]] = []
    cursor = None
    while True:
        query = params if cursor is None else {**params, "cursor": cursor}
        response = client.get(path, params=query, headers=bearer(key))
        assert response.status_code == 200, response.text
        pages.append(response.json())
        cursor = pages[-1]["next_cursor"]
        if cursor is None:
            return pages


def view(found: Grant, status: str = "active") -> dict[str, Any]:
    """A grant as the API answers it."""
    return {
        "id": str(found.id),
        "holder": found.holder,
        "grantee": found.grantee,
        "scope": list(found.scope),
        "purpose": found.purpose,
        "data_since": None if found.data_since is None else found.data_since.isoformat(),
        "created_at": utc(found.created_at),
        "expires_at": utc(found.expires_at),
        "revoked_at": None if found.revoked_at is None else utc(found.revoked_at),
        "status": status,
    }


def utc(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def fail_audit_inserts(engine: Engine) -> None:
    """Make every append to the audit log fail as a database that went away would."""

    @event.listens_for(engine, "do_execute")
    def _fail(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        if statement.startswith("INSERT INTO audit_log"):
            raise sqlite3.OperationalError("disk I/O error")


# --- the holder grants, lists and revokes -----------------------------------------------------


def test_a_holder_grants_an_organisation_some_of_their_data_and_the_grant_is_audited(
    client: TestClient, ctx: ApiContext
) -> None:
    key = holder_key(ctx)
    body = {
        "grantee": ORGANISATION,
        "scope": ["meter_values", "sessions"],
        "purpose": PURPOSE,
        "data_since": "2026-11-02",
    }

    response = client.post("/me/grants", json=body, headers=bearer(key))

    assert response.status_code == 201, response.text
    assert response.headers["cache-control"] == "no-store"  # it names the holder
    made = response.json()
    stored = stored_grant(ctx.grants, UUID(made["id"]), HOLDER_A)
    assert stored is not None
    assert made == view(stored)
    assert made | {"id": None} == {
        "id": None,
        "holder": HOLDER_A,
        "grantee": ORGANISATION,
        "scope": ["meter_values", "sessions"],
        "purpose": PURPOSE,
        "data_since": "2026-11-02",
        "created_at": "2026-11-10T12:00:00.000000Z",
        "expires_at": "2026-12-10T12:00:00.000000Z",  # thirty days unless asked otherwise
        "revoked_at": None,
        "status": "active",
    }
    (created,) = audit_rows(ctx, "grant.created")
    assert created["request_id"] == response.headers["x-request-id"]
    assert (created["actor_key_id"], created["actor_role"]) == (key.key_id, "holder")
    assert (created["holder"], created["grant_id"]) == (HOLDER_A, made["id"])
    assert created["details"]["purpose"] == PURPOSE


@pytest.mark.parametrize(
    ("expires_in", "status"),
    [
        (timedelta(days=90), 201),
        (timedelta(days=90) + MICROSECOND, 422),
        (timedelta(0), 422),
        (-timedelta(days=1), 422),
    ],
    ids=["90-days", "90-days-and-a-microsecond", "now", "yesterday"],
)
def test_a_grant_expires_when_its_holder_asks_after_now_and_within_90_days(
    client: TestClient, ctx: ApiContext, expires_in: timedelta, status: int
) -> None:
    key = holder_key(ctx)
    expires_at = START + expires_in
    body = {"grantee": ORGANISATION, "scope": ["sessions"], "purpose": PURPOSE}
    before = len(audit_rows(ctx))

    response = client.post(
        "/me/grants", json={**body, "expires_at": expires_at.isoformat()}, headers=bearer(key)
    )

    assert response.status_code == status, response.text
    if status == 201:
        assert response.json()["expires_at"] == utc(expires_at)
        return
    assert response.json()["error"] == "invalid_request"
    [problem] = response.json()["detail"]
    assert (problem["type"], problem["loc"]) == ("value_error", ["body", "expires_at"])
    assert ctx.grants.for_holder(HOLDER_A) == []
    assert len(audit_rows(ctx)) == before


@pytest.mark.parametrize(
    ("changes", "field"),
    [
        ({"scope": []}, "scope"),
        ({"scope": ["status_notifications"]}, "scope"),
        ({"scope": ["sessions", "sessions"]}, "scope"),
        ({"grantee": "Acme Fleet"}, "grantee"),
        ({"purpose": "corto"}, "purpose"),
        ({"purpose": "Gestión de la flota\tde Cataluña"}, "purpose"),
        ({"purpose": "Gestión de la flota\u2028de Cataluña"}, "purpose"),
        ({"purpose": "Gestión de la flota \u202ede Cataluña"}, "purpose"),
        ({"purpose": "x" * 501}, "purpose"),
        ({"expires_at": "2026-12-01T00:00:00"}, "expires_at"),  # no zone: no instant
        ({"data_since": "yesterday"}, "data_since"),
        ({"holder": HOLDER_B}, "holder"),  # the holder is the key's, never the body's
    ],
    ids=[
        "empty-scope",
        "status-notifications",
        "repeated-scope",
        "grantee",
        "short-purpose",
        "tab-in-purpose",
        "line-separator-in-purpose",
        "override-of-direction-in-purpose",
        "long-purpose",
        "naive-expiry",
        "data-since",
        "holder",
    ],
)
def test_a_grant_out_of_its_values_is_an_invalid_request_that_writes_nothing(
    client: TestClient, ctx: ApiContext, changes: dict[str, Any], field: str
) -> None:
    key = holder_key(ctx)
    body = {"grantee": ORGANISATION, "scope": ["sessions"], "purpose": PURPOSE} | changes
    before = len(audit_rows(ctx))

    response = client.post("/me/grants", json=body, headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (422, "invalid_request")
    assert [problem["loc"] for problem in response.json()["detail"]] == [["body", field]]
    assert all("input" not in problem for problem in response.json()["detail"])
    assert ctx.grants.for_holder(HOLDER_A) == []
    assert len(audit_rows(ctx)) == before


def test_a_holder_lists_their_grants_newest_first_with_the_state_of_each(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    key, other = holder_key(ctx), holder_key(ctx, HOLDER_B)
    ended = grant(ctx, expires_at=START + timedelta(days=1))
    clock.advance(timedelta(days=2))
    revoked = grant(ctx, scope=("meter_values",))
    assert client.delete(f"/me/grants/{revoked.id}", headers=bearer(key)).status_code == 204
    clock.advance(timedelta(minutes=1))
    active = grant(ctx, grantee=OTHER_ORGANISATION, data_since=date(2026, 11, 2))
    of_b = grant(ctx, HOLDER_B)

    mine = client.get("/me/grants", headers=bearer(key))
    theirs = client.get("/me/grants", headers=bearer(other))

    assert mine.status_code == 200
    assert mine.headers["cache-control"] == "no-store"
    now_revoked = stored_grant(ctx.grants, revoked.id, HOLDER_A)
    assert now_revoked is not None
    assert mine.json() == [
        view(active),
        view(now_revoked, "revoked"),
        view(ended, "expired"),
    ]
    assert now_revoked.revoked_at == START + timedelta(days=2)
    assert theirs.json() == [view(of_b)]


def test_a_holder_revokes_a_grant_at_once_and_the_revocation_is_audited_once(
    client: TestClient, ctx: ApiContext
) -> None:
    key, organisation = holder_key(ctx), organisation_key(ctx)
    made = grant(ctx)
    assert client.get(sessions_of(made.id), headers=bearer(organisation)).status_code == 200

    first = client.delete(f"/me/grants/{made.id}", headers=bearer(key))
    again = client.delete(f"/me/grants/{made.id}", headers=bearer(key))
    after = client.get(sessions_of(made.id), headers=bearer(organisation))

    assert (first.status_code, first.content) == (204, b"")
    assert "cache-control" not in first.headers  # no body, so no personal data in it
    assert again.status_code == 204  # revoking a grant that ended changes nothing
    assert after.status_code == 404  # from the next request on
    (revoked,) = audit_rows(ctx, "grant.revoked")
    assert revoked["request_id"] == first.headers["x-request-id"]
    assert (revoked["actor_key_id"], revoked["holder"]) == (key.key_id, HOLDER_A)
    assert revoked["grant_id"] == str(made.id)


def test_another_holder_neither_sees_nor_revokes_a_grant_nor_learns_that_it_exists(
    client: TestClient, ctx: ApiContext
) -> None:
    key_b, organisation = holder_key(ctx, HOLDER_B), organisation_key(ctx)
    of_a = grant(ctx)

    listed = client.get("/me/grants", headers=bearer(key_b))
    revoked = client.delete(f"/me/grants/{of_a.id}", headers=bearer(key_b))
    unknown = client.delete(f"/me/grants/{uuid4()}", headers=bearer(key_b))

    assert (listed.status_code, listed.json()) == (200, [])
    assert (revoked.status_code, revoked.json()["error"]) == (404, "not_found")
    assert revoked.json() == unknown.json()
    assert stored_grant(ctx.grants, of_a.id, HOLDER_A) == of_a  # still in force
    assert client.get(sessions_of(of_a.id), headers=bearer(organisation)).status_code == 200
    assert audit_rows(ctx, "grant.revoked") == []


def test_a_grant_that_cannot_be_audited_is_neither_made_nor_revoked(ctx: ApiContext) -> None:
    """The change and its audit row are one transaction: whichever of them fails, nothing is done.
    The log says that a change failed, with the types and SQLSTATE of the error, not that the
    chain refused a row, which it may not have been."""
    key = holder_key(ctx)
    made = grant(ctx)
    fail_audit_inserts(ctx.engine)
    body = {"grantee": ORGANISATION, "scope": ["sessions"], "purpose": PURPOSE}

    with capture_logs() as logs, TestClient(create_app(ctx)) as client:
        created = client.post("/me/grants", json=body, headers=bearer(key))
        revoked = client.delete(f"/me/grants/{made.id}", headers=bearer(key))

    for response in (created, revoked):
        assert (response.status_code, response.json()["error"]) == (503, "audit_unavailable")
        assert response.headers["retry-after"] == "5"
    assert ctx.grants.for_holder(HOLDER_A) == [made]  # neither a new one nor a revocation
    failed = [log for log in logs if log["log_level"] == "error"]
    assert [(log["event"], log["action"], log["error"]) for log in failed] == [
        ("audited_change_failed", "grant.created", "OperationalError"),
        ("audited_change_failed", "grant.revoked", "OperationalError"),
    ]


@pytest.mark.parametrize(
    ("method", "path", "role"),
    [
        ("DELETE", "/me/grants/not-a-uuid", "holder"),
        ("GET", "/grants/not-a-uuid/data?type=meter_values", "third_party"),
        ("GET", "/grants/7/sessions", "third_party"),
    ],
)
def test_a_grant_id_that_is_no_uuid_is_an_invalid_request(
    client: TestClient, ctx: ApiContext, method: str, path: str, role: str
) -> None:
    key = holder_key(ctx) if role == "holder" else organisation_key(ctx)

    response = client.request(method, path, headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (422, "invalid_request")
    assert [problem["loc"] for problem in response.json()["detail"]] == [["path", "grant_id"]]


# --- the organisation lists and reads ---------------------------------------------------------


def test_an_organisation_lists_the_grants_in_force_made_to_it(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    ended = grant(ctx, expires_at=START + timedelta(hours=1))
    clock.advance(timedelta(hours=2))
    revoked = grant(ctx)
    ctx.grants.revoke(revoked.id, HOLDER_A, Principal("0123456789abcdef", "holder", HOLDER_A))
    of_a = grant(ctx, scope=("sessions",))
    clock.advance(timedelta(minutes=1))
    of_b = grant(ctx, HOLDER_B, data_since=date(2026, 11, 2))
    elsewhere = grant(ctx, grantee=OTHER_ORGANISATION)

    listed = client.get("/grants", headers=bearer(organisation_key(ctx)))
    other = client.get("/grants", headers=bearer(organisation_key(ctx, OTHER_ORGANISATION)))

    assert listed.status_code == 200
    assert listed.headers["cache-control"] == "no-store"
    assert listed.json() == [view(of_b), view(of_a)]
    assert other.json() == [view(elsewhere)]
    assert ended.id not in {UUID(found["id"]) for found in listed.json()}


@pytest.mark.parametrize("scope", GRANT_SCOPES)
@pytest.mark.parametrize("holder", [HOLDER_A, HOLDER_B], ids=["A", "B"])
def test_an_organisation_reads_under_a_grant_every_row_of_its_scope_and_only_its_holder_s(
    client: TestClient, ctx: ApiContext, holder: str, scope: str
) -> None:
    """The holder comes from the grant: a parameter that names another one changes nothing."""
    made = grant(ctx, holder)
    others = {"holder": HOLDER_B, "driver_pseudo_id": HOLDER_B, "subject": HOLDER_B}
    if scope == SESSIONS:
        path, params = sessions_of(made.id), {"limit": ALL, **others}
    else:
        path, params = data_of(made.id), {"type": scope, "limit": ALL, **others}

    response = client.get(path, params=params, headers=bearer(organisation_key(ctx)))

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    page = response.json()
    assert {row["driver_pseudo_id"] for row in page["data"]} == {holder}
    if scope == SESSIONS:
        assert [row["session_id"] for row in page["data"]] == SESSIONS_OF[holder]
    else:
        assert len(page["data"]) == ROWS[holder][scope]


def test_each_page_read_under_a_grant_is_audited_with_the_grant_and_its_holder(
    client: TestClient, ctx: ApiContext
) -> None:
    key = organisation_key(ctx)
    made = grant(ctx)

    pages = walk(client, data_of(made.id), key, type="meter_values", limit=30, format="json")
    sessions = client.get(sessions_of(made.id), headers=bearer(key))

    assert [len(page["data"]) for page in pages] == [30, 30, 27]
    reads = audit_rows(ctx, "grant.data.read")
    assert [row["details"]["rows"] for row in reads] == [30, 30, 27, 3]
    assert [row["details"]["type"] for row in reads] == ["meter_values"] * 3 + ["sessions"]
    assert reads[-1]["request_id"] == sessions.headers["x-request-id"]
    for row in reads:
        assert (row["grant_id"], row["holder"], row["outcome"]) == (
            str(made.id),
            HOLDER_A,
            "allowed",
        )
        assert (row["actor_key_id"], row["actor_role"]) == (key.key_id, "third_party")
    first, last = pages[0]["data"][0], pages[-1]["data"][-1]
    assert (reads[0]["details"]["first_instant"], reads[0]["details"]["first_id"]) == (
        first["event_time"],
        first["event_id"],
    )
    assert (reads[2]["details"]["last_instant"], reads[2]["details"]["last_id"]) == (
        last["event_time"],
        last["event_id"],
    )
    assert ctx.audit.verify(ctx.engine).ok


@pytest.mark.parametrize(
    ("path_of", "params"),
    [(data_of, {"type": "meter_values"}), (sessions_of, {})],
    ids=["data", "sessions"],
)
def test_the_largest_page_of_the_service_is_served_under_a_grant_and_one_row_more_is_invalid(
    client: TestClient,
    ctx: ApiContext,
    path_of: Callable[[UUID], str],
    params: dict[str, str],
) -> None:
    key = organisation_key(ctx)
    path = path_of(grant(ctx).id)

    largest = client.get(path, params={**params, "limit": LARGEST_PAGE}, headers=bearer(key))
    beyond = client.get(path, params={**params, "limit": LARGEST_PAGE + 1}, headers=bearer(key))

    assert largest.status_code == 200, largest.text
    assert beyond.status_code == 422
    assert beyond.json() == {
        "error": "invalid_request",
        "detail": [
            {
                "type": "less_than_equal",
                "loc": ["query", "limit"],
                "msg": f"Input should be less than or equal to {LARGEST_PAGE}",
                "ctx": {"le": LARGEST_PAGE},
            }
        ],
    }
    assert len(audit_rows(ctx, "grant.data.read")) == 1


# --- a grant that is not there for the organisation -------------------------------------------


Scope = tuple[str, ...]


def _another_organisation_s(ctx: ApiContext, clock: FakeClock, scope: Scope) -> tuple[UUID, ApiKey]:
    return grant(ctx, scope=scope).id, organisation_key(ctx, OTHER_ORGANISATION)


def _revoked(ctx: ApiContext, clock: FakeClock, scope: Scope) -> tuple[UUID, ApiKey]:
    made = grant(ctx, scope=scope)
    ctx.grants.revoke(made.id, HOLDER_A, Principal("0123456789abcdef", "holder", HOLDER_A))
    return made.id, organisation_key(ctx)


def _expired(ctx: ApiContext, clock: FakeClock, scope: Scope) -> tuple[UUID, ApiKey]:
    made = grant(ctx, scope=scope, expires_at=START + timedelta(hours=1))
    clock.advance(timedelta(hours=1))
    return made.id, organisation_key(ctx)


def _unknown(ctx: ApiContext, clock: FakeClock, scope: Scope) -> tuple[UUID, ApiKey]:
    return uuid4(), organisation_key(ctx)


Situation = Callable[[ApiContext, FakeClock, Scope], tuple[UUID, ApiKey]]


@pytest.mark.parametrize(
    "scope",
    [GRANT_SCOPES, ("payment_receipts",)],
    ids=["in-scope", "out-of-scope"],  # what is asked below: meter_values and the sessions
)
@pytest.mark.parametrize(
    "situation",
    [_another_organisation_s, _revoked, _expired, _unknown],
    ids=["another-organisation", "revoked", "expired", "unknown"],
)
def test_a_grant_not_in_force_for_the_organisation_is_not_found_whatever_the_reason(
    client: TestClient, ctx: ApiContext, clock: FakeClock, situation: Situation, scope: Scope
) -> None:
    """The same answer, body and all, whether it is another's, revoked, expired or unknown: the
    organisation learns nothing of a grant that is not its own in force. Nothing is audited. That
    comes before the scope: asked for what the grant does not cover, it is still a 404, never a
    403 that would tell the grant exists and what it covers."""
    grant_id, key = situation(ctx, clock, scope)
    before = len(audit_rows(ctx))

    answers = [
        client.get(data_of(grant_id), params={"type": "meter_values"}, headers=bearer(key)),
        client.get(sessions_of(grant_id), headers=bearer(key)),
    ]

    for response in answers:
        assert response.status_code == 404
        assert response.json() == {
            "error": "not_found",
            "detail": "no grant to you in force has that id",
        }
        assert "cache-control" not in response.headers
    assert len(audit_rows(ctx)) == before


@pytest.mark.parametrize(
    ("scope", "path", "asked"),
    [
        (("meter_values",), "data", "session_started"),
        (("meter_values", "payment_receipts"), "sessions", SESSIONS),
        (("sessions",), "data", "meter_values"),
    ],
    ids=["another-type", "sessions", "a-type-with-sessions-only"],
)
def test_a_type_outside_the_scope_is_out_of_scope_and_the_refusal_audited(
    client: TestClient, ctx: ApiContext, scope: tuple[str, ...], path: str, asked: str
) -> None:
    key = organisation_key(ctx)
    made = grant(ctx, scope=scope)
    url = sessions_of(made.id) if path == "sessions" else data_of(made.id)
    params = {} if path == "sessions" else {"type": asked}

    response = client.get(url, params=params, headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (403, "out_of_scope")
    (denied,) = audit_rows(ctx, "access.denied")
    assert (denied["outcome"], denied["request_id"]) == ("denied", response.headers["x-request-id"])
    assert (denied["actor_key_id"], denied["actor_role"]) == (key.key_id, "third_party")
    assert (denied["holder"], denied["grant_id"]) == (HOLDER_A, str(made.id))
    assert denied["details"] == {
        "method": "GET",
        "path": f"/grants/{{grant_id}}/{path}",
        "type": asked,
    }
    assert audit_rows(ctx, "grant.data.read") == []


def test_a_grant_revoked_between_two_pages_of_a_walk_stops_the_walk(
    client: TestClient, ctx: ApiContext
) -> None:
    """The grant is read again on every request: no page of it comes after its revocation."""
    key, holder = organisation_key(ctx), holder_key(ctx)
    made = grant(ctx)
    params = {"type": "meter_values", "limit": 10}
    first = client.get(data_of(made.id), params=params, headers=bearer(key))
    assert first.status_code == 200
    assert first.json()["next_cursor"] is not None

    assert client.delete(f"/me/grants/{made.id}", headers=bearer(holder)).status_code == 204
    second = client.get(
        data_of(made.id),
        params={**params, "cursor": first.json()["next_cursor"]},
        headers=bearer(key),
    )

    assert (second.status_code, second.json()["error"]) == (404, "not_found")
    assert len(audit_rows(ctx, "grant.data.read")) == 1


def test_a_grant_serves_until_a_microsecond_before_it_expires_and_not_at_its_expiry(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    key = organisation_key(ctx)
    made = grant(ctx)

    def statuses() -> list[int]:
        return [
            client.get(
                data_of(made.id), params={"type": "meter_values"}, headers=bearer(key)
            ).status_code,
            client.get(sessions_of(made.id), headers=bearer(key)).status_code,
            len(client.get("/grants", headers=bearer(key)).json()),
        ]

    clock.set(made.expires_at - MICROSECOND)
    before = statuses()
    clock.set(made.expires_at)
    at = statuses()

    assert (before, at) == ([200, 200, 1], [404, 404, 0])


def test_a_page_under_a_grant_that_cannot_be_audited_is_refused_with_no_data(
    client: TestClient, ctx: ApiContext
) -> None:
    key = organisation_key(ctx)
    made = grant(ctx)
    fail_audit_inserts(ctx.engine)

    answers = [
        client.get(data_of(made.id), params={"type": "meter_values"}, headers=bearer(key)),
        client.get(sessions_of(made.id), headers=bearer(key)),
    ]

    for response in answers:
        assert (response.status_code, response.headers["retry-after"]) == (503, "5")
        assert response.json() == {
            "error": "audit_unavailable",
            "detail": "the request could not be audited, so it was refused; try again later",
        }
        assert "cache-control" not in response.headers


# --- the grant read again before a page goes out ---------------------------------------------


def _around_the_page(monkeypatch: pytest.MonkeyPatch, after: Callable[[], None]) -> None:
    """Run ``after`` once each page has been read and written, before anything else happens."""
    render = data_module.render

    def rendered(page: Any, fmt: str) -> Any:
        response = render(page, fmt)
        after()
        return response

    monkeypatch.setattr(data_module, "render", rendered)


@pytest.mark.parametrize("what", ["data", "sessions"])
@pytest.mark.parametrize("ending", ["revoked", "expired"])
def test_a_grant_that_ends_while_its_page_is_read_gives_no_page_and_leaves_no_row(
    client: TestClient,
    ctx: ApiContext,
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
    ending: str,
    what: str,
) -> None:
    """The grant is looked for again once the page is written and before it is audited: one that
    was revoked, or expired, while the page was read gives the 404 of a grant not in force, with no
    data and no ``grant.data.read`` row."""
    key = organisation_key(ctx)
    made = grant(ctx)

    def end() -> None:
        if ending == "revoked":
            ctx.grants.revoke(made.id, HOLDER_A, Principal("0123456789abcdef", "holder", HOLDER_A))
        else:
            clock.set(made.expires_at)

    _around_the_page(monkeypatch, end)
    url = data_of(made.id) if what == "data" else sessions_of(made.id)
    params = {"type": "meter_values"} if what == "data" else {}

    response = client.get(url, params=params, headers=bearer(key))

    assert response.status_code == 404
    assert response.json() == {
        "error": "not_found",
        "detail": "no grant to you in force has that id",
    }
    assert audit_rows(ctx, "grant.data.read") == []


def test_a_grant_still_in_force_after_its_page_is_read_serves_the_page_audited_once(
    client: TestClient, ctx: ApiContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Looked for before reading and again after writing the page; the holder's own routes, which
    read under no grant, look for none."""
    key, holder = organisation_key(ctx), holder_key(ctx)
    made = grant(ctx)
    events: list[str] = []
    get_active = ctx.grants.get_active

    def looked_for(grant_id: UUID, grantee: str, now: datetime) -> Grant | None:
        events.append("grant")
        return get_active(grant_id, grantee, now)

    monkeypatch.setattr(ctx.grants, "get_active", looked_for)
    _around_the_page(monkeypatch, lambda: events.append("page"))

    granted = client.get(data_of(made.id), params={"type": "meter_values"}, headers=bearer(key))
    under_grant, events[:] = [*events], []
    own = client.get("/me/data", params={"type": "meter_values"}, headers=bearer(holder))

    assert (granted.status_code, own.status_code) == (200, 200)
    assert len(granted.json()["data"]) == ROWS[HOLDER_A]["meter_values"]
    assert under_grant == ["grant", "page", "grant"]
    assert events == ["page"]
    assert len(audit_rows(ctx, "grant.data.read")) == 1


# --- data_since -------------------------------------------------------------------------------


def test_data_since_cuts_the_rows_before_it_on_every_page_of_a_walk(
    client: TestClient, ctx: ApiContext
) -> None:
    key = organisation_key(ctx)
    made = grant(ctx, data_since=date(2026, 11, 2))

    pages = walk(client, data_of(made.id), key, type="meter_values", limit=10)
    started = client.get(data_of(made.id), params={"type": "session_started"}, headers=bearer(key))
    sessions = client.get(sessions_of(made.id), headers=bearer(key))

    rows = [row for page in pages for row in page["data"]]
    assert len(rows) == ROWS[HOLDER_A]["meter_values"] - 7 == 80
    assert min(row["event_time"] for row in rows) >= SECOND_DAY
    assert len(pages) == 8
    assert [row["session_id"] for row in started.json()["data"]] == SESSIONS_OF[HOLDER_A][1:]
    assert [row["session_id"] for row in sessions.json()["data"]] == SESSIONS_OF[HOLDER_A][1:]
    reads = audit_rows(ctx, "grant.data.read")
    assert len(reads) == 10
    assert {(row["details"]["since"], row["details"]["until"]) for row in reads} == {
        (SECOND_DAY, None)
    }


@pytest.mark.parametrize(
    ("since", "until", "first", "audited"),
    [
        ("2026-11-01T00:00:00Z", None, SECOND_DAY, (SECOND_DAY, None)),
        (
            "2026-11-02T12:00:00+01:00",
            None,
            "2026-11-02T11:00",
            ("2026-11-02T11:00:00.000000Z", None),
        ),
        ("2026-11-02T00:00:00Z", None, SECOND_DAY, (SECOND_DAY, None)),
        (None, None, SECOND_DAY, (SECOND_DAY, None)),
        (None, "2026-11-01T12:00:00Z", None, (SECOND_DAY, SECOND_DAY)),
        (None, "2026-11-02T00:00:00Z", None, (SECOND_DAY, SECOND_DAY)),
    ],
    ids=[
        "since-before-it",
        "since-after-it",
        "since-at-it",
        "no-since",
        "until-before-it",
        "until-at-it",
    ],
)
def test_the_later_of_since_and_data_since_bounds_the_page_and_an_until_before_it_empties_it(
    client: TestClient,
    ctx: ApiContext,
    since: str | None,
    until: str | None,
    first: str | None,
    audited: tuple[str, str | None],
) -> None:
    key = organisation_key(ctx)
    made = grant(ctx, data_since=date(2026, 11, 2))
    bounds = {name: value for name, value in (("since", since), ("until", until)) if value}

    response = client.get(
        data_of(made.id),
        params={"type": "meter_values", "limit": ALL, **bounds},
        headers=bearer(key),
    )

    assert response.status_code == 200, response.text
    rows = response.json()["data"]
    if first is None:
        assert rows == []
    else:
        assert rows
        assert min(row["event_time"] for row in rows) >= first
    (read,) = audit_rows(ctx, "grant.data.read")
    assert (read["details"]["since"], read["details"]["until"]) == audited


def test_a_since_after_until_is_still_an_invalid_request_under_a_grant(
    client: TestClient, ctx: ApiContext
) -> None:
    made = grant(ctx, data_since=date(2026, 11, 2))

    response = client.get(
        data_of(made.id),
        params={
            "type": "meter_values",
            "since": "2026-11-03T00:00:00Z",
            "until": "2026-11-01T00:00:00Z",
        },
        headers=bearer(organisation_key(ctx)),
    )

    assert (response.status_code, response.json()["error"]) == (422, "invalid_request")
    assert audit_rows(ctx, "grant.data.read") == []


def test_a_session_without_a_start_is_left_out_by_data_since(
    client: TestClient, ctx: ApiContext
) -> None:
    """``data_since`` bounds the start, as ``since`` does: a session whose start has not arrived
    is not known to start after it."""
    con = ctx.duck
    with con.cursor() as cursor:
        ((driver, session_id),) = cursor.execute(
            "SELECT driver_pseudo_id, session_id FROM delta_scan(?) WHERE started_at IS NULL",
            [ctx.sources.sessions],
        ).fetchall()
    key = organisation_key(ctx)
    whole, cut = grant(ctx, driver), grant(ctx, driver, data_since=date(2026, 11, 1))

    everything = client.get(sessions_of(whole.id), headers=bearer(key)).json()["data"]
    since = client.get(sessions_of(cut.id), headers=bearer(key)).json()["data"]

    assert [row["session_id"] for row in everything] == [session_id]
    assert since == []


# --- cursors ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Walks:
    """A holder's key, an organisation's, and three grants to it: two of A's and one of B's."""

    holder: ApiKey
    organisation: ApiKey
    first: Grant
    second: Grant
    of_b: Grant


@pytest.fixture
def walks(ctx: ApiContext) -> Walks:
    return Walks(
        holder_key(ctx), organisation_key(ctx), grant(ctx), grant(ctx), grant(ctx, HOLDER_B)
    )


def _route(walks: Walks, way: str, what: str) -> tuple[str, ApiKey]:
    """The path of ``what`` (``data`` or ``sessions``) by ``way``, and the key that walks it."""
    if way == "me":
        return f"/me/{what}", walks.holder
    chosen = {"first": walks.first, "second": walks.second, "of_b": walks.of_b}[way]
    return f"/grants/{chosen.id}/{what}", walks.organisation


@pytest.mark.parametrize("what", ["data", "sessions"])
@pytest.mark.parametrize(
    ("issued_by", "presented_to"),
    [("me", "first"), ("first", "me"), ("first", "second"), ("first", "of_b")],
    ids=["holder-to-grant", "grant-to-holder", "grant-to-another-of-the-holder", "grant-to-b"],
)
def test_a_cursor_continues_no_walk_but_the_one_it_came_from(
    client: TestClient, ctx: ApiContext, walks: Walks, issued_by: str, presented_to: str, what: str
) -> None:
    """Each grant and the holder's own routes are walks of their own: a cursor of one presented to
    another is an invalid cursor, before anything is read or audited."""
    params = {"type": "meter_values", "limit": 1} if what == "data" else {"limit": 1}
    path, key = _route(walks, issued_by, what)
    cursor = client.get(path, params=params, headers=bearer(key)).json()["next_cursor"]
    assert cursor is not None
    path, key = _route(walks, presented_to, what)
    read = len(audit_rows(ctx))

    response = client.get(path, params={**params, "cursor": cursor}, headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (400, "invalid_cursor")
    assert cursor not in response.text
    assert len(audit_rows(ctx)) == read


def test_a_lakehouse_that_does_not_answer_under_a_grant_is_unavailable_and_unaudited(
    clock: FakeClock, tmp_path: Path
) -> None:
    with (
        api_context(clock, sources=DataSources.from_root(tmp_path)) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        made = grant(ctx)
        response = client.get(sessions_of(made.id), headers=bearer(organisation_key(ctx)))
        reads = audit_rows(ctx, "grant.data.read")

    assert (response.status_code, response.json()["error"]) == (503, "lakehouse_unavailable")
    assert response.headers["retry-after"] == "5"
    assert reads == []


# --- no page of one holder's grant brings another's rows (a property) -------------------------


@dataclass(frozen=True)
class Shared:
    """One app for every example: an organisation with a grant of A's and one of B's."""

    client: TestClient
    key: ApiKey
    grants: dict[str, Grant]


@pytest.fixture(scope="module")
def shared() -> Iterator[Shared]:
    with (
        api_context(FakeClock(), burst=1_000_000) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        operator_key(ctx)  # a third role around changes nothing
        key = organisation_key(ctx)
        yield Shared(client, key, {holder: grant(ctx, holder) for holder in (HOLDER_A, HOLDER_B)})


@settings(max_examples=30, deadline=None)  # DuckDB on a loaded machine: no deadline
@given(
    holder=st.sampled_from([HOLDER_A, HOLDER_B]),
    scope=st.sampled_from(GRANT_SCOPES),
    limit=st.integers(4, 60),
    freshness=st.sampled_from(["settled", "live"]),
)
def test_no_page_under_one_holder_s_grant_brings_a_row_of_another(
    shared: Shared, holder: str, scope: str, limit: int, freshness: str
) -> None:
    """For the grants of A and B to one organisation, every page of a walk under one is that
    holder's rows alone, and the walk all of them, whatever the type, page size and freshness."""
    made = shared.grants[holder]
    params: dict[str, Any] = {"limit": limit, "freshness": freshness}
    if scope == SESSIONS:
        path, expected = sessions_of(made.id), len(SESSIONS_OF[holder])
    else:
        path, expected = data_of(made.id), ROWS[holder][scope]
        params["type"] = scope

    pages = walk(shared.client, path, shared.key, **params)

    for page in pages:
        assert {row["driver_pseudo_id"] for row in page["data"]} <= {holder}
    assert sum(len(page["data"]) for page in pages) == expected


def test_the_quota_answers_409_with_retry_after(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    ten_am = START.replace(hour=10, minute=0, second=0, microsecond=0)
    clock.set(ten_am)
    key = holder_key(ctx)
    body = {"grantee": ORGANISATION, "scope": ["sessions"], "purpose": PURPOSE}
    for _ in range(20):
        assert client.post("/me/grants", json=body, headers=bearer(key)).status_code == 201
    clock.set(ten_am + timedelta(hours=1))
    before = len(audit_rows(ctx))

    response = client.post("/me/grants", json=body, headers=bearer(key))

    assert response.status_code == 409
    assert response.headers["retry-after"] == "82800"
    assert response.json()["error"] == "grant_quota_exceeded"
    assert len(audit_rows(ctx)) == before
