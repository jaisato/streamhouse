"""``/me/data``, ``/me/sessions`` and ``/me/data/schema`` over the fixtures of the lakehouse.

The fixtures hold two holders, A and B (``holders.json``), whose sessions of 2026-11-02 10:00 tie
in ``event_time`` on every event, and a session of A that starts at 23:50 that day. A holder's key
reads that holder's rows and nobody else's, whatever cursor it sends; any other role is refused.
Every page is written, then audited with its exact number of rows, the bounds asked for and the
first and last key delivered, and only then sent: a page that cannot be audited is refused with no
data, and one that cannot be written leaves no row.
More queries at once than DuckDB has slots are refused as busy rather than queued, and a lakehouse
that does not answer (no table, data files gone, no connection) is unavailable, never an empty
page.
"""

from __future__ import annotations

import csv
import io
import json
import secrets
import shutil
import sqlite3
import uuid
import weakref
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, get_args

import duckdb
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import Engine, event
from structlog.testing import capture_logs

from streamhouse.api.app import create_app
from streamhouse.api.auth import Principal, audit_or_refuse, subject_of
from streamhouse.api.context import ApiContext, duckdb_factory
from streamhouse.api.errors import ApiError
from streamhouse.api.health import lakehouse_probe
from streamhouse.api.keys import Role
from streamhouse.api.portability.cursor import Cursor, encode
from streamhouse.api.portability.duckpool import DuckPool, PoolBusy
from streamhouse.api.portability.formats import render
from streamhouse.api.portability.query import RECORD_KEY, SESSION_KEY
from streamhouse.api.portability.records import RECORD_SPECS, SESSIONS, RecordType
from streamhouse.api.portability.schema import record_schema, sessions_schema
from streamhouse.api.portability.sources import DataSources, check_reachable
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.routes import data as data_module
from streamhouse.api.routes.data import PageParams, serve_records
from streamhouse.api.security import ApiKey
from streamhouse.config import ApiSettings, S3Settings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import CHARGING_SESSIONS
from tests.unit.api.support import (
    HOLDERS,
    LAKEHOUSE_FIXTURES,
    LARGEST_PAGE,
    ORGANISATION,
    FakeClock,
    WithoutHttpfs,
    api_context,
    bearer,
    operator_key,
    third_party_key,
)

HOLDER_A: str = HOLDERS["HOLDER_A"]
HOLDER_B: str = HOLDERS["HOLDER_B"]
#: The rows of each holder in each Silver table, by the API's name of its record type.
ROWS: dict[str, dict[str, int]] = HOLDERS["rows"]
#: The session_id of each holder's sessions, by start.
SESSIONS_OF: dict[str, list[str]] = HOLDERS["sessions"]
RECORD_TYPES = [str(record_type) for record_type in RecordType]
#: Midnight of 2026-11-03: A's session of 23:50 has started, but less than its settling time ago.
MIDNIGHT = datetime(2026, 11, 3, tzinfo=UTC)
#: The cut of a settled page asked for at the clock's start: two hours (the settling time) before.
SETTLED_AS_OF = "2026-11-10T10:00:00.000000Z"
#: A page that holds every row of a holder of the fixtures.
ALL = LARGEST_PAGE
DATA_READS = ("data.read", "sessions.read", "grant.data.read")


def key_of(ctx: ApiContext, holder: str) -> ApiKey:
    key, _ = ctx.keys.create("holder", holder, "phone")
    return key


def reads(ctx: ApiContext) -> list[dict[str, Any]]:
    """The audit rows of the pages read so far, oldest first."""
    return [
        row for row in reversed(ctx.audit.recent(ctx.engine, 500)) if row["action"] in DATA_READS
    ]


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


def fail_audit_inserts(engine: Engine) -> None:
    """Make every append to the audit log fail as a database that went away would."""

    @event.listens_for(engine, "do_execute")
    def _fail(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        if statement.startswith("INSERT INTO audit_log"):
            raise sqlite3.OperationalError("disk I/O error")


# --- a holder reads their own data and nobody else's ----------------------------------------------


@pytest.mark.parametrize("record_type", RECORD_TYPES)
@pytest.mark.parametrize("holder", [HOLDER_A, HOLDER_B], ids=["A", "B"])
def test_a_holder_reads_every_record_of_theirs_of_each_type_and_no_other(
    client: TestClient, ctx: ApiContext, holder: str, record_type: str
) -> None:
    response = client.get(
        "/me/data", params={"type": record_type, "limit": ALL}, headers=bearer(key_of(ctx, holder))
    )

    assert response.status_code == 200, response.text
    page = response.json()
    assert len(page["data"]) == ROWS[holder][record_type]
    assert {row["driver_pseudo_id"] for row in page["data"]} == {holder}
    assert page["next_cursor"] is None


@pytest.mark.parametrize("holder", [HOLDER_A, HOLDER_B], ids=["A", "B"])
def test_a_holder_reads_their_sessions_and_no_other(
    client: TestClient, ctx: ApiContext, holder: str
) -> None:
    response = client.get(
        "/me/sessions", params={"limit": ALL}, headers=bearer(key_of(ctx, holder))
    )

    assert response.status_code == 200, response.text
    sessions = response.json()["data"]
    assert [session["session_id"] for session in sessions] == SESSIONS_OF[holder]
    assert {session["driver_pseudo_id"] for session in sessions} == {holder}
    assert [session["is_complete"] for session in sessions] == [True] * len(sessions)


@pytest.mark.parametrize(
    "make_key", [third_party_key, operator_key], ids=["third_party", "operator"]
)
@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
def test_a_key_of_another_role_is_refused_and_the_refusal_audited(
    client: TestClient,
    ctx: ApiContext,
    make_key: Any,
    path: str,
    params: dict[str, str],
) -> None:
    key = make_key(ctx)

    response = client.get(path, params=params, headers=bearer(key))

    assert response.status_code == 403
    assert response.json()["error"] == "forbidden"
    denial = ctx.audit.recent(ctx.engine, 1)[0]
    assert (denial["action"], denial["actor_key_id"]) == ("access.denied", key.key_id)
    assert denial["details"] == {"method": "GET", "path": path, "required_roles": ["holder"]}
    assert reads(ctx) == []


def test_without_a_key_the_data_are_unauthorized(client: TestClient) -> None:
    for path in ("/me/data?type=meter_values", "/me/sessions", "/me/data/schema"):
        response = client.get(path)
        assert (response.status_code, response.json()["error"]) == (401, "unauthorized"), path


# --- parameters -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"type": "heartbeats"},
        {"type": "status_notifications"},
        {"type": "sessions"},
        {"type": "meter_values", "limit": "0"},
        {"type": "meter_values", "limit": str(LARGEST_PAGE + 1)},
        {"type": "meter_values", "format": "xml"},
        {"type": "meter_values", "format": "JSON"},
        {"type": "meter_values", "freshness": "fresh"},
        {"type": "meter_values", "since": "2026-11-02T00:00:00"},
        {"type": "meter_values", "until": "yesterday"},
        {"type": "meter_values", "since": "2026-11-03T00:00:00Z", "until": "2026-11-02T00:00:00Z"},
    ],
    ids=[
        "no-type",
        "heartbeats",
        "status-notifications",
        "sessions-are-no-record-type",
        "limit-0",
        "limit-above-the-largest",
        "unknown-format",
        "format-in-capitals",
        "unknown-freshness",
        "time-without-a-zone",
        "no-time",
        "since-after-until",
    ],
)
def test_a_parameter_out_of_its_values_is_an_invalid_request_that_reads_nothing(
    client: TestClient, ctx: ApiContext, params: dict[str, str]
) -> None:
    response = client.get("/me/data", params=params, headers=bearer(key_of(ctx, HOLDER_A)))

    assert response.status_code == 422
    body = response.json()
    assert body["error"] == "invalid_request"
    assert all("input" not in problem for problem in body["detail"])
    assert reads(ctx) == []


def test_the_largest_page_is_the_setting_and_a_page_without_a_limit_has_the_default_size(
    clock: FakeClock,
) -> None:
    with (
        api_context(clock, default_page_size=5, max_page_size=50) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        headers = bearer(key_of(ctx, HOLDER_A))
        default = client.get("/me/data", params={"type": "meter_values"}, headers=headers)
        largest = client.get(
            "/me/data", params={"type": "meter_values", "limit": 50}, headers=headers
        )
        beyond = client.get(
            "/me/data", params={"type": "meter_values", "limit": 51}, headers=headers
        )
        sessions = client.get("/me/sessions", params={"limit": 51}, headers=headers)

    assert (len(default.json()["data"]), len(largest.json()["data"])) == (5, 50)
    assert default.json()["next_cursor"] is not None
    for refused in (beyond, sessions):
        assert refused.status_code == 422
        assert refused.json() == {
            "error": "invalid_request",
            "detail": [
                {
                    "type": "less_than_equal",
                    "loc": ["query", "limit"],
                    "msg": "Input should be less than or equal to 50",
                    "ctx": {"le": 50},
                }
            ],
        }


@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
def test_the_largest_page_of_the_service_is_served_and_one_row_more_is_an_invalid_request(
    client: TestClient, ctx: ApiContext, path: str, params: dict[str, str]
) -> None:
    headers = bearer(key_of(ctx, HOLDER_A))

    largest = client.get(path, params={**params, "limit": LARGEST_PAGE}, headers=headers)
    beyond = client.get(path, params={**params, "limit": LARGEST_PAGE + 1}, headers=headers)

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
    assert len(reads(ctx)) == 1


def test_a_time_bound_keeps_the_records_and_sessions_that_start_within_it(
    client: TestClient, ctx: ApiContext
) -> None:
    key = key_of(ctx, HOLDER_A)
    day = "2026-11-02T00:00:00Z"

    def started(path: str, **params: str) -> list[str]:
        if path == "/me/data":
            params["type"] = "session_started"
        page = client.get(path, params=params, headers=bearer(key))
        assert page.status_code == 200, page.text
        return [row["session_id"] for row in page.json()["data"]]

    assert started("/me/data", since=day) == SESSIONS_OF[HOLDER_A][1:]
    assert started("/me/data", until=day) == SESSIONS_OF[HOLDER_A][:1]
    assert started("/me/data", since="2026-11-02T01:00:00+01:00") == SESSIONS_OF[HOLDER_A][1:]
    assert started("/me/sessions", since=day) == SESSIONS_OF[HOLDER_A][1:]
    assert started("/me/sessions", until=day) == SESSIONS_OF[HOLDER_A][:1]


def session_without_a_start(ctx: ApiContext) -> tuple[str, str]:
    """The driver and the id of the fixtures' session whose receipt came before its start."""
    con = duck.connect()
    try:
        ((driver, session_id),) = con.execute(
            "SELECT driver_pseudo_id, session_id FROM delta_scan(?) WHERE started_at IS NULL",
            [ctx.sources.sessions],
        ).fetchall()
    finally:
        con.close()
    return str(driver), str(session_id)


def test_a_session_without_a_start_is_the_holder_s_but_falls_outside_any_time_bound(
    client: TestClient, ctx: ApiContext
) -> None:
    """The receipt that came before its start: it is the holder's data, but a bound is on the
    start, which is not known yet."""
    driver, session_id = session_without_a_start(ctx)
    headers = bearer(key_of(ctx, driver))

    def sessions(**params: str) -> list[str]:
        page = client.get("/me/sessions", params=params, headers=headers)
        assert page.status_code == 200, page.text
        return [row["session_id"] for row in page.json()["data"]]

    assert sessions() == [session_id]
    assert sessions(since="2026-11-01T00:00:00Z") == []
    assert sessions(until="2026-12-01T00:00:00Z") == []


# --- the cursor -------------------------------------------------------------------------------


def test_a_walk_with_the_cursor_reads_every_record_once_in_order_at_one_cut(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    """The clock moves an hour between pages: every page still cuts at the first one's as_of."""
    key = key_of(ctx, HOLDER_A)
    pages: list[dict[str, Any]] = []
    cursor = None
    while not pages or cursor is not None:
        params = {
            "type": "meter_values",
            "limit": 10,
            **({} if cursor is None else {"cursor": cursor}),
        }
        response = client.get("/me/data", params=params, headers=bearer(key))
        assert response.status_code == 200, response.text
        pages.append(response.json())
        cursor = pages[-1]["next_cursor"]
        clock.advance(timedelta(hours=1))

    rows = [row for page in pages for row in page["data"]]
    keys = [(row["event_time"], row["event_id"]) for row in rows]
    assert len(rows) == ROWS[HOLDER_A]["meter_values"] == 87
    assert keys == sorted(set(keys))  # each once, in key order
    assert {page["as_of"] for page in pages} == {SETTLED_AS_OF}
    assert [len(page["data"]) for page in pages] == [10] * 8 + [7]
    assert [row["details"]["rows"] for row in reads(ctx)] == [10] * 8 + [7]


def test_the_cursor_of_one_holder_never_brings_their_rows_to_another(
    client: TestClient, ctx: ApiContext
) -> None:
    """A's cursor only says where to start: B's key reads B's rows after that key, never A's."""
    key_a, key_b = key_of(ctx, HOLDER_A), key_of(ctx, HOLDER_B)
    params = {"type": "meter_values", "limit": 10}
    first = client.get("/me/data", params=params, headers=bearer(key_a)).json()
    last = (first["data"][-1]["event_time"], first["data"][-1]["event_id"])
    (everything,) = walk(client, "/me/data", key_b, type="meter_values", limit=ALL)

    taken = client.get(
        "/me/data", params={**params, "cursor": first["next_cursor"]}, headers=bearer(key_b)
    )
    sessions = client.get("/me/sessions", params={"limit": 1}, headers=bearer(key_a)).json()
    taken_sessions = client.get(
        "/me/sessions", params={"cursor": sessions["next_cursor"]}, headers=bearer(key_b)
    )

    assert taken.status_code == 200
    rows = taken.json()["data"]
    assert {row["driver_pseudo_id"] for row in rows} == {HOLDER_B}
    after = [row for row in everything["data"] if (row["event_time"], row["event_id"]) > last]
    assert rows == after[:10]
    assert [row["session_id"] for row in taken_sessions.json()["data"]] == SESSIONS_OF[HOLDER_B]


def cursor_cases(client: TestClient, key: ApiKey) -> list[tuple[str, dict[str, str], str]]:
    """Requests whose cursor is not one the service gave for that very query."""
    issued = client.get(
        "/me/data", params={"type": "meter_values", "limit": 1}, headers=bearer(key)
    ).json()["next_cursor"]
    foreign = encode(
        Cursor("meter_values", "settled", datetime(2026, 11, 10, tzinfo=UTC), (MIDNIGHT, "e")),
        secrets.token_bytes(32),
    )
    tampered = issued[:-2] + ("AA" if issued[-2:] != "AA" else "BB")
    return [
        ("/me/data", {"type": "session_started"}, issued),
        ("/me/data", {"type": "meter_values", "freshness": "live"}, issued),
        ("/me/sessions", {}, issued),
        ("/me/data", {"type": "meter_values"}, tampered),
        ("/me/data", {"type": "meter_values"}, foreign),
        ("/me/data", {"type": "meter_values"}, "not-a-cursor!"),
        ("/me/data", {"type": "meter_values"}, "A" * 600),
    ]


def test_a_cursor_for_another_query_or_altered_is_an_invalid_cursor_that_reads_nothing(
    client: TestClient, ctx: ApiContext
) -> None:
    key = key_of(ctx, HOLDER_A)
    cases = cursor_cases(client, key)
    read_before = len(reads(ctx))

    for path, params, cursor in cases:
        response = client.get(path, params={**params, "cursor": cursor}, headers=bearer(key))
        assert response.status_code == 400, (path, params)
        assert response.json()["error"] == "invalid_cursor"
        assert cursor not in response.text  # never echoed
    assert len(reads(ctx)) == read_before


def test_a_value_error_other_than_a_bad_cursor_is_a_bug_not_a_bad_request(
    ctx: ApiContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*args: Any, **kwargs: Any) -> None:
        raise ValueError("the columns of a page must include event_time and event_id")

    monkeypatch.setattr(data_module, "fetch_page", broken)
    with TestClient(create_app(ctx), raise_server_exceptions=False) as client:
        response = client.get(
            "/me/data", params={"type": "meter_values"}, headers=bearer(key_of(ctx, HOLDER_A))
        )

    assert (response.status_code, response.json()["error"]) == (500, "internal_error")
    assert reads(ctx) == []


# --- freshness --------------------------------------------------------------------------------


def test_live_brings_at_midnight_the_session_that_settled_does_not_have_yet(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    """At 00:00 of 2026-11-03, A's session of 23:50 is ten minutes old: settled cuts at 22:00."""
    clock.set(MIDNIGHT)
    headers = bearer(key_of(ctx, HOLDER_A))

    def page(path: str, freshness: str) -> dict[str, Any]:
        params = {"freshness": freshness}
        if path == "/me/data":
            params["type"] = "session_started"
        response = client.get(path, params=params, headers=headers)
        assert response.status_code == 200, response.text
        body: dict[str, Any] = response.json()
        return body

    for path in ("/me/data", "/me/sessions"):
        settled, live = page(path, "settled"), page(path, "live")
        assert [row["session_id"] for row in settled["data"]] == SESSIONS_OF[HOLDER_A][:2], path
        assert [row["session_id"] for row in live["data"]] == SESSIONS_OF[HOLDER_A], path
        assert (settled["as_of"], settled["complete_until"], settled["partial"]) == (
            "2026-11-02T22:00:00.000000Z",
            "2026-11-02T22:00:00.000000Z",
            False,
        )
        assert (live["as_of"], live["complete_until"], live["partial"]) == (
            "2026-11-03T00:00:00.000000Z",
            "2026-11-02T22:00:00.000000Z",
            True,
        )


def test_settled_and_live_sessions_differ_only_by_their_cut(
    client: TestClient, ctx: ApiContext
) -> None:
    """Both read the sessions aggregate, with is_complete: long after the last row,
    the two hold the same sessions and differ in as_of, and so in partial, alone."""
    headers = bearer(key_of(ctx, HOLDER_A))

    settled = client.get("/me/sessions", headers=headers).json()
    live = client.get("/me/sessions", params={"freshness": "live"}, headers=headers).json()

    assert (settled["as_of"], live["as_of"]) == (SETTLED_AS_OF, "2026-11-10T12:00:00.000000Z")
    assert (settled["partial"], live["partial"]) == (False, True)
    assert {k: v for k, v in settled.items() if k not in {"as_of", "partial"}} == {
        k: v for k, v in live.items() if k not in {"as_of", "partial"}
    }
    assert all(isinstance(session["is_complete"], bool) for session in settled["data"])


def test_a_settled_page_of_sessions_cuts_their_start_and_brings_their_present_state(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    """The cut bounds the start alone: a session that started before it comes as it is now, with
    an end, a receipt and an update from after the cut, so a page of sessions is not fixed."""
    # A's first session started at 2026-11-01 11:00 and ended at 11:03; its row was last updated
    # on 2026-11-03. Settled cuts the settling time (two hours) before the clock.
    clock.set(datetime(2026, 11, 1, 13, 0, 1, tzinfo=UTC))

    page = client.get("/me/sessions", headers=bearer(key_of(ctx, HOLDER_A))).json()

    assert (page["as_of"], page["complete_until"], page["partial"]) == (
        "2026-11-01T11:00:01.000000Z",
        "2026-11-01T11:00:01.000000Z",
        False,
    )
    (session,) = page["data"]
    assert session["session_id"] == SESSIONS_OF[HOLDER_A][0]
    assert session["ended_at"] == "2026-11-01T11:03:00.000000Z"
    assert session["receipt_id"] is not None
    assert session["updated_at"] == "2026-11-03T23:50:00.000000Z"
    assert session["is_complete"] is True


@pytest.mark.parametrize(
    "now",
    [datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 11, 10, 12, tzinfo=UTC)],
    ids=["before_every_row", "after_every_row"],
)
def test_a_session_without_a_start_comes_in_a_settled_page_whatever_its_cut(
    client: TestClient, ctx: ApiContext, clock: FakeClock, now: datetime
) -> None:
    driver, session_id = session_without_a_start(ctx)
    clock.set(now)

    page = client.get("/me/sessions", headers=bearer(key_of(ctx, driver))).json()

    assert [(row["session_id"], row["started_at"]) for row in page["data"]] == [(session_id, None)]
    assert page["data"][0]["is_complete"] is False


# --- formats ----------------------------------------------------------------------------------


def _rows_in(response: Any, fmt: str) -> int:
    if fmt == "json":
        return len(response.json()["data"])
    if fmt == "parquet":
        return int(pq.read_table(io.BytesIO(response.content)).num_rows)
    lines = response.text.splitlines()
    return len(lines) - 1 if fmt == "csv" else len(lines)


def _records_in(response: Any, fmt: str) -> list[dict[str, Any]]:
    """The records of a page in ``fmt``, each value spelt as the API spells it in JSON."""
    if fmt == "json":
        records: list[dict[str, Any]] = response.json()["data"]
        return records
    if fmt == "ndjson":
        return [json.loads(line) for line in response.text.splitlines()]
    if fmt == "csv":
        return list(csv.DictReader(io.StringIO(response.text, newline="")))
    table = pq.read_table(io.BytesIO(response.content))
    return [
        {name: utc_text(v) if isinstance(v, datetime) else v for name, v in row.items()}
        for row in table.to_pylist()
    ]


def delivered(records: list[dict[str, Any]], time: str, ident: str) -> dict[str, Any]:
    """The bounds of what a page delivered, as its audit row names them: its first and last key."""
    if not records:
        return dict.fromkeys(("first_instant", "first_id", "last_instant", "last_id"))
    first, last = records[0], records[-1]
    return {
        "first_instant": first[time] or None,  # CSV writes a null as an empty field
        "first_id": first[ident],
        "last_instant": last[time] or None,
        "last_id": last[ident],
    }


@pytest.mark.parametrize("fmt", ["json", "ndjson", "csv", "parquet"])
def test_each_page_is_audited_with_its_exact_rows_and_never_stored_by_a_cache(
    client: TestClient, ctx: ApiContext, fmt: str
) -> None:
    key = key_of(ctx, HOLDER_A)

    records = client.get(
        "/me/data",
        params={"type": "payment_receipts", "format": fmt, "limit": 2},
        headers=bearer(key),
    )
    sessions = client.get("/me/sessions", params={"format": fmt}, headers=bearer(key))

    assert (records.status_code, sessions.status_code) == (200, 200)
    assert (_rows_in(records, fmt), _rows_in(sessions, fmt)) == (2, 3)
    for response in (records, sessions):
        assert response.headers["cache-control"] == "no-store"
    expected = [
        ("data.read", records, {"type": "payment_receipts", "rows": 2}, RECORD_KEY),
        ("sessions.read", sessions, {"type": "sessions", "rows": 3}, SESSION_KEY),
    ]
    for row, (action, response, details, order) in zip(reads(ctx), expected, strict=True):
        assert row["action"] == action
        assert row["request_id"] == response.headers["x-request-id"]
        assert (row["actor_key_id"], row["actor_role"]) == (key.key_id, "holder")
        assert (row["holder"], row["grant_id"], row["outcome"]) == (HOLDER_A, None, "allowed")
        assert row["details"] == {
            **details,
            "format": fmt,
            "freshness": "settled",
            "as_of": SETTLED_AS_OF,
            "since": None,
            "until": None,
            **delivered(_records_in(response, fmt), *order),
        }
    assert ctx.audit.verify(ctx.engine).ok


def test_the_audit_names_the_bounds_asked_for_and_the_first_and_last_key_delivered(
    client: TestClient, ctx: ApiContext
) -> None:
    """The bounds in UTC whatever zone they came in, and the keys of the page's first and last row:
    what a holder or an auditor needs to tell which rows a page gave. None of them for an empty
    page."""
    key = key_of(ctx, HOLDER_A)
    bounds = {"since": "2026-11-02T01:00:00+01:00", "until": "2026-11-03T00:00:00Z"}

    records = client.get(
        "/me/data", params={"type": "meter_values", "limit": 5, **bounds}, headers=bearer(key)
    )
    sessions = client.get("/me/sessions", params=bounds, headers=bearer(key))
    empty = client.get(
        "/me/data",
        params={"type": "meter_values", "until": "2026-10-01T00:00:00Z"},
        headers=bearer(key),
    )

    asked = {"since": "2026-11-02T00:00:00.000000Z", "until": "2026-11-03T00:00:00.000000Z"}
    record_page, session_page = records.json()["data"], sessions.json()["data"]
    assert (len(record_page), len(session_page), empty.json()["data"]) == (5, 2, [])
    rows = reads(ctx)
    assert {k: rows[0]["details"][k] for k in (*asked, *delivered([], *RECORD_KEY))} == {
        **asked,
        "first_instant": record_page[0]["event_time"],
        "first_id": record_page[0]["event_id"],
        "last_instant": record_page[4]["event_time"],
        "last_id": record_page[4]["event_id"],
    }
    assert rows[1]["details"] | asked == rows[1]["details"]
    assert delivered(session_page, *SESSION_KEY).items() <= rows[1]["details"].items()
    assert rows[1]["details"]["first_id"] == SESSIONS_OF[HOLDER_A][1]
    assert (
        rows[2]["details"] | {"since": None, "until": "2026-10-01T00:00:00.000000Z"}
        == (rows[2]["details"])
    )
    assert delivered([], *RECORD_KEY).items() <= rows[2]["details"].items()


def test_a_session_without_a_start_is_delivered_with_no_instant_in_the_audit(
    client: TestClient, ctx: ApiContext
) -> None:
    driver, session_id = session_without_a_start(ctx)

    page = client.get("/me/sessions", headers=bearer(key_of(ctx, driver)))

    assert page.status_code == 200
    (row,) = reads(ctx)
    assert {k: row["details"][k] for k in delivered([], *SESSION_KEY)} == {
        "first_instant": None,
        "first_id": session_id,
        "last_instant": None,
        "last_id": session_id,
    }


@pytest.mark.parametrize(
    ("params", "accept", "media_type"),
    [
        ({}, None, "application/json"),
        ({}, "text/csv", "text/csv; charset=utf-8"),
        ({}, "application/vnd.apache.parquet, */*;q=0.1", "application/vnd.apache.parquet"),
        ({"format": "ndjson"}, "text/csv", "application/x-ndjson"),
    ],
    ids=["no-accept", "accept-csv", "accept-parquet", "format-over-accept"],
)
def test_the_format_is_the_parameter_or_else_the_best_of_accept(
    client: TestClient,
    ctx: ApiContext,
    params: dict[str, str],
    accept: str | None,
    media_type: str,
) -> None:
    headers = bearer(key_of(ctx, HOLDER_A)) | ({} if accept is None else {"Accept": accept})

    response = client.get("/me/sessions", params=params, headers=headers)

    assert response.status_code == 200
    assert response.headers["content-type"] == media_type


def test_an_accept_that_no_format_matches_is_not_acceptable_and_reads_nothing(
    client: TestClient, ctx: ApiContext
) -> None:
    headers = bearer(key_of(ctx, HOLDER_A)) | {"Accept": "image/png"}

    response = client.get("/me/data", params={"type": "meter_values"}, headers=headers)

    assert response.status_code == 406
    assert response.json()["error"] == "not_acceptable"
    assert response.json()["detail"]["available"]["parquet"] == "application/vnd.apache.parquet"
    assert reads(ctx) == []


# --- the audit and the semaphore --------------------------------------------------------------


@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
def test_a_page_that_cannot_be_audited_is_refused_with_no_data(
    client: TestClient, ctx: ApiContext, path: str, params: dict[str, str]
) -> None:
    headers = bearer(key_of(ctx, HOLDER_A))
    fail_audit_inserts(ctx.engine)

    response = client.get(path, params=params, headers=headers)

    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert response.json() == {
        "error": "audit_unavailable",
        "detail": "the request could not be audited, so it was refused; try again later",
    }
    assert reads(ctx) == []


@pytest.fixture
def narrow_pool() -> Iterator[DuckPool]:
    """Two slots, each waited for a twentieth of a second: a test need not wait the 2 s."""
    pool = DuckPool(duck.connect, max_concurrent=2, wait_s=0.05)
    yield pool
    pool.close()


def test_more_queries_at_once_than_slots_are_refused_as_busy_not_queued(
    clock: FakeClock, narrow_pool: DuckPool
) -> None:
    with api_context(clock, pool=narrow_pool) as ctx, TestClient(create_app(ctx)) as client:
        headers = bearer(key_of(ctx, HOLDER_A))
        with narrow_pool.cursor(), narrow_pool.cursor():  # two queries in flight
            refused = [
                client.get("/me/data", params={"type": "meter_values"}, headers=headers),
                client.get("/me/sessions", headers=headers),
            ]
        served = client.get("/me/data", params={"type": "meter_values"}, headers=headers)
        audited = reads(ctx)

    for response in refused:
        assert response.status_code == 503
        assert response.headers["retry-after"] == "2"
        assert response.json()["error"] == "busy"
        assert HOLDER_A not in response.text
    assert served.status_code == 200
    assert [row["details"]["rows"] for row in audited] == [ROWS[HOLDER_A]["meter_values"]]


def slot_taken(pool: DuckPool) -> bool:
    """Whether the only slot of ``pool`` (a pool of one, with a short wait) is taken now."""
    try:
        with pool.cursor():
            return False
    except PoolBusy:
        return True


@pytest.mark.parametrize("fmt", ["json", "ndjson", "csv", "parquet"])
@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
def test_a_page_is_written_within_its_slot_and_audited_after_giving_it_back(
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    params: dict[str, str],
    fmt: str,
) -> None:
    """A page's rows are read and its body written within the slot, and by its audit
    (which may wait for the chain's lock) only the body is left: the rows are let go."""
    pool = DuckPool(duck.connect, max_concurrent=1, wait_s=0.05)
    seen: dict[str, bool] = {}
    rows: list[weakref.ref[Any]] = []

    def watched_read(*args: Any, **kwargs: Any) -> Any:
        page = read(*args, **kwargs)
        rows.append(weakref.ref(page.rows))
        return page

    def watched_render(page: Any, chosen: Any) -> Any:
        seen["render in the slot"] = slot_taken(pool)
        return render(page, chosen)

    def watched_audit(ctx: ApiContext, entry: Any) -> None:
        seen["audit in the slot"] = slot_taken(pool)
        seen["rows alive at the audit"] = rows[0]() is not None
        audit_or_refuse(ctx, entry)

    read = data_module._read
    monkeypatch.setattr(data_module, "_read", watched_read)
    monkeypatch.setattr(data_module, "render", watched_render)
    monkeypatch.setattr(data_module, "audit_or_refuse", watched_audit)
    with api_context(clock, pool=pool) as ctx, TestClient(create_app(ctx)) as client:
        response = client.get(
            path, params=params | {"format": fmt}, headers=bearer(key_of(ctx, HOLDER_A))
        )
        audited = reads(ctx)
    pool.close()

    assert response.status_code == 200
    assert seen == {
        "render in the slot": True,
        "audit in the slot": False,
        "rows alive at the audit": False,
    }
    assert response.headers["content-length"] == str(len(response.content))
    expected = ROWS[HOLDER_A]["meter_values"] if path == "/me/data" else len(SESSIONS_OF[HOLDER_A])
    assert [row["details"]["rows"] for row in audited] == [expected]


@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
def test_a_since_after_until_is_an_invalid_request_that_reads_nothing(
    client: TestClient, ctx: ApiContext, path: str, params: dict[str, str]
) -> None:
    bounds = {"since": "2026-11-03T00:00:00Z", "until": "2026-11-02T23:00:00+01:00"}

    response = client.get(path, params=params | bounds, headers=bearer(key_of(ctx, HOLDER_A)))

    assert response.status_code == 422
    assert response.json() == {
        "error": "invalid_request",
        "detail": [
            {
                "type": "value_error",
                "loc": ["query", "until"],
                "msg": "until must not be before since",
            }
        ],
    }
    assert reads(ctx) == []


@pytest.mark.parametrize(
    ("limit", "problem"),
    [
        (
            0,
            {
                "type": "greater_than_equal",
                "loc": ["query", "limit"],
                "msg": "Input should be greater than or equal to 1",
                "ctx": {"ge": 1},
            },
        ),
        (
            LARGEST_PAGE + 1,
            {
                "type": "less_than_equal",
                "loc": ["query", "limit"],
                "msg": f"Input should be less than or equal to {LARGEST_PAGE}",
                "ctx": {"le": LARGEST_PAGE},
            },
        ),
    ],
    ids=["below-one", "above-the-largest"],
)
def test_serve_records_refuses_a_page_size_out_of_either_bound_before_reading(
    ctx: ApiContext, limit: int, problem: dict[str, Any]
) -> None:
    """The routes of a third party call it with their own parameters: it checks both bounds."""
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER_A)

    with pytest.raises(ApiError) as refused:
        serve_records(ctx, HOLDER_A, SESSIONS, PageParams(limit=limit), actor=actor)

    assert (refused.value.status, refused.value.code) == (422, "invalid_request")
    assert refused.value.detail == [problem]
    assert reads(ctx) == []


def test_a_page_that_cannot_be_written_leaves_no_audit_row(
    ctx: ApiContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The page is written first, then audited: the row never says what was not delivered."""

    def unwritable(page: Any, fmt: str) -> None:
        raise TypeError("the column of times of day is time64[us], which no format writes")

    monkeypatch.setattr(data_module, "render", unwritable)
    with TestClient(create_app(ctx), raise_server_exceptions=False) as client:
        response = client.get("/me/sessions", headers=bearer(key_of(ctx, HOLDER_A)))

    assert (response.status_code, response.json()["error"]) == (500, "internal_error")
    assert reads(ctx) == []


# --- a lakehouse that does not answer ---------------------------------------------------------


def _without_data_files(root: Path) -> DataSources:
    """The fixtures' tables, under ``root``, whose transaction logs name data files now gone."""
    for table in (RECORD_SPECS[RecordType.meter_values].table.path, CHARGING_SESSIONS.path):
        shutil.copytree(LAKEHOUSE_FIXTURES / table, root / table)
    for data_file in root.rglob("*.parquet"):
        data_file.unlink()
    return DataSources.from_root(root)


@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
@pytest.mark.parametrize("failure", ["no-table", "data-files-gone"])
def test_a_lakehouse_that_does_not_answer_is_unavailable_never_an_empty_page(
    clock: FakeClock, tmp_path: Path, failure: str, path: str, params: dict[str, str]
) -> None:
    """A deployment half made (no table yet) or a read that fails half way (the files the log
    names are gone): 503 with Retry-After, nothing audited, and a log line with the type and the
    first line of the error, without where it was reading."""
    if failure == "no-table":
        sources = DataSources.from_root(tmp_path)
    else:
        sources = _without_data_files(tmp_path)
    with (
        capture_logs() as logs,
        api_context(clock, sources=sources) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        response = client.get(path, params=params, headers=bearer(key_of(ctx, HOLDER_A)))
        audited = reads(ctx)

    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert response.json() == {
        "error": "lakehouse_unavailable",
        "detail": "the lakehouse did not answer; try again later",
    }
    assert audited == []
    (line,) = [log for log in logs if log["event"] == "api_lakehouse_unavailable"]
    assert (line["error"], line["log_level"]) == ("IOException", "error")
    assert line["request_id"] == response.headers["x-request-id"]
    assert line["message"]
    assert str(tmp_path) not in str(line)


@pytest.mark.parametrize(
    ("path", "params", "table"),
    [
        ("/me/data", {"type": "meter_values"}, RECORD_SPECS[RecordType.meter_values].table.path),
        ("/me/sessions", {}, CHARGING_SESSIONS.path),
    ],
    ids=["data", "sessions"],
)
def test_a_page_asks_the_store_for_its_table_first_within_its_slot(
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    params: dict[str, str],
    table: str,
) -> None:
    """Before delta-kernel, which keeps to its own retries for a minute, httpfs asks
    the store once, within the connection's time limits."""
    pool = DuckPool(duck.connect, max_concurrent=1, wait_s=0.05)
    asked: list[tuple[str, bool]] = []

    def watched(con: duckdb.DuckDBPyConnection, uri: str) -> None:
        asked.append((uri, slot_taken(pool)))
        check_reachable(con, uri)

    monkeypatch.setattr(data_module, "check_reachable", watched)
    with api_context(clock, pool=pool) as ctx, TestClient(create_app(ctx)) as client:
        response = client.get(path, params=params, headers=bearer(key_of(ctx, HOLDER_A)))
    pool.close()

    assert response.status_code == 200
    assert asked == [(str(LAKEHOUSE_FIXTURES / table), True)]


@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
def test_a_store_that_does_not_answer_the_first_question_is_unavailable_and_never_scanned(
    ctx: ApiContext, monkeypatch: pytest.MonkeyPatch, path: str, params: dict[str, str]
) -> None:
    def unreachable(con: duckdb.DuckDBPyConnection, uri: str) -> None:
        raise duckdb.IOException("IO Error: Timeout was reached error for HTTP GET to 'http://x/'")

    def never(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("the table was scanned")

    monkeypatch.setattr(data_module, "check_reachable", unreachable)
    monkeypatch.setattr(data_module, "fetch_page", never)
    monkeypatch.setattr(data_module, "fetch_sessions_page", never)
    with capture_logs() as logs, TestClient(create_app(ctx)) as client:
        response = client.get(path, params=params, headers=bearer(key_of(ctx, HOLDER_A)))

    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert response.json()["error"] == "lakehouse_unavailable"
    assert reads(ctx) == []
    (line,) = [log for log in logs if log["event"] == "api_lakehouse_unavailable"]
    assert line["error"] == "IOException"
    assert "http://x/" not in str(line)


#: The store of the service's pool in the tests of a connection that cannot be set up.
STORE_HOST = "store.internal.example"


@pytest.fixture
def unprepared_pool(monkeypatch: pytest.MonkeyPatch) -> Iterator[DuckPool]:
    """The service's own pool (``duckdb_factory`` over ``duck.connect`` and a store) on a DuckDB
    that cannot install ``httpfs``: its first connection fails inside DuckDB, as without network."""
    real = duckdb.connect
    monkeypatch.setattr(duck.duckdb, "connect", lambda: WithoutHttpfs(real))
    store = S3Settings(
        endpoint=f"http://{STORE_HOST}:8333",
        access_key=SecretStr(secrets.token_hex(8)),
        secret_key=SecretStr(secrets.token_hex(16)),
    )
    settings = ApiSettings(key_pepper=SecretStr(secrets.token_hex(24)))
    pool = DuckPool(duckdb_factory(settings, store), max_concurrent=1)
    yield pool
    pool.close()


@pytest.mark.parametrize(
    ("path", "params"),
    [("/me/data", {"type": "meter_values"}), ("/me/sessions", {})],
    ids=["data", "sessions"],
)
def test_a_connection_that_cannot_be_set_up_is_unavailable_and_never_names_the_store(
    clock: FakeClock, unprepared_pool: DuckPool, path: str, params: dict[str, str]
) -> None:
    """``duck.connect`` turns the failure into a ``DuckDBSetupError`` whose text names the store:
    the log line keeps its type and that of DuckDB's error under it, never that text."""
    with (
        capture_logs() as logs,
        api_context(clock, pool=unprepared_pool) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        response = client.get(path, params=params, headers=bearer(key_of(ctx, HOLDER_A)))
        audited = reads(ctx)

    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert response.json()["error"] == "lakehouse_unavailable"
    assert audited == []
    (line,) = [log for log in logs if log["event"] == "api_lakehouse_unavailable"]
    assert (line["error"], line["cause"], line["log_level"]) == (
        "DuckDBSetupError",
        "IOException",
        "error",
    )
    assert "message" not in line
    for place in (STORE_HOST, "http://", "extensions.duckdb.org"):
        assert place not in str(line), place
        assert place not in response.text, place


def test_a_value_error_of_the_pool_s_factory_is_a_bug_not_an_unavailable_lakehouse(
    clock: FakeClock,
) -> None:
    """Only DuckDB's errors and a connection that could not be set up are the lakehouse's."""

    def misconfigured() -> duckdb.DuckDBPyConnection:
        raise ValueError("max_concurrent must be at least 1")

    pool = DuckPool(misconfigured, max_concurrent=1)
    with (
        api_context(clock, pool=pool) as ctx,
        TestClient(create_app(ctx), raise_server_exceptions=False) as client,
    ):
        response = client.get("/me/sessions", headers=bearer(key_of(ctx, HOLDER_A)))
        audited = reads(ctx)

    assert (response.status_code, response.json()["error"]) == (500, "internal_error")
    assert audited == []


def test_ready_reports_the_lakehouse_down_when_its_connection_cannot_be_set_up(
    clock: FakeClock, unprepared_pool: DuckPool
) -> None:
    """The lakehouse probe reads through the same pool: down, with the type alone as detail."""
    probe = lakehouse_probe(unprepared_pool, str(LAKEHOUSE_FIXTURES / CHARGING_SESSIONS.path))
    with (
        capture_logs(),
        api_context(clock, pool=unprepared_pool, probes=[probe]) as ctx,
        TestClient(create_app(ctx)) as client,
    ):
        response = client.get("/ready")

    assert response.status_code == 503
    assert response.json()["detail"]["checks"]["lakehouse"] == {
        "ok": False,
        "detail": "DuckDBSetupError",
    }
    assert STORE_HOST not in response.text


# --- the schema -------------------------------------------------------------------------------


def test_the_types_of_the_routes_are_the_record_types_and_the_sessions() -> None:
    assert get_args(data_module.RecordTypeName) == tuple(RECORD_TYPES)
    assert (*RECORD_TYPES, SESSIONS) == data_module.SCHEMA_TYPES


@pytest.mark.parametrize(
    "make_key",
    [lambda ctx: key_of(ctx, HOLDER_A), third_party_key, operator_key],
    ids=["holder", "third_party", "operator"],
)
def test_the_schema_of_each_type_is_open_to_every_role_and_not_audited(
    client: TestClient, ctx: ApiContext, make_key: Any
) -> None:
    headers = bearer(make_key(ctx))
    rows_before = len(ctx.audit.recent(ctx.engine, 500))
    expected = {name: record_schema(RecordType(name)) for name in RECORD_TYPES}
    expected[SESSIONS] = sessions_schema()

    for name, schema in expected.items():
        response = client.get("/me/data/schema", params={"type": name}, headers=headers)
        assert response.status_code == 200, name
        assert response.headers["content-type"] == "application/schema+json"
        assert response.json() == schema
    assert len(ctx.audit.recent(ctx.engine, 500)) == rows_before


def test_without_a_type_the_schema_lists_each_type_with_the_id_of_its_schema(
    client: TestClient, ctx: ApiContext
) -> None:
    response = client.get("/me/data/schema", headers=bearer(operator_key(ctx)))

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {
        "types": [
            *(
                {"type": name, "$id": record_schema(RecordType(name))["$id"]}
                for name in RECORD_TYPES
            ),
            {"type": "sessions", "$id": sessions_schema()["$id"]},
        ]
    }


def test_the_schema_of_an_unknown_type_is_an_invalid_request(
    client: TestClient, ctx: ApiContext
) -> None:
    response = client.get(
        "/me/data/schema", params={"type": "heartbeats"}, headers=bearer(operator_key(ctx))
    )

    assert (response.status_code, response.json()["error"]) == (422, "invalid_request")


# --- serve_records, for the routes of a third party -------------------------------------------


def test_a_page_read_under_a_grant_is_audited_as_a_read_under_that_grant(ctx: ApiContext) -> None:
    grant = uuid.uuid4()
    actor = Principal(key_id="0123456789abcdef", role="third_party", subject=ORGANISATION)

    records = serve_records(
        ctx, HOLDER_A, RecordType.session_ended, PageParams(), actor=actor, grant_id=grant
    )
    sessions = serve_records(ctx, HOLDER_A, SESSIONS, PageParams(), actor=actor, grant_id=grant)

    assert len(json.loads(bytes(records.body))["data"]) == ROWS[HOLDER_A]["session_ended"]
    assert len(json.loads(bytes(sessions.body))["data"]) == len(SESSIONS_OF[HOLDER_A])
    assert [
        (row["action"], row["grant_id"], row["actor_role"], row["holder"], row["details"]["type"])
        for row in reads(ctx)
    ] == [
        ("grant.data.read", str(grant), "third_party", HOLDER_A, "session_ended"),
        ("grant.data.read", str(grant), "third_party", HOLDER_A, "sessions"),
    ]


def test_serve_records_of_what_is_no_record_type_is_a_bug_of_its_caller(ctx: ApiContext) -> None:
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER_A)

    with pytest.raises(ValueError, match="heartbeats"):
        serve_records(ctx, HOLDER_A, "heartbeats", PageParams(), actor=actor)
    assert reads(ctx) == []


@pytest.mark.parametrize("role", ["holder", "third_party"])
def test_a_key_without_a_subject_is_a_bug_never_a_page_of_nobody(role: Role) -> None:
    """The CHECK of api_keys rules such a key out: should one appear, nothing is read."""
    with pytest.raises(RuntimeError, match=f"a {role} key without a subject"):
        subject_of(Principal(key_id="0123456789abcdef", role=role, subject=None))
