"""A holder's exports under ``/me/exports``: asked for, listed, and their files handed out.

A holder asks for an export (three open at most), lists theirs with the state of each and, once one
succeeded, gets a presigned link to each of its files with its manifest, for a while that never
outlives the export. Handing out the links is audited first: without the audit, no link. Another
holder's export is a 404, like one that does not exist; an expired one, a 410. No link is ever
written to a log or to the audit log.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import timedelta
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event, update
from structlog.testing import capture_logs

from streamhouse.api.app import create_app
from streamhouse.api.auth import Principal
from streamhouse.api.context import ApiContext
from streamhouse.api.db import export_jobs
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.security import ApiKey
from streamhouse.api.sharing.exports import GAVE_UP, ExportJob, ExportRequest
from tests.unit.api.support import HOLDERS, START, STORE, FakeClock, bearer

HOLDER_A: str = HOLDERS["HOLDER_A"]
HOLDER_B: str = HOLDERS["HOLDER_B"]
RETENTION = timedelta(days=7)


# --- helpers ----------------------------------------------------------------------------------


def holder_key(ctx: ApiContext, holder: str = HOLDER_A) -> ApiKey:
    key, _ = ctx.keys.create("holder", holder, "phone")
    return key


def requested(ctx: ApiContext, holder: str = HOLDER_A, **fields: Any) -> ExportJob:
    """An export of ``holder``'s asked for through the store, as the route asks for one."""
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=holder)
    return ctx.exports.request(holder, ExportRequest(**fields), actor)


def manifest_of(job: ExportJob) -> dict[str, Any]:
    return {
        "export_id": str(job.id),
        "format": job.format,
        "as_of": "2026-11-10T10:00:00.000000Z",
        "schema_version": "1",
        "types": {
            name: {"object": f"{name}.{job.format}", "rows": 3, "sha256": "ab" * 32}
            for name in job.record_types
        },
    }


def prefix_of(job: ExportJob, attempt: int = 1) -> str:
    return f"s3://exports/holders/{job.holder}/{job.id}/{attempt}/"


def succeeded(ctx: ApiContext, holder: str = HOLDER_A, **fields: Any) -> ExportJob:
    """An export of ``holder``'s written by a worker: succeeded now, for the retention."""
    job = requested(ctx, holder, **fields)
    claimed = ctx.exports.claim_next()
    assert claimed is not None
    assert claimed.id == job.id
    done = ctx.exports.complete(
        claimed, prefix_of(job), manifest_of(job), ctx.clock.now() + RETENTION
    )
    assert done is not None
    return done


def audit_rows(ctx: ApiContext, action: str | None = None) -> list[dict[str, Any]]:
    """The audit rows of ``action`` (all of them if ``None``), oldest first."""
    rows = reversed(ctx.audit.recent(ctx.engine, 500))
    return [row for row in rows if action is None or row["action"] == action]


def utc(value: Any) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def view(job: ExportJob, status: str | None = None) -> dict[str, Any]:
    """An export as the API answers it, without links."""
    return {
        "id": str(job.id),
        "holder": job.holder,
        "format": job.format,
        "types": list(job.record_types),
        "status": status or job.status,
        "created_at": utc(job.created_at),
        "started_at": None if job.started_at is None else utc(job.started_at),
        "finished_at": None if job.finished_at is None else utc(job.finished_at),
        "expires_at": None if job.expires_at is None else utc(job.expires_at),
        "error": job.error,
        "files": None,
        "url_expires_at": None,
        "manifest": None,
    }


def fail_audit_inserts(engine: Engine) -> None:
    """Make every append to the audit log fail as a database that went away would."""

    @event.listens_for(engine, "do_execute")
    def _fail(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        if statement.startswith("INSERT INTO audit_log"):
            raise sqlite3.OperationalError("disk I/O error")


# --- asking for an export ---------------------------------------------------------------------


def test_a_holder_asks_for_an_export_and_the_request_is_audited_with_its_id(
    client: TestClient, ctx: ApiContext
) -> None:
    key = holder_key(ctx)

    response = client.post(
        "/me/exports",
        json={"format": "csv", "types": ["sessions", "meter_values"]},
        headers=bearer(key),
    )

    assert response.status_code == 202, response.text
    assert response.headers["cache-control"] == "no-store"  # it names the holder
    made = response.json()
    stored = ctx.exports.get(UUID(made["id"]), HOLDER_A)
    assert stored is not None
    assert made == view(stored)
    assert (made["status"], made["format"], made["types"]) == (
        "pending",
        "csv",
        ["sessions", "meter_values"],
    )
    (row,) = audit_rows(ctx, "export.requested")
    assert (row["actor_key_id"], row["holder"]) == (key.key_id, HOLDER_A)
    assert row["request_id"] == response.headers["x-request-id"]
    assert row["details"]["export_id"] == made["id"]


def test_an_export_asked_for_with_no_body_fields_is_parquet_of_everything(
    client: TestClient, ctx: ApiContext
) -> None:
    response = client.post("/me/exports", json={}, headers=bearer(holder_key(ctx)))

    assert response.status_code == 202, response.text
    assert (response.json()["format"], response.json()["types"]) == ("parquet", list(GRANT_SCOPES))


def test_the_fourth_open_export_of_a_holder_is_refused_with_409(
    client: TestClient, ctx: ApiContext
) -> None:
    key = holder_key(ctx)

    answers = [client.post("/me/exports", json={}, headers=bearer(key)) for _ in range(4)]

    assert [answer.status_code for answer in answers] == [202, 202, 202, 409]
    assert answers[3].json()["error"] == "too_many_exports"
    assert len(ctx.exports.for_holder(HOLDER_A)) == 3
    assert len(audit_rows(ctx, "export.requested")) == 3
    # Another holder has their own three.
    other = client.post("/me/exports", json={}, headers=bearer(holder_key(ctx, HOLDER_B)))
    assert other.status_code == 202


@pytest.mark.parametrize(
    ("body", "field"),
    [
        ({"format": "json"}, "format"),
        ({"types": []}, "types"),
        ({"types": ["sessions", "sessions"]}, "types"),
        ({"types": ["status_notifications"]}, "types"),
        ({"holder": HOLDER_B}, "holder"),  # the holder is the key's, never the body's
    ],
    ids=["json", "no-types", "repeated", "status-notifications", "holder"],
)
def test_an_export_out_of_its_values_is_an_invalid_request_that_queues_nothing(
    client: TestClient, ctx: ApiContext, body: dict[str, Any], field: str
) -> None:
    response = client.post("/me/exports", json=body, headers=bearer(holder_key(ctx)))

    assert (response.status_code, response.json()["error"]) == (422, "invalid_request")
    assert [problem["loc"][:2] for problem in response.json()["detail"]] == [["body", field]]
    assert ctx.exports.for_holder(HOLDER_A) == []
    assert ctx.exports.for_holder(HOLDER_B) == []


def test_an_export_that_cannot_be_audited_is_not_queued(ctx: ApiContext) -> None:
    key = holder_key(ctx)
    fail_audit_inserts(ctx.engine)

    with capture_logs() as logs, TestClient(create_app(ctx)) as client:
        response = client.post("/me/exports", json={}, headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (503, "audit_unavailable")
    assert response.headers["retry-after"] == "5"
    assert ctx.exports.for_holder(HOLDER_A) == []
    failed = [log for log in logs if log["log_level"] == "error"]
    assert [(log["event"], log["action"], log["error"]) for log in failed] == [
        ("audited_change_failed", "export.requested", "OperationalError")
    ]


# --- listing them -----------------------------------------------------------------------------


def test_a_holder_lists_their_exports_newest_first_with_the_state_of_each(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    key = holder_key(ctx)
    expired = succeeded(ctx, types=["sessions"])
    clock.advance(RETENTION)  # it expires now, before any sweep marks it so
    done = succeeded(ctx, format="csv")
    clock.advance(timedelta(minutes=1))
    failing = requested(ctx, types=["meter_values"])
    claimed = ctx.exports.claim_next()
    assert claimed is not None
    failed = ctx.exports.fail(claimed, RuntimeError("the store went away"))
    assert failed is not None
    clock.advance(timedelta(minutes=1))
    pending = requested(ctx)
    of_b = requested(ctx, HOLDER_B)

    mine = client.get("/me/exports", headers=bearer(key))
    theirs = client.get("/me/exports", headers=bearer(holder_key(ctx, HOLDER_B)))

    assert mine.status_code == 200
    assert mine.headers["cache-control"] == "no-store"
    assert mine.json() == [view(pending), view(failed), view(done), view(expired, "expired")]
    assert failed.id == failing.id
    assert mine.json()[1]["error"] == "RuntimeError: the store went away"
    assert theirs.json() == [view(of_b)]
    assert audit_rows(ctx, "export.url_issued") == []  # a list hands out no link


# --- one export and its files -----------------------------------------------------------------


def test_a_succeeded_export_comes_with_a_link_to_each_file_and_its_manifest(
    client: TestClient, ctx: ApiContext
) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx, types=["sessions", "payment_receipts"])

    response = client.get(f"/me/exports/{done.id}", headers=bearer(key))

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    answer = response.json()
    assert answer | {"files": None, "url_expires_at": None, "manifest": None} == view(done)
    assert answer["manifest"] == manifest_of(done)
    assert answer["url_expires_at"] == utc(START + timedelta(seconds=900))
    assert list(answer["files"]) == ["sessions", "payment_receipts"]
    for name, url in answer["files"].items():
        parts = urlsplit(url)
        assert parts.netloc == urlsplit(STORE.endpoint).netloc  # no public address: the store's
        assert parts.path == f"/exports/holders/{HOLDER_A}/{done.id}/1/{name}.parquet"
        assert parse_qs(parts.query)["X-Amz-Expires"] == ["900"]
    (issued,) = audit_rows(ctx, "export.url_issued")
    assert (issued["outcome"], issued["actor_key_id"], issued["holder"]) == (
        "allowed",
        key.key_id,
        HOLDER_A,
    )
    assert issued["request_id"] == response.headers["x-request-id"]
    assert issued["details"] == {
        "export_id": str(done.id),
        "files": 2,
        "url_expires_at": answer["url_expires_at"],
    }


def test_the_links_of_an_export_about_to_expire_live_no_longer_than_it(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx, types=["sessions"])
    clock.advance(RETENTION - timedelta(seconds=60.5))

    answer = client.get(f"/me/exports/{done.id}", headers=bearer(key)).json()

    url = answer["files"]["sessions"]
    assert parse_qs(urlsplit(url).query)["X-Amz-Expires"] == ["60"]
    assert answer["url_expires_at"] == utc(clock.now() + timedelta(seconds=60))
    assert done.expires_at is not None
    assert clock.now() + timedelta(seconds=60) <= done.expires_at


def advance_while_auditing(engine: Engine, clock: FakeClock, delta: timedelta) -> None:
    """Move the clock by ``delta`` while the row of the links is written, as a wait for the lock
    of the audit chain would."""

    @event.listens_for(engine, "do_execute")
    def _wait(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        if statement.startswith("INSERT INTO audit_log") and "export.url_issued" in parameters:
            clock.advance(delta)


def test_links_signed_after_a_slow_audit_end_when_the_audit_row_says(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx, types=["sessions"])
    advance_while_auditing(ctx.engine, clock, timedelta(seconds=3))

    answer = client.get(f"/me/exports/{done.id}", headers=bearer(key)).json()

    assert answer["url_expires_at"] == utc(START + timedelta(seconds=900))
    url = answer["files"]["sessions"]
    assert parse_qs(urlsplit(url).query)["X-Amz-Expires"] == ["897"]  # signed 3 s later
    (issued,) = audit_rows(ctx, "export.url_issued")
    assert issued["details"]["url_expires_at"] == answer["url_expires_at"]


@pytest.mark.parametrize(
    ("left", "audit_takes", "audited"),
    [
        (timedelta(milliseconds=500), timedelta(0), False),
        (timedelta(milliseconds=1500), timedelta(seconds=1), True),
    ],
    ids=["less-than-a-second-left", "the-second-left-spent-auditing"],
)
def test_an_export_with_less_than_a_second_left_is_gone_with_410(
    client: TestClient,
    ctx: ApiContext,
    clock: FakeClock,
    left: timedelta,
    audit_takes: timedelta,
    audited: bool,
) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx, types=["sessions"])
    assert done.expires_at is not None
    clock.set(done.expires_at - left)
    advance_while_auditing(ctx.engine, clock, audit_takes)

    response = client.get(f"/me/exports/{done.id}", headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (410, "export_expired")
    assert "X-Amz" not in response.text
    assert len(audit_rows(ctx, "export.url_issued")) == int(audited)


@pytest.mark.parametrize(
    "edit",
    [
        {"object_prefix": f"s3://exports/holders/{HOLDER_B}/x/1/"},
        {"object_prefix": "s3://lakehouse/silver/"},
        {"attempts": 2},  # the files are those of another attempt
        {"manifest": "sessions.csv"},  # a name that is not the type's in the export's format
        {"manifest": "../meter_values.parquet"},
        {"manifest": None},
        {"expires_at": None},
    ],
    ids=[
        "other-holder",
        "other-bucket",
        "other-attempt",
        "other-format",
        "path",
        "no-manifest",
        "no-expiry",
    ],
)
def test_links_are_signed_only_for_the_export_s_own_files(
    ctx: ApiContext, edit: dict[str, Any]
) -> None:
    """A row that says otherwise was edited by hand: an internal error, never a link to it."""
    key = holder_key(ctx)
    done = succeeded(ctx, types=["sessions"])
    values: dict[str, Any] = dict(edit)
    if "manifest" in edit:
        manifest = manifest_of(done)
        manifest["types"]["sessions"]["object"] = edit["manifest"]
        values["manifest"] = None if edit["manifest"] is None else manifest
    with ctx.engine.begin() as conn:
        conn.execute(update(export_jobs).values(**values))

    with TestClient(create_app(ctx), raise_server_exceptions=False) as client:
        response = client.get(f"/me/exports/{done.id}", headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (500, "internal_error")
    assert "X-Amz" not in response.text
    assert audit_rows(ctx, "export.url_issued") == []


def test_each_look_at_a_succeeded_export_hands_out_new_links_and_is_audited(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx, types=["sessions"])

    first = client.get(f"/me/exports/{done.id}", headers=bearer(key)).json()
    clock.advance(timedelta(minutes=20))  # the first links are dead by now
    second = client.get(f"/me/exports/{done.id}", headers=bearer(key)).json()

    assert first["url_expires_at"] != second["url_expires_at"]
    assert len(audit_rows(ctx, "export.url_issued")) == 2


@pytest.mark.parametrize("state", ["pending", "running"])
def test_an_export_not_yet_written_comes_with_its_state_and_no_link(
    client: TestClient, ctx: ApiContext, state: str
) -> None:
    key = holder_key(ctx)
    job = requested(ctx)
    if state == "running":
        claimed = ctx.exports.claim_next()
        assert claimed is not None
        job = claimed

    response = client.get(f"/me/exports/{job.id}", headers=bearer(key))

    assert response.status_code == 200
    assert response.json() == view(job)
    assert response.json()["status"] == state
    assert audit_rows(ctx, "export.url_issued") == []


def test_a_failed_export_says_why_without_any_place(client: TestClient, ctx: ApiContext) -> None:
    key = holder_key(ctx)
    job = requested(ctx)
    claimed = ctx.exports.claim_next()
    assert claimed is not None
    error = OSError(f"could not write 's3://exports/holders/{HOLDER_A}/x' at objectstore:8333")
    failed = ctx.exports.fail(claimed, error)
    assert failed is not None

    answer = client.get(f"/me/exports/{job.id}", headers=bearer(key)).json()

    assert answer == view(failed)
    assert answer["error"] == "OSError: could not write <location> at <location>"


def test_an_export_given_up_after_its_attempts_says_so(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    key = holder_key(ctx)
    job = requested(ctx)
    for _ in range(3):
        assert ctx.exports.claim_next() is not None
        clock.advance(timedelta(hours=1))
        ctx.exports.requeue_stale(clock.now(), timedelta(minutes=30))

    answer = client.get(f"/me/exports/{job.id}", headers=bearer(key)).json()

    assert (answer["status"], answer["error"]) == ("failed", GAVE_UP)


@pytest.mark.parametrize("swept", [False, True], ids=["at-its-expiry", "marked-by-the-sweep"])
def test_an_expired_export_is_gone_with_410_and_hands_out_no_link(
    client: TestClient, ctx: ApiContext, clock: FakeClock, swept: bool
) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx)
    clock.advance(RETENTION)
    if swept:
        assert [job.id for job in ctx.exports.expire_due(clock.now())] == [done.id]

    response = client.get(f"/me/exports/{done.id}", headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (410, "export_expired")
    assert "files" not in response.text
    assert audit_rows(ctx, "export.url_issued") == []


def test_another_holder_s_export_is_not_found_like_one_that_does_not_exist(
    client: TestClient, ctx: ApiContext
) -> None:
    of_a = succeeded(ctx)
    key_b = holder_key(ctx, HOLDER_B)

    theirs = client.get(f"/me/exports/{of_a.id}", headers=bearer(key_b))
    unknown = client.get(f"/me/exports/{uuid4()}", headers=bearer(key_b))

    assert (theirs.status_code, theirs.json()["error"]) == (404, "not_found")
    assert theirs.json() == unknown.json()
    assert audit_rows(ctx, "export.url_issued") == []


def test_an_export_id_that_is_no_uuid_is_an_invalid_request(
    client: TestClient, ctx: ApiContext
) -> None:
    response = client.get("/me/exports/not-a-uuid", headers=bearer(holder_key(ctx)))

    assert (response.status_code, response.json()["error"]) == (422, "invalid_request")
    assert [problem["loc"] for problem in response.json()["detail"]] == [["path", "export_id"]]


def test_without_an_audit_there_is_no_link(ctx: ApiContext) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx)
    fail_audit_inserts(ctx.engine)

    with capture_logs() as logs, TestClient(create_app(ctx)) as client:
        response = client.get(f"/me/exports/{done.id}", headers=bearer(key))

    assert (response.status_code, response.json()["error"]) == (503, "audit_unavailable")
    assert response.headers["retry-after"] == "5"
    for leak in ("X-Amz", "http://", str(done.id) + "/1/"):
        assert leak not in response.text
        assert leak not in json.dumps(logs, default=str)


def test_no_link_is_written_to_a_log_or_to_the_audit_log(ctx: ApiContext) -> None:
    key = holder_key(ctx)
    done = succeeded(ctx)

    with capture_logs() as logs, TestClient(create_app(ctx)) as client:
        response = client.get(f"/me/exports/{done.id}", headers=bearer(key))

    links = list(response.json()["files"].values())
    assert links
    written = json.dumps(logs, default=str) + json.dumps(audit_rows(ctx), default=str)
    for link in links:
        assert link not in written
        assert parse_qs(urlsplit(link).query)["X-Amz-Signature"][0] not in written
    assert "X-Amz" not in written


def test_the_quota_answers_409_with_retry_after(
    client: TestClient, ctx: ApiContext, clock: FakeClock
) -> None:
    ten_am = START.replace(hour=10, minute=0, second=0, microsecond=0)
    clock.set(ten_am)
    key = holder_key(ctx)
    for _ in range(10):
        succeeded(ctx)
    clock.set(ten_am + timedelta(hours=1))
    before = len(audit_rows(ctx))

    response = client.post("/me/exports", json={}, headers=bearer(key))

    assert response.status_code == 409
    assert response.headers["retry-after"] == "82800"
    assert response.json()["error"] == "export_quota_exceeded"
    assert len(audit_rows(ctx)) == before
