"""The anchors of the audit chain in the quality bucket, through a stubbed boto3: no network."""

from __future__ import annotations

import dataclasses
import io
import json
import secrets
from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from botocore.response import StreamingBody
from botocore.stub import Stubber
from sqlalchemy import Engine
from structlog.testing import capture_logs

from streamhouse.api import audit_anchors
from streamhouse.api.audit import Anchor, AuditLog, UnreadableAnchor
from streamhouse.api.audit_anchors import (
    ANCHOR_PREFIX,
    S3AuditAnchors,
    anchor_body,
    anchor_key,
    parse_anchor,
    write_anchor,
)
from streamhouse.config import S3Settings
from streamhouse.storage.s3 import make_s3_client
from tests.unit.api.support import FakeClock, KeptAnchors
from tests.unit.api.test_audit import fill

ANCHOR = Anchor(
    date=date(2026, 11, 10),
    written_at=datetime(2026, 11, 10, 12, 15, 0, 120, tzinfo=UTC),
    rows=56,
    head_id=58,
    head_hash="ab" * 32,
)
#: The day the tests read the anchors on: the day after ANCHOR's.
TODAY = date(2026, 11, 11)
#: anchor_body(ANCHOR), written out by hand: what the bucket keeps.
BODY = (
    "{\n"
    '  "date": "2026-11-10",\n'
    f'  "head_hash": "{"ab" * 32}",\n'
    '  "head_id": 58,\n'
    '  "rows": 56,\n'
    '  "written_at": "2026-11-10T12:15:00.000120Z"\n'
    "}\n"
).encode()


@pytest.fixture
def settings() -> S3Settings:
    return S3Settings(
        endpoint="http://objectstore:8333",
        access_key=secrets.token_hex(8),
        secret_key=secrets.token_hex(16),
        quality_bucket="calidad",
        _env_file=None,
    )


@pytest.fixture
def stub(settings: S3Settings, monkeypatch: pytest.MonkeyPatch) -> Iterator[Stubber]:
    """The client the anchors make, stubbed: each call must be one the test expects."""
    client = make_s3_client(settings)
    made: list[S3Settings] = []

    def make(given: S3Settings, **options: Any) -> object:
        made.append(given)
        return client

    monkeypatch.setattr(audit_anchors, "make_s3_client", make)
    with Stubber(client) as stubber:
        yield stubber
        stubber.assert_no_pending_responses()
    assert made in ([], [settings])  # made once, when first needed


def body_of(data: bytes) -> dict[str, Any]:
    return {"Body": StreamingBody(io.BytesIO(data), len(data))}


def listing(stub: Stubber, *pages: list[str]) -> None:
    """The store lists the keys under the anchors' prefix in ``pages``, one after another."""
    for number, keys in enumerate(pages):
        last = number == len(pages) - 1
        answer: dict[str, Any] = {
            "Contents": [{"Key": key} for key in keys],
            "IsTruncated": not last,
        }
        if not last:
            answer["NextContinuationToken"] = f"t{number + 1}"
        expected = {"Bucket": "calidad", "Prefix": ANCHOR_PREFIX}
        if number:
            expected["ContinuationToken"] = f"t{number}"
        stub.add_response("list_objects_v2", answer, expected)


# --- the object of an anchor --------------------------------------------------------------------


def test_the_anchor_of_a_day_is_one_object_named_by_that_day() -> None:
    assert anchor_key(date(2026, 11, 10)) == "audit/anchors/2026-11-10.json"


def test_an_anchor_is_kept_as_json_with_its_fields_and_utc_times() -> None:
    assert anchor_body(ANCHOR) == BODY
    assert json.loads(BODY) == {
        "date": "2026-11-10",
        "written_at": "2026-11-10T12:15:00.000120Z",
        "rows": 56,
        "head_id": 58,
        "head_hash": "ab" * 32,
    }


def test_an_anchor_read_back_is_the_one_written() -> None:
    assert parse_anchor(BODY) == ANCHOR


@pytest.mark.parametrize(
    "change",
    [
        {"rows": True},
        {"rows": "56"},
        {"rows": 0},
        {"head_id": 0},
        {"head_hash": "AB" * 32},
        {"head_hash": "ab" * 31},
        {"date": "10/11/2026"},
        {"written_at": "2026-11-10T12:15:00"},  # no zone: no instant
        {"date": None},
    ],
    ids=[
        "rows-a-boolean",
        "rows-as-text",
        "no-rows",
        "no-head",
        "hash-in-capitals",
        "hash-too-short",
        "date-not-iso",
        "time-without-zone",
        "no-date",
    ],
)
def test_what_is_no_anchor_is_refused(change: dict[str, Any]) -> None:
    document = {**json.loads(BODY), **change}

    with pytest.raises(ValueError, match="anchor"):
        parse_anchor(json.dumps(document).encode())


@pytest.mark.parametrize("body", [b"", b"[]", b"{", b'{"date": "2026-11-10"}'])
def test_an_object_that_holds_no_anchor_is_refused(body: bytes) -> None:
    with pytest.raises(ValueError, match="anchor"):
        parse_anchor(body)


# --- the store ----------------------------------------------------------------------------------


def test_nothing_is_asked_of_the_store_until_an_anchor_is(
    settings: S3Settings, stub: Stubber
) -> None:
    anchors = S3AuditAnchors(settings)  # the stub fixture checks that no client was made

    assert anchors.bucket == "calidad"


def test_an_anchor_is_written_to_the_quality_bucket_over_the_day_s_own(
    settings: S3Settings, stub: Stubber
) -> None:
    anchors = S3AuditAnchors(settings)
    for _ in range(2):  # the second overwrites the first; the client is made once
        stub.add_response(
            "put_object",
            {},
            {
                "Bucket": "calidad",
                "Key": "audit/anchors/2026-11-10.json",
                "Body": BODY,
                "ContentType": "application/json",
            },
        )
        anchors.write(ANCHOR)


def test_a_write_the_store_refuses_is_raised(settings: S3Settings, stub: Stubber) -> None:
    stub.add_client_error("put_object", "AccessDenied", http_status_code=403)

    with pytest.raises(Exception, match="AccessDenied"):
        S3AuditAnchors(settings).write(ANCHOR)


def test_the_latest_anchor_is_the_one_of_the_latest_day_on_any_page(
    settings: S3Settings, stub: Stubber
) -> None:
    """Keys that are no anchor of a day (a stray object, a directory, no real day) are not taken
    for one."""
    newest = dataclasses.replace(ANCHOR, date=date(2026, 11, 11))
    listing(
        stub,
        ["audit/anchors/2026-11-09.json", "audit/anchors/2026-11-11.json"],
        ["audit/anchors/2026-11-10.json", "audit/anchors/2026-12-01.json.bak"],
        [
            "audit/anchors/",
            "audit/anchors/notes.json",
            "audit/anchors/2026-11-1.json",
            "audit/anchors/2026-02-30.json",  # no such day
        ],
    )
    stub.add_response(
        "get_object",
        body_of(anchor_body(newest)),
        {"Bucket": "calidad", "Key": "audit/anchors/2026-11-11.json"},
    )

    assert S3AuditAnchors(settings).latest(TODAY) == newest


def test_an_anchor_of_a_day_after_today_is_set_aside_and_said_in_the_log(
    settings: S3Settings, stub: Stubber
) -> None:
    """A clock that ran ahead, or a copy by hand, must not leave an anchor that stays the newest
    for ever."""
    listing(
        stub,
        ["audit/anchors/2026-11-10.json", "audit/anchors/2026-11-12.json"],
        ["audit/anchors/2027-01-01.json"],
    )
    stub.add_response(
        "get_object", body_of(BODY), {"Bucket": "calidad", "Key": "audit/anchors/2026-11-10.json"}
    )

    with capture_logs() as logs:
        latest = S3AuditAnchors(settings).latest(TODAY)

    assert latest == ANCHOR
    assert [(each["event"], each["log_level"], each["date"]) for each in logs] == [
        ("audit_anchor_ahead", "warning", "2026-11-12"),
        ("audit_anchor_ahead", "warning", "2027-01-01"),
    ]


@pytest.mark.parametrize(
    "keys",
    [[], ["audit/anchors/2026-11-12.json"]],
    ids=["none-kept", "only-days-ahead"],
)
def test_no_anchor_kept_up_to_today_is_none(
    settings: S3Settings, stub: Stubber, keys: list[str]
) -> None:
    listing(stub, keys)

    with capture_logs():
        assert S3AuditAnchors(settings).latest(TODAY) is None


@pytest.mark.parametrize(
    "body",
    [
        b"{}",
        b"not json",
        anchor_body(dataclasses.replace(ANCHOR, date=date(2026, 11, 9))),
    ],
    ids=["no-fields", "no-json", "another-day-inside"],
)
@pytest.mark.parametrize("read", ["latest", "newest"])
def test_the_newest_key_holding_no_anchor_is_an_anchor_unreadable_never_none(
    settings: S3Settings, stub: Stubber, body: bytes, read: str
) -> None:
    """An object of another shape, someone else's, or one whose day is not its key's: the check
    must fail, not go quiet."""
    listing(stub, ["audit/anchors/2026-11-09.json", "audit/anchors/2026-11-10.json"])
    stub.add_response(
        "get_object", body_of(body), {"Bucket": "calidad", "Key": "audit/anchors/2026-11-10.json"}
    )

    with pytest.raises(UnreadableAnchor) as raised:
        getattr(S3AuditAnchors(settings), read)(TODAY)

    assert raised.value.day == date(2026, 11, 10)
    assert str(raised.value) == "the object of the anchor of 2026-11-10 holds no anchor"


@pytest.mark.parametrize(
    ("failing", "error"),
    [
        ("list_objects_v2", "NoSuchBucket"),
        ("list_objects_v2", "AccessDenied"),
        ("get_object", "NoSuchKey"),
    ],
)
def test_an_anchor_the_store_does_not_give_is_none_said_in_the_log_without_places(
    settings: S3Settings, stub: Stubber, failing: str, error: str
) -> None:
    if failing == "get_object":
        listing(stub, ["audit/anchors/2026-11-10.json"])
    stub.add_client_error(
        failing,
        error,
        service_message=f"no 'calidad' at {settings.endpoint} nor s3://calidad/audit/anchors/",
    )

    with capture_logs() as logs:
        latest = S3AuditAnchors(settings).latest(TODAY)

    assert latest is None
    [logged] = logs
    assert (logged["event"], logged["log_level"]) == ("audit_anchor_unavailable", "warning")
    assert logged["error"] == error  # botocore's class of the store's code
    assert error in logged["message"]
    for place in ("calidad", "objectstore", "8333", "s3://"):
        assert place not in json.dumps(logged), place


def test_the_newest_anchor_read_strictly_raises_what_the_store_does(
    settings: S3Settings, stub: Stubber
) -> None:
    """What the sweep reads before it writes: no anchor is written over one it could not read."""
    stub.add_client_error("list_objects_v2", "AccessDenied", http_status_code=403)

    with capture_logs() as logs, pytest.raises(ClientError, match="AccessDenied"):
        S3AuditAnchors(settings).newest(TODAY)

    assert logs == []


def test_a_store_that_does_not_answer_is_none_said_in_the_log_without_places(
    settings: S3Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """botocore names the URL it could not reach: the log keeps the error, not the place."""

    class Unreachable:
        def get_paginator(self, operation: str) -> None:
            raise EndpointConnectionError(endpoint_url=f"{settings.endpoint}/calidad?list-type=2")

    monkeypatch.setattr(audit_anchors, "make_s3_client", lambda given, **options: Unreachable())

    with capture_logs() as logs:
        latest = S3AuditAnchors(settings).latest(TODAY)

    assert latest is None
    [logged] = logs
    assert (logged["event"], logged["error"]) == (
        "audit_anchor_unavailable",
        "EndpointConnectionError",
    )
    for place in ("objectstore", "8333", "calidad", "http://"):
        assert place not in json.dumps(logged), place


# --- writing the anchor of the chain ------------------------------------------------------------


def test_the_anchor_of_the_chain_is_written_and_returned(engine: Engine, clock: FakeClock) -> None:
    fill(engine, clock, 3)
    kept = KeptAnchors()
    log = AuditLog(clock)

    anchor = write_anchor(log, engine, kept, clock.now())

    assert anchor == log.anchor(engine, clock.now())
    assert kept.written == [anchor]
    assert log.verify(engine, anchors=kept).anchor_ok is True


def test_an_empty_chain_writes_no_anchor(engine: Engine, clock: FakeClock) -> None:
    kept = KeptAnchors()

    assert write_anchor(AuditLog(clock), engine, kept, clock.now()) is None
    assert kept.written == []
