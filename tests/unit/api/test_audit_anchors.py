"""The anchors of the audit chain in the quality bucket, through a stubbed boto3: no network."""

from __future__ import annotations

import dataclasses
import io
import json
import secrets
import socket
import threading
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from botocore.response import StreamingBody
from botocore.stub import Stubber
from sqlalchemy import Engine, text
from structlog.testing import capture_logs

from streamhouse.api import audit_anchors
from streamhouse.api.audit import Anchor, AnchorsUnavailable, AuditLog, UnreadableAnchor
from streamhouse.api.audit_anchors import (
    ANCHOR_PREFIX,
    AnchorNotHeld,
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
def test_an_anchor_the_store_does_not_give_is_unavailable_said_in_the_log_without_places(
    settings: S3Settings, stub: Stubber, failing: str, error: str
) -> None:
    """Not ``None``: that is no anchor kept, and the verification must not take one for the
    other."""
    if failing == "get_object":
        listing(stub, ["audit/anchors/2026-11-10.json"])
    stub.add_client_error(
        failing,
        error,
        service_message=f"no 'calidad' at {settings.endpoint} nor s3://calidad/audit/anchors/",
    )

    with capture_logs() as logs, pytest.raises(AnchorsUnavailable) as raised:
        S3AuditAnchors(settings).latest(TODAY)

    assert raised.value.__cause__ is None
    assert "calidad" not in str(raised.value)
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


def test_a_store_that_does_not_answer_is_unavailable_said_in_the_log_without_places(
    settings: S3Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """botocore names the URL it could not reach: the log keeps the error, not the place."""

    class Unreachable:
        def get_paginator(self, operation: str) -> None:
            raise EndpointConnectionError(endpoint_url=f"{settings.endpoint}/calidad?list-type=2")

    monkeypatch.setattr(audit_anchors, "make_s3_client", lambda given, **options: Unreachable())

    with capture_logs() as logs, pytest.raises(AnchorsUnavailable):
        S3AuditAnchors(settings).latest(TODAY)

    [logged] = logs
    assert (logged["event"], logged["error"]) == (
        "audit_anchor_unavailable",
        "EndpointConnectionError",
    )
    for place in ("objectstore", "8333", "calidad", "http://"):
        assert place not in json.dumps(logged), place


def test_a_store_that_takes_the_connection_and_never_answers_is_asked_once_and_briefly(
    settings: S3Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The verification of the chain waits for the anchor with its turn taken: a store that hangs
    must cost seconds, not the minutes of the default client's waits and retries."""
    monkeypatch.setattr(audit_anchors, "ANCHOR_CONNECT_TIMEOUT_S", 0.5)
    monkeypatch.setattr(audit_anchors, "ANCHOR_READ_TIMEOUT_S", 0.5)
    accepted: list[socket.socket] = []
    server = socket.create_server(("127.0.0.1", 0))

    def take_and_say_nothing() -> None:
        while True:
            try:
                connection, _ = server.accept()
            except OSError:  # closed: the test is over
                return
            accepted.append(connection)

    taking = threading.Thread(target=take_and_say_nothing, daemon=True)
    taking.start()
    silent = settings.model_copy(update={"endpoint": f"http://127.0.0.1:{server.getsockname()[1]}"})
    started = time.monotonic()
    try:
        with capture_logs() as logs, pytest.raises(AnchorsUnavailable):
            S3AuditAnchors(silent).latest(TODAY)
        elapsed = time.monotonic() - started
    finally:
        server.close()
        for connection in accepted:
            connection.close()
        taking.join(5)

    assert len(accepted) == 1  # one attempt, no retries
    assert elapsed < 3
    assert [each["event"] for each in logs] == ["audit_anchor_unavailable"]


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


def test_a_new_anchor_is_written_over_a_chain_that_holds_the_one_before(
    engine: Engine, clock: FakeClock
) -> None:
    log = AuditLog(clock)
    fill(engine, clock, 3)
    first = write_anchor(log, engine, KeptAnchors(), clock.now())
    assert first is not None
    kept = KeptAnchors(first)
    fill(engine, clock, 2)

    second = write_anchor(log, engine, kept, clock.now())

    assert second is not None
    assert (second.rows, kept.written) == (5, [first, second])


@pytest.mark.parametrize(
    "cut",
    ["DELETE FROM audit_log WHERE id > 3", "DELETE FROM audit_log"],
    ids=["its-tail", "all-of-it"],
)
def test_no_anchor_is_written_over_a_chain_that_does_not_hold_the_one_before(
    engine: Engine, clock: FakeClock, cut: str
) -> None:
    """Anchors only go forward: the next sweep must not anchor a chain already cut, or verify
    would take it for whole again from then on."""
    log = AuditLog(clock)
    fill(engine, clock, 5)
    kept = KeptAnchors()
    before = write_anchor(log, engine, kept, clock.now())
    assert before is not None
    with engine.begin() as conn:
        conn.execute(text(cut))

    with pytest.raises(AnchorNotHeld) as raised:
        write_anchor(log, engine, kept, clock.now())

    assert raised.value.anchor == before
    assert str(raised.value) == (
        "the audit chain does not hold its anchor of 2026-11-10: no new anchor is written over it"
    )
    assert kept.written == [before]
    assert log.verify(engine, anchors=kept).reason == "anchor_mismatch"


def test_no_anchor_is_written_while_the_one_before_holds_no_anchor(
    engine: Engine, clock: FakeClock
) -> None:
    fill(engine, clock, 2)
    kept = KeptAnchors()
    kept.unreadable = clock.now().date()

    with pytest.raises(UnreadableAnchor):
        write_anchor(AuditLog(clock), engine, kept, clock.now())

    assert kept.written == []


def test_no_anchor_is_written_while_the_one_before_cannot_be_read(
    engine: Engine, clock: FakeClock
) -> None:
    """Without the anchor before checked, none is written over it."""

    class Unreadable(KeptAnchors):
        def newest(self, today: date) -> Anchor | None:
            raise EndpointConnectionError(endpoint_url="http://objectstore:8333/calidad")

    fill(engine, clock, 2)
    kept = Unreadable()

    with pytest.raises(EndpointConnectionError):
        write_anchor(AuditLog(clock), engine, kept, clock.now())

    assert kept.written == []


def test_no_anchor_is_written_while_the_store_cannot_list_the_ones_kept(
    engine: Engine, clock: FakeClock, settings: S3Settings, stub: Stubber
) -> None:
    """With the real store: the anchor before is read strictly, so a listing that fails is raised
    and nothing is put, instead of reading nothing and anchoring a chain that was never checked."""
    fill(engine, clock, 2)
    stub.add_client_error("list_objects_v2", "AccessDenied", http_status_code=403)

    with capture_logs() as logs, pytest.raises(ClientError, match="AccessDenied"):
        write_anchor(AuditLog(clock), engine, S3AuditAnchors(settings), clock.now())

    assert logs == []  # the failure was raised, not said in the log and turned into no anchor


def test_the_anchor_before_is_the_newest_up_to_the_day_of_now_in_utc(
    engine: Engine, clock: FakeClock
) -> None:
    """One of a later day (a clock that ran ahead) is not the one a new anchor goes over."""
    log = AuditLog(clock)
    fill(engine, clock, 2)
    ahead = dataclasses.replace(ANCHOR, date=date(2026, 11, 11), head_id=99, rows=99)
    kept = KeptAnchors(ahead)
    now = datetime(2026, 11, 11, 0, 30, tzinfo=timezone(timedelta(hours=2)))  # the 10th in UTC

    anchor = write_anchor(log, engine, kept, now)

    assert anchor is not None
    assert kept.written == [ahead, anchor]
