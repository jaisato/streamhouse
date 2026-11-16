"""The audit log: canonical entries chained by SHA-256, appended in order, verified in batches,
and checked against the anchor kept outside the database."""

import dataclasses
import hashlib
import json
import uuid
from datetime import UTC, date, datetime, timedelta, timezone
from types import MappingProxyType
from typing import Any

import pytest
from sqlalchemy import Engine, event, select, text

from streamhouse.api import audit as audit_module
from streamhouse.api.audit import (
    GENESIS,
    Anchor,
    AnchorsUnavailable,
    AuditAction,
    AuditEntry,
    AuditLog,
    UnreadableAnchor,
    VerifyResult,
    canonical_json,
    chain_hash,
)
from streamhouse.api.db import audit_log
from tests.unit.api.support import START, FakeClock

HOLDER = "ab" * 32

FIXED = AuditEntry(
    occurred_at=datetime(2026, 11, 10, 12, 30, 5, 120, tzinfo=UTC),
    request_id="req-42",
    actor_key_id="0123456789abcdef",
    actor_role="third_party",
    action=AuditAction.GRANT_DATA_READ,
    holder=HOLDER,
    grant_id=uuid.UUID("01934a5e-8f00-7c2b-a1d4-5e6f708192a3"),
    outcome="allowed",
    details={
        "rows": 3,
        "región": "Cataluña",
        "filters": {"to": None, "from": "2026-11-01", "partial": False},
        "types": ["sessions", "b"],
    },
)

#: canonical_json(FIXED), written out by hand: changing it changes every hash ever stored.
SNAPSHOT = (
    '{"action":"grant.data.read","actor_key_id":"0123456789abcdef","actor_role":"third_party",'
    '"details":{"filters":{"from":"2026-11-01","partial":false,"to":null},'
    '"región":"Cataluña","rows":3,"types":["sessions","b"]},'
    '"grant_id":"01934a5e-8f00-7c2b-a1d4-5e6f708192a3",'
    '"holder":"abababababababababababababababababababababababababababababababab",'
    '"occurred_at":"2026-11-10T12:30:05.000120Z","outcome":"allowed","request_id":"req-42"}'
).encode()


def an_entry(clock: FakeClock, n: int) -> AuditEntry:
    return AuditEntry(
        occurred_at=clock.now(),
        request_id=f"req-{n}",
        actor_key_id="0123456789abcdef",
        actor_role="holder",
        action=AuditAction.DATA_READ,
        holder=HOLDER,
        grant_id=uuid.uuid4() if n % 2 else None,
        outcome="allowed",
        details={"n": n, "types": ["sessions"], "filters": {"from": "2026-11-01", "to": None}},
    )


def fill(engine: Engine, clock: FakeClock, count: int) -> list[int]:
    """Append ``count`` entries, one transaction and one second apart each."""
    log = AuditLog(clock)
    ids = []
    for n in range(count):
        with engine.begin() as conn:
            ids.append(log.append(conn, an_entry(clock, n)))
        clock.advance(timedelta(seconds=1))
    return ids


def stored_hashes(engine: Engine) -> dict[int, bytes]:
    with engine.connect() as conn:
        rows = conn.execute(select(audit_log.c.id, audit_log.c.row_hash)).all()
    return {row.id: row.row_hash for row in rows}


def tamper(engine: Engine, statement: str, **params: Any) -> None:
    """Change the table behind the log's back, as SQLite allows: it has no trigger."""
    with engine.begin() as conn:
        conn.execute(text(statement), params)


# --- the canonical form -----------------------------------------------------------------------


def test_genesis_is_thirty_two_zero_bytes() -> None:
    assert GENESIS == b"\x00" * 32


def test_the_canonical_form_of_an_entry_matches_the_snapshot_byte_for_byte() -> None:
    assert canonical_json(FIXED) == SNAPSHOT


def test_the_canonical_form_does_not_depend_on_the_offset_or_the_order_of_the_details() -> None:
    plus_two = timezone(timedelta(hours=2))
    same = dataclasses.replace(
        FIXED,
        occurred_at=FIXED.occurred_at.astimezone(plus_two),
        details=dict(reversed(list(FIXED.details.items()))),
    )

    assert canonical_json(same) == SNAPSHOT


def test_the_canonical_form_reads_a_naive_time_as_utc() -> None:
    naive = dataclasses.replace(FIXED, occurred_at=FIXED.occurred_at.replace(tzinfo=None))

    assert canonical_json(naive) == SNAPSHOT


def test_the_canonical_form_keeps_text_as_utf8_without_escapes() -> None:
    encoded = canonical_json(FIXED)

    assert "Cataluña".encode() in encoded
    assert b"\\u" not in encoded


@pytest.mark.parametrize(
    "details",
    [
        {"ratio": 0.5},
        {"outer": {"inner": [1, 2.0]}},
        {"n": float("nan")},
    ],
    ids=["top_level", "nested", "nan"],
)
def test_details_with_a_float_anywhere_are_refused(details: dict[str, Any]) -> None:
    entry = dataclasses.replace(FIXED, details=details)

    with pytest.raises(TypeError, match="float"):
        canonical_json(entry)


@pytest.mark.parametrize(
    "details",
    [
        {"when": START},
        {"pair": (1, 2)},
        {"tags": {"a"}},
        {"raw": b"x"},
        {"nested": {1: "one"}},
    ],
    ids=["datetime", "tuple", "set", "bytes", "integer_key"],
)
def test_details_hold_nothing_that_json_does_not_give_back_as_written(
    details: dict[str, Any],
) -> None:
    entry = dataclasses.replace(FIXED, details=details)

    with pytest.raises(TypeError, match="details"):
        canonical_json(entry)


def test_details_take_text_integers_booleans_nulls_lists_and_any_mapping() -> None:
    details = MappingProxyType(
        {"big": 2**70, "yes": True, "none": None, "list": [], "map": MappingProxyType({"k": "v"})}
    )

    encoded = canonical_json(dataclasses.replace(FIXED, details=details))

    assert json.loads(encoded)["details"] == {
        "big": 2**70,
        "yes": True,
        "none": None,
        "list": [],
        "map": {"k": "v"},
    }


def test_the_chain_hash_is_the_sha256_of_the_previous_hash_and_the_canonical_form() -> None:
    first = chain_hash(GENESIS, FIXED)

    assert first == hashlib.sha256(GENESIS + SNAPSHOT).digest()
    assert chain_hash(first, FIXED) == hashlib.sha256(first + SNAPSHOT).digest()
    assert chain_hash(first, FIXED) != first


def test_an_entry_cannot_be_changed() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        FIXED.outcome = "denied"  # type: ignore[misc]


def test_the_actions_the_api_audits() -> None:
    assert {action.value for action in AuditAction} == {
        "key.created",
        "key.revoked",
        "data.read",
        "sessions.read",
        "grant.created",
        "grant.revoked",
        "grant.expired",
        "grant.data.read",
        "export.requested",
        "export.succeeded",
        "export.failed",
        "export.url_issued",
        "export.expired",
        "access.denied",
    }


# --- append -----------------------------------------------------------------------------------


def test_each_appended_row_links_to_the_one_before(engine: Engine, clock: FakeClock) -> None:
    entries = [an_entry(clock, n) for n in range(3)]
    log = AuditLog(clock)
    with engine.begin() as conn:
        ids = [log.append(conn, entry) for entry in entries]

    with engine.connect() as conn:
        rows = conn.execute(select(audit_log).order_by(audit_log.c.id)).all()

    assert ids == [row.id for row in rows] == sorted(ids)
    previous = GENESIS
    for row, entry in zip(rows, entries, strict=True):
        assert row.prev_hash == previous
        assert row.row_hash == chain_hash(previous, entry)
        previous = row.row_hash


def test_append_takes_the_chain_lock_before_it_reads_the_head(
    engine: Engine, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The real lock is Postgres's (see the integration tests); here a stand-in shows the order."""
    asked: list[tuple[str, int]] = []

    def lock_sql(dialect: str, timeout_ms: int) -> list[str]:
        asked.append((dialect, timeout_ms))
        return ["SELECT 'chain lock'"]

    monkeypatch.setattr(audit_module, "chain_lock_sql", lock_sql)
    statements: list[str] = []
    event.listen(engine, "before_cursor_execute", lambda *args: statements.append(args[2]))

    with engine.begin() as conn:
        AuditLog(clock).append(conn, an_entry(clock, 0))

    assert asked == [("sqlite", 5_000)]  # five seconds to get the lock, unless told otherwise
    assert [statement.split()[0] for statement in statements] == ["SELECT", "SELECT", "INSERT"]
    assert statements[0] == "SELECT 'chain lock'"
    assert "row_hash" in statements[1]


def test_append_times_both_the_lock_statements_and_the_whole_write(
    engine: Engine, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    observed: list[tuple[float, float]] = []

    class Recorder:
        def observe_append(self, lock_wait_s: float, total_s: float) -> None:
            observed.append((lock_wait_s, total_s))

    log = AuditLog(clock, timings=Recorder())
    with engine.begin() as conn:
        log.append(conn, an_entry(clock, 0))

    monkeypatch.setattr(audit_module, "chain_lock_sql", lambda _d, _t: ["SELECT 'chain lock'"])
    with engine.begin() as conn:
        log.append(conn, an_entry(clock, 1))

    assert len(observed) == 2
    assert observed[0][0] == 0.0
    assert observed[0][1] >= observed[0][0]
    assert observed[1][0] >= 0.0
    assert observed[1][1] >= observed[1][0]


def test_the_log_waits_for_the_chain_lock_as_long_as_it_is_told(
    engine: Engine, clock: FakeClock
) -> None:
    """The wait is the log's own, so the tests can shorten it; it can never be no deadline."""
    with pytest.raises(ValueError, match="at least 1 ms"), engine.begin() as conn:
        AuditLog(clock, lock_timeout_ms=0).append(conn, an_entry(clock, 0))

    assert AuditLog(clock).verify(engine).rows == 0


def test_an_entry_with_a_float_is_refused_before_anything_is_written(
    engine: Engine, clock: FakeClock
) -> None:
    entry = dataclasses.replace(an_entry(clock, 0), details={"ratio": 0.5})

    with pytest.raises(TypeError), engine.begin() as conn:
        AuditLog(clock).append(conn, entry)

    assert AuditLog(clock).verify(engine).rows == 0


def test_an_append_rolled_back_with_its_transaction_leaves_the_chain_intact(
    engine: Engine, clock: FakeClock
) -> None:
    log = AuditLog(clock)
    fill(engine, clock, 2)
    with engine.connect() as conn:
        transaction = conn.begin()
        log.append(conn, an_entry(clock, 2))
        transaction.rollback()
    fill(engine, clock, 1)

    result = log.verify(engine)

    assert (result.ok, result.rows) == (True, 3)


# --- entries stamped by the log -----------------------------------------------------------------


def test_an_entry_of_the_log_bears_the_time_of_its_clock(clock: FakeClock) -> None:
    clock.set(datetime(2026, 11, 11, 8, 15, 0, 250, tzinfo=UTC))

    entry = AuditLog(clock).entry(AuditAction.ACCESS_DENIED, "denied")

    assert entry == AuditEntry(
        occurred_at=datetime(2026, 11, 11, 8, 15, 0, 250, tzinfo=UTC),
        request_id=None,
        actor_key_id=None,
        actor_role=None,
        action=AuditAction.ACCESS_DENIED,
        holder=None,
        grant_id=None,
        outcome="denied",
        details={},
    )


def test_an_entry_of_the_log_carries_what_its_caller_gives(clock: FakeClock) -> None:
    grant = uuid.uuid4()

    entry = AuditLog(clock).entry(
        AuditAction.GRANT_DATA_READ,
        "allowed",
        request_id="req-7",
        actor_key_id="0123456789abcdef",
        actor_role="third_party",
        holder=HOLDER,
        grant_id=grant,
        details={"rows": 2},
    )

    assert entry == dataclasses.replace(
        FIXED, occurred_at=START, request_id="req-7", grant_id=grant, details={"rows": 2}
    )


def test_each_entry_is_stamped_when_the_log_builds_it(engine: Engine, clock: FakeClock) -> None:
    log = AuditLog(clock)
    first = log.entry(AuditAction.DATA_READ, "allowed")
    clock.advance(timedelta(minutes=1))
    second = log.entry(AuditAction.DATA_READ, "error")
    with engine.begin() as conn:
        log.append(conn, first)
        log.append(conn, second)

    newest, oldest = log.recent(engine, 2)

    assert oldest["occurred_at"] == "2026-11-10T12:00:00.000000Z"
    assert newest["occurred_at"] == "2026-11-10T12:01:00.000000Z"
    assert (oldest["details"], newest["details"]) == ({}, {})
    assert log.verify(engine).ok


# --- verify -----------------------------------------------------------------------------------


@pytest.mark.parametrize("batch", [1, 7, 10_000])
def test_an_intact_chain_verifies_and_reports_its_head(
    engine: Engine, clock: FakeClock, batch: int
) -> None:
    ids = fill(engine, clock, 25)

    result = AuditLog(clock).verify(engine, batch=batch)

    assert result == VerifyResult(
        ok=True,
        rows=25,
        head_hash=stored_hashes(engine)[ids[-1]].hex(),
        first_broken_id=None,
        reason=None,
        breaks=0,
    )


def test_an_empty_log_verifies_with_no_head(engine: Engine, clock: FakeClock) -> None:
    assert AuditLog(clock).verify(engine) == VerifyResult(
        ok=True, rows=0, head_hash=None, first_broken_id=None, reason=None, breaks=0
    )


@pytest.mark.parametrize("batch", [7, 10_000])
def test_an_edited_row_breaks_the_chain_at_that_row(
    engine: Engine, clock: FakeClock, batch: int
) -> None:
    fill(engine, clock, 25)
    tamper(engine, "UPDATE audit_log SET details = :details WHERE id = 13", details='{"n": 99}')

    result = AuditLog(clock).verify(engine, batch=batch)

    assert result == VerifyResult(
        ok=False,
        rows=12,
        head_hash=stored_hashes(engine)[12].hex(),
        first_broken_id=13,
        reason="row_hash_mismatch",
        breaks=1,
    )


@pytest.mark.parametrize("batch", [7, 10_000])
def test_a_deleted_row_breaks_the_chain_at_the_next_one(
    engine: Engine, clock: FakeClock, batch: int
) -> None:
    fill(engine, clock, 25)
    tamper(engine, "DELETE FROM audit_log WHERE id = 10")

    result = AuditLog(clock).verify(engine, batch=batch)

    assert (result.ok, result.first_broken_id, result.reason) == (False, 11, "prev_hash_mismatch")
    assert (result.rows, result.head_hash, result.breaks) == (9, stored_hashes(engine)[9].hex(), 1)


@pytest.mark.parametrize("batch", [1, 7, 10_000])
def test_verify_goes_on_past_a_break_and_counts_every_one(
    engine: Engine, clock: FakeClock, batch: int
) -> None:
    """Two edited rows far apart: both count, the first one is described, and the rows whole
    before it are those reported, as when the walk stopped there."""
    fill(engine, clock, 25)
    tamper(engine, "UPDATE audit_log SET outcome = 'denied' WHERE id IN (8, 20)")

    result = AuditLog(clock).verify(engine, batch=batch)

    assert result == VerifyResult(
        ok=False,
        rows=7,
        head_hash=stored_hashes(engine)[7].hex(),
        first_broken_id=8,
        reason="row_hash_mismatch",
        breaks=2,
    )


@pytest.mark.parametrize("batch", [7, 10_000])
def test_a_deleted_row_and_a_later_edited_one_both_count(
    engine: Engine, clock: FakeClock, batch: int
) -> None:
    """Past a break the walk follows the row_hash the broken row keeps, so the rows after it
    that are whole do not count, and the next real break does."""
    fill(engine, clock, 25)
    tamper(engine, "DELETE FROM audit_log WHERE id = 10")
    tamper(engine, "UPDATE audit_log SET request_id = 'req-other' WHERE id = 18")

    result = AuditLog(clock).verify(engine, batch=batch)

    assert (result.ok, result.breaks) == (False, 2)
    assert (result.first_broken_id, result.reason, result.rows) == (11, "prev_hash_mismatch", 9)


@pytest.mark.parametrize("batch", [3, 10_000])
@pytest.mark.parametrize(
    ("statements", "breaks", "first", "reason", "rows"),
    [
        pytest.param([], 0, None, None, 10, id="intact"),
        pytest.param(
            ["UPDATE audit_log SET outcome = 'denied' WHERE id = 5"],
            1,  # its own hash
            5,
            "row_hash_mismatch",
            4,
            id="content-edited",
        ),
        pytest.param(
            ["UPDATE audit_log SET row_hash = randomblob(32) WHERE id = 5"],
            2,  # its own hash and the link of the next row
            5,
            "row_hash_mismatch",
            4,
            id="row-hash-edited",
        ),
        pytest.param(
            ["UPDATE audit_log SET prev_hash = randomblob(32) WHERE id = 5"],
            2,  # its link and its own hash
            5,
            "prev_hash_mismatch",
            4,
            id="prev-hash-edited",
        ),
        pytest.param(
            ["DELETE FROM audit_log WHERE id = 5"],
            1,  # the link of the next row
            6,
            "prev_hash_mismatch",
            4,
            id="row-deleted",
        ),
        pytest.param(
            ["DELETE FROM audit_log WHERE id IN (5, 6, 7)"],
            1,  # one gap: how many rows it held cannot be told
            8,
            "prev_hash_mismatch",
            4,
            id="run-of-rows-deleted",
        ),
        pytest.param(
            [
                "DELETE FROM audit_log WHERE id = 5",
                "UPDATE audit_log SET outcome = 'denied' WHERE id = 6",
            ],
            2,  # the link of the next row and its own hash
            6,
            "prev_hash_mismatch",
            4,
            id="row-deleted-and-the-next-edited",
        ),
        pytest.param(
            ["DELETE FROM audit_log WHERE id >= 8"],
            0,  # a shorter chain is still whole: only a head kept elsewhere tells
            None,
            None,
            7,
            id="rows-cut-from-the-end",
        ),
    ],
)
def test_breaks_counts_each_failed_check_the_link_and_the_own_hash_of_every_row(
    engine: Engine,
    clock: FakeClock,
    statements: list[str],
    breaks: int,
    first: int | None,
    reason: str | None,
    rows: int,
    batch: int,
) -> None:
    """Two checks per row, each on its own: its prev_hash is the row_hash kept by the row before
    (the genesis for the first), and its row_hash is the hash of that prev_hash and its content.
    When both fail in the first broken row, the link is the reason given."""
    fill(engine, clock, 10)
    for statement in statements:
        tamper(engine, statement)

    result = AuditLog(clock).verify(engine, batch=batch)

    assert (result.ok, result.breaks) == (breaks == 0, breaks)
    assert (result.first_broken_id, result.reason, result.rows) == (first, reason, rows)


@pytest.mark.parametrize(
    ("column", "value", "reason", "breaks"),
    [
        ("occurred_at", "2030-01-01 00:00:00.000000", "row_hash_mismatch", 1),
        ("request_id", "req-other", "row_hash_mismatch", 1),
        ("actor_key_id", "fedcba9876543210", "row_hash_mismatch", 1),
        ("actor_role", "operator", "row_hash_mismatch", 1),
        ("action", "sessions.read", "row_hash_mismatch", 1),
        ("holder", "cd" * 32, "row_hash_mismatch", 1),
        ("grant_id", uuid.uuid4().hex, "row_hash_mismatch", 1),
        ("outcome", "denied", "row_hash_mismatch", 1),
        ("details", '{"n": 1.5}', "row_hash_mismatch", 1),  # a float append would have refused
        # Its own hash fails, and so does the link of the next row, made to the hash it had.
        ("row_hash", b"\x01" * 32, "row_hash_mismatch", 2),
        # Its link fails, and so does its own hash, which covers the prev_hash it keeps.
        ("prev_hash", b"\x01" * 32, "prev_hash_mismatch", 2),
    ],
)
def test_a_change_to_any_column_of_a_row_is_found(
    engine: Engine, clock: FakeClock, column: str, value: object, reason: str, breaks: int
) -> None:
    fill(engine, clock, 3)
    statement = f"UPDATE audit_log SET {column} = :value WHERE id = 2"  # noqa: S608 (a test constant)
    tamper(engine, statement, value=value)

    result = AuditLog(clock).verify(engine)

    assert (result.ok, result.rows, result.first_broken_id, result.reason) == (False, 1, 2, reason)
    assert result.breaks == breaks


def test_an_edited_first_row_leaves_no_intact_head(engine: Engine, clock: FakeClock) -> None:
    fill(engine, clock, 3)
    tamper(engine, "UPDATE audit_log SET outcome = 'error' WHERE id = 1")

    result = AuditLog(clock).verify(engine)

    assert (result.rows, result.head_hash, result.first_broken_id, result.breaks) == (0, None, 1, 1)


@pytest.mark.parametrize("batch", [0, -1])
def test_verify_reads_at_least_one_row_per_batch(
    engine: Engine, clock: FakeClock, batch: int
) -> None:
    with pytest.raises(ValueError, match="batch"):
        AuditLog(clock).verify(engine, batch=batch)


# --- the anchor -------------------------------------------------------------------------------


@dataclasses.dataclass
class Anchors:
    """Where a test keeps its anchors: ``latest`` gives ``anchor`` (or raises that the anchor of
    ``unreadable`` holds none, or, ``unavailable``, that the store did not answer), and ``asked``
    holds the day it was asked for each time."""

    anchor: Anchor | None = None
    unreadable: date | None = None
    unavailable: bool = False
    asked: list[date] = dataclasses.field(default_factory=list)

    def latest(self, today: date) -> Anchor | None:
        self.asked.append(today)
        if self.unavailable:
            raise AnchorsUnavailable
        if self.unreadable is not None:
            raise UnreadableAnchor(self.unreadable)
        return self.anchor


def anchored(engine: Engine, clock: FakeClock, rows: int) -> Anchors:
    """``rows`` rows in the chain and the anchor of the chain as they leave it."""
    fill(engine, clock, rows)
    anchor = AuditLog(clock).anchor(engine, clock.now())
    assert anchor is not None
    return Anchors(anchor)


def test_an_empty_chain_has_no_anchor(engine: Engine, clock: FakeClock) -> None:
    assert AuditLog(clock).anchor(engine, clock.now()) is None


def test_the_anchor_is_the_last_row_of_the_chain_and_the_day_in_utc(
    engine: Engine, clock: FakeClock
) -> None:
    ids = fill(engine, clock, 5)
    now = datetime(2026, 11, 11, 0, 30, tzinfo=timezone(timedelta(hours=2)))  # the 10th in UTC

    anchor = AuditLog(clock).anchor(engine, now)

    assert anchor == Anchor(
        date=date(2026, 11, 10),
        written_at=datetime(2026, 11, 10, 22, 30, tzinfo=UTC),
        rows=5,
        head_id=ids[-1],
        head_hash=stored_hashes(engine)[ids[-1]].hex(),
    )


def test_the_anchor_counts_the_rows_up_to_its_head_not_their_ids(
    engine: Engine, clock: FakeClock
) -> None:
    ids = fill(engine, clock, 5)
    tamper(engine, "DELETE FROM audit_log WHERE id = :id", id=ids[1])

    anchor = AuditLog(clock).anchor(engine, clock.now())

    assert anchor is not None
    assert (anchor.rows, anchor.head_id) == (4, ids[-1])


def test_verify_with_the_anchor_that_holds_says_so_and_its_day(
    engine: Engine, clock: FakeClock
) -> None:
    """Rows written after the anchor are the tail it does not cover yet: they change nothing."""
    anchors = anchored(engine, clock, 5)
    ids = fill(engine, clock, 3)

    result = AuditLog(clock).verify(engine, anchors=anchors)

    assert result == VerifyResult(
        ok=True,
        rows=8,
        head_hash=stored_hashes(engine)[ids[-1]].hex(),
        first_broken_id=None,
        reason=None,
        breaks=0,
        anchor_date=START.date(),
        anchor_ok=True,
        anchor_consulted=True,
    )
    assert anchors.asked == [START.date()]  # once, up to the day of the log's clock in UTC


@pytest.mark.parametrize(
    "cut",
    ["DELETE FROM audit_log WHERE id >= 5", "DELETE FROM audit_log WHERE id >= 2"],
    ids=["its-head-and-after", "most-of-the-chain"],
)
def test_a_chain_cut_from_its_end_past_its_anchor_does_not_hold_it(
    engine: Engine, clock: FakeClock, cut: str
) -> None:
    """The shorter chain is still whole: only the anchor tells, and no row is to blame."""
    anchors = anchored(engine, clock, 5)
    fill(engine, clock, 1)
    tamper(engine, cut)

    result = AuditLog(clock).verify(engine, anchors=anchors)

    assert (result.ok, result.reason, result.first_broken_id, result.breaks) == (
        False,
        "anchor_mismatch",
        None,
        0,
    )
    assert (result.anchor_date, result.anchor_ok) == (START.date(), False)


def test_rows_cut_from_the_tail_the_anchor_does_not_cover_go_unseen(
    engine: Engine, clock: FakeClock
) -> None:
    """The limit of the anchor: what was written after it is not anchored yet."""
    anchors = anchored(engine, clock, 5)
    fill(engine, clock, 2)
    tamper(engine, "DELETE FROM audit_log WHERE id > 5")

    result = AuditLog(clock).verify(engine, anchors=anchors)

    assert (result.ok, result.rows, result.anchor_ok) == (True, 5, True)


@pytest.mark.parametrize(
    ("statement", "reason", "anchor_ok"),
    [
        pytest.param(
            "UPDATE audit_log SET row_hash = randomblob(32) WHERE id = 5",
            "row_hash_mismatch",
            False,  # the hash the anchor keeps is no longer there
            id="its-hash",
        ),
        pytest.param(
            "UPDATE audit_log SET outcome = 'denied' WHERE id = 5",
            "row_hash_mismatch",
            True,  # the chain tells: its hash no longer covers it
            id="its-content",
        ),
    ],
)
def test_the_head_row_of_the_anchor_edited_fails_the_verification(
    engine: Engine, clock: FakeClock, statement: str, reason: str, anchor_ok: bool
) -> None:
    anchors = anchored(engine, clock, 5)
    tamper(engine, statement)

    result = AuditLog(clock).verify(engine, anchors=anchors)

    assert (result.ok, result.first_broken_id, result.reason) == (False, 5, reason)
    assert result.anchor_ok is anchor_ok


def test_a_break_of_the_chain_is_still_what_verify_describes_with_the_anchor_failed_too(
    engine: Engine, clock: FakeClock
) -> None:
    anchors = anchored(engine, clock, 5)
    tamper(engine, "DELETE FROM audit_log WHERE id = 2")

    result = AuditLog(clock).verify(engine, anchors=anchors)

    assert (result.ok, result.first_broken_id, result.reason, result.breaks) == (
        False,
        3,
        "prev_hash_mismatch",
        1,
    )
    assert result.anchor_ok is False  # four rows up to its head, where it says five


@pytest.mark.parametrize(
    "change",
    [{"rows": 6}, {"rows": 4}, {"head_hash": "00" * 32}, {"head_id": 6}],
    ids=["more-rows", "fewer-rows", "another-hash", "another-head"],
)
def test_an_anchor_that_says_otherwise_of_the_chain_does_not_hold(
    engine: Engine, clock: FakeClock, change: dict[str, Any]
) -> None:
    anchors = anchored(engine, clock, 5)
    assert anchors.anchor is not None
    anchors.anchor = dataclasses.replace(anchors.anchor, **change)

    result = AuditLog(clock).verify(engine, anchors=anchors)

    assert (result.ok, result.reason, result.anchor_ok) == (False, "anchor_mismatch", False)


@pytest.mark.parametrize(
    ("anchors", "consulted"),
    [(None, False), (Anchors(unavailable=True), False), (Anchors(None), True)],
    ids=["nowhere-to-look", "store-did-not-answer", "none-kept"],
)
def test_without_an_anchor_verify_checks_the_chain_alone_and_says_whether_it_could_look(
    engine: Engine, clock: FakeClock, anchors: Anchors | None, consulted: bool
) -> None:
    """Neither turns the check into a failure; only the store that answered was consulted, so a
    store down, or another bucket than the sweep's, does not pass for a chain not anchored yet."""
    fill(engine, clock, 3)

    result = AuditLog(clock).verify(engine, anchors=anchors)

    assert result == dataclasses.replace(AuditLog(clock).verify(engine), anchor_consulted=consulted)
    assert (result.ok, result.anchor_date, result.anchor_ok) == (True, None, None)
    assert result.anchor_consulted is consulted


def test_an_anchor_compared_or_one_that_holds_no_anchor_was_consulted(
    engine: Engine, clock: FakeClock
) -> None:
    held = anchored(engine, clock, 3)

    assert AuditLog(clock).verify(engine, anchors=held).anchor_consulted is True
    unreadable = Anchors(unreadable=START.date())
    assert AuditLog(clock).verify(engine, anchors=unreadable).anchor_consulted is True


def test_a_store_that_does_not_answer_leaves_a_broken_chain_broken(
    engine: Engine, clock: FakeClock
) -> None:
    fill(engine, clock, 3)
    tamper(engine, "UPDATE audit_log SET outcome = 'denied' WHERE id = 2")

    result = AuditLog(clock).verify(engine, anchors=Anchors(unavailable=True))

    assert (result.ok, result.reason, result.anchor_ok) == (False, "row_hash_mismatch", None)
    assert result.anchor_consulted is False


def test_an_anchor_that_holds_no_anchor_fails_the_verification_of_a_whole_chain(
    engine: Engine, clock: FakeClock
) -> None:
    """A key there whose object is no anchor (another schema, a bug, someone else's object) is
    no anchor missing: it must not turn the check off."""
    fill(engine, clock, 3)
    day = date(2026, 11, 9)

    result = AuditLog(clock).verify(engine, anchors=Anchors(unreadable=day))

    assert (result.ok, result.reason, result.first_broken_id, result.breaks) == (
        False,
        "anchor_unreadable",
        None,
        0,
    )
    assert (result.anchor_date, result.anchor_ok) == (day, False)


def test_a_break_of_the_chain_is_still_its_reason_with_an_anchor_that_cannot_be_read(
    engine: Engine, clock: FakeClock
) -> None:
    fill(engine, clock, 3)
    tamper(engine, "UPDATE audit_log SET outcome = 'denied' WHERE id = 2")

    result = AuditLog(clock).verify(engine, anchors=Anchors(unreadable=START.date()))

    assert (result.ok, result.reason, result.first_broken_id) == (False, "row_hash_mismatch", 2)
    assert result.anchor_ok is False


def test_the_newest_anchor_is_asked_for_up_to_the_day_of_the_clock_in_utc(engine: Engine) -> None:
    clock = FakeClock(datetime(2026, 11, 11, 0, 30, tzinfo=timezone(timedelta(hours=2))))
    anchors = Anchors()

    AuditLog(clock).verify(engine, anchors=anchors)

    assert anchors.asked == [date(2026, 11, 10)]


def test_without_an_anchor_a_broken_chain_is_still_broken(engine: Engine, clock: FakeClock) -> None:
    fill(engine, clock, 3)
    tamper(engine, "UPDATE audit_log SET outcome = 'denied' WHERE id = 2")

    result = AuditLog(clock).verify(engine, anchors=Anchors(None))

    assert (result.ok, result.reason, result.anchor_ok) == (False, "row_hash_mismatch", None)


# --- recent -----------------------------------------------------------------------------------


def test_recent_returns_the_newest_rows_first_ready_for_json(
    engine: Engine, clock: FakeClock
) -> None:
    ids = fill(engine, clock, 5)

    newest, older = AuditLog(clock).recent(engine, 2)

    assert [newest["id"], older["id"]] == [ids[4], ids[3]]
    assert newest["occurred_at"] == "2026-11-10T12:00:04.000000Z"
    assert newest["prev_hash"] == older["row_hash"] == stored_hashes(engine)[ids[3]].hex()
    assert (newest["action"], newest["outcome"], newest["holder"]) == (
        "data.read",
        "allowed",
        HOLDER,
    )
    assert newest["details"] == {
        "n": 4,
        "types": ["sessions"],
        "filters": {"from": "2026-11-01", "to": None},
    }
    assert newest["grant_id"] is None
    assert uuid.UUID(older["grant_id"])
    assert json.loads(json.dumps([newest, older])) == [newest, older]


@pytest.mark.parametrize("limit", [0, -1])
def test_recent_returns_at_least_one_row(engine: Engine, clock: FakeClock, limit: int) -> None:
    with pytest.raises(ValueError, match="limit"):
        AuditLog(clock).recent(engine, limit)


def test_recent_pages_backwards_from_the_oldest_id_of_the_page_before(
    engine: Engine, clock: FakeClock
) -> None:
    ids = fill(engine, clock, 7)
    log = AuditLog(clock)

    pages = [[row["id"] for row in log.recent(engine, 3)]]
    while pages[-1]:
        pages.append([row["id"] for row in log.recent(engine, 3, before_id=pages[-1][-1])])

    assert pages == [ids[6:3:-1], ids[3:0:-1], ids[:1], []]


def test_recent_without_its_filters_gives_what_it_gave_before_them(
    engine: Engine, clock: FakeClock
) -> None:
    fill(engine, clock, 4)
    log = AuditLog(clock)

    assert log.recent(engine, 10) == log.recent(
        engine, 10, before_id=None, actor_key_id=None, holder=None, action=None
    )
    assert [row["id"] for row in log.recent(engine, 10)] == [4, 3, 2, 1]


def _append_varied(engine: Engine, clock: FakeClock) -> dict[str, int]:
    """Six rows that tell the filters apart, by name: who acted, about whom and how."""
    log = AuditLog(clock)
    rows = {
        "a_reads_h": ("aaaaaaaaaaaaaaaa", HOLDER, AuditAction.DATA_READ),
        "b_reads_h": ("bbbbbbbbbbbbbbbb", HOLDER, AuditAction.DATA_READ),
        "a_reads_other": ("aaaaaaaaaaaaaaaa", "cd" * 32, AuditAction.DATA_READ),
        "a_sessions_h": ("aaaaaaaaaaaaaaaa", HOLDER, AuditAction.SESSIONS_READ),
        "cli_creates_h": (None, HOLDER, AuditAction.KEY_CREATED),
        "a_reads_h_again": ("aaaaaaaaaaaaaaaa", HOLDER, AuditAction.DATA_READ),
    }
    ids = {}
    for n, (name, (actor, holder, action)) in enumerate(rows.items()):
        entry = dataclasses.replace(
            an_entry(clock, n), actor_key_id=actor, holder=holder, action=action
        )
        with engine.begin() as conn:
            ids[name] = log.append(conn, entry)
    return ids


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        (
            {"actor_key_id": "aaaaaaaaaaaaaaaa"},
            ["a_reads_h_again", "a_sessions_h", "a_reads_other", "a_reads_h"],
        ),
        ({"holder": "cd" * 32}, ["a_reads_other"]),
        ({"action": "data.read"}, ["a_reads_h_again", "a_reads_other", "b_reads_h", "a_reads_h"]),
        ({"action": AuditAction.KEY_CREATED}, ["cli_creates_h"]),
        (
            {"actor_key_id": "aaaaaaaaaaaaaaaa", "holder": HOLDER, "action": "data.read"},
            ["a_reads_h_again", "a_reads_h"],
        ),
        ({"actor_key_id": "bbbbbbbbbbbbbbbb", "action": "sessions.read"}, []),
        ({"actor_key_id": "cccccccccccccccc"}, []),
    ],
    ids=["actor", "holder", "action", "action-as-enum", "all-three", "none-match-both", "unknown"],
)
def test_recent_keeps_the_rows_that_match_every_filter_given(
    engine: Engine, clock: FakeClock, filters: dict[str, str], expected: list[str]
) -> None:
    ids = _append_varied(engine, clock)

    rows = AuditLog(clock).recent(engine, 100, **filters)

    assert [row["id"] for row in rows] == [ids[name] for name in expected]


def test_recent_pages_backwards_within_its_filters(engine: Engine, clock: FakeClock) -> None:
    ids = _append_varied(engine, clock)
    log = AuditLog(clock)
    mine = {"actor_key_id": "aaaaaaaaaaaaaaaa", "action": "data.read"}

    first = log.recent(engine, 2, **mine)
    second = log.recent(engine, 2, before_id=first[-1]["id"], **mine)

    assert [row["id"] for row in first] == [ids["a_reads_h_again"], ids["a_reads_other"]]
    assert [row["id"] for row in second] == [ids["a_reads_h"]]


def test_the_chain_verification_lifts_the_timeout_in_postgres(
    engine: Engine, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    fill(engine, clock, 3)
    anchors = anchored(engine, clock, 1)
    seen: list[str] = []

    # On SQLite, SET LOCAL is never sent.
    event.listen(engine, "before_cursor_execute", lambda _c, _cu, sql, *_r: seen.append(sql))
    assert AuditLog(clock).verify(engine).ok
    assert "SET LOCAL statement_timeout = 0" not in seen

    # When dialect.name == "postgresql", verify lifts statement_timeout at the start of its tx.
    executed: list[str] = []
    real_begin = engine.begin

    class _FakePostgresConn:
        def __init__(self, cm: Any) -> None:
            self._cm = cm
            self._conn: Any = None
            self.dialect = type("_D", (), {"name": "postgresql"})()

        def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
            sql = str(statement)
            executed.append(sql)
            if sql == "SET LOCAL statement_timeout = 0":
                return None
            return self._conn.execute(statement, *args, **kwargs)

        def __enter__(self) -> Any:
            self._conn = self._cm.__enter__()
            return self

        def __exit__(self, *exc: Any) -> Any:
            return self._cm.__exit__(*exc)

    monkeypatch.setattr(engine, "begin", lambda: _FakePostgresConn(real_begin()))
    result = AuditLog(clock).verify(engine, anchors=anchors)
    assert executed[0] == "SET LOCAL statement_timeout = 0"
    assert result.ok
    assert result.rows == 4
