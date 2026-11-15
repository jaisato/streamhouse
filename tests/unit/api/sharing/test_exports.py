"""The queue of exports: three open per holder, claimed once, taken back when stale, expired."""

import hashlib
import re
import secrets
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import Engine, event, func, select, update

from streamhouse.api.audit import AuditLog
from streamhouse.api.auth import Principal
from streamhouse.api.db import export_jobs
from streamhouse.api.error_text import describe_without_locations
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.sharing import exports as exports_module
from streamhouse.api.sharing.exports import (
    EXPORT_REQUESTS_LOCK,
    GAVE_UP,
    MAX_EXPORTS_PER_DAY,
    MAX_OPEN_EXPORTS,
    ExportJob,
    ExportJobStore,
    ExportQuotaExceeded,
    ExportRequest,
    TooManyExports,
    export_requests_lock_sql,
)
from streamhouse.lakehouse.duck import DuckDBSetupError
from tests.unit.api.support import HOLDER, START, FakeClock

OTHER_HOLDER = secrets.token_hex(32)
ACTOR = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER)
OTHER_ACTOR = Principal(key_id="fedcba9876543210", role="holder", subject=OTHER_HOLDER)
STALE = timedelta(minutes=30)
MANIFEST = {"types": {"sessions": {"rows": 2, "sha256": "ab" * 32}}, "schema_version": 1}


@pytest.fixture
def store(engine: Engine, clock: FakeClock) -> ExportJobStore:
    return ExportJobStore(engine, AuditLog(clock), clock)


def audit_rows(engine: Engine) -> list[dict[str, Any]]:
    """Every audit row, oldest first."""
    return list(reversed(AuditLog(FakeClock()).recent(engine, 100)))


def actions(engine: Engine) -> list[str]:
    return [row["action"] for row in audit_rows(engine)]


def prefix_of(job: ExportJob) -> str:
    return f"s3://exports/holders/{job.holder}/{job.id}/"


def claimed(store: ExportJobStore) -> ExportJob:
    job = store.claim_next()
    assert job is not None
    return job


# --- what a holder asks for -------------------------------------------------------------------


def test_an_export_is_parquet_of_everything_unless_asked_otherwise() -> None:
    request = ExportRequest()

    assert (request.format, request.types) == ("parquet", None)
    assert ExportRequest(types=None) == request


@pytest.mark.parametrize("types", [["sessions"], ["meter_values", "payment_receipts"]])
def test_an_export_may_name_some_record_types_or_the_sessions(types: list[str]) -> None:
    assert ExportRequest(format="csv", types=types).types == types


@pytest.mark.parametrize(
    "types",
    [[], ["sessions", "sessions"], ["status_notifications"], ["heartbeats"]],
    ids=["empty", "repeated", "status_notifications", "heartbeats"],
)
def test_an_export_names_record_types_or_the_sessions_each_once(types: list[str]) -> None:
    with pytest.raises(ValidationError, match="types"):
        ExportRequest(types=types)


@pytest.mark.parametrize("export_format", ["json", "ndjson", "PARQUET", ""])
def test_an_export_is_parquet_or_csv(export_format: str) -> None:
    with pytest.raises(ValidationError, match="format"):
        ExportRequest(format=export_format)  # type: ignore[arg-type]


def test_the_request_takes_no_field_it_does_not_know() -> None:
    with pytest.raises(ValidationError, match="holder"):
        ExportRequest(holder=OTHER_HOLDER)  # type: ignore[call-arg]


# --- requesting -------------------------------------------------------------------------------


def test_a_requested_export_waits_in_the_queue(store: ExportJobStore) -> None:
    job = store.request(HOLDER, ExportRequest(format="csv", types=["sessions"]), ACTOR)

    assert job == ExportJob(
        id=job.id,
        holder=HOLDER,
        requested_by=ACTOR.key_id,
        format="csv",
        record_types=("sessions",),
        status="pending",
        attempts=0,
        created_at=START,
        started_at=None,
        finished_at=None,
        expires_at=None,
        object_prefix=None,
        manifest=None,
        error=None,
        files_deleted_at=None,
    )
    assert store.get(job.id, HOLDER) == job


def test_an_export_that_names_no_type_covers_every_record_type_and_the_sessions(
    store: ExportJobStore,
) -> None:
    job = store.request(HOLDER, ExportRequest(), ACTOR)

    assert job.record_types == GRANT_SCOPES
    assert store.get(job.id, HOLDER) == job


def test_requesting_an_export_is_audited_with_who_whose_and_what(
    store: ExportJobStore, engine: Engine
) -> None:
    job = store.request(HOLDER, ExportRequest(types=["meter_values", "sessions"]), ACTOR)

    [row] = audit_rows(engine)
    assert (row["action"], row["outcome"]) == ("export.requested", "allowed")
    assert (row["actor_key_id"], row["actor_role"]) == (ACTOR.key_id, "holder")
    assert (row["holder"], row["grant_id"]) == (HOLDER, None)
    assert row["details"] == {
        "export_id": str(job.id),
        "format": "parquet",
        "types": ["meter_values", "sessions"],
    }
    assert row["request_id"] is None


def test_the_request_of_an_export_is_audited_with_the_id_of_the_request_that_asked(
    store: ExportJobStore, engine: Engine
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR, request_id="req-7f3a")

    [row] = audit_rows(engine)
    assert (row["action"], row["request_id"]) == ("export.requested", "req-7f3a")


def test_the_fourth_open_export_of_a_holder_is_refused_and_leaves_no_trail(
    store: ExportJobStore, engine: Engine
) -> None:
    for _ in range(3):
        store.request(HOLDER, ExportRequest(), ACTOR)

    with pytest.raises(TooManyExports, match="3 exports"):
        store.request(HOLDER, ExportRequest(), ACTOR)

    assert MAX_OPEN_EXPORTS == 3
    with engine.connect() as conn:
        assert conn.execute(select(func.count()).select_from(export_jobs)).scalar_one() == 3
    assert actions(engine) == ["export.requested"] * 3


def test_the_most_open_exports_of_a_holder_is_the_store_s_own(
    engine: Engine, clock: FakeClock
) -> None:
    store = ExportJobStore(engine, AuditLog(clock), clock, max_open=1)
    store.request(HOLDER, ExportRequest(), ACTOR)

    with pytest.raises(TooManyExports, match="1 exports pending or running at most"):
        store.request(HOLDER, ExportRequest(), ACTOR)

    assert len(store.for_holder(HOLDER)) == 1
    assert actions(engine) == ["export.requested"]


@pytest.mark.parametrize("most", [0, -1])
def test_a_store_lets_a_holder_have_one_open_export_at_least(
    engine: Engine, clock: FakeClock, most: int
) -> None:
    with pytest.raises(ValueError, match="at least one"):
        ExportJobStore(engine, AuditLog(clock), clock, max_open=most)


def test_a_running_export_is_still_open_and_a_finished_one_is_not(
    store: ExportJobStore,
) -> None:
    for _ in range(3):
        store.request(HOLDER, ExportRequest(), ACTOR)
    running = claimed(store)
    with pytest.raises(TooManyExports):
        store.request(HOLDER, ExportRequest(), ACTOR)

    store.complete(running, prefix_of(running), MANIFEST, START + timedelta(days=7))
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.fail(claimed(store), RuntimeError("the lakehouse is down"))
    store.request(HOLDER, ExportRequest(), ACTOR)

    with pytest.raises(TooManyExports):
        store.request(HOLDER, ExportRequest(), ACTOR)


_LOCK = re.compile(r"SELECT pg_advisory_xact_lock\(7244, (-?\d+)\)")


def lock_key(holder: str) -> int:
    """The second key of the lock that serialises the export requests of ``holder``."""
    statement = export_requests_lock_sql("postgresql", holder, 1)[1]
    match = _LOCK.fullmatch(statement)
    assert match is not None, statement
    return int(match.group(1))


def test_the_requests_of_a_holder_wait_for_a_lock_of_their_own_in_postgres_only() -> None:
    """Waited for as long as the audit chain's lock, and taken before it in every transaction,
    so the two never wait for each other the other way round."""
    statements = export_requests_lock_sql("postgresql", HOLDER, 5_000)

    assert statements == [
        "SET LOCAL lock_timeout = '5000ms'",
        f"SELECT pg_advisory_xact_lock(7244, {lock_key(HOLDER)})",
        "SET LOCAL lock_timeout = DEFAULT",
    ]
    assert EXPORT_REQUESTS_LOCK == 7244
    assert export_requests_lock_sql("sqlite", HOLDER, 5_000) == []


def test_each_holder_gets_the_same_lock_key_every_time_and_a_32_bit_one() -> None:
    """Fixed holders: random ones would share a 32-bit key now and then, as birthdays do."""
    holders = [hashlib.sha256(f"holder-{n}".encode()).hexdigest() for n in range(200)]

    keys = [lock_key(holder) for holder in holders]

    assert keys == [lock_key(holder) for holder in holders]
    assert len(set(keys)) == len(holders)
    assert all(-(2**31) <= key < 2**31 for key in keys)


def test_a_request_takes_the_lock_of_its_holder_before_it_counts(
    engine: Engine, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The real lock is Postgres's (see the integration tests); here a stand-in shows the order,
    and that it waits as long as the audit log waits for the chain's lock."""
    asked: list[tuple[str, str, int]] = []

    def lock_sql(dialect: str, holder: str, timeout_ms: int) -> list[str]:
        asked.append((dialect, holder, timeout_ms))
        return ["SELECT 'requests lock'"]

    monkeypatch.setattr(exports_module, "export_requests_lock_sql", lock_sql)
    statements: list[str] = []
    event.listen(engine, "before_cursor_execute", lambda *args: statements.append(args[2]))

    ExportJobStore(engine, AuditLog(clock, lock_timeout_ms=250), clock).request(
        HOLDER, ExportRequest(), ACTOR
    )

    assert asked == [("sqlite", HOLDER, 250)]
    assert statements[0] == "SELECT 'requests lock'"
    assert "count(" in statements[1]


@pytest.mark.parametrize("dialect", ["postgresql", "sqlite"])
@pytest.mark.parametrize("timeout_ms", [0, -1])
def test_the_wait_for_the_lock_of_the_requests_always_ends(dialect: str, timeout_ms: int) -> None:
    """A lock_timeout of 0 is no deadline at all in Postgres."""
    with pytest.raises(ValueError, match="at least 1 ms"):
        export_requests_lock_sql(dialect, HOLDER, timeout_ms)


def test_the_open_exports_of_another_holder_do_not_count(store: ExportJobStore) -> None:
    for _ in range(3):
        store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)

    assert store.request(HOLDER, ExportRequest(), ACTOR).holder == HOLDER


# --- reading ----------------------------------------------------------------------------------


def test_a_holder_reads_only_their_own_exports_newest_first(
    store: ExportJobStore, clock: FakeClock
) -> None:
    first = store.request(HOLDER, ExportRequest(), ACTOR)
    clock.advance(timedelta(seconds=1))
    others = store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    clock.advance(timedelta(seconds=1))
    second = store.request(HOLDER, ExportRequest(format="csv"), ACTOR)

    assert store.for_holder(HOLDER) == [second, first]
    assert store.for_holder(OTHER_HOLDER) == [others]
    assert store.get(others.id, HOLDER) is None
    assert store.get(first.id, OTHER_HOLDER) is None
    assert store.get(uuid4(), HOLDER) is None
    assert store.for_holder(secrets.token_hex(32)) == []


# --- claiming ---------------------------------------------------------------------------------


def test_a_claim_takes_the_oldest_pending_export_and_marks_it_running(
    store: ExportJobStore, clock: FakeClock
) -> None:
    first = store.request(HOLDER, ExportRequest(), ACTOR)
    clock.advance(timedelta(seconds=1))
    store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    clock.advance(timedelta(minutes=1))

    job = store.claim_next()

    assert job == replace(first, status="running", attempts=1, started_at=clock.now())
    assert store.get(first.id, HOLDER) == job


def test_two_claims_in_a_row_never_take_the_same_export(store: ExportJobStore) -> None:
    first = store.request(HOLDER, ExportRequest(), ACTOR)
    second = store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)

    one, other = claimed(store), claimed(store)

    assert [one.id, other.id] == [first.id, second.id]
    assert store.claim_next() is None


def test_a_claim_is_not_audited(store: ExportJobStore, engine: Engine) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)

    claimed(store)

    assert actions(engine) == ["export.requested"]


def test_the_queue_says_whether_an_export_waits_to_be_claimed(store: ExportJobStore) -> None:
    assert store.has_pending() is False
    job = store.request(HOLDER, ExportRequest(), ACTOR)
    assert store.has_pending() is True
    running = claimed(store)
    assert store.has_pending() is False  # running is no longer waiting
    store.fail(running, RuntimeError("the store went away"))
    assert store.has_pending() is False
    assert job.id == running.id


def test_asking_whether_an_export_waits_writes_nothing(
    store: ExportJobStore, engine: Engine
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)

    store.has_pending()

    assert actions(engine) == ["export.requested"]
    [job] = store.for_holder(HOLDER)
    assert (job.status, job.attempts) == ("pending", 0)


def test_an_empty_queue_gives_nothing_to_claim(store: ExportJobStore) -> None:
    assert store.claim_next() is None


# --- completing and failing -------------------------------------------------------------------


def test_a_completed_export_keeps_where_its_files_are_and_until_when(
    store: ExportJobStore, clock: FakeClock
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)
    clock.advance(timedelta(minutes=2))

    done = store.complete(job, prefix_of(job), MANIFEST, START + timedelta(days=7))

    assert done == replace(
        job,
        status="succeeded",
        finished_at=START + timedelta(minutes=2),
        expires_at=START + timedelta(days=7),
        object_prefix=prefix_of(job),
        manifest=MANIFEST,
    )
    assert store.get(job.id, HOLDER) == done


def test_a_completion_is_audited_with_whose_export_and_until_when(
    store: ExportJobStore, engine: Engine
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)

    store.complete(job, prefix_of(job), MANIFEST, START + timedelta(days=7))

    row = audit_rows(engine)[-1]
    assert (row["action"], row["outcome"]) == ("export.succeeded", "allowed")
    assert (row["actor_key_id"], row["holder"]) == (None, HOLDER)
    assert row["details"] == {"export_id": str(job.id), "expires_at": "2026-11-17T12:00:00.000000Z"}


def test_a_failed_export_says_what_went_wrong_in_one_line_without_any_place(
    store: ExportJobStore, clock: FakeClock
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)
    clock.advance(timedelta(minutes=3))
    error = OSError(
        "could not write s3://key:secret@exports/holders/x/meter_values.parquet to 'exports'"
        " at seaweedfs:8333 (10.0.0.7)\nthe second line of the error"
    )

    failed = store.fail(job, error)

    assert failed == replace(
        job,
        status="failed",
        finished_at=START + timedelta(minutes=3),
        error="OSError: could not write <location> to <location> at <location> (<location>)",
    )
    assert store.get(job.id, HOLDER) == failed


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("x" * 1_000),
        RuntimeError(),
        DuckDBSetupError("s3://exports at seaweedfs:8333", "IOException"),
    ],
    ids=["long", "without_text", "duckdb_setup"],
)
def test_a_failed_export_keeps_the_line_without_places_that_the_logs_would_write(
    store: ExportJobStore, error: Exception
) -> None:
    """The same line the worker can log for the same failure (cases in test_error_text)."""
    store.request(HOLDER, ExportRequest(), ACTOR)

    failed = store.fail(claimed(store), error)

    assert failed is not None
    assert failed.error == describe_without_locations(error)


def test_a_failure_is_audited_as_an_error_with_what_went_wrong(
    store: ExportJobStore, engine: Engine
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)

    store.fail(job, RuntimeError("the lakehouse is down"))

    row = audit_rows(engine)[-1]
    assert (row["action"], row["outcome"]) == ("export.failed", "error")
    assert (row["actor_key_id"], row["holder"]) == (None, HOLDER)
    assert row["details"] == {
        "export_id": str(job.id),
        "attempts": 1,
        "error": "RuntimeError: the lakehouse is down",
    }


def test_only_a_running_export_completes_or_fails(store: ExportJobStore, engine: Engine) -> None:
    pending = store.request(HOLDER, ExportRequest(), ACTOR)

    assert store.complete(pending, prefix_of(pending), MANIFEST, START) is None
    assert store.fail(pending, RuntimeError("late")) is None
    assert store.complete(replace(pending, id=uuid4()), "s3://exports/x/", MANIFEST, START) is None

    assert store.get(pending.id, HOLDER) == pending
    assert actions(engine) == ["export.requested"]


def test_an_attempt_taken_back_and_claimed_again_neither_completes_nor_fails(
    store: ExportJobStore, engine: Engine, clock: FakeClock
) -> None:
    """A worker that took too long finishes on the next attempt's job: it must not touch it."""
    store.request(HOLDER, ExportRequest(), ACTOR)
    late = claimed(store)
    clock.advance(timedelta(hours=1))
    store.requeue_stale(clock.now(), STALE)
    current = claimed(store)
    assert (late.id, late.attempts, current.attempts) == (current.id, 1, 2)

    assert store.complete(late, prefix_of(late), MANIFEST, START + timedelta(days=7)) is None
    assert store.fail(late, RuntimeError("late")) is None

    assert store.get(current.id, HOLDER) == current
    assert actions(engine) == ["export.requested"]
    done = store.complete(current, prefix_of(current), MANIFEST, START + timedelta(days=7))
    assert done is not None
    assert (done.status, done.attempts) == ("succeeded", 2)


def test_the_current_attempt_of_an_export_may_fail(store: ExportJobStore, clock: FakeClock) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    claimed(store)
    clock.advance(timedelta(hours=1))
    store.requeue_stale(clock.now(), STALE)
    current = claimed(store)

    failed = store.fail(current, RuntimeError("down"))

    assert failed is not None
    assert (failed.status, failed.attempts) == ("failed", 2)


def test_a_finished_export_neither_completes_nor_fails_again(store: ExportJobStore) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)
    done = store.complete(job, prefix_of(job), MANIFEST, START + timedelta(days=7))

    assert store.fail(job, RuntimeError("late")) is None
    assert store.complete(job, "s3://exports/other/", {}, START) is None
    assert store.get(job.id, HOLDER) == done


# --- stale exports ----------------------------------------------------------------------------


def test_an_export_running_too_long_goes_back_to_the_queue(
    store: ExportJobStore, engine: Engine, clock: FakeClock
) -> None:
    pending = store.request(HOLDER, ExportRequest(), ACTOR)
    claimed(store)
    clock.advance(STALE + timedelta(seconds=1))

    assert store.requeue_stale(clock.now(), STALE) == 1

    assert store.get(pending.id, HOLDER) == replace(pending, attempts=1)
    assert actions(engine) == ["export.requested"]
    assert claimed(store).attempts == 2


def test_an_export_stale_on_its_third_attempt_fails(
    store: ExportJobStore, engine: Engine, clock: FakeClock
) -> None:
    pending = store.request(HOLDER, ExportRequest(), ACTOR)
    for _ in range(2):
        claimed(store)
        clock.advance(timedelta(hours=1))
        assert store.requeue_stale(clock.now(), STALE) == 1
    job = claimed(store)
    clock.advance(timedelta(hours=1))

    assert store.requeue_stale(clock.now(), STALE) == 1

    failed = store.get(pending.id, HOLDER)
    assert failed == replace(job, status="failed", finished_at=clock.now(), error=GAVE_UP)
    assert GAVE_UP == "the export did not finish in any of its attempts"
    row = audit_rows(engine)[-1]
    assert (row["action"], row["outcome"], row["holder"]) == ("export.failed", "error", HOLDER)
    assert row["details"] == {"export_id": str(pending.id), "attempts": 3, "error": GAVE_UP}


def test_the_attempts_an_export_gets_can_be_fewer(store: ExportJobStore, clock: FakeClock) -> None:
    pending = store.request(HOLDER, ExportRequest(), ACTOR)
    claimed(store)
    clock.advance(timedelta(hours=1))

    assert store.requeue_stale(clock.now(), STALE, max_attempts=1) == 1

    failed = store.get(pending.id, HOLDER)
    assert failed is not None
    assert (failed.status, failed.attempts, failed.error) == ("failed", 1, GAVE_UP)


def test_one_sweep_requeues_some_stale_exports_and_fails_others(
    store: ExportJobStore, engine: Engine, clock: FakeClock
) -> None:
    first = store.request(HOLDER, ExportRequest(), ACTOR)
    second = store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    claimed(store)
    clock.advance(timedelta(hours=1))
    store.requeue_stale(clock.now(), STALE)
    assert [claimed(store).id, claimed(store).id] == [first.id, second.id]  # 2 and 1 attempts
    clock.advance(timedelta(hours=1))

    assert store.requeue_stale(clock.now(), STALE, max_attempts=2) == 2

    after = [store.get(first.id, HOLDER), store.get(second.id, OTHER_HOLDER)]
    assert [(job.status, job.attempts) for job in after if job is not None] == [
        ("failed", 2),
        ("pending", 1),
    ]
    assert actions(engine)[-1:] == ["export.failed"]


def test_an_export_running_for_the_limit_and_no_longer_is_left_running(
    store: ExportJobStore, clock: FakeClock
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)
    clock.advance(STALE)

    assert store.requeue_stale(clock.now(), STALE) == 0
    assert store.get(job.id, HOLDER) == job


def test_only_running_exports_are_taken_back(store: ExportJobStore, clock: FakeClock) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.request(HOLDER, ExportRequest(), ACTOR)
    waiting = store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    first = claimed(store)
    done = store.complete(first, prefix_of(first), MANIFEST, START + timedelta(days=7))
    failed = store.fail(claimed(store), RuntimeError("down"))
    assert done is not None
    assert failed is not None
    clock.advance(timedelta(days=1))

    assert store.requeue_stale(clock.now(), STALE) == 0
    assert [store.get(job.id, job.holder) for job in (done, failed, waiting)] == [
        done,
        failed,
        waiting,
    ]


def test_a_long_export_keeps_beating_and_is_not_requeued(
    store: ExportJobStore, clock: FakeClock
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    beating, silent = claimed(store), claimed(store)

    clock.advance(timedelta(minutes=20))
    assert store.heartbeat(beating) is True
    clock.advance(timedelta(minutes=20))
    assert store.heartbeat(beating) is True  # beat at START + 40 min
    clock.advance(timedelta(minutes=5))  # now START + 45 min: started 45m ago, beat 5m ago

    assert store.requeue_stale(clock.now(), STALE) == 1
    still_running = store.get(beating.id, HOLDER)
    assert still_running == replace(beating, heartbeat_at=START + timedelta(minutes=40))
    requeued = store.get(silent.id, OTHER_HOLDER)
    assert requeued is not None
    assert (requeued.status, requeued.attempts, requeued.heartbeat_at) == ("pending", 1, None)

    # Once the beating worker stops beating past STALE, it is requeued and its heartbeat cleared.
    clock.advance(STALE + timedelta(seconds=1))
    assert store.requeue_stale(clock.now(), STALE) == 1
    taken_back = store.get(beating.id, HOLDER)
    assert taken_back is not None
    assert (taken_back.status, taken_back.attempts, taken_back.heartbeat_at) == ("pending", 1, None)


def test_a_heartbeat_after_requeue_changes_nothing(store: ExportJobStore, clock: FakeClock) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    first_attempt = claimed(store)
    clock.advance(timedelta(minutes=5))
    assert store.heartbeat(first_attempt) is True

    clock.advance(STALE + timedelta(seconds=1))
    assert store.requeue_stale(clock.now(), STALE) == 1
    clock.advance(timedelta(minutes=1))

    assert store.heartbeat(first_attempt) is False
    pending = store.get(first_attempt.id, HOLDER)
    assert pending is not None
    assert (pending.status, pending.attempts, pending.heartbeat_at) == ("pending", 1, None)

    second_attempt = claimed(store)
    assert (second_attempt.attempts, second_attempt.heartbeat_at) == (2, None)
    assert store.heartbeat(first_attempt) is False
    still_second = store.get(first_attempt.id, HOLDER)
    assert still_second == second_attempt


# --- expired exports --------------------------------------------------------------------------


def test_a_succeeded_export_past_its_expiry_is_expired_once(
    store: ExportJobStore, clock: FakeClock
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    first, second = claimed(store), claimed(store)
    week = store.complete(first, prefix_of(first), MANIFEST, START + timedelta(days=7))
    longer = store.complete(second, prefix_of(second), MANIFEST, START + timedelta(days=8))
    assert week is not None
    assert longer is not None

    assert store.expire_due(START + timedelta(days=7) - timedelta(microseconds=1)) == []
    assert store.expire_due(START + timedelta(days=7)) == [replace(week, status="expired")]
    assert store.expire_due(START + timedelta(days=7, hours=1)) == []
    assert store.get(week.id, HOLDER) == replace(week, status="expired")
    assert store.get(longer.id, OTHER_HOLDER) == longer


def test_the_exports_due_together_come_by_their_expiry_each_audited(
    store: ExportJobStore, engine: Engine
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    first, second = claimed(store), claimed(store)
    store.complete(first, prefix_of(first), MANIFEST, START + timedelta(days=8))
    store.complete(second, prefix_of(second), MANIFEST, START + timedelta(days=7))

    expired = store.expire_due(START + timedelta(days=9))

    assert [job.id for job in expired] == [second.id, first.id]
    expiries = [row for row in audit_rows(engine) if row["action"] == "export.expired"]
    assert [(row["holder"], row["details"]["export_id"]) for row in expiries] == [
        (OTHER_HOLDER, str(second.id)),
        (HOLDER, str(first.id)),
    ]


def test_an_expiry_is_audited_with_whose_export(
    store: ExportJobStore, engine: Engine, clock: FakeClock
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)
    store.complete(job, prefix_of(job), MANIFEST, START + timedelta(days=7))
    clock.set(START + timedelta(days=8))

    store.expire_due(clock.now())

    row = audit_rows(engine)[-1]
    assert (row["action"], row["outcome"]) == ("export.expired", "allowed")
    assert (row["actor_key_id"], row["holder"]) == (None, HOLDER)
    assert row["details"] == {"export_id": str(job.id)}
    assert AuditLog(clock).verify(engine).ok


def test_only_a_succeeded_export_expires(store: ExportJobStore, clock: FakeClock) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.fail(claimed(store), RuntimeError("down"))
    clock.advance(timedelta(days=30))

    assert store.expire_due(clock.now()) == []


# --- deleting the files -----------------------------------------------------------------------


def an_expired_and_a_failed_export(store: ExportJobStore) -> tuple[ExportJob, ExportJob]:
    """An export of the holder past its expiry and a failed one of the other holder."""
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    first = claimed(store)
    store.complete(first, prefix_of(first), MANIFEST, START + timedelta(days=7))
    failed = store.fail(claimed(store), RuntimeError("down"))
    [expired] = store.expire_due(START + timedelta(days=7))
    assert failed is not None
    return expired, failed


def test_the_files_of_expired_and_failed_exports_await_deletion_until_it_is_recorded(
    store: ExportJobStore, clock: FakeClock
) -> None:
    """A failed export may have written some of its files before it failed."""
    expired, failed = an_expired_and_a_failed_export(store)
    clock.advance(STALE)

    assert store.awaiting_cleanup(clock.now(), STALE) == [expired, failed]
    clock.advance(timedelta(minutes=5))
    cleaned = store.mark_files_deleted(expired.id)
    assert cleaned == replace(expired, files_deleted_at=clock.now())
    assert store.awaiting_cleanup(clock.now(), STALE) == [failed]
    store.mark_files_deleted(failed.id)
    assert store.awaiting_cleanup(clock.now(), STALE) == []
    assert store.get(expired.id, HOLDER) == cleaned


def test_a_failed_export_awaits_the_deletion_of_its_files_once_its_grace_has_passed(
    store: ExportJobStore, clock: FakeClock
) -> None:
    """A worker taken for stale may still write after its job failed: its files must not come
    after the deletion was recorded. An expired export awaits it at once."""
    expired, failed = an_expired_and_a_failed_export(store)
    assert failed.finished_at == START

    assert store.awaiting_cleanup(START + STALE - timedelta(seconds=1), STALE) == [expired]
    assert store.awaiting_cleanup(START + STALE, STALE) == [expired, failed]


def test_a_failed_export_without_an_end_time_awaits_the_deletion_from_its_creation(
    store: ExportJobStore, engine: Engine
) -> None:
    """Every path that fails an export sets when it ended, but nothing in the table demands it:
    a failed row without it must not stay out of the cleanup for ever (``NULL <= x`` is no
    truth), so its creation stands in for it."""
    expired, failed = an_expired_and_a_failed_export(store)
    with engine.begin() as conn:
        conn.execute(
            update(export_jobs).where(export_jobs.c.id == failed.id).values(finished_at=None)
        )
    forced = replace(failed, finished_at=None)

    assert store.awaiting_cleanup(START + STALE - timedelta(seconds=1), STALE) == [expired]
    assert store.awaiting_cleanup(START + STALE, STALE) == [expired, forced]


def test_recording_a_deletion_twice_keeps_the_first_time_and_audits_nothing(
    store: ExportJobStore, engine: Engine, clock: FakeClock
) -> None:
    expired, _ = an_expired_and_a_failed_export(store)
    audited = actions(engine)
    first = store.mark_files_deleted(expired.id)
    clock.advance(timedelta(hours=1))

    assert store.mark_files_deleted(expired.id) == first
    assert actions(engine) == audited


def test_the_files_of_a_live_pending_or_running_export_never_await_deletion(
    store: ExportJobStore, clock: FakeClock
) -> None:
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.request(HOLDER, ExportRequest(), ACTOR)
    pending = store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR)
    first = claimed(store)
    live = store.complete(first, prefix_of(first), MANIFEST, START + timedelta(days=7))
    running = claimed(store)
    assert live is not None
    clock.advance(timedelta(days=1))

    assert store.awaiting_cleanup(clock.now(), STALE) == []
    for job in (live, running, pending):
        assert store.mark_files_deleted(job.id) is None
        assert store.get(job.id, job.holder) == job
    assert store.mark_files_deleted(uuid4()) is None


# --- daily quota ------------------------------------------------------------------------------


def test_the_eleventh_export_in_a_day_is_refused_with_when_to_come_back(
    engine: Engine, clock: FakeClock
) -> None:
    ten_am = START.replace(hour=10, minute=0, second=0, microsecond=0)
    clock.set(ten_am)
    store = ExportJobStore(engine, AuditLog(clock), clock)
    assert MAX_EXPORTS_PER_DAY == 10
    for _ in range(10):
        store.request(HOLDER, ExportRequest(), ACTOR)
        job = claimed(store)
        store.complete(job, prefix_of(job), MANIFEST, ten_am + timedelta(days=7))

    clock.set(ten_am + timedelta(hours=1))
    with pytest.raises(ExportQuotaExceeded) as excinfo:
        store.request(HOLDER, ExportRequest(), ACTOR)
    assert excinfo.value.retry_after_s == 82_800
    assert store.request(OTHER_HOLDER, ExportRequest(), OTHER_ACTOR).holder == OTHER_HOLDER

    clock.set(ten_am + timedelta(days=1, seconds=1))
    eleventh = store.request(HOLDER, ExportRequest(), ACTOR)
    assert eleventh.status == "pending"


def test_the_open_cap_is_checked_before_the_daily_quota(engine: Engine, clock: FakeClock) -> None:
    store = ExportJobStore(engine, AuditLog(clock), clock, max_open=3, max_per_day=10)
    for _ in range(7):
        store.request(HOLDER, ExportRequest(), ACTOR)
        job = claimed(store)
        store.complete(job, prefix_of(job), MANIFEST, START + timedelta(days=7))
    for _ in range(3):
        store.request(HOLDER, ExportRequest(), ACTOR)

    with pytest.raises(TooManyExports):
        store.request(HOLDER, ExportRequest(), ACTOR)


def test_a_refused_request_writes_nothing(engine: Engine, clock: FakeClock) -> None:
    store = ExportJobStore(engine, AuditLog(clock), clock, max_per_day=2)
    for _ in range(2):
        store.request(HOLDER, ExportRequest(), ACTOR)
        job = claimed(store)
        store.complete(job, prefix_of(job), MANIFEST, START + timedelta(days=7))
    jobs_before = store.for_holder(HOLDER)
    audit_before = audit_rows(engine)

    with pytest.raises(ExportQuotaExceeded):
        store.request(HOLDER, ExportRequest(), ACTOR)

    assert store.for_holder(HOLDER) == jobs_before
    assert audit_rows(engine) == audit_before


def test_failed_and_expired_exports_count_for_the_quota(engine: Engine, clock: FakeClock) -> None:
    store = ExportJobStore(engine, AuditLog(clock), clock, max_per_day=2)
    store.request(HOLDER, ExportRequest(), ACTOR)
    store.fail(claimed(store), RuntimeError("down"))
    store.request(HOLDER, ExportRequest(), ACTOR)
    job = claimed(store)
    store.complete(job, prefix_of(job), MANIFEST, START + timedelta(minutes=5))
    clock.advance(timedelta(minutes=10))
    assert len(store.expire_due(clock.now())) == 1

    with pytest.raises(ExportQuotaExceeded) as excinfo:
        store.request(HOLDER, ExportRequest(), ACTOR)
    assert excinfo.value.retry_after_s == 86_400 - 600


@pytest.mark.parametrize("bad", [0, -1])
def test_max_exports_per_day_must_be_at_least_one(
    engine: Engine, clock: FakeClock, bad: int
) -> None:
    with pytest.raises(ValueError, match="at least one"):
        ExportJobStore(engine, AuditLog(clock), clock, max_per_day=bad)
