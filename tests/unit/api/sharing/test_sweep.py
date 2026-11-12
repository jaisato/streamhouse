"""The sweep: grants and exports expired, abandoned exports taken back, the files of the ended
exports deleted, and the audit chain anchored; a step that fails stops none of the others."""

from __future__ import annotations

import json
import secrets
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import Engine
from sqlalchemy.exc import OperationalError
from structlog.testing import capture_logs

from streamhouse.api.audit import AuditLog
from streamhouse.api.audit_anchors import write_anchor
from streamhouse.api.auth import Principal
from streamhouse.api.db import audit_log
from streamhouse.api.migrate import upgrade
from streamhouse.api.sharing.export_objects import object_prefix, split_uri
from streamhouse.api.sharing.exports import GAVE_UP, ExportJob, ExportJobStore, ExportRequest
from streamhouse.api.sharing.grants import Grant, GrantRequest, GrantStore
from streamhouse.api.sharing.sweep import MAX_ATTEMPTS, STALE_AFTER, SweepSummary, run_sweep
from tests.unit.api.conftest import memory_engine
from tests.unit.api.support import HOLDER, ORGANISATION, FakeClock, KeptAnchors

OTHER_HOLDER = secrets.token_hex(32)
BUCKET = "exports"
#: The bucket of the anchors, a place the logs never name either.
QUALITY = "calidad"
MANIFEST = {"types": {}, "schema_version": 1}
#: How long an export is kept once written, as the worker's default.
RETENTION = timedelta(days=7)
#: Past the retention of the exports written at the start of a test, and past one day grants.
LATER = timedelta(days=8)
#: Enough for an export claimed before it to be abandoned.
STALE = STALE_AFTER + timedelta(seconds=1)


class Bucket:
    """The keys of the exports bucket and each directory asked to be deleted, in order.

    A directory in ``refused`` is not deleted, as when the store refuses some of its objects,
    until it is taken out of it.
    """

    def __init__(self) -> None:
        self.keys: set[str] = set()
        self.asked: list[str] = []
        self.refused: set[str] = set()

    def put(self, job: ExportJob, attempt: int, *names: str) -> None:
        _, key = split_uri(object_prefix(BUCKET, job.holder, job.id, attempt))
        self.keys |= {f"{key}{name}" for name in names}

    def delete_prefix(self, prefix: str) -> int:
        self.asked.append(prefix)
        bucket, key = split_uri(prefix)
        assert bucket == BUCKET
        if prefix in self.refused:
            raise RuntimeError(f"1 object could not be deleted under '{prefix}'")
        gone = {each for each in self.keys if each.startswith(key)}
        self.keys -= gone
        return len(gone)

    def under(self, job: ExportJob) -> set[str]:
        """The keys in the directory of ``job``."""
        return _keys_under(self.keys, job)


@dataclass
class World:
    """A database with its stores, a clock, the bucket of the exports and the anchors."""

    clock: FakeClock
    engine: Engine
    audit: AuditLog
    grants: GrantStore
    exports: ExportJobStore
    bucket: Bucket = field(default_factory=Bucket)
    anchors: KeptAnchors = field(default_factory=KeptAnchors)

    def sweep(self) -> SweepSummary:
        return run_sweep(
            self.grants,
            self.exports,
            self.bucket.delete_prefix,
            self.clock.now(),
            exports_bucket=BUCKET,
            write_anchor=lambda now: write_anchor(self.audit, self.engine, self.anchors, now),
            places=(QUALITY,),
        )

    def now_of(self, job: ExportJob) -> ExportJob:
        """``job`` as the store has it now."""
        found = self.exports.get(job.id, job.holder)
        assert found is not None
        return found

    def actions(self) -> list[str]:
        return [row["action"] for row in reversed(self.audit.recent(self.engine, 500))]


def a_world(engine: Engine, clock: FakeClock) -> World:
    audit = AuditLog(clock)
    exports = ExportJobStore(engine, audit, clock, max_open=10)
    return World(clock, engine, audit, GrantStore(engine, audit, clock), exports)


@pytest.fixture
def world(engine: Engine, clock: FakeClock) -> World:
    return a_world(engine, clock)


def actor(holder: str) -> Principal:
    return Principal(key_id="0123456789abcdef", role="holder", subject=holder)


def requested(world: World, holder: str = HOLDER) -> ExportJob:
    return world.exports.request(holder, ExportRequest(types=["sessions"]), actor(holder))


def running(world: World, holder: str = HOLDER) -> ExportJob:
    """An export claimed now: it is the oldest pending, as the callers leave none before it."""
    made = requested(world, holder)
    job = world.exports.claim_next()
    assert job is not None
    assert job.id == made.id
    return job


def succeeded(world: World, holder: str = HOLDER, *, lasts: timedelta = RETENTION) -> ExportJob:
    """An export written now, its files in the bucket, kept for ``lasts``."""
    job = running(world, holder)
    world.bucket.put(job, job.attempts, "sessions.parquet", "manifest.json")
    prefix = object_prefix(BUCKET, holder, job.id, job.attempts)
    done = world.exports.complete(job, prefix, MANIFEST, world.clock.now() + lasts)
    assert done is not None
    return done


def failed(world: World, holder: str = HOLDER) -> ExportJob:
    """An export that failed now, after writing one of its files."""
    job = running(world, holder)
    world.bucket.put(job, job.attempts, "sessions.parquet")
    done = world.exports.fail(job, RuntimeError("the store went away"))
    assert done is not None
    return done


def granted(world: World, *, lasts: timedelta, holder: str = HOLDER) -> Grant:
    request = GrantRequest(
        grantee=ORGANISATION,
        scope=["sessions"],
        purpose="Gestión de la flota",
        expires_at=world.clock.now() + lasts,
    )
    return world.grants.create(holder, request, actor(holder))


def directory_of(job: ExportJob) -> str:
    """The directory of ``job`` in the bucket, every attempt within it, spelt out here: the test
    does not take it from the code it tests."""
    return f"s3://{BUCKET}/holders/{job.holder}/{job.id}/"


# --- what is due, and nothing else ----------------------------------------------------------------


def test_a_sweep_expires_what_is_due_and_nothing_else(world: World) -> None:
    ended = granted(world, lasts=timedelta(days=1))
    granted(world, lasts=timedelta(days=30))
    revoked = granted(world, lasts=timedelta(days=1))
    world.grants.revoke(revoked.id, HOLDER, actor(HOLDER))
    due = succeeded(world)
    in_force = succeeded(world, lasts=timedelta(days=30))
    world.clock.advance(LATER)
    fresh = running(world)
    waiting = requested(world)

    summary = world.sweep()

    assert summary == SweepSummary(
        grants_expired=1,
        stale_exports=0,
        exports_expired=1,
        exports_cleaned=1,
        objects_deleted=2,
        cleanups_failed=0,
        anchor=world.anchors.written[-1],
        failed=(),
    )
    assert summary.ok
    [expiry] = world.audit.recent(world.engine, 1, action="grant.expired")
    assert expiry["grant_id"] == str(ended.id)
    assert world.actions().count("export.expired") == 1
    statuses = [world.now_of(job).status for job in (due, in_force, fresh, waiting)]
    assert statuses == ["expired", "succeeded", "running", "pending"]


def test_the_anchor_comes_last_and_holds_what_the_sweep_itself_audited(world: World) -> None:
    granted(world, lasts=timedelta(days=1))
    succeeded(world)
    world.clock.advance(LATER)

    summary = world.sweep()

    [newest] = world.audit.recent(world.engine, 1)
    assert newest["action"] == "export.expired"  # written by the sweep, before the anchor
    assert summary.anchor is not None
    assert (summary.anchor.head_id, summary.anchor.rows) == (newest["id"], len(world.actions()))
    assert summary.anchor == world.audit.anchor(world.engine, world.clock.now())
    assert world.anchors.written == [summary.anchor]


def test_a_sweep_with_nothing_due_changes_nothing_and_anchors_the_chain_as_it_is(
    world: World,
) -> None:
    granted(world, lasts=timedelta(days=30))
    in_force = succeeded(world, lasts=timedelta(days=30))
    before = world.actions()

    summary = world.sweep()

    assert summary == SweepSummary(
        grants_expired=0,
        stale_exports=0,
        exports_expired=0,
        exports_cleaned=0,
        objects_deleted=0,
        cleanups_failed=0,
        anchor=world.anchors.written[-1],
        failed=(),
    )
    assert world.actions() == before
    assert world.bucket.asked == []
    assert world.now_of(in_force).status == "succeeded"


def test_an_empty_chain_is_not_anchored_and_that_is_no_failure(world: World) -> None:
    summary = world.sweep()

    assert (summary.anchor, summary.ok) == (None, True)
    assert world.anchors.written == []


def test_a_sweep_after_the_tail_of_the_chain_was_cut_writes_no_anchor_and_fails(
    world: World,
) -> None:
    """The anchor before stays as it was, so verify still sees the cut: every sweep after it
    fails until someone looks."""
    granted(world, lasts=timedelta(days=30))
    granted(world, lasts=timedelta(days=30), holder=OTHER_HOLDER)
    first = world.sweep().anchor
    assert first is not None
    assert first.rows == 2
    granted(world, lasts=timedelta(days=30))
    with world.engine.begin() as conn:
        conn.execute(audit_log.delete().where(audit_log.c.id >= first.head_id))
    world.clock.advance(timedelta(hours=1))

    with capture_logs() as logs:
        summary = world.sweep()

    assert (summary.failed, summary.anchor, summary.ok) == (("audit_anchor",), None, False)
    assert world.anchors.written == [first]
    [logged] = logs
    assert (logged["event"], logged["step"], logged["error"]) == (
        "sweep_step_failed",
        "audit_anchor",
        "AnchorNotHeld",
    )
    assert world.audit.verify(world.engine, anchors=world.anchors).reason == "anchor_mismatch"


def test_a_second_sweep_finds_nothing_left_to_do(world: World) -> None:
    granted(world, lasts=timedelta(days=1))
    succeeded(world)
    failed(world, OTHER_HOLDER)
    world.clock.advance(LATER)
    world.sweep()

    again = world.sweep()

    assert (again.grants_expired, again.exports_expired, again.exports_cleaned) == (0, 0, 0)
    assert len(world.bucket.asked) == 2  # one directory each, the first time only
    assert again.ok


# --- the files of the ended exports ---------------------------------------------------------------


def test_the_whole_directory_of_each_expired_or_failed_export_goes_and_is_recorded(
    world: World,
) -> None:
    """Every attempt's files, the ones an attempt left behind too; nothing of any other export."""
    gone = succeeded(world)
    world.bucket.put(gone, 2, "meter_values.parquet")  # an attempt before it left this
    kept = succeeded(world, OTHER_HOLDER, lasts=timedelta(days=30))
    broken = failed(world, OTHER_HOLDER)
    world.clock.advance(LATER)
    fresh = running(world)
    world.bucket.put(fresh, 1, "sessions.parquet")

    summary = world.sweep()

    assert world.bucket.asked == [directory_of(gone), directory_of(broken)]  # oldest first
    assert world.bucket.under(gone) == world.bucket.under(broken) == set()
    assert world.bucket.under(kept)
    assert world.bucket.under(fresh)
    assert (summary.exports_cleaned, summary.objects_deleted) == (2, 4)
    for job in (gone, broken):
        assert world.now_of(job).files_deleted_at == world.clock.now()
    for job in (kept, fresh):
        assert world.now_of(job).files_deleted_at is None


def test_a_deletion_that_fails_is_not_recorded_and_the_next_export_is_cleaned_all_the_same(
    world: World,
) -> None:
    first = failed(world)
    second = failed(world, OTHER_HOLDER)
    world.bucket.refused.add(directory_of(first))
    world.clock.advance(STALE)

    with capture_logs() as logs:
        summary = world.sweep()

    assert (summary.exports_cleaned, summary.cleanups_failed) == (1, 1)
    assert (summary.failed, summary.ok) == (("file_cleanup",), False)
    assert world.now_of(first).files_deleted_at is None
    assert world.bucket.under(first)
    assert world.now_of(second).files_deleted_at is not None
    assert world.bucket.under(second) == set()
    [logged] = [each for each in logs if each["event"] == "sweep_cleanup_failed"]
    assert (logged["log_level"], logged["export_id"], logged["error"]) == (
        "error",
        str(first.id),
        "RuntimeError",
    )
    assert logged["message"] == "1 object could not be deleted under <location>"
    for place in (first.holder, "s3://", f"{BUCKET}/"):
        assert place not in json.dumps(logs), place

    # The next sweep tries it again.
    world.bucket.refused.clear()
    again = world.sweep()

    assert (again.exports_cleaned, again.cleanups_failed, again.ok) == (1, 0, True)
    assert world.bucket.asked[-1] == directory_of(first)
    assert world.bucket.under(first) == set()
    assert world.now_of(first).files_deleted_at is not None


def test_an_export_whose_files_lie_elsewhere_is_neither_deleted_nor_recorded(
    world: World,
) -> None:
    """Its files were written under another exports bucket (the setting changed since): deleting
    the directory of this one would delete nothing, and recording it would leave personal data
    behind unseen."""
    job = running(world)
    elsewhere = object_prefix("old-exports", job.holder, job.id, job.attempts)
    done = world.exports.complete(job, elsewhere, MANIFEST, world.clock.now() + RETENTION)
    assert done is not None
    world.clock.advance(LATER)

    with capture_logs() as logs:
        summary = world.sweep()

    assert (summary.exports_expired, summary.exports_cleaned, summary.cleanups_failed) == (1, 0, 1)
    assert summary.failed == ("file_cleanup",)
    assert world.bucket.asked == []
    assert world.now_of(job).files_deleted_at is None
    [logged] = logs
    assert (logged["event"], logged["export_id"], logged["error"]) == (
        "sweep_cleanup_failed",
        str(job.id),
        "ValueError",
    )
    assert (
        logged["message"] == "the files of the export lie outside the directory the sweep deletes"
    )
    for place in ("old-exports", job.holder, "s3://"):
        assert place not in json.dumps(logs), place


@pytest.mark.parametrize(
    "holder",
    ["AB" * 32, "ab" * 31, f"{'ab' * 31}/x", "../" + "a" * 61],
    ids=["capitals", "too-short", "a-slash", "dots"],
)
def test_an_export_whose_holder_is_no_pseudonym_is_neither_deleted_nor_recorded(
    world: World, holder: str
) -> None:
    """No directory is built from what is no driver_pseudo_id: it could name another's."""
    job = failed(world, holder)
    world.clock.advance(STALE)

    with capture_logs() as logs:
        summary = world.sweep()

    assert (summary.exports_cleaned, summary.cleanups_failed) == (0, 1)
    assert world.bucket.asked == []
    assert world.now_of(job).files_deleted_at is None
    assert [(each["event"], each["message"]) for each in logs] == [
        (
            "sweep_cleanup_failed",
            "the holder of the export is no pseudonym: no directory is built from it",
        )
    ]


def test_the_logs_of_a_failed_deletion_never_name_the_buckets(world: World) -> None:
    job = failed(world)
    world.clock.advance(STALE)
    directory = directory_of(job)

    def refuse(prefix: str) -> int:
        raise RuntimeError(f"the bucket {BUCKET} refused it, and {QUALITY} too")

    world.bucket.delete_prefix = refuse  # type: ignore[method-assign]
    with capture_logs() as logs:
        world.sweep()

    [logged] = logs
    assert logged["message"] == "the bucket <source> refused it, and <source> too"
    for place in (BUCKET, QUALITY, directory, job.holder):
        assert place not in json.dumps(logged), place


def test_a_deletion_whose_record_fails_is_done_again_and_recorded_the_next_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = failed(world)
    world.clock.advance(STALE)
    record = world.exports.mark_files_deleted

    def refuse(job_id: Any) -> None:
        raise OperationalError("UPDATE export_jobs", {}, sqlite3.OperationalError("locked"))

    monkeypatch.setattr(world.exports, "mark_files_deleted", refuse)
    with capture_logs() as logs:
        summary = world.sweep()
    monkeypatch.setattr(world.exports, "mark_files_deleted", record)
    again = world.sweep()

    assert (summary.objects_deleted, summary.exports_cleaned, summary.cleanups_failed) == (1, 0, 1)
    assert [(each["event"], each["error"], each["cause"]) for each in logs] == [
        ("sweep_cleanup_failed", "OperationalError", "OperationalError")
    ]
    assert "UPDATE" not in json.dumps(logs)
    assert (again.objects_deleted, again.exports_cleaned, again.ok) == (0, 1, True)
    assert world.bucket.asked == [directory_of(job)] * 2
    assert world.now_of(job).files_deleted_at is not None


# --- the abandoned exports ------------------------------------------------------------------------


def test_an_abandoned_export_goes_back_to_the_queue_or_fails_at_its_last_attempt(
    world: World,
) -> None:
    """One that fails so is cleaned once its worker, taken for stale, cannot be writing any more:
    a sweep after the grace, not the same one."""
    last = requested(world)
    for attempt in range(1, MAX_ATTEMPTS):
        claimed = world.exports.claim_next()
        assert claimed is not None
        assert claimed.attempts == attempt
        world.clock.advance(STALE)
        world.exports.requeue_stale(world.clock.now(), STALE_AFTER)
    third = world.exports.claim_next()
    assert third is not None
    assert third.attempts == MAX_ATTEMPTS
    world.bucket.put(third, MAX_ATTEMPTS, "sessions.parquet")
    abandoned = running(world)
    world.clock.advance(STALE)
    fresh = running(world)

    summary = world.sweep()

    assert summary.stale_exports == 2
    assert world.now_of(abandoned).status == "pending"
    gave_up = world.now_of(last)
    assert (gave_up.status, gave_up.error, gave_up.attempts) == ("failed", GAVE_UP, MAX_ATTEMPTS)
    assert world.bucket.under(last)  # its worker might still be writing
    assert gave_up.files_deleted_at is None
    assert world.now_of(fresh).status == "running"

    world.clock.advance(STALE)
    world.sweep()

    assert world.bucket.under(last) == set()
    assert world.now_of(last).files_deleted_at is not None


def test_a_failed_export_is_cleaned_only_once_its_grace_has_passed(world: World) -> None:
    job = failed(world)

    soon = world.sweep()
    world.clock.advance(STALE)
    later = world.sweep()

    assert (soon.exports_cleaned, later.exports_cleaned) == (0, 1)
    assert world.bucket.asked == [directory_of(job)]
    assert world.now_of(job).files_deleted_at is not None


# --- a step that fails ----------------------------------------------------------------------------


def refused_by_the_database(*args: Any, **options: Any) -> Any:
    raise OperationalError("SELECT * FROM grants", {}, sqlite3.OperationalError("disk I/O error"))


def write_refused(anchor: Any) -> None:
    raise RuntimeError("the bucket calidad refused audit/anchors/2026-11-18.json")


#: What each step's failure takes from the summary of the world of the test below.
LOST: dict[str, dict[str, int]] = {
    "grant_expiry": {"grants_expired": 0},
    "stale_exports": {"stale_exports": 0},
    "export_expiry": {"exports_expired": 0, "exports_cleaned": 0, "objects_deleted": 0},
    "file_cleanup": {"exports_cleaned": 0, "objects_deleted": 0},
    "audit_anchor": {},
}


@pytest.mark.parametrize("step", list(LOST))
def test_a_step_that_fails_stops_none_of_the_others_and_the_summary_says_so(
    world: World, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    granted(world, lasts=timedelta(days=1))
    succeeded(world)
    world.clock.advance(LATER)
    running(world)
    world.clock.advance(STALE)
    breaking: dict[str, tuple[object, str, Callable[..., Any]]] = {
        "grant_expiry": (world.grants, "expire_due", refused_by_the_database),
        "stale_exports": (world.exports, "requeue_stale", refused_by_the_database),
        "export_expiry": (world.exports, "expire_due", refused_by_the_database),
        "file_cleanup": (world.exports, "awaiting_cleanup", refused_by_the_database),
        "audit_anchor": (world.anchors, "write", write_refused),
    }
    target, name, failing = breaking[step]
    monkeypatch.setattr(target, name, failing)

    with capture_logs() as logs:
        summary = world.sweep()

    done = {
        "grants_expired": 1,
        "stale_exports": 1,
        "exports_expired": 1,
        "exports_cleaned": 1,
        "objects_deleted": 2,
        "cleanups_failed": 0,
    }
    assert {name: getattr(summary, name) for name in done} == {**done, **LOST[step]}
    assert (summary.failed, summary.ok) == ((step,), False)
    assert (summary.anchor is None) is (step == "audit_anchor")
    [logged] = logs
    assert (logged["event"], logged["log_level"], logged["step"]) == (
        "sweep_step_failed",
        "error",
        step,
    )
    entry = json.dumps(logged, default=str)  # the whole entry: no field may carry what it said
    for leak in ("SELECT", "s3://"):
        assert leak not in entry, leak
    for bucket in (QUALITY, BUCKET):
        assert bucket not in logged.get("message", ""), bucket
    if step == "audit_anchor":
        assert logged["message"] == "the bucket <source> refused audit/anchors/2026-11-18.json"


# --- whose files are deleted ----------------------------------------------------------------------

#: Holders whose pseudonyms begin as one another's: the directory of one must hold nothing of
#: another.
NAMES = ("a" * 64, "a" * 63 + "b", "a" * 62 + "bc")
STATES = ("pending", "running", "in_force", "due", "failed")


@settings(max_examples=30, deadline=None)  # a database migrated per example: no deadline
@given(
    jobs=st.lists(
        st.tuples(st.sampled_from(NAMES), st.sampled_from(STATES)), min_size=1, max_size=8
    )
)
def test_a_sweep_deletes_the_directory_of_each_ended_export_and_nothing_of_any_other(
    jobs: list[tuple[str, str]],
) -> None:
    """Whatever the holders and the states, what goes is the directories of the exports that
    ended, each asked once and whole, and nothing else: neither another export of that holder,
    nor one of a holder whose name begins the same, nor a key that begins as the directory does
    without being in it."""
    engine = memory_engine()
    upgrade(engine)
    try:
        world = a_world(engine, FakeClock())
        made: list[ExportJob] = []
        # The claimed ones first: a claim takes the oldest export pending.
        for holder, state in sorted(jobs, key=lambda job: job[1] == "pending"):
            if state == "pending":
                job = requested(world, holder)
                world.bucket.put(job, 1, "never-written.csv")  # as if: still not to be deleted
            elif state == "running":
                job = running(world, holder)
                world.bucket.put(job, 1, "sessions.csv")
            elif state == "failed":
                job = failed(world, holder)
            else:
                job = succeeded(world, holder, lasts=RETENTION if state == "due" else LATER * 2)
            _, key = split_uri(directory_of(job))
            world.bucket.keys |= {
                f"{key.removesuffix('/')}0/1/stray.csv",  # begins as the directory does
                f"holders/{holder}c/{job.id}/1/stray.csv",  # a holder whose name begins the same
            }
            made.append(job)
        world.clock.advance(LATER)
        before = set(world.bucket.keys)

        world.sweep()

        ended = [job for job in made if world.now_of(job).status in {"expired", "failed"}]
        deleted = {key for job in ended for key in _keys_under(before, job)}
        assert world.bucket.keys == before - deleted
        assert sorted(world.bucket.asked) == sorted(directory_of(job) for job in ended)
        assert all(world.now_of(job).files_deleted_at is not None for job in ended)
    finally:
        engine.dispose()


def _keys_under(keys: set[str], job: ExportJob) -> set[str]:
    """The keys of ``keys`` in the directory of ``job``."""
    _, key = split_uri(directory_of(job))
    return {each for each in keys if each.startswith(key)}
