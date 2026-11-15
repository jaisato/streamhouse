"""Exports: a holder's data written as files to download (Data Act Art. 4, GDPR Art. 20).

A holder asks for an export (:meth:`ExportJobStore.request`) in Parquet or CSV, of some record
types and the sessions or of all of them, and the job waits in ``export_jobs`` until a worker
claims it (:meth:`~ExportJobStore.claim_next`), writes the files and completes it or fails it. A
job is ``pending``, ``running``, ``succeeded`` (its files kept until ``expires_at``), ``failed``
or ``expired``. A holder has the store's ``max_open`` jobs pending or running at most. A job left
running too long, as when its worker died, is taken back (:meth:`~ExportJobStore.requeue_stale`):
to the queue again, or failed once it has had its attempts. The files of an expired job, and
whatever a failed one wrote, await deletion (:meth:`~ExportJobStore.awaiting_cleanup`) until the
deletion is recorded (:meth:`~ExportJobStore.mark_files_deleted`), so a deletion that failed is
tried again. Requesting, completing, failing and expiring a job are audited in the transaction
that writes them; claiming it, putting it back in the queue and recording its deletion are not.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, field_validator
from sqlalchemy import (
    ColumnElement,
    Connection,
    Engine,
    Row,
    exists,
    func,
    insert,
    select,
    text,
    update,
)
from uuid_utils.compat import uuid7

from streamhouse.api.audit import AuditAction, AuditLog
from streamhouse.api.db import as_utc, export_jobs
from streamhouse.api.error_text import describe_without_locations
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.sharing.grants import check_scope
from streamhouse.clock import Clock

if TYPE_CHECKING:
    # Only a type: ``auth`` brings the web layer (FastAPI, the API context) that a store needs not.
    from streamhouse.api.auth import Principal

#: How many exports a holder may have pending or running at once, unless the store is told
#: otherwise (the API's ``max_open_exports``).
MAX_OPEN_EXPORTS = 3
#: How many exports a holder may ask for in a rolling 24-hour window, unless told otherwise.
MAX_EXPORTS_PER_DAY = 10
#: The first key of the transaction advisory locks that serialise the export requests of each
#: holder; the second comes from the holder. Keys of two integers never meet the one-integer key
#: of the audit chain's lock.
EXPORT_REQUESTS_LOCK = 7244
#: The error of an export taken back stale after its last attempt (its ``attempts`` say how many).
GAVE_UP = "the export did not finish in any of its attempts"

ExportFormat = Literal["parquet", "csv"]
ExportStatus = Literal["pending", "running", "succeeded", "failed", "expired"]

_OPEN: tuple[ExportStatus, ...] = ("pending", "running")
#: The states in which the files of a job, if any, are to be deleted.
_ENDED: tuple[ExportStatus, ...] = ("expired", "failed")


class TooManyExports(Exception):
    """The holder already has as many exports pending or running as the store allows."""


class ExportQuotaExceeded(Exception):
    """The holder already asked for as many exports in the last 24 hours as the store allows."""

    def __init__(self, retry_after_s: int) -> None:
        super().__init__(
            f"the daily export quota was reached: wait {retry_after_s} s until the oldest leaves"
            " the 24-hour window"
        )
        self.retry_after_s = retry_after_s


def export_requests_lock_sql(dialect: str, holder: str, timeout_ms: int) -> list[str]:
    """Return the statements that take the lock of ``holder``'s export requests; none elsewhere.

    The lock (:data:`EXPORT_REQUESTS_LOCK` and a 32-bit key from the SHA-256 of ``holder``) is
    held until the transaction ends, so requests of one holder count their open exports one after
    another. It is waited for ``timeout_ms`` at most, then Postgres cancels the statement with
    ``LockNotAvailable``. A request takes it before the audit chain's lock, as every transaction
    that takes both does, so they never wait for each other the other way round. SQLite gets
    none: it only serves tests from a single thread. :class:`ValueError` if ``timeout_ms`` is
    below 1, on any dialect: a ``lock_timeout`` of 0 means no deadline at all.
    """
    if timeout_ms < 1:
        raise ValueError(f"the wait for the lock is at least 1 ms, not {timeout_ms}")
    if dialect != "postgresql":
        return []
    key = int.from_bytes(hashlib.sha256(holder.encode("utf-8")).digest()[:4], "big", signed=True)
    return [
        f"SET LOCAL lock_timeout = '{int(timeout_ms)}ms'",
        f"SELECT pg_advisory_xact_lock({EXPORT_REQUESTS_LOCK}, {key})",
        "SET LOCAL lock_timeout = DEFAULT",
    ]


class ExportRequest(BaseModel):
    """What a holder asks to export: the format, and the record types (none: every one of them).

    ``types`` names some of :data:`~streamhouse.api.portability.records.GRANT_SCOPES`, each once.
    """

    model_config = ConfigDict(extra="forbid")

    format: ExportFormat = "parquet"
    types: list[str] | None = None

    @field_validator("types")
    @classmethod
    def _known_types_each_once(cls, types: list[str] | None) -> list[str] | None:
        if types is not None:
            check_scope(types)
        return types


@dataclass(frozen=True, slots=True)
class ExportJob:
    """An export as the queue keeps it; every time is in UTC.

    ``requested_by`` is the key that asked for it, ``record_types`` what it holds and
    ``attempts`` how many times a worker claimed it. ``object_prefix``, ``manifest`` and
    ``expires_at`` come once it succeeds; ``error`` once it fails, in one line that the holder
    may read; ``files_deleted_at`` once its files are known to be gone, expired or failed.
    """

    id: UUID
    holder: str
    requested_by: str
    format: ExportFormat
    record_types: tuple[str, ...]
    status: ExportStatus
    attempts: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    expires_at: datetime | None
    object_prefix: str | None
    manifest: dict[str, Any] | None
    error: str | None
    files_deleted_at: datetime | None
    heartbeat_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class QueueState:
    """Snapshot of the export queue for metrics: open counts and oldest pending creation time."""

    pending: int
    running: int
    oldest_pending_created_at: datetime | None


class ExportJobStore:
    """The queue of exports in the ``export_jobs`` table: requested, claimed, finished, expired.

    The store does not decide who may do what: the routes do, and hand it the holder and the
    principal that asked, which the audit rows name. Completing and failing a job take the job as
    it was claimed and only change it while it is running that same attempt, so a worker that
    took so long that its job went back to the queue cannot overwrite what came after. A holder
    may have ``max_open`` exports pending or running at once (:class:`ValueError` below 1).
    """

    def __init__(
        self,
        engine: Engine,
        audit: AuditLog,
        clock: Clock,
        *,
        max_open: int = MAX_OPEN_EXPORTS,
        max_per_day: int = MAX_EXPORTS_PER_DAY,
    ) -> None:
        if max_open < 1:
            raise ValueError(f"a holder may have at least one open export, not {max_open}")
        if max_per_day < 1:
            raise ValueError(f"a holder may ask for at least one export per day, not {max_per_day}")
        self._engine = engine
        self._audit = audit
        self._clock = clock
        self.max_open = max_open
        self.max_per_day = max_per_day

    def request(
        self, holder: str, req: ExportRequest, actor: Principal, *, request_id: str | None = None
    ) -> ExportJob:
        """Queue an export of ``holder`` as ``req`` asks and audit ``export.requested``.

        The audit row carries ``request_id``, the id of the request that asked, if there is one.
        :class:`TooManyExports`, and nothing written, if ``holder`` already has
        ``max_open`` open. In Postgres the requests of one holder count and write one
        after another (:func:`export_requests_lock_sql`, waited for as long as the audit chain's
        lock), so a burst of them never leaves more than that open. Each of the two locks, the
        holder's and then the chain's, is waited for that long at most, so a request may wait up
        to twice as long in all; past either deadline it raises an
        :class:`~sqlalchemy.exc.OperationalError` (``LockNotAvailable``) and writes nothing.
        """
        job = ExportJob(
            id=uuid7(),
            holder=holder,
            requested_by=actor.key_id,
            format=req.format,
            record_types=GRANT_SCOPES if req.types is None else tuple(req.types),
            status="pending",
            attempts=0,
            created_at=self._clock.now(),
            started_at=None,
            finished_at=None,
            expires_at=None,
            object_prefix=None,
            manifest=None,
            error=None,
            files_deleted_at=None,
        )
        entry = self._audit.entry(
            AuditAction.EXPORT_REQUESTED,
            "allowed",
            request_id=request_id,
            actor_key_id=actor.key_id,
            actor_role=actor.role,
            holder=holder,
            details={
                "export_id": str(job.id),
                "format": job.format,
                "types": [*job.record_types],
            },
        )
        lock = export_requests_lock_sql(
            self._engine.dialect.name, holder, self._audit.lock_timeout_ms
        )
        with self._engine.begin() as conn:
            for statement in lock:
                conn.execute(text(statement))
            open_jobs = conn.execute(
                select(func.count())
                .select_from(export_jobs)
                .where(export_jobs.c.holder == holder, export_jobs.c.status.in_(_OPEN))
            ).scalar_one()
            if open_jobs >= self.max_open:
                raise TooManyExports(
                    f"a holder has {self.max_open} exports pending or running at most:"
                    " wait until one of them finishes"
                )
            window_start = as_utc(job.created_at) - timedelta(days=1)
            recent = (
                conn.execute(
                    select(export_jobs.c.created_at)
                    .where(
                        export_jobs.c.holder == holder,
                        export_jobs.c.created_at > window_start,
                    )
                    .order_by(export_jobs.c.created_at.asc())
                )
                .scalars()
                .all()
            )
            if len(recent) >= self.max_per_day:
                oldest = as_utc(recent[0])
                remaining = oldest + timedelta(days=1) - as_utc(job.created_at)
                retry_after_s = max(1, math.ceil(remaining.total_seconds()))
                raise ExportQuotaExceeded(retry_after_s)
            conn.execute(
                insert(export_jobs).values(
                    id=job.id,
                    holder=job.holder,
                    requested_by=job.requested_by,
                    format=job.format,
                    record_types=[*job.record_types],
                    status=job.status,
                    attempts=job.attempts,
                    created_at=job.created_at,
                )
            )
            self._audit.append(conn, entry)
        return job

    def get(self, job_id: UUID, holder: str) -> ExportJob | None:
        """Return the export ``job_id`` of ``holder``; ``None`` if they have none with that id."""
        with self._engine.connect() as conn:
            row = conn.execute(
                select(export_jobs).where(
                    export_jobs.c.id == job_id, export_jobs.c.holder == holder
                )
            ).first()
        return None if row is None else _job(row)

    def for_holder(self, holder: str) -> list[ExportJob]:
        """Return every export of ``holder``, finished ones too, newest first."""
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(export_jobs)
                .where(export_jobs.c.holder == holder)
                .order_by(export_jobs.c.created_at.desc(), export_jobs.c.id.desc())
            ).all()
        return [_job(row) for row in rows]

    def has_pending(self) -> bool:
        """Whether an export waits in the queue to be claimed.

        One read, which the partial index of the pending exports answers: what a worker asks
        before anything else, so that while the queue is empty it reaches nothing but the database.
        """
        with self._engine.connect() as conn:
            pending = select(exists().where(export_jobs.c.status == "pending"))
            return bool(conn.execute(pending).scalar())

    def queue_state(self) -> QueueState:
        """Return pending and running export counts and when the oldest pending was created."""
        with self._engine.connect() as conn:
            pending_count, oldest_created = conn.execute(
                select(func.count(), func.min(export_jobs.c.created_at)).where(
                    export_jobs.c.status == "pending"
                )
            ).one()
            running_count = conn.execute(
                select(func.count())
                .select_from(export_jobs)
                .where(export_jobs.c.status == "running")
            ).scalar_one()
        oldest = None if oldest_created is None else as_utc(oldest_created)
        return QueueState(
            pending=int(pending_count),
            running=int(running_count),
            oldest_pending_created_at=oldest,
        )

    def claim_next(self) -> ExportJob | None:
        """Take the oldest pending export: mark it running, one attempt more; ``None`` if none.

        In Postgres the pending row is locked with ``FOR UPDATE SKIP LOCKED``, so workers that
        claim at once each take a different job, and none waits for another.
        """
        with self._engine.begin() as conn:
            job_id = conn.execute(
                select(export_jobs.c.id)
                .where(export_jobs.c.status == "pending")
                .order_by(export_jobs.c.created_at, export_jobs.c.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            ).scalar()
            if job_id is None:
                return None
            row = conn.execute(
                update(export_jobs)
                .where(export_jobs.c.id == job_id)
                .values(
                    status="running",
                    attempts=export_jobs.c.attempts + 1,
                    started_at=self._clock.now(),
                    heartbeat_at=None,
                )
                .returning(*export_jobs.c)
            ).one()
        return _job(row)

    def heartbeat(self, claimed: ExportJob) -> bool:
        """Record that the worker of ``claimed`` is still alive; ``False`` if no longer running."""
        with self._engine.begin() as conn:
            updated = conn.execute(
                update(export_jobs).where(*_running(claimed)).values(heartbeat_at=self._clock.now())
            ).rowcount
        return bool(updated)

    def complete(
        self, claimed: ExportJob, prefix: str, manifest: Mapping[str, Any], expires_at: datetime
    ) -> ExportJob | None:
        """Mark the export succeeded, in the attempt ``claimed``, and audit ``export.succeeded``.

        ``claimed`` is the job as :meth:`claim_next` gave it. Its files are under ``prefix``,
        described by ``manifest``, until ``expires_at``. Returns the job as it is afterwards;
        ``None``, and nothing written, unless it is still running that same attempt.
        """
        with self._engine.begin() as conn:
            row = conn.execute(
                update(export_jobs)
                .where(*_running(claimed))
                .values(
                    status="succeeded",
                    finished_at=self._clock.now(),
                    object_prefix=prefix,
                    manifest=dict(manifest),
                    expires_at=as_utc(expires_at),
                )
                .returning(*export_jobs.c)
            ).first()
            if row is None:
                return None
            done = _job(row)
            entry = self._audit.entry(
                AuditAction.EXPORT_SUCCEEDED,
                "allowed",
                holder=done.holder,
                details={"export_id": str(done.id), "expires_at": utc_text(as_utc(expires_at))},
            )
            self._audit.append(conn, entry)
        return done

    def fail(self, claimed: ExportJob, error: BaseException) -> ExportJob | None:
        """Mark the export failed, in the attempt ``claimed``, and audit ``export.failed``.

        ``claimed`` is the job as :meth:`claim_next` gave it. What it keeps of ``error``, which
        its holder reads, is its type and the first line of its text without any place it names
        (no URL, credentials, host or quoted path), bounded:
        :func:`~streamhouse.api.error_text.describe_without_locations`. Returns the job as it is
        afterwards; ``None``, and nothing written, unless it is still running that same attempt.
        """
        with self._engine.begin() as conn:
            failed = self._fail(conn, describe_without_locations(error), *_running(claimed))
        return failed[0] if failed else None

    def requeue_stale(self, now: datetime, older_than: timedelta, max_attempts: int = 3) -> int:
        """Take back each export running since more than ``older_than`` before ``now``.

        One that has had fewer than ``max_attempts`` goes back to the queue, to be claimed again;
        one that has had them all fails with :data:`GAVE_UP` (audited ``export.failed``). Returns
        how many it took back, both kinds.
        """
        stale = (
            export_jobs.c.status == "running",
            func.coalesce(export_jobs.c.heartbeat_at, export_jobs.c.started_at)
            < as_utc(now) - older_than,
        )
        with self._engine.begin() as conn:
            requeued = conn.execute(
                update(export_jobs)
                .where(*stale, export_jobs.c.attempts < max_attempts)
                .values(status="pending", started_at=None, heartbeat_at=None)
            ).rowcount
        with self._engine.begin() as conn:
            failed = self._fail(conn, GAVE_UP, *stale, export_jobs.c.attempts >= max_attempts)
        return requeued + len(failed)

    def expire_due(self, now: datetime) -> list[ExportJob]:
        """Mark expired each succeeded export past its expiry and audit ``export.expired``.

        An export is past its expiry at ``expires_at`` itself too. Once expired it is no longer
        due, so a second call does not return it again. Returns them as they are afterwards, by
        their expiry, to have their files deleted.
        """
        with self._engine.begin() as conn:
            rows = conn.execute(
                update(export_jobs)
                .where(export_jobs.c.status == "succeeded", export_jobs.c.expires_at <= as_utc(now))
                .values(status="expired")
                .returning(*export_jobs.c)
            ).all()
            expired = [_job(row) for row in sorted(rows, key=lambda row: (row.expires_at, row.id))]
            for job in expired:
                entry = self._audit.entry(
                    AuditAction.EXPORT_EXPIRED,
                    "allowed",
                    holder=job.holder,
                    details={"export_id": str(job.id)},
                )
                self._audit.append(conn, entry)
        return expired

    def awaiting_cleanup(self, now: datetime, grace: timedelta) -> list[ExportJob]:
        """Return the expired and failed exports whose files are not yet known to be gone.

        A failed export may have written some of its files before it failed, and its worker, if
        it was taken for stale, may still be writing after: a failed export awaits the deletion
        only once ``grace`` has passed since it failed, by ``now`` (at that instant too), so its
        files never come after the deletion was recorded (one with no end time, which no path leaves
        but nothing forbids, counts from its creation). An expired one awaits it at once. Each
        stays here until :meth:`mark_files_deleted` records it, so whoever deletes the files
        records the deletion only after it, and one that failed comes back the next time. Oldest
        first.
        """
        settled = export_jobs.c.status == "expired"
        failed_long_enough = (export_jobs.c.status == "failed") & (
            func.coalesce(export_jobs.c.finished_at, export_jobs.c.created_at)
            <= as_utc(now) - grace
        )
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(export_jobs)
                .where(settled | failed_long_enough, export_jobs.c.files_deleted_at.is_(None))
                .order_by(export_jobs.c.created_at, export_jobs.c.id)
            ).all()
        return [_job(row) for row in rows]

    def mark_files_deleted(self, job_id: UUID) -> ExportJob | None:
        """Record that the files of the expired or failed export ``job_id`` are gone, now.

        A second time keeps the first time. Returns the job as it is afterwards; ``None``, and
        nothing written, if there is no expired or failed export with that id. Not audited: the
        expiry or the failure was.
        """
        ended = (export_jobs.c.id == job_id, export_jobs.c.status.in_(_ENDED))
        with self._engine.begin() as conn:
            row = conn.execute(
                update(export_jobs)
                .where(*ended, export_jobs.c.files_deleted_at.is_(None))
                .values(files_deleted_at=self._clock.now())
                .returning(*export_jobs.c)
            ).first()
            if row is None:
                row = conn.execute(select(export_jobs).where(*ended)).first()
        return None if row is None else _job(row)

    def _fail(
        self, conn: Connection, error: str, *conditions: ColumnElement[bool]
    ) -> list[ExportJob]:
        """Fail the exports that meet ``conditions`` with ``error``; return them as they are then.

        Their ``export.failed`` rows go last in ``conn``, in the order of the exports' ids.
        """
        rows = conn.execute(
            update(export_jobs)
            .where(*conditions)
            .values(status="failed", finished_at=self._clock.now(), error=error)
            .returning(*export_jobs.c)
        ).all()
        failed = [_job(row) for row in sorted(rows, key=lambda row: row.id)]
        for job in failed:
            entry = self._audit.entry(
                AuditAction.EXPORT_FAILED,
                "error",
                holder=job.holder,
                details={"export_id": str(job.id), "attempts": job.attempts, "error": error},
            )
            self._audit.append(conn, entry)
        return failed


def _running(claimed: ExportJob) -> tuple[ColumnElement[bool], ...]:
    """The export of ``claimed`` while it runs the attempt ``claimed`` is: each claim counts one
    more, so a later attempt of the same job never matches."""
    return (
        export_jobs.c.id == claimed.id,
        export_jobs.c.status == "running",
        export_jobs.c.attempts == claimed.attempts,
    )


def _job(row: Row[Any]) -> ExportJob:
    return ExportJob(
        id=row.id,
        holder=row.holder,
        requested_by=row.requested_by,
        format=row.format,
        record_types=tuple(row.record_types),
        status=row.status,
        attempts=row.attempts,
        created_at=as_utc(row.created_at),
        started_at=None if row.started_at is None else as_utc(row.started_at),
        finished_at=None if row.finished_at is None else as_utc(row.finished_at),
        expires_at=None if row.expires_at is None else as_utc(row.expires_at),
        object_prefix=row.object_prefix,
        manifest=row.manifest,
        error=row.error,
        files_deleted_at=None if row.files_deleted_at is None else as_utc(row.files_deleted_at),
        heartbeat_at=None if row.heartbeat_at is None else as_utc(row.heartbeat_at),
    )
