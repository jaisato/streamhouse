"""The sweep: what falls due with time, done every hour by ``streamhouse api sweep``.

:func:`run_sweep` takes five steps, in this order:

1. **grants expired**: each grant past its expiry is audited ``grant.expired`` once
   (:meth:`~streamhouse.api.sharing.grants.GrantStore.expire_due`);
2. **exports abandoned**: each export running since more than :data:`STALE_AFTER` goes back to
   the queue, or fails once it has had :data:`MAX_ATTEMPTS`
   (:meth:`~streamhouse.api.sharing.exports.ExportJobStore.requeue_stale`);
3. **exports expired**: each export kept past its expiry is marked and audited ``export.expired``
   (:meth:`~streamhouse.api.sharing.exports.ExportJobStore.expire_due`);
4. **files deleted**: the whole directory of each expired export, and of each failed one
   :data:`STALE_AFTER` after it failed (its worker, taken for stale, may still be writing until
   then), whose files are not known to be gone
   (:func:`~streamhouse.api.sharing.export_objects.job_prefix`: every attempt's objects) is
   deleted, and only then the deletion recorded
   (:meth:`~streamhouse.api.sharing.exports.ExportJobStore.mark_files_deleted`). A deletion that
   fails is not recorded, so the next sweep tries it again: these are personal data to be gone
   by their time;
5. **the audit chain anchored**, last, so the anchor holds the rows that this very sweep wrote,
   and only over a chain that holds the anchor before: one cut fails the step, each hour, and
   leaves the anchor that shows the cut (:func:`~streamhouse.api.audit_anchors.write_anchor`).

A step that fails stops none of the others: it is logged, without any place of the store or the
statement of the database, and the summary names it. Each step can be taken again: a sweep never
does twice what it did once.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal

from sqlalchemy.exc import SQLAlchemyError

from streamhouse.api.audit import Anchor
from streamhouse.api.error_text import log_fields
from streamhouse.api.errors import database_error_fields
from streamhouse.api.sharing.export_objects import job_prefix
from streamhouse.api.sharing.exports import ExportJobStore
from streamhouse.api.sharing.grants import GrantStore
from streamhouse.logging import get_logger

#: How long an export may be running before it is taken as abandoned (its worker died).
STALE_AFTER = timedelta(minutes=30)
#: The attempts an export has: one abandoned at the last of them fails.
MAX_ATTEMPTS = 3
#: A holder as the store keeps it, a ``driver_pseudo_id``: 64 lowercase hex digits.
_PSEUDONYM = re.compile(r"[0-9a-f]{64}")

SweepStep = Literal[
    "grant_expiry", "stale_exports", "export_expiry", "file_cleanup", "audit_anchor"
]

_log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class SweepSummary:
    """What a sweep did, and the steps of it that ``failed``, in their order.

    ``grants_expired`` counts the grants audited as expired; ``requeued`` the exports taken back
    as abandoned, to the queue or failed; ``exports_expired`` those marked expired;
    ``exports_cleaned`` those whose files were deleted and the deletion recorded, and
    ``objects_deleted`` the objects (and unfinished uploads) deleted for them; ``cleanups_failed``
    the exports whose files could not be deleted, or whose deletion could not be recorded, which
    the next sweep tries again. ``anchor`` is the anchor of the audit chain written, ``None`` if
    the chain is empty or the step failed.
    """

    grants_expired: int
    requeued: int
    exports_expired: int
    exports_cleaned: int
    objects_deleted: int
    cleanups_failed: int
    anchor: Anchor | None
    failed: tuple[SweepStep, ...]

    @property
    def ok(self) -> bool:
        """Whether every step went well."""
        return not self.failed


@dataclass(frozen=True, slots=True)
class _Cleanup:
    cleaned: int = 0
    deleted: int = 0
    refused: int = 0


def run_sweep(
    grants: GrantStore,
    exports: ExportJobStore,
    delete_prefix: Callable[[str], int],
    now: datetime,
    *,
    exports_bucket: str,
    write_anchor: Callable[[datetime], Anchor | None],
    places: Sequence[str] = (),
    stale_after: timedelta = STALE_AFTER,
    max_attempts: int = MAX_ATTEMPTS,
) -> SweepSummary:
    """Take the five steps of the sweep at ``now``, each whatever became of the others.

    ``delete_prefix`` deletes every object under a directory ``s3://<bucket>/<key>/`` and returns
    how many (:meth:`~streamhouse.api.sharing.export_objects.S3ExportObjects.delete_under`); the
    directories are those of the exports in ``exports_bucket``. ``write_anchor`` takes the anchor
    of the audit chain at ``now``, keeps it and returns it, ``None`` for an empty chain
    (:func:`~streamhouse.api.audit_anchors.write_anchor`). The logs never name ``exports_bucket``
    nor any of ``places`` (the bucket of the anchors).
    """
    failed: list[SweepStep] = []
    hidden = (exports_bucket, *places)

    def step[T](name: SweepStep, action: Callable[[], T], nothing: T) -> T:
        try:
            return action()
        except Exception as error:
            failed.append(name)
            _log.error("sweep_step_failed", step=name, **_error_fields(error, *hidden))
            return nothing

    grants_expired = step("grant_expiry", lambda: len(grants.expire_due(now)), 0)
    requeued = step(
        "stale_exports", lambda: exports.requeue_stale(now, stale_after, max_attempts), 0
    )
    exports_expired = step("export_expiry", lambda: len(exports.expire_due(now)), 0)
    cleanup = step(
        "file_cleanup",
        lambda: _clean_up(exports, delete_prefix, exports_bucket, hidden, now, stale_after),
        _Cleanup(),
    )
    if cleanup.refused:
        failed.append("file_cleanup")
    anchor = step("audit_anchor", lambda: write_anchor(now), None)
    return SweepSummary(
        grants_expired=grants_expired,
        requeued=requeued,
        exports_expired=exports_expired,
        exports_cleaned=cleanup.cleaned,
        objects_deleted=cleanup.deleted,
        cleanups_failed=cleanup.refused,
        anchor=anchor,
        failed=tuple(failed),
    )


def _clean_up(
    exports: ExportJobStore,
    delete_prefix: Callable[[str], int],
    bucket: str,
    hidden: Sequence[str],
    now: datetime,
    grace: timedelta,
) -> _Cleanup:
    """Delete the directory of each export awaiting the deletion of its files at ``now``, a failed
    one ``grace`` after it failed (:meth:`ExportJobStore.awaiting_cleanup`), then record it.

    No directory is built from a holder that is no pseudonym, and none is deleted for an export
    whose files lie elsewhere (its ``object_prefix`` outside that directory, as after the exports
    bucket changed): deleting there would delete nothing and recording it would hide what stays.
    Any of these, a deletion that fails or its record, is logged (the export's id, never its
    holder, its directory or ``hidden``) and left for the next sweep; the next export is cleaned
    all the same.
    """
    cleaned = deleted = refused = 0
    for job in exports.awaiting_cleanup(now, grace):
        known: tuple[str, ...] = tuple(hidden)
        try:
            if _PSEUDONYM.fullmatch(job.holder) is None:
                raise ValueError(
                    "the holder of the export is no pseudonym: no directory is built from it"
                )
            prefix = job_prefix(bucket, job.holder, job.id)
            known = (prefix, job.holder, *hidden)
            if job.object_prefix is not None and not job.object_prefix.startswith(prefix):
                raise ValueError(
                    "the files of the export lie outside the directory the sweep deletes"
                )
            deleted += delete_prefix(prefix)
            exports.mark_files_deleted(job.id)
        except Exception as error:
            refused += 1
            _log.error(
                "sweep_cleanup_failed", export_id=str(job.id), **_error_fields(error, *known)
            )
            continue
        cleaned += 1
    return _Cleanup(cleaned=cleaned, deleted=deleted, refused=refused)


def _error_fields(error: Exception, *known: str) -> dict[str, str]:
    """A database error by its types and SQLSTATE alone; any other as :func:`log_fields`."""
    if isinstance(error, SQLAlchemyError):
        return database_error_fields(error)
    return log_fields(error, *known)
