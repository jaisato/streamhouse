"""The work of an export: a holder's files and their manifest in the exports bucket.

:func:`run_job` writes the files of one export with DuckDB, ``COPY (SELECT ...) TO`` straight into
the store: one per type asked for, in Parquet (zstd) or CSV, then ``manifest.json`` beside them.
Each file holds the rows the holder's own routes give (:mod:`streamhouse.api.routes.data`), read
with the very query of their pages without its ``LIMIT``
(:func:`~streamhouse.api.portability.query.records_query` and
:func:`~streamhouse.api.portability.query.sessions_query`): the same holder filter, the columns of
:mod:`~streamhouse.api.portability.records` in their order, the same cut (``event_time`` before
``as_of``; for sessions the start, with the sessions whose start is not known yet always in) and
the same order. Parquet keeps the routes' types and CSV their
very text: a header, times in UTC with six digits and ``Z``, amounts with their scale, booleans
as ``true`` or ``false``, nulls empty, ``\\r\\n`` at the end of each line. A type without rows is a
file with its columns and no rows. The manifest gives each file's rows and its SHA-256, read back
from the store, so it describes what a download gets.

:func:`run_pending` runs the queue: it claims a job, writes it and completes it, or fails it, one
job after another, and a job that fails stops none of the rest; a completion refused while the
database is not available is tried again, and left running if it never goes through, and the
files an attempt wrote are deleted only with the proof that it committed nothing. Before each
claim it asks the database whether a job waits at all, and then the store whether it answers, as
the routes ask it before they read: with the queue empty it reaches nothing else, and with the
store down it claims nothing, so the jobs wait instead of failing one after another. An attempt
that finds, on its first try, its job taken by a later one (completing or failing it changes
nothing) deletes what it wrote, and so does one that failed, as best it can: the sweep deletes
whatever is left once the job has ended. Each outcome is logged with the export's id and attempt,
never its holder, a URL or a place in the store. :class:`ExportWorker` runs it, a job at a time,
in a thread of the API process.
"""

from __future__ import annotations

import json
import shutil
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
from sqlalchemy.exc import InterfaceError, OperationalError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from streamhouse.api.error_text import log_fields
from streamhouse.api.errors import database_error_fields, error_fields
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.query import records_query, sessions_query
from streamhouse.api.portability.records import RECORD_SPECS, SESSIONS, RecordType
from streamhouse.api.portability.schema import SCHEMA_VERSION
from streamhouse.api.portability.sources import DataSources, check_reachable, relation_sql
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.sharing.export_objects import ExportObjects
from streamhouse.api.sharing.exports import ExportFormat, ExportJob, ExportJobStore
from streamhouse.clock import Clock
from streamhouse.lakehouse.duck import DuckDBSetupError
from streamhouse.logging import get_logger

#: The name of the manifest, beside the files it describes.
MANIFEST = "manifest.json"
#: What the holder reads of an export that does not fit in the memory of the worker's DuckDB.
TOO_LARGE = (
    "the export does not fit in the memory of the service: ask for it with fewer types, or in CSV"
)
#: Seconds the worker waits before each new try of a completion refused while the database is not
#: available (the lock of the audit chain held a while, a database back within seconds): four
#: tries in 7 s.
COMPLETE_RETRY_WAITS: tuple[float, ...] = (1.0, 2.0, 4.0)
#: The errors of the database that say it is not available right now, so that a completion is
#: worth trying again: it does not answer, or the lock of the audit chain was held too long (the
#: driver's operational and interface errors), or the pool had no connection in time. The chain
#: is written under its lock, so two appends wait for each other rather than race: one that
#: breaks its ``UNIQUE`` says the isolation is wrong, which trying again would hide. Any other
#: would only repeat.
_UNAVAILABLE: tuple[type[SQLAlchemyError], ...] = (
    OperationalError,
    InterfaceError,
    PoolTimeoutError,
)
#: Seconds a stopping worker waits for the job under way: well within the 10 s that Docker gives
#: a container to stop before it kills it.
STOP_WAIT_S = 5.0
#: Default interval (s) at which a running export updates ``export_jobs.heartbeat_at``.
HEARTBEAT_INTERVAL_S = 60
#: The options of ``COPY`` for each format. CSV as the routes write it (RFC 4180, a header, UTC
#: times with six digits and ``Z``, ``\r\n``); DuckDB already writes every other value as they do.
_COPY_OPTIONS: dict[ExportFormat, str] = {
    "parquet": "FORMAT parquet, COMPRESSION zstd",
    "csv": "FORMAT csv, HEADER true, TIMESTAMPFORMAT '%Y-%m-%dT%H:%M:%S.%fZ', NEW_LINE '\\r\\n'",
}

_log = get_logger(__name__)


def run_job(
    con: duckdb.DuckDBPyConnection,
    job: ExportJob,
    sources: DataSources,
    *,
    prefix: str,
    as_of: datetime,
    objects: ExportObjects,
) -> dict[str, Any]:
    """Write the files of ``job`` and their manifest under ``prefix``; return the manifest.

    ``con`` must be in UTC (a cursor of :class:`~streamhouse.api.portability.duckpool.DuckPool`
    is) and able to write under ``prefix``; ``as_of`` is the cut. Before each table is read, the
    store is asked whether it answers
    (:func:`~streamhouse.api.portability.sources.check_reachable`). Any error of DuckDB or of the
    store is raised as it comes, with the files written so far left under ``prefix``.
    """
    types: dict[str, dict[str, Any]] = {}
    for name in job.record_types:
        uri = sources.sessions if name == SESSIONS else sources.silver[RecordType(name)]
        filename = f"{name}.{job.format}"
        check_reachable(con, uri)
        select, args = _select(name, uri, job.holder, as_of)
        # The target is $1, a parameter too: DuckDB takes no ? there. The ? of the SELECT number
        # on from 2, after it.
        sql = f"COPY ({select}) TO $1 ({_COPY_OPTIONS[job.format]})"
        [(rows,)] = con.execute(sql, [f"{prefix}{filename}", *args]).fetchall()
        types[name] = {
            "object": filename,
            "rows": int(rows),
            "sha256": objects.sha256(f"{prefix}{filename}"),
        }
    manifest: dict[str, Any] = {
        "export_id": str(job.id),
        "format": job.format,
        "as_of": utc_text(as_of),
        "schema_version": SCHEMA_VERSION,
        "types": types,
    }
    body = json.dumps(manifest, ensure_ascii=False, indent=2) + "\n"
    objects.put(f"{prefix}{MANIFEST}", body.encode("utf-8"))
    return manifest


def _select(name: str, uri: str, holder: str, as_of: datetime) -> tuple[str, list[object]]:
    """The ``SELECT`` of ``holder``'s rows of ``name`` at ``uri`` before ``as_of``, with its
    values: the very query of a page of the routes, without its ``LIMIT``."""
    source = relation_sql(uri)
    if name == SESSIONS:
        sql, args = sessions_query(source, holder=holder, as_of=as_of)
    else:
        columns = RECORD_SPECS[RecordType(name)].columns
        sql, args = records_query(source, columns, holder=holder, as_of=as_of)
    return sql, [uri, *args]


@dataclass(frozen=True, slots=True)
class RunSummary:
    """What a run of the queue did: the jobs it ``claimed``, and of them those it completed and
    those whose attempt did not end well (failed, or written but its completion never recorded).
    The rest were taken by a later attempt while it wrote them, or are left with their outcome to
    be decided (the row of the job will say it). ``store_answered`` is false if the run stopped
    because the store did not answer."""

    claimed: int
    succeeded: int
    failed: int
    store_answered: bool = True


def clear_spill(directory: Path) -> int:
    """Delete leftover ``*.tmp`` files and ``duckdb_temp*`` entries inside ``directory``.

    Never leaves ``directory`` or follows symbolic links; returns how many direct children were
    removed (``0`` when ``directory`` does not exist).
    """
    if not directory.exists():
        return 0
    removed = 0
    for entry in directory.iterdir():
        name = entry.name
        if entry.is_dir() and not entry.is_symlink() and name.startswith("duckdb_temp"):
            shutil.rmtree(entry)
            removed += 1
        elif name.endswith(".tmp") or name.startswith("duckdb_temp"):
            entry.unlink()
            removed += 1
    return removed


@contextmanager
def _heartbeat_while_running(
    store: ExportJobStore, job: ExportJob, interval_s: float
) -> Iterator[None]:
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(interval_s):
            try:
                if not store.heartbeat(job):
                    return
            except Exception as error:
                _log.warning("export_heartbeat_failed", **_about(job), **error_fields(error))

    thread = threading.Thread(target=beat, name="export-heartbeat", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=1.0)


def run_pending(
    store: ExportJobStore,
    pool: DuckPool,
    sources: DataSources,
    objects: ExportObjects,
    *,
    clock: Clock,
    settle_seconds: int,
    retention_days: int,
    max_jobs: int,
    complete_waits: Sequence[float] = COMPLETE_RETRY_WAITS,
    heartbeat_interval_s: float = HEARTBEAT_INTERVAL_S,
) -> RunSummary:
    """Claim and write up to ``max_jobs`` exports, one after another, on a cursor of ``pool``.

    Each cuts ``settle_seconds`` before the time it starts, so it holds settled data alone, and
    expires ``retention_days`` after it is completed. A job whose files cannot be written is failed
    with the error (the store keeps a line of it without places, which its holder reads; for one
    that did not fit in the memory of ``pool``, :data:`TOO_LARGE`, while the log keeps DuckDB's
    error) and the files of its attempt are deleted. A completion refused while the database is
    not available is tried again after each of ``complete_waits`` (the waits through ``clock``);
    if it is never recorded, the job is left running with its files, never failed, and taken back
    later as stale. Once a call has raised so, its answer may have been lost with the completion
    committed: from then on the files are deleted only with the proof that this attempt committed
    nothing. A later call that finds the job no longer running, or that raises an error that
    would only repeat and whose failure does not find the job running this attempt either, reads
    the job: if it is this attempt's, succeeded, it is a success; if not, or if it cannot be read,
    the files stay for the sweep. An error that would only repeat on the first call, or whose
    failure finds the job still running this attempt, fails the job and deletes its files. An
    error of the database while claiming ends the run: it is raised, and the jobs already run keep
    their outcome. Before each claim, the run ends if no job waits, without opening ``pool``, or
    if the store does not answer the question the routes ask before they read
    (:func:`~streamhouse.api.portability.sources.check_reachable` on the sessions, on a cursor of
    ``pool``), with ``store_answered`` false and the job left in the queue.
    """
    claimed = succeeded = failed = 0
    while claimed < max_jobs:
        if not store.has_pending():
            break
        if not _store_answers(pool, sources):
            return RunSummary(claimed, succeeded, failed, store_answered=False)
        job = store.claim_next()
        if job is None:
            break
        claimed += 1
        prefix = objects.prefix(job.holder, job.id, job.attempts)
        known = (prefix, sources.sessions, *sources.silver.values())
        as_of = clock.now() - timedelta(seconds=settle_seconds)
        try:
            with _heartbeat_while_running(store, job, heartbeat_interval_s), pool.cursor() as con:
                manifest = run_job(con, job, sources, prefix=prefix, as_of=as_of, objects=objects)
        except Exception as error:
            failed += 1
            _log.error("export_failed", **_about(job), **log_fields(error, *known))
            if _record_failure(store, job, _for_the_holder(error)) is None:
                _log.warning("export_overtaken", **_about(job))
            _discard(objects, job, prefix)  # nothing was completed: the files are no one's
            continue
        expires_at = clock.now() + timedelta(days=retention_days)
        try:
            completion = _complete(store, job, prefix, manifest, expires_at, clock, complete_waits)
        except _UNAVAILABLE as error:
            # Never failed: the completion may have been committed and its answer lost, and if
            # not, the job is taken back as stale and written again. Its files stay meanwhile.
            failed += 1
            _log.error("export_left_running", **_about(job), **database_error_fields(error))
            continue
        # The files are deleted only with the proof that this attempt committed nothing.
        done = completion.done
        if completion.error is not None:
            refusal = completion.error
            _log.error("export_not_completed", **_about(job), **error_fields(refusal, *known))
            recorded = _record_failure(store, job, refusal)
            if recorded is True or not completion.in_doubt:
                # Failed while still running this attempt, or raised on the first call: nothing
                # of this attempt was committed, and its files are no one's.
                if recorded is None:
                    _log.warning("export_overtaken", **_about(job))
                failed += 1
                _discard(objects, job, prefix)
                continue
            done = _completed_before(store, job, prefix)  # an earlier call may have committed
        elif done is None and completion.in_doubt:
            done = _completed_before(store, job, prefix)
        elif done is None:
            _log.warning("export_overtaken", **_about(job))  # on the first call: a later attempt's
            _discard(objects, job, prefix)
            continue
        if done is None:
            continue  # whose the files are is not known: the sweep deletes the job's directory
        succeeded += 1
        rows = sum(entry["rows"] for entry in manifest["types"].values())
        _log.info("export_succeeded", **_about(job), rows=rows)
    return RunSummary(claimed=claimed, succeeded=succeeded, failed=failed)


class ExportWorker:
    """The thread of the API process that runs the queue of exports, one job at a time.

    Each round calls ``work`` (:func:`run_pending` of one job, on ``pool``, the worker's own
    DuckDB); after a round that claimed nothing, whose job failed or that failed itself, it waits
    ``poll_seconds``, and after one that wrote its job it goes on at once. An error of a round
    (the database down) is logged and the thread goes on. :meth:`stop` ends it: no claim after it,
    the job under way waited for ``stop_wait_s`` at most, then the pool closed. The thread is a
    daemon: a job still running then ends with the process, and stays running in the queue until
    it is taken back as stale.
    """

    def __init__(
        self,
        work: Callable[[], RunSummary],
        pool: DuckPool,
        *,
        poll_seconds: float,
        stop_wait_s: float = STOP_WAIT_S,
        spill_directory: Path | None = None,
    ) -> None:
        self._work = work
        self._pool = pool
        self.poll_seconds = poll_seconds
        self._stop_wait_s = stop_wait_s
        self._spill_directory = spill_directory
        self._stopping = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="export-worker", daemon=True)

    @property
    def alive(self) -> bool:
        """Whether the thread is running."""
        return self._thread.is_alive()

    def start(self) -> None:
        """Start the thread, once."""
        self._thread.start()

    def stop(self) -> bool:
        """Stop claiming, wait up to ``stop_wait_s`` for the job under way, then close the pool.

        ``False`` if the job was still running then: the pool is left open, as closing it would
        wait for the job; the process ends both. Stopping a worker never started closes its pool.
        """
        self._stopping.set()
        if self._thread.ident is not None:
            self._thread.join(self._stop_wait_s)
        if self._thread.is_alive():
            _log.warning("export_worker_still_running", waited_s=self._stop_wait_s)
            return False
        self._pool.close()
        return True

    def join(self, timeout: float | None = None) -> None:
        """Wait up to ``timeout`` seconds for the thread to end."""
        self._thread.join(timeout)

    def _loop(self) -> None:
        if self._spill_directory is not None:
            clear_spill(self._spill_directory)
        while not self._stopping.is_set():
            try:
                summary = self._work()
                going = summary.claimed > 0 and not summary.failed
            except Exception as error:
                _log.error("export_worker_round_failed", **error_fields(error))
                going = False
            if not going:
                self._stopping.wait(self.poll_seconds)


@dataclass(frozen=True, slots=True)
class _Completion:
    """How the completion of an attempt ended: the job as completed (``None``: it was no longer
    running that attempt) or an error that trying again would repeat, and whether an earlier call
    raised while the database was unavailable, so that this attempt may have committed already."""

    done: ExportJob | None
    error: Exception | None
    in_doubt: bool


def _complete(
    store: ExportJobStore,
    job: ExportJob,
    prefix: str,
    manifest: dict[str, Any],
    expires_at: datetime,
    clock: Clock,
    waits: Sequence[float],
) -> _Completion:
    """:meth:`ExportJobStore.complete`, tried again after each of ``waits`` while the database is
    not available (:data:`_UNAVAILABLE`). Only such an error is raised, the one of the last try; a
    definite one is returned in the outcome."""
    for tried, wait in enumerate(waits):
        try:
            return _complete_once(store, job, prefix, manifest, expires_at, in_doubt=tried > 0)
        except _UNAVAILABLE as error:
            _log.warning(
                "export_completion_retried",
                **_about(job),
                wait_s=wait,
                **database_error_fields(error),
            )
            clock.sleep(wait)
    return _complete_once(store, job, prefix, manifest, expires_at, in_doubt=bool(waits))


def _complete_once(
    store: ExportJobStore,
    job: ExportJob,
    prefix: str,
    manifest: dict[str, Any],
    expires_at: datetime,
    *,
    in_doubt: bool,
) -> _Completion:
    """One call of :meth:`ExportJobStore.complete`: an error of a database not available is
    raised, any other is the outcome."""
    try:
        return _Completion(store.complete(job, prefix, manifest, expires_at), None, in_doubt)
    except _UNAVAILABLE:
        raise
    except Exception as error:
        return _Completion(None, error, in_doubt)


def _completed_before(store: ExportJobStore, job: ExportJob, prefix: str) -> ExportJob | None:
    """``job`` as the database has it, if an earlier try completed it: succeeded, with its files
    under ``prefix``, this attempt's; else ``None``, logged as an outcome not known."""
    try:
        current = store.get(job.id, job.holder)
    except SQLAlchemyError as error:
        _log.warning("export_outcome_unknown", **_about(job), **database_error_fields(error))
        return None
    if current is None or current.status != "succeeded" or current.object_prefix != prefix:
        _log.warning("export_outcome_unknown", **_about(job))
        return None
    return current


def _store_answers(pool: DuckPool, sources: DataSources) -> bool:
    """Whether the store answers, asked through httpfs within its short waits; if not, or if the
    connection cannot be set up, a log line without the store's places says why."""
    try:
        with pool.cursor() as con:
            check_reachable(con, sources.sessions)
    except (duckdb.Error, DuckDBSetupError) as error:
        _log.warning("export_store_unavailable", **log_fields(error, sources.sessions))
        return False
    return True


class ExportTooLarge(Exception):
    """An export that does not fit in the memory of the worker's DuckDB."""


def _for_the_holder(error: Exception) -> Exception:
    """The failure its holder reads of ``error``: DuckDB's own words for the one limit known, an
    export larger than the memory of the worker, give way to :data:`TOO_LARGE`."""
    if isinstance(error, duckdb.OutOfMemoryException):
        return ExportTooLarge(TOO_LARGE)
    return error


def _record_failure(store: ExportJobStore, job: ExportJob, error: Exception) -> bool | None:
    """Fail ``job`` with ``error``: ``True`` if recorded, ``None`` if it was no longer running
    this attempt, ``False`` if the database refused (logged; the job stays running until it is
    taken back)."""
    try:
        failed = store.fail(job, error)
    except Exception as refused:
        _log.error("export_failure_not_recorded", **_about(job), **error_fields(refused))
        return False
    return None if failed is None else True


def _discard(objects: ExportObjects, job: ExportJob, prefix: str) -> None:
    """Delete the objects of ``job``'s attempt under ``prefix``, as best it can."""
    try:
        objects.delete_under(prefix)
    except Exception as error:
        _log.warning("export_cleanup_failed", **_about(job), **log_fields(error, prefix))


def _about(job: ExportJob) -> dict[str, Any]:
    return {"export_id": str(job.id), "attempt": job.attempts}
