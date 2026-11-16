"""Maintenance of the lakehouse tables and the backfill of late events, run inside the driver.

The driver is the only Delta writer (ADR-0005), so ``OPTIMIZE``, ``VACUUM``, the retention deletes
and the backfill run in its process, from the control plane's request threads, while the queries
keep running. :class:`MaintenanceOps` runs one operation at a time: a second one while another
runs raises :class:`MaintenanceBusyError` at once (the control plane answers 409). Each runs in
the FAIR pool :data:`MAINTENANCE_POOL` of its own thread, so its jobs share the cluster with the
queries' pools instead of queueing behind them. For ``/health`` it records ``last`` (operation,
start, duration, result or error), and the same for the last run of each operation in
``last_by_op``: the compaction of every hour does not hide a backfill that failed before it.

Per table, a Delta commit conflict (:data:`CONFLICTS`, the same seven classes the sessions MERGE
retries) is retried once after :data:`_CONFLICT_WAIT_S`; a second one skips that table
(``{"skipped": "<exception class>"}``) and the operation goes on with the next. A table that does
not exist yet is skipped as ``"missing"``. Any other error fails the operation. Each table's
result also carries its ``duration_ms``, the retry and its wait included, and the record of an
operation on tables counts in ``tables_skipped`` the ones it skipped. Durations are read from the
monotonic clock, which the wall clock's steps do not move.

- ``optimize``: on tables with ``spec.z_order``, Z-orders yesterday's partition only
  (:func:`nightly_zorder_scope`; today's stays with ``compact``) and then compacts the partitions
  older than yesterday (:func:`older_partitions`) under :data:`COMPACT_CONFS`, summing
  ``files_added`` and ``files_removed`` across both commits so neither the nightly rewrite nor the
  disk awaiting ``VACUUM`` grows with the table's history. Tables without ``z_order`` are compacted
  as a whole (Delta's plain compaction skips single-file partitions). Its commits are
  ``dataChange=false``, so the Delta streams that read the tables ignore them.
  ``charging_sessions`` runs under
  :data:`~streamhouse.streaming.aggregations.sessions.SESSIONS_MERGE_LOCK` inside each attempt, so
  its rewrite of yesterday's partition and the sessions ``MERGE`` never commit at once.
- ``compact``: compaction without Z-order of the partitions of yesterday and today, by the first
  partition column, and of the NULL ``start_date`` of ``charging_sessions``
  (:func:`recent_partitions`), where the streams keep adding small files. Only the files under
  :data:`COMPACT_MIN_FILE_BYTES` are rewritten, into files of up to
  :data:`COMPACT_MAX_FILE_BYTES` (:data:`COMPACT_CONFS`, set on the session only while it runs):
  each pass gathers what was written since the one before, and what a pass gathered past the
  threshold is not rewritten again. Yesterday's Z-order, its full-size bin and the compaction of
  older partitions stay with ``optimize``. ``charging_sessions`` is compacted holding
  :data:`~streamhouse.streaming.aggregations.sessions.SESSIONS_MERGE_LOCK`, the lock every merge
  of the sessions query and ``optimize`` on that table hold, so they never commit at once. Per
  table ``files_added``, ``files_removed`` and ``files_considered`` (the files of those partitions
  before the pass).
- ``vacuum``: deletes the files no version within ``retain_hours`` (7 days by default) needs. Delta
  refuses less than the table's retention (7 days) unless its check is turned off, which only the
  tests do, on their own session: time travel and a lagging stream need those files.
- ``retention``: ``DELETE`` of the ``ingest_date`` partitions of ``bronze_events`` and
  ``silver_quarantine`` older than ``bronze_retention_days``/``quarantine_retention_days``, counted
  from the clock's UTC date. A predicate on the partition column alone removes whole files (a
  metadata delete: no rewrite, no deletion vector), which the Silver stream skips
  (``ignoreDeletes``).
- ``backfill``: recovers the events Silver dropped as late, and only what Silver has already
  consumed, so that the stream can never insert a backfilled row again. It reads Silver's
  checkpoint (:func:`read_silver_position`): the Bronze version ``V`` its last committed batch
  reached and that batch's watermark ``W``. The candidates are the rows of Bronze as of version
  ``V - 1`` (one version of margin; every version below ``V`` is consumed) ingested in the last
  ``hours``. They are decoded with the contract
  (:func:`~streamhouse.streaming.silver.decode.decode_arrow_batches`); each typed Silver table
  gets the valid events with ``event_time < W`` whose ``event_id`` it lacks, and the quarantine
  the rejected records whose Kafka coordinates it lacks. ``event_time < W`` closes the last race:
  Silver drops a row when ``least(event_time, kafka_timestamp)`` is below its watermark, which only
  grows, so any later copy of such an event is dropped too and cannot join the backfilled one; an
  event above ``W`` is left for a later run. Before Silver's first commit, or while it still reads
  Bronze's initial snapshot, there is nothing to backfill (``scanned`` 0 and a ``note``); a version
  Bronze no longer keeps (Silver lagging beyond the log or VACUUM retention) fails with
  :class:`BackfillPositionError`. The appends carry ``txnAppId=backfill``, ``txnVersion`` = epoch
  milliseconds, strictly increasing between calls, and ``userMetadata=backfill:<txnVersion>``. An
  append Delta skips anyway (a clock set back across a restart), told by the absence of a commit
  with that tag and not by the table version (a stream may commit meanwhile), is logged as an
  error and counted in ``skipped_by_txn``. It never publishes to Kafka (a backfilled reject
  reaches the quarantine only, not the dead-letter topic), never writes an aggregate table and
  never writes a checkpoint: the aggregation streams read the new Silver rows as late input like
  any other. Its caches (the decoded read and each append) go to the executors' local disk, in
  batches of :data:`BACKFILL_CACHE_BATCH_ROWS` rows (:data:`BACKFILL_STORAGE_LEVEL`,
  :data:`BACKFILL_CONFS`): what it holds in the heap does not grow with the window.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from types import MappingProxyType
from typing import Any, Protocol, TypeVar

from delta.tables import DeltaTable
from py4j.protocol import Py4JJavaError  # type: ignore[import-untyped]  # no stubs
from pyspark import StorageLevel
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streamhouse.clock import Clock, SystemClock
from streamhouse.contracts.enums import EventType
from streamhouse.error_text import MAX_OPERATOR_ERROR_TEXT, describe
from streamhouse.lakehouse.specs import (
    AGGREGATE_TABLES,
    BRONZE_EVENTS,
    CHARGING_SESSIONS,
    KNOWN_TABLES,
    SILVER_BY_TYPE,
    SILVER_QUARANTINE,
    SILVER_TABLES,
    TableSpec,
)
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.logging import get_logger
from streamhouse.streaming.aggregations.sessions import CONFLICTS as CONFLICTS
from streamhouse.streaming.aggregations.sessions import SESSIONS_MERGE_LOCK
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.silver.decode import decode_arrow_batches, decoded_schema
from streamhouse.streaming.silver.query import checkpoint_location as silver_checkpoint
from streamhouse.streaming.silver.tables import quarantine_rows, typed_payload

#: The FAIR scheduler pool of every maintenance job (Spark creates it on first use).
MAINTENANCE_POOL = "maintenance"
#: The ``txnAppId`` of the backfill's appends; no query uses it (theirs: ``<name>@<path>``).
BACKFILL_APP_ID = "backfill"
#: What ``vacuum`` keeps by default: Delta's own minimum, the table's 7-day retention.
DEFAULT_RETAIN_HOURS = 168
#: Delta's session confs of ``OPTIMIZE`` compaction (1 GiB both by default): the files smaller than
#: the minimum are rewritten, binned into files of up to the maximum. There is no option per
#: command, so ``compact`` and ``optimize``'s older-partition pass set them on the session only
#: while they run (:func:`session_confs`).
MIN_FILE_SIZE_CONF = "spark.databricks.delta.optimize.minFileSize"
MAX_FILE_SIZE_CONF = "spark.databricks.delta.optimize.maxFileSize"
#: What ``compact`` rewrites (files under 32 MiB) and into what (files of up to 128 MiB). An hour of
#: the busiest table compacts to more than the minimum and is not rewritten again an hour later;
#: the small tables are rewritten each hour with what is new, at most what they hold of two days.
COMPACT_MIN_FILE_BYTES = 32 * 1024 * 1024
COMPACT_MAX_FILE_BYTES = 128 * 1024 * 1024
COMPACT_CONFS: Mapping[str, str] = MappingProxyType(
    {
        MIN_FILE_SIZE_CONF: str(COMPACT_MIN_FILE_BYTES),
        MAX_FILE_SIZE_CONF: str(COMPACT_MAX_FILE_BYTES),
    }
)
#: How the backfill caches its decoded read of Bronze and each of its appends: on the executors'
#: local disk only. ``persist()``'s default (``MEMORY_AND_DISK_DESER``) kept the decoded window in
#: the executor's heap, as much of it as the storage memory took, and a window of millions of rows
#: died of ``OutOfMemoryError`` building that cache, whatever the layout of Bronze or the hours.
BACKFILL_STORAGE_LEVEL = StorageLevel.DISK_ONLY
#: Spark's rows per batch of a cached DataFrame (10 000 by default), which the backfill lowers while
#: it runs (:func:`session_confs`). A cached partition reaches the disk, and comes back from it,
#: through a Java serialization stream that keeps every batch it handled until its reset, one in
#: every 100 batches: up to a million decoded rows per task with the default, a tenth with this.
CACHE_BATCH_SIZE_CONF = "spark.sql.inMemoryColumnarStorage.batchSize"
BACKFILL_CACHE_BATCH_ROWS = 1000
BACKFILL_CONFS: Mapping[str, str] = MappingProxyType(
    {CACHE_BATCH_SIZE_CONF: str(BACKFILL_CACHE_BATCH_ROWS)}
)
#: Seconds before the one retry of a table whose commit lost a conflict.
_CONFLICT_WAIT_S = 1.0
_POOL_PROPERTY = "spark.scheduler.pool"
_COORDINATES = ["topic", "partition", "offset"]
#: Commits of a table's history that ``_committed_since`` reads first.
_HISTORY_WINDOW = 8
#: The error conditions of a Bronze version the log no longer has.
_VERSION_GONE_CONDITIONS = {
    "DELTA_VERSION_NOT_FOUND": "the version is outside Bronze's log",
    "DELTA_NO_RECREATABLE_HISTORY_FOUND": "Bronze's log keeps no recreatable version",
}
#: The error condition of a scan whose files were deleted (VACUUM), inside a ``Py4JJavaError``.
_FILE_GONE_CONDITION = "FAILED_READ_FILE.FILE_NOT_EXIST"
_FILE_GONE_MESSAGE = "its data files were deleted (VACUUM)"

_log = get_logger(__name__)

TableResult = dict[str, Any]
_T = TypeVar("_T")


class MaintenanceBusyError(RuntimeError):
    """Another maintenance operation is running; ``running`` names it."""

    def __init__(self, running: str) -> None:
        super().__init__(f"{running} is running")
        self.running = running


class BackfillPositionError(RuntimeError):
    """Silver's position in Bronze cannot be read back (its checkpoint, or that Bronze version)."""


@dataclass(frozen=True)
class BackfillResult:
    """Rows read from Bronze, inserted per event type, quarantined, and the duration.

    ``skipped_by_txn`` counts, per event type (or ``quarantine``), rows Delta did not append
    because their ``txnVersion`` was not above the last one recorded; ``note`` says why nothing
    was read, when that is the case. ``silver_watermark_ms`` is the watermark ``W`` (epoch
    milliseconds, Silver's ``batchWatermarkMs``) the backfill used as its bound: only events with
    ``event_time < W`` were re-inserted, so the reconciler takes it as ``--late-cutoff``; ``None``
    when nothing was read.
    """

    scanned: int
    inserted_by_type: dict[str, int]
    quarantined: int
    duration_ms: int
    skipped_by_txn: dict[str, int] = field(default_factory=dict)
    note: str | None = None
    silver_watermark_ms: int | None = None


@dataclass(frozen=True)
class SilverPosition:
    """Where Silver's last committed batch left Bronze: its end offset and its watermark.

    ``consumed`` is the newest Bronze version Silver has read whole (``None`` while it still reads
    the initial snapshot, -1 if none); ``watermark`` the ``batchWatermarkMs`` of that batch.
    """

    batch: int
    consumed: int | None
    watermark: datetime


class CheckpointFiles(Protocol):
    """Lists and reads the files of a checkpoint directory (local or ``s3a://``)."""

    def names(self, directory: str) -> list[str]:
        """The file names in ``directory``; empty if it does not exist."""

    def text(self, path: str) -> str:
        """The contents of ``path`` as UTF-8."""


class HadoopFiles:
    """:class:`CheckpointFiles` through the session's Hadoop filesystem.

    The same S3A configuration and credentials as the Delta reads, and plain paths in tests.
    """

    def __init__(self, spark: SparkSession) -> None:
        self._jvm: Any = spark.sparkContext._jvm
        self._conf = spark.sparkContext._jsc.hadoopConfiguration()

    def _path(self, location: str) -> tuple[Any, Any]:
        path = self._jvm.org.apache.hadoop.fs.Path(location)
        return path, path.getFileSystem(self._conf)

    def names(self, directory: str) -> list[str]:
        """The file names in ``directory``; empty if it does not exist."""
        path, fs = self._path(directory)
        if not fs.exists(path):
            return []
        return [str(status.getPath().getName()) for status in fs.listStatus(path)]

    def text(self, path: str) -> str:
        """The contents of ``path`` as UTF-8."""
        location, fs = self._path(path)
        stream = fs.open(location)
        try:
            return str(self._jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
        finally:
            stream.close()


def read_silver_position(files: CheckpointFiles, checkpoint: str) -> SilverPosition | None:
    """Silver's position after its last committed batch, or ``None`` before the first commit.

    The batch is the highest ``commits/<n>``; its ``offsets/<n>`` holds, as Spark 4.1 writes it,
    a ``v1`` line, the metadata (``batchWatermarkMs``) and the Delta source's end offset
    (``reservoirVersion`` V, ``index``, ``isStartingVersion``). An end offset at V means every
    version below V is consumed; one still inside the initial snapshot of V
    (``isStartingVersion`` with an ``index`` other than -1) means none is yet.
    """
    batches = [int(name) for name in files.names(f"{checkpoint}/commits") if name.isdigit()]
    if not batches:
        return None
    batch = max(batches)
    lines = files.text(f"{checkpoint}/offsets/{batch}").splitlines()
    try:
        if lines[0] != "v1":
            raise ValueError(f"version line {lines[0]!r}")
        metadata, offset = json.loads(lines[1]), json.loads(lines[2])
        watermark_ms = int(metadata["batchWatermarkMs"])
        version, index = int(offset["reservoirVersion"]), int(offset["index"])
        starting = bool(offset["isStartingVersion"])
    except (IndexError, KeyError, TypeError, ValueError) as error:
        raise BackfillPositionError(
            f"Silver's checkpoint {checkpoint}/offsets/{batch} is not a Delta source offset: "
            f"{describe(error)}"
        ) from None
    consumed = None if starting and index != -1 else version - 1
    watermark = datetime.fromtimestamp(watermark_ms / 1000, tz=UTC)
    return SilverPosition(batch, consumed, watermark)


def tables_skipped(result: Mapping[str, TableResult]) -> int:
    """How many tables an operation on tables skipped (missing, or lost a conflict twice)."""
    return sum("skipped" in table for table in result.values())


def recent_partitions(spec: TableSpec, today: date) -> str:
    """The ``OPTIMIZE`` predicate of ``compact``: the partitions of yesterday and later.

    On the first partition column of ``spec`` (a date in every known table); for
    ``charging_sessions`` also the NULL ``start_date`` partition, the sessions whose start is not
    known yet, which grows like today's.
    """
    column = spec.partition_by[0]
    since = f"{column} >= DATE'{today - timedelta(days=1)}'"
    if spec.name == CHARGING_SESSIONS.name:
        return f"({since} OR {column} IS NULL)"
    return since


def nightly_zorder_scope(spec: TableSpec, today: date) -> str:
    """The ``OPTIMIZE`` predicate of the nightly Z-order: yesterday's partition only.

    Today's partition stays with ``compact``, and the NULL ``start_date`` partition of
    ``charging_sessions`` is excluded as well.
    """
    column = spec.partition_by[0]
    yesterday = today - timedelta(days=1)
    return f"{column} >= DATE'{yesterday}' AND {column} < DATE'{today}'"


def older_partitions(spec: TableSpec, today: date) -> str:
    """The ``OPTIMIZE`` predicate for the partitions older than yesterday."""
    column = spec.partition_by[0]
    return f"{column} < DATE'{today - timedelta(days=1)}'"


@contextmanager
def session_confs(spark: SparkSession, confs: Mapping[str, str]) -> Iterator[None]:
    """Set ``confs`` on ``spark`` for the block, then put back what each one was, also on error.

    A conf that was not set before is unset again. Two blocks over the same keys must not
    overlap: each puts back what it saw, so they restore out of order. ``compact``, ``optimize``
    and ``backfill``, its users, run one at a time under the operations' lock. The streaming
    queries already started do not see these confs: each runs on a copy of the session taken when
    it started. One built meanwhile (only in the driver's first seconds, while each query starts in
    its own thread and the control plane already answers) would copy them.
    """
    before = {key: spark.conf.get(key, None) for key in confs}
    try:
        for key, value in confs.items():
            spark.conf.set(key, value)
        yield
    finally:
        for key, previous in before.items():
            if previous is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, previous)


def _jsonable(result: object) -> object:
    return asdict(result) if isinstance(result, BackfillResult) else result


class MaintenanceOps:
    """The maintenance operations of the lakehouse on the driver's session, one at a time.

    ``specs`` are the tables ``optimize``, ``compact`` and ``vacuum`` work on when given none.
    ``delta_table`` stands in for :class:`delta.tables.DeltaTable` in tests. ``sessions_lock`` is
    the lock ``compact`` and ``optimize`` hold while they work on ``charging_sessions``: the one
    every merge of the sessions query holds. ``monotonic`` is the clock of the durations, seconds
    from any origin.
    """

    def __init__(
        self,
        spark: SparkSession,
        ctx: StreamingContext,
        *,
        specs: Sequence[TableSpec] = KNOWN_TABLES,
        clock: Clock = SystemClock(),  # noqa: B008 - stateless
        delta_table: Any = DeltaTable,
        files: CheckpointFiles | None = None,
        sessions_lock: threading.Lock = SESSIONS_MERGE_LOCK,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.spark = spark
        self.ctx = ctx
        self.specs = tuple(specs)
        self._clock = clock
        self._delta = delta_table
        self._files = files
        self._sessions_lock = sessions_lock
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._running: str | None = None
        self._last: dict[str, Any] | None = None
        # Replaced, never changed in place: ``/health`` reads it from another thread.
        self._last_by_op: dict[str, dict[str, Any]] = {}
        self._last_version = 0

    @property
    def running(self) -> str | None:
        """The operation running now, if any."""
        return self._running

    @property
    def last(self) -> dict[str, Any] | None:
        """A JSON-ready copy of the last finished operation.

        ``op``, ``started_at``, ``duration_ms`` and either ``result`` or ``error``; one on tables
        that finished also has ``tables_skipped``.
        """
        last = self._last
        return None if last is None else dict(last)

    @property
    def last_by_op(self) -> dict[str, dict[str, Any]]:
        """A JSON-ready copy of the last run of each operation that has run, as :attr:`last`."""
        return {op: dict(record) for op, record in self._last_by_op.items()}

    # --- operations ------------------------------------------------------------------------

    def optimize(self, specs: Sequence[TableSpec] | None = None) -> dict[str, TableResult]:
        """Compact (or Z-order) each table; per table ``files_added``/``files_removed``."""
        targets = self.specs if specs is None else tuple(specs)
        return self._run("optimize", lambda: self._each(targets, self._optimize))

    def compact(self, specs: Sequence[TableSpec] | None = None) -> dict[str, TableResult]:
        """Gather the small files of each table's recent partitions, without Z-order.

        Per table ``files_added``, ``files_removed`` and ``files_considered``.
        """
        targets = self.specs if specs is None else tuple(specs)

        def compact() -> dict[str, TableResult]:
            with session_confs(self.spark, COMPACT_CONFS):
                return self._each(targets, self._compact)

        return self._run("compact", compact)

    def vacuum(
        self, specs: Sequence[TableSpec] | None = None, *, retain_hours: int = DEFAULT_RETAIN_HOURS
    ) -> dict[str, TableResult]:
        """Delete the files older than ``retain_hours`` no version needs; per table ``vacuumed``."""
        targets = self.specs if specs is None else tuple(specs)

        def vacuum(_spec: TableSpec, uri: str) -> TableResult:
            self._delta.forPath(self.spark, uri).vacuum(retain_hours)
            return {"vacuumed": True}

        return self._run("vacuum", lambda: self._each(targets, vacuum))

    def retention(self) -> dict[str, TableResult]:
        """Delete expired partitions of Bronze, quarantine and—when configured—Silver/aggregates."""
        days = {
            BRONZE_EVENTS.name: self.ctx.settings.bronze_retention_days,
            SILVER_QUARANTINE.name: self.ctx.settings.quarantine_retention_days,
        }
        targets: list[TableSpec] = [BRONZE_EVENTS, SILVER_QUARANTINE]
        silver_days = self.ctx.settings.silver_retention_days
        if silver_days > 0:
            for spec in (*SILVER_TABLES, *AGGREGATE_TABLES):
                days[spec.name] = silver_days
                targets.append(spec)

        today = self._today()

        def delete(spec: TableSpec, uri: str) -> TableResult:
            column = spec.partition_by[0]
            # The values come from the settings (a URI and an int) and the clock, never a request.
            statement = (
                f"DELETE FROM delta.`{uri}` "  # noqa: S608
                f"WHERE {column} < date_sub(DATE'{today}', {int(days[spec.name])})"
            )
            guard = self._sessions_lock if spec.name == CHARGING_SESSIONS.name else nullcontext()
            with guard:
                return {"rows_deleted": int(self.spark.sql(statement).first()[0])}  # type: ignore[index]

        return self._run("retention", lambda: self._each(targets, delete))

    def backfill(self, hours: int) -> BackfillResult:
        """Insert into Silver the events of the last ``hours`` of Bronze that it lacks.

        Its caches go to the executors' local disk (:data:`BACKFILL_STORAGE_LEVEL`) in batches of
        :data:`BACKFILL_CACHE_BATCH_ROWS` rows (:data:`BACKFILL_CONFS`, set only while it runs).
        """
        if hours < 1:
            raise ValueError(f"hours must be at least 1, not {hours}")

        def backfill() -> BackfillResult:
            with session_confs(self.spark, BACKFILL_CONFS):
                return self._backfill(hours)

        return self._run("backfill", backfill)

    # --- plumbing --------------------------------------------------------------------------

    def _run(self, op: str, work: Callable[[], _T]) -> _T:
        """Run ``work`` as the operation ``op`` under the lock, in the maintenance pool."""
        if not self._lock.acquire(blocking=False):
            raise MaintenanceBusyError(self._running or "another operation")
        self._running = op
        context = self.spark.sparkContext
        started_at = self._clock.now()
        start = self._monotonic()
        record: dict[str, Any] = {"op": op, "started_at": started_at.isoformat()}
        context.setLocalProperty(_POOL_PROPERTY, MAINTENANCE_POOL)
        _log.info("maintenance_started", op=op)
        try:
            result = work()
        except Exception as error:
            text = describe(error, limit=MAX_OPERATOR_ERROR_TEXT)
            record |= {"duration_ms": self._ms_since(start), "error": text}
            _log.error("maintenance_failed", **record)
            raise
        else:
            record |= {"duration_ms": self._ms_since(start), "result": _jsonable(result)}
            if isinstance(result, Mapping):  # one result per table
                record["tables_skipped"] = tables_skipped(result)
            _log.info("maintenance_finished", op=op, duration_ms=record["duration_ms"])
            return result
        finally:
            self._last = record
            self._last_by_op = {**self._last_by_op, op: record}
            context.setLocalProperty(_POOL_PROPERTY, None)  # type: ignore[arg-type]
            self._running = None
            self._lock.release()

    def _each(
        self, specs: Sequence[TableSpec], action: Callable[[TableSpec, str], TableResult]
    ) -> dict[str, TableResult]:
        return {spec.name: self._table(spec, action) for spec in specs}

    def _table(
        self, spec: TableSpec, action: Callable[[TableSpec, str], TableResult]
    ) -> TableResult:
        """:meth:`_attempt` on one table, with how long it took as ``duration_ms``."""
        start = self._monotonic()
        result = self._attempt(spec, action)
        return result | {"duration_ms": self._ms_since(start)}

    def _attempt(
        self, spec: TableSpec, action: Callable[[TableSpec, str], TableResult]
    ) -> TableResult:
        """``action`` on one table: skipped if missing, retried once on a commit conflict."""
        uri = self.ctx.uri(spec)
        if not self._delta.isDeltaTable(self.spark, uri):
            return {"skipped": "missing"}
        try:
            return action(spec, uri)
        except CONFLICTS as error:
            _log.warning("maintenance_conflict_retry", table=spec.name, error=type(error).__name__)
        self._clock.sleep(_CONFLICT_WAIT_S)
        try:
            return action(spec, uri)
        except CONFLICTS as error:
            _log.warning("maintenance_table_skipped", table=spec.name, error=type(error).__name__)
            return {"skipped": type(error).__name__}

    def _optimize(self, spec: TableSpec, uri: str) -> TableResult:
        table = self._delta.forPath(self.spark, uri)
        if not spec.z_order:
            metrics = table.optimize().executeCompaction().first()["metrics"]
            return {
                "files_added": int(metrics["numFilesAdded"]),
                "files_removed": int(metrics["numFilesRemoved"]),
            }
        today = self._today()
        # The sessions MERGE rewrites yesterday's partition too: never both at once. Taken here,
        # in the action, so that the wait before a retry (``_attempt``) does not hold it.
        guard = self._sessions_lock if spec.name == CHARGING_SESSIONS.name else nullcontext()
        with guard:
            zordered = (
                table.optimize()
                .where(nightly_zorder_scope(spec, today))
                .executeZOrderBy(*spec.z_order)
                .first()["metrics"]
            )
            with session_confs(self.spark, COMPACT_CONFS):
                compacted = (
                    table.optimize()
                    .where(older_partitions(spec, today))
                    .executeCompaction()
                    .first()["metrics"]
                )
        return {
            "files_added": int(zordered["numFilesAdded"]) + int(compacted["numFilesAdded"]),
            "files_removed": int(zordered["numFilesRemoved"]) + int(compacted["numFilesRemoved"]),
        }

    def _compact(self, spec: TableSpec, uri: str) -> TableResult:
        builder = self._delta.forPath(self.spark, uri).optimize()
        builder = builder.where(recent_partitions(spec, self._today()))
        # The sessions MERGE rewrites the same files: never both at once. The lock is taken here,
        # in the action, so that the wait before a retry (``_table``) does not hold it.
        guard = self._sessions_lock if spec.name == CHARGING_SESSIONS.name else nullcontext()
        with guard:
            metrics = builder.executeCompaction().first()["metrics"]
        return {
            "files_added": int(metrics["numFilesAdded"]),
            "files_removed": int(metrics["numFilesRemoved"]),
            "files_considered": int(metrics["totalConsideredFiles"]),
        }

    def _ms_since(self, start: float) -> int:
        """Whole milliseconds of the monotonic clock since ``start``."""
        return int((self._monotonic() - start) * 1000)

    def _today(self) -> date:
        """The clock's UTC date: "today" for the retention and the ``OPTIMIZE`` predicates."""
        return self._clock.now().astimezone(UTC).date()

    def _next_version(self, now: datetime) -> int:
        """Epoch milliseconds of ``now``, but always above the last one handed out."""
        self._last_version = max(int(now.timestamp() * 1000), self._last_version + 1)
        return self._last_version

    def _backfill(self, hours: int) -> BackfillResult:
        start = self._monotonic()
        now = self._clock.now()
        checkpoint = silver_checkpoint(self.ctx)
        position = read_silver_position(self._files or HadoopFiles(self.spark), checkpoint)
        if position is None or position.consumed is None or position.consumed < 0:
            if position is None:
                note = "Silver has not committed a batch yet: nothing it consumed to backfill"
            elif position.consumed is None:
                note = "Silver is still reading Bronze's initial snapshot: nothing to backfill yet"
            else:
                note = "Silver has consumed no Bronze version yet: nothing to backfill"
            _log.info("backfill_nothing_to_do", note=note)
            return BackfillResult(0, {}, 0, self._ms_since(start), note=note)
        since = now - timedelta(hours=hours)
        snapshot = position.consumed
        try:
            decoded = (
                self.spark.read.format("delta")
                .option("versionAsOf", snapshot)
                .load(self.ctx.uri(BRONZE_EVENTS))
                .filter(F.col("ingest_date") >= F.lit(since.date()))  # partition pruning
                .filter(F.col("ingested_at") >= F.lit(since))
                .mapInArrow(decode_arrow_batches, decoded_schema())
                .persist(BACKFILL_STORAGE_LEVEL)
            )
        except (AnalysisException, Py4JJavaError) as error:  # the log lacks the version
            raise _unreadable(error, position) from None
        skipped: dict[str, int] = {}
        try:
            try:
                scanned = decoded.count()
            except (AnalysisException, Py4JJavaError) as error:  # VACUUM deleted its files
                raise _unreadable(error, position) from None
            version = self._next_version(now)
            valid = decoded.filter(
                F.col("reason").isNull() & (F.col("event_time") < F.lit(position.watermark))
            )
            inserted = self._insert_valid(valid, version, skipped)
            rejected = decoded.filter(F.col("reason").isNotNull())
            quarantined = self._insert_rejected(rejected, version, skipped)
        finally:
            decoded.unpersist()
        _log.info(
            "backfill_position",
            bronze_version=snapshot,
            silver_batch=position.batch,
            watermark=position.watermark.isoformat(),
        )
        return BackfillResult(
            scanned,
            inserted,
            quarantined,
            self._ms_since(start),
            skipped,
            silver_watermark_ms=round(position.watermark.timestamp() * 1000),
        )

    def _insert_valid(
        self, valid: DataFrame, version: int, skipped: dict[str, int]
    ) -> dict[str, int]:
        """Append each type's events Silver lacks; the count per type present among them."""
        unique = valid.dropDuplicates(["event_id"])
        names = sorted(row.event_type for row in unique.select("event_type").distinct().collect())
        inserted: dict[str, int] = {}
        for name in names:
            event_type = EventType(name)
            spec = SILVER_BY_TYPE[event_type]
            rows = typed_payload(unique.filter(F.col("event_type") == name), event_type)
            earliest = rows.agg(F.min("event_date")).first()[0]  # type: ignore[index]
            # The same event has the same event_date in Silver: one day of margin, and pruning.
            existing = self._read(spec).filter(
                F.col("event_date") >= F.date_sub(F.lit(earliest), 1)
            )
            missing = rows.join(existing.select("event_id"), "event_id", "left_anti")
            columns = missing.select(*rows.columns)
            inserted[name] = self._append(columns, spec, version, skipped, name)
        return inserted

    def _insert_rejected(self, rejected: DataFrame, version: int, skipped: dict[str, int]) -> int:
        """Append the rejected records the quarantine lacks, by Kafka coordinates."""
        unique = rejected.dropDuplicates(_COORDINATES)
        if unique.isEmpty():
            return 0
        rows = quarantine_rows(unique)
        earliest = rows.agg(F.min("ingest_date")).first()[0]  # type: ignore[index]
        existing = self._read(SILVER_QUARANTINE).filter(F.col("ingest_date") >= F.lit(earliest))
        missing = rows.join(existing.select(*_COORDINATES), _COORDINATES, "left_anti")
        columns = missing.select(*rows.columns)
        return self._append(columns, SILVER_QUARANTINE, version, skipped, "quarantine")

    def _read(self, spec: TableSpec) -> DataFrame:
        uri = self.ctx.uri(spec)
        ensure_table(self.spark, uri, spec)  # with its properties, never by the append
        return self.spark.read.format("delta").load(uri)

    def _append(
        self, rows: DataFrame, spec: TableSpec, version: int, skipped: dict[str, int], key: str
    ) -> int:
        """Append ``rows`` tagged with the backfill's txn; return how many Delta committed.

        Nothing (no commit) if there are none. Delta skips, without an error, an append whose
        ``txnVersion`` is not above the last one of ``txnAppId``. The commit carries
        ``userMetadata`` ``backfill:<txnVersion>``, so it is told apart from any other commit made
        meanwhile (a Silver stream's): no commit with that tag after the version read before the
        write means the append was skipped, which is logged as an error and counted in
        ``skipped[key]``. ``rows`` are cached like the decoded read
        (:data:`BACKFILL_STORAGE_LEVEL`): they are every event of the window that Silver lacks,
        which can be most of it.
        """
        rows = rows.persist(BACKFILL_STORAGE_LEVEL)
        try:
            count = rows.count()
            if not count:
                return 0
            uri = self.ctx.uri(spec)
            tag = f"{BACKFILL_APP_ID}:{version}"
            before = self._table_version(uri)
            (
                rows.write.format("delta")
                .mode("append")
                .option("txnAppId", BACKFILL_APP_ID)
                .option("txnVersion", version)
                .option("userMetadata", tag)
                .save(uri)
            )
            if not self._committed_since(uri, before, tag):
                _log.error(
                    "backfill_skipped_by_txn",
                    table=spec.name,
                    rows=count,
                    txn_version=version,
                    detail="Delta already recorded a higher txnVersion for the backfill: "
                    "has the clock gone back?",
                )
                skipped[key] = count
                return 0
            _log.info("backfill_appended", table=spec.name, rows=count)
            return count
        finally:
            rows.unpersist()

    def _table_version(self, uri: str) -> int:
        history = DeltaTable.forPath(self.spark, uri).history(1).first()
        return int(history["version"])  # type: ignore[index]

    def _committed_since(self, uri: str, before: int, tag: str) -> bool:
        """Whether a commit after version ``before`` carries ``userMetadata`` ``tag``.

        One read of the history decides it, filtered by version: a commit landing meanwhile only
        adds a newer row and cannot push the one looked for out of the window. A window full of
        newer commits may not reach ``before``, so it doubles and reads again (still by version).
        """
        table = DeltaTable.forPath(self.spark, uri)
        window = _HISTORY_WINDOW
        while True:
            commits = table.history(window).select("version", "userMetadata").collect()
            newer = [commit for commit in commits if commit["version"] > before]
            if any(commit["userMetadata"] == tag for commit in newer):
                return True
            if len(newer) < window:  # the window reached ``before``: nothing newer is left
                return False
            window *= 2


def _unreadable(error: Exception, position: SilverPosition) -> BackfillPositionError:
    """The :class:`BackfillPositionError` for ``error`` if it says the version is gone.

    Any other error is raised as it is (from the ``except`` that calls this).
    """
    condition = _gone_condition(error)
    if condition is None:
        raise error
    return BackfillPositionError(
        f"Bronze version {position.consumed}, the last one Silver consumed (batch "
        f"{position.batch}), is no longer readable: {condition}. Silver lags beyond "
        "Bronze's log or VACUUM retention; there is nothing safe to backfill from"
    )


def _gone_condition(error: Exception) -> str | None:
    """What says a Bronze version is no longer kept (its log entry or its files), if anything.

    Delta raises ``DELTA_VERSION_NOT_FOUND`` for a version outside the log (or
    ``DELTA_NO_RECREATABLE_HISTORY_FOUND`` when none is left) as an ``AnalysisException``; a
    version whose files VACUUM deleted fails the scan with ``FAILED_READ_FILE.FILE_NOT_EXIST``,
    which reaches Python as a ``Py4JJavaError`` (probed on Spark 4.1.4 and Delta 4.4.1).
    """
    if isinstance(error, AnalysisException):
        return _VERSION_GONE_CONDITIONS.get(error.getCondition() or "")
    return _FILE_GONE_MESSAGE if _FILE_GONE_CONDITION in str(error) else None
