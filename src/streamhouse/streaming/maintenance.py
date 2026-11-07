"""Maintenance of the lakehouse tables and the backfill of late events, run inside the driver.

The driver is the only Delta writer (ADR-0005), so ``OPTIMIZE``, ``VACUUM``, the retention deletes
and the backfill run in its process, from the control plane's request threads, while the queries
keep running. :class:`MaintenanceOps` runs one operation at a time: a second one while another
runs raises :class:`MaintenanceBusyError` at once (the control plane answers 409). Each runs in
the FAIR pool :data:`MAINTENANCE_POOL` of its own thread, so its jobs share the cluster with the
queries' pools instead of queueing behind them, and records ``last`` (operation, start, duration,
result or error) for ``/health``.

Per table, a Delta commit conflict (:data:`CONFLICTS`, the same seven classes the sessions MERGE
retries) is retried once after :data:`_CONFLICT_WAIT_S`; a second one skips that table
(``{"skipped": "<exception class>"}``) and the operation goes on with the next. A table that does
not exist yet is skipped as ``"missing"``. Any other error fails the operation.

- ``optimize``: compaction, or Z-order by ``spec.z_order`` where the spec has one. Its commits are
  ``dataChange=false``, so the Delta streams that read the tables ignore them. ``charging_sessions``
  is only compacted before today (``start_date < current_date()``): today's sessions are the ones
  the MERGE keeps rewriting, and an OPTIMIZE that loses a conflict to it is skipped, not retried
  in a loop (the MERGE itself retries three times).
- ``vacuum``: deletes the files no version within ``retain_hours`` (7 days by default) needs. Delta
  refuses less than the table's retention (7 days) unless its check is turned off, which only the
  tests do, on their own session: time travel and a lagging stream need those files.
- ``retention``: ``DELETE`` of the ``ingest_date`` partitions of ``bronze_events`` and
  ``silver_quarantine`` older than ``bronze_retention_days``/``quarantine_retention_days``. A
  predicate on the partition column alone removes whole files (a metadata delete: no rewrite, no
  deletion vector), which the Silver stream skips (``ignoreDeletes``).
- ``backfill``: recovers the events Silver dropped as late. It reads the Bronze rows ingested in
  the last ``hours`` (static read) but not in the last :data:`BACKFILL_SETTLE` (the Silver stream
  may not have processed those yet: inserting them here too would duplicate them), decodes them
  with the contract (:func:`~streamhouse.streaming.silver.decode.decode_arrow_batches`), and
  appends to each typed Silver table the valid events whose ``event_id`` it lacks, and to the
  quarantine the rejected records whose Kafka coordinates it lacks. The appends carry
  ``txnAppId=backfill`` and ``txnVersion`` = epoch milliseconds, strictly increasing between
  calls. It never publishes to Kafka (a backfilled reject reaches the quarantine only, not the
  dead-letter topic), never writes an aggregate table and never touches a checkpoint: the
  aggregation streams read the new Silver rows as late input like any other.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Any, TypeVar

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streamhouse.clock import Clock, SystemClock
from streamhouse.contracts.enums import EventType
from streamhouse.lakehouse.specs import (
    BRONZE_EVENTS,
    CHARGING_SESSIONS,
    KNOWN_TABLES,
    SILVER_BY_TYPE,
    SILVER_QUARANTINE,
    TableSpec,
)
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.logging import get_logger
from streamhouse.streaming.aggregations.sessions import CONFLICTS as CONFLICTS
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.silver.decode import decode_arrow_batches, decoded_schema
from streamhouse.streaming.silver.tables import quarantine_rows, typed_payload

#: The FAIR scheduler pool of every maintenance job (Spark creates it on first use).
MAINTENANCE_POOL = "maintenance"
#: The ``txnAppId`` of the backfill's appends; no query uses it (theirs: ``<name>@<path>``).
BACKFILL_APP_ID = "backfill"
#: What ``vacuum`` keeps by default: Delta's own minimum, the table's 7-day retention.
DEFAULT_RETAIN_HOURS = 168
#: Bronze rows younger than this are left to the Silver stream, which may not have read them yet.
BACKFILL_SETTLE = timedelta(minutes=5)
#: The ``OPTIMIZE`` restriction of a table that a query keeps rewriting.
OPTIMIZE_WHERE: Mapping[str, str] = MappingProxyType(
    {CHARGING_SESSIONS.name: "start_date < current_date()"}
)
#: Seconds before the one retry of a table whose commit lost a conflict.
_CONFLICT_WAIT_S = 1.0
_POOL_PROPERTY = "spark.scheduler.pool"
_COORDINATES = ["topic", "partition", "offset"]
#: Longest piece of an exception message that is recorded.
_MAX_ERROR_CHARS = 500

_log = get_logger(__name__)

TableResult = dict[str, Any]
_T = TypeVar("_T")


class MaintenanceBusyError(RuntimeError):
    """Another maintenance operation is running; ``running`` names it."""

    def __init__(self, running: str) -> None:
        super().__init__(f"{running} is running")
        self.running = running


@dataclass(frozen=True)
class BackfillResult:
    """Rows read from Bronze, inserted per event type, quarantined, and the duration."""

    scanned: int
    inserted_by_type: dict[str, int]
    quarantined: int
    duration_ms: int


def short_error(error: BaseException) -> str:
    """``<class>: <first line of the message>``, bounded: JVM errors carry whole stack traces."""
    lines = str(error).strip().splitlines()
    first = lines[0] if lines else ""
    return f"{type(error).__name__}: {first}"[:_MAX_ERROR_CHARS]


def _jsonable(result: object) -> object:
    return asdict(result) if isinstance(result, BackfillResult) else result


class MaintenanceOps:
    """The maintenance operations of the lakehouse on the driver's session, one at a time.

    ``specs`` are the tables ``optimize`` and ``vacuum`` work on when given none. ``delta_table``
    stands in for :class:`delta.tables.DeltaTable` in tests.
    """

    def __init__(
        self,
        spark: SparkSession,
        ctx: StreamingContext,
        *,
        specs: Sequence[TableSpec] = KNOWN_TABLES,
        clock: Clock = SystemClock(),  # noqa: B008 - stateless
        settle: timedelta = BACKFILL_SETTLE,
        delta_table: Any = DeltaTable,
    ) -> None:
        self.spark = spark
        self.ctx = ctx
        self.specs = tuple(specs)
        self._clock = clock
        self._settle = settle
        self._delta = delta_table
        self._lock = threading.Lock()
        self._running: str | None = None
        self._last: dict[str, Any] | None = None
        self._last_version = 0

    @property
    def running(self) -> str | None:
        """The operation running now, if any."""
        return self._running

    @property
    def last(self) -> dict[str, Any] | None:
        """A JSON-ready copy of the last finished operation.

        ``op``, ``started_at``, ``duration_ms`` and either ``result`` or ``error``.
        """
        last = self._last
        return None if last is None else dict(last)

    # --- operations ------------------------------------------------------------------------

    def optimize(self, specs: Sequence[TableSpec] | None = None) -> dict[str, TableResult]:
        """Compact (or Z-order) each table; per table ``files_added``/``files_removed``."""
        targets = self.specs if specs is None else tuple(specs)
        return self._run("optimize", lambda: self._each(targets, self._optimize))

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
        """Delete the expired ``ingest_date`` partitions of Bronze and the quarantine."""
        days = {
            BRONZE_EVENTS.name: self.ctx.settings.bronze_retention_days,
            SILVER_QUARANTINE.name: self.ctx.settings.quarantine_retention_days,
        }

        def delete(spec: TableSpec, uri: str) -> TableResult:
            # Both values come from the settings (a URI and an int), never from a request.
            statement = (
                f"DELETE FROM delta.`{uri}` "  # noqa: S608
                f"WHERE ingest_date < date_sub(current_date(), {int(days[spec.name])})"
            )
            return {"rows_deleted": int(self.spark.sql(statement).first()[0])}  # type: ignore[index]

        targets = (BRONZE_EVENTS, SILVER_QUARANTINE)
        return self._run("retention", lambda: self._each(targets, delete))

    def backfill(self, hours: int) -> BackfillResult:
        """Insert into Silver the events of the last ``hours`` of Bronze that it lacks."""
        if hours < 1:
            raise ValueError(f"hours must be at least 1, not {hours}")
        return self._run("backfill", lambda: self._backfill(hours))

    # --- plumbing --------------------------------------------------------------------------

    def _run(self, op: str, work: Callable[[], _T]) -> _T:
        """Run ``work`` as the operation ``op`` under the lock, in the maintenance pool."""
        if not self._lock.acquire(blocking=False):
            raise MaintenanceBusyError(self._running or "another operation")
        self._running = op
        context = self.spark.sparkContext
        started_at = self._clock.now()
        start = time.monotonic()
        record: dict[str, Any] = {"op": op, "started_at": started_at.isoformat()}
        context.setLocalProperty(_POOL_PROPERTY, MAINTENANCE_POOL)
        _log.info("maintenance_started", op=op)
        try:
            result = work()
        except Exception as error:
            record |= {"duration_ms": _ms_since(start), "error": short_error(error)}
            _log.error("maintenance_failed", **record)
            raise
        else:
            record |= {"duration_ms": _ms_since(start), "result": _jsonable(result)}
            _log.info("maintenance_finished", op=op, duration_ms=record["duration_ms"])
            return result
        finally:
            self._last = record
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
        builder = self._delta.forPath(self.spark, uri).optimize()
        if spec.name in OPTIMIZE_WHERE:
            builder = builder.where(OPTIMIZE_WHERE[spec.name])
        done = (
            builder.executeZOrderBy(*spec.z_order) if spec.z_order else builder.executeCompaction()
        )
        metrics = done.first()["metrics"]
        return {
            "files_added": int(metrics["numFilesAdded"]),
            "files_removed": int(metrics["numFilesRemoved"]),
        }

    def _next_version(self, now: datetime) -> int:
        """Epoch milliseconds of ``now``, but always above the last one handed out."""
        self._last_version = max(int(now.timestamp() * 1000), self._last_version + 1)
        return self._last_version

    def _backfill(self, hours: int) -> BackfillResult:
        start = time.monotonic()
        now = self._clock.now()
        since, until = now - timedelta(hours=hours), now - self._settle
        candidates = (
            self.spark.read.format("delta")
            .load(self.ctx.uri(BRONZE_EVENTS))
            .filter(F.col("ingest_date") >= F.lit(since.date()))  # partition pruning
            .filter((F.col("ingested_at") >= F.lit(since)) & (F.col("ingested_at") < F.lit(until)))
        )
        decoded = candidates.mapInArrow(decode_arrow_batches, decoded_schema()).persist()
        try:
            scanned = decoded.count()
            version = self._next_version(now)
            inserted = self._insert_valid(decoded.filter(F.col("reason").isNull()), version)
            quarantined = self._insert_rejected(
                decoded.filter(F.col("reason").isNotNull()), version
            )
        finally:
            decoded.unpersist()
        return BackfillResult(scanned, inserted, quarantined, _ms_since(start))

    def _insert_valid(self, valid: DataFrame, version: int) -> dict[str, int]:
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
            inserted[name] = self._append(missing.select(*rows.columns), spec, version)
        return inserted

    def _insert_rejected(self, rejected: DataFrame, version: int) -> int:
        """Append the rejected records the quarantine lacks, by Kafka coordinates."""
        unique = rejected.dropDuplicates(_COORDINATES)
        if unique.isEmpty():
            return 0
        rows = quarantine_rows(unique)
        earliest = rows.agg(F.min("ingest_date")).first()[0]  # type: ignore[index]
        existing = self._read(SILVER_QUARANTINE).filter(F.col("ingest_date") >= F.lit(earliest))
        missing = rows.join(existing.select(*_COORDINATES), _COORDINATES, "left_anti")
        return self._append(missing.select(*rows.columns), SILVER_QUARANTINE, version)

    def _read(self, spec: TableSpec) -> DataFrame:
        uri = self.ctx.uri(spec)
        ensure_table(self.spark, uri, spec)  # with its properties, never by the append
        return self.spark.read.format("delta").load(uri)

    def _append(self, rows: DataFrame, spec: TableSpec, version: int) -> int:
        """Append ``rows`` tagged with the backfill's txn; nothing (no commit) if there are none."""
        rows = rows.persist()
        try:
            count = rows.count()
            if count:
                (
                    rows.write.format("delta")
                    .mode("append")
                    .option("txnAppId", BACKFILL_APP_ID)
                    .option("txnVersion", version)
                    .save(self.ctx.uri(spec))
                )
                _log.info("backfill_appended", table=spec.name, rows=count)
            return count
        finally:
            rows.unpersist()


def _ms_since(start: float) -> int:
    return int((time.monotonic() - start) * 1000)
