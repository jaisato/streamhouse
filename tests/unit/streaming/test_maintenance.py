"""Maintenance and backfill of the lakehouse, on local Delta tables in ``tmp_path``.

``retention``, ``backfill``, ``optimize`` and ``vacuum`` run on the shared Spark session against
real tables; the conflict retries and the lock use a fake ``DeltaTable`` or a blocking operation.
"""

from __future__ import annotations

import json
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pytest
from delta.exceptions import ConcurrentAppendException, ConcurrentDeleteReadException
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from streamhouse.config import StreamingSettings
from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import Event
from streamhouse.contracts.serde import encode_event
from streamhouse.lakehouse.specs import (
    AGGREGATE_TABLES,
    BRONZE_DDL,
    BRONZE_EVENTS,
    CHARGING_SESSIONS,
    KNOWN_TABLES,
    SILVER_BY_TYPE,
    SILVER_HEARTBEATS,
    SILVER_METER_VALUES,
    SILVER_QUARANTINE,
    SILVER_SESSION_STARTED,
    SILVER_TABLES,
    TableSpec,
)
from streamhouse.lakehouse.tables import assert_compatible, ensure_table
from streamhouse.streaming import maintenance
from streamhouse.streaming.aggregations.sessions import CONFLICTS
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.maintenance import (
    BACKFILL_APP_ID,
    BACKFILL_SETTLE,
    MAINTENANCE_POOL,
    BackfillResult,
    MaintenanceBusyError,
    MaintenanceOps,
)
from streamhouse.streaming.silver.decode import decode_arrow_batches, decoded_schema
from streamhouse.streaming.silver.tables import typed_payload
from tests.unit.contracts.factories import ALL_EVENTS, EVENT_TIME

NOW = datetime.now(UTC).replace(microsecond=0)
TODAY = NOW.date()
BY_TYPE: dict[EventType, Event] = {event.event_type: event for event in ALL_EVENTS}


@dataclass(frozen=True)
class FakeContext:
    """What the maintenance operations use of a context, on local paths."""

    root: Path
    settings: StreamingSettings

    def uri(self, spec: TableSpec) -> str:
        return str(self.root / spec.name)

    def checkpoint(self, name: str) -> str:
        return str(self.root / "_checkpoints" / name)


class FakeClock:
    """A clock that stands still at ``now`` and records what it was asked to sleep."""

    def __init__(self, now: datetime = NOW) -> None:
        self.current = now
        self.slept: list[float] = []

    def now(self) -> datetime:
        return self.current

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)


def as_context(ctx: FakeContext) -> StreamingContext:
    return cast(StreamingContext, ctx)


@pytest.fixture
def ctx(tmp_path: Path, streaming_settings: StreamingSettings) -> FakeContext:
    return FakeContext(tmp_path, streaming_settings)


def ops_for(
    spark: SparkSession, ctx: FakeContext, clock: FakeClock | None = None, **kwargs: Any
) -> MaintenanceOps:
    return MaintenanceOps(spark, as_context(ctx), clock=clock or FakeClock(), **kwargs)


def version(spark: SparkSession, uri: str) -> int:
    return cast(int, DeltaTable.forPath(spark, uri).history(1).first()["version"])


def last_commit(spark: SparkSession, uri: str) -> dict[str, Any]:
    return cast(dict[str, Any], DeltaTable.forPath(spark, uri).history(1).first().asDict())


def txn_of_last_commit(uri: str) -> dict[str, Any] | None:
    """The ``txn`` action (``appId``, ``version``) of the newest commit file, if it has one."""
    log = sorted((Path(uri) / "_delta_log").glob("*.json"))[-1]
    for line in log.read_text().splitlines():
        action = json.loads(line)
        if "txn" in action:
            return cast(dict[str, Any], action["txn"])
    return None


def txn(action: dict[str, Any] | None) -> tuple[str, int] | None:
    return None if action is None else (action["appId"], action["version"])


def data_files(uri: str) -> set[str]:
    return {str(p.relative_to(uri)) for p in Path(uri).rglob("*.parquet")}


def active_files(spark: SparkSession, uri: str) -> int:
    return cast(int, spark.sql(f"DESCRIBE DETAIL delta.`{uri}`").first()["numFiles"])


# --- Bronze rows -----------------------------------------------------------------------------

_offsets = iter(range(1_000_000))


def bronze_row(
    value: bytes, ingested_at: datetime, *, topic: str = "ev.telemetry"
) -> tuple[Any, ...]:
    return (
        topic,
        0,
        next(_offsets),
        ingested_at,
        0,
        "key",
        value,
        [("producer_id", "test")],
        ingested_at,
        ingested_at.date(),
    )


def bronze_frame(spark: SparkSession, rows: list[tuple[Any, ...]]) -> DataFrame:
    return spark.createDataFrame(rows, cast(StructType, StructType.fromDDL(BRONZE_DDL)))


def append(spark: SparkSession, ctx: FakeContext, spec: TableSpec, rows: DataFrame) -> None:
    rows.write.format("delta").mode("append").save(ctx.uri(spec))


def event(event_type: EventType) -> Event:
    return BY_TYPE[event_type].model_copy(update={"event_id": uuid.uuid4()})


# --- retention -------------------------------------------------------------------------------


def quarantine_frame(spark: SparkSession, days_ago: list[int]) -> DataFrame:
    rows = []
    for days in days_ago:
        when = NOW - timedelta(days=days)
        coordinates = ("ev.telemetry", 0, next(_offsets), when)
        rows.append((*coordinates, "k", b"x", None, "invalid_json", "d", when, when, when.date()))
    schema = cast(StructType, StructType.fromDDL(SILVER_QUARANTINE.schema_ddl))
    return spark.createDataFrame(rows, schema)


def test_retention_deletes_only_the_old_partitions_as_metadata_deletes(
    spark: SparkSession, ctx: FakeContext
) -> None:
    bronze, quarantine = ctx.uri(BRONZE_EVENTS), ctx.uri(SILVER_QUARANTINE)
    ensure_table(spark, bronze, BRONZE_EVENTS)
    ensure_table(spark, quarantine, SILVER_QUARANTINE)
    # 30 days for Bronze, 90 for the quarantine (the defaults): day 30 and 90 stay.
    rows = [bronze_row(b"x", NOW - timedelta(days=d)) for d in (0, 30, 31, 31, 45)]
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, rows))
    append(spark, ctx, SILVER_QUARANTINE, quarantine_frame(spark, [0, 90, 91, 120]))
    ops = ops_for(spark, ctx, specs=(BRONZE_EVENTS, SILVER_QUARANTINE))

    result = ops.retention()

    assert result == {
        "bronze_events": {"rows_deleted": 3},
        "silver_quarantine": {"rows_deleted": 2},
    }
    kept = spark.read.format("delta").load(bronze).select("ingest_date").collect()
    assert sorted(r.ingest_date for r in kept) == [TODAY - timedelta(days=30), TODAY]
    left = spark.read.format("delta").load(quarantine).select("ingest_date").collect()
    assert sorted(r.ingest_date for r in left) == [TODAY - timedelta(days=90), TODAY]
    for uri in (bronze, quarantine):
        commit = last_commit(spark, uri)
        assert commit["operation"] == "DELETE"
        # whole files removed: nothing rewritten, no deletion vector, the protocol stays (1, 2)
        assert commit["operationMetrics"]["numCopiedRows"] == "0"
        assert commit["operationMetrics"]["numAddedFiles"] == "0"
        assert commit["operationMetrics"]["numDeletionVectorsAdded"] == "0"
        protocol = assert_compatible(spark, uri)
        assert (protocol.min_reader, protocol.min_writer) == (1, 2)
    assert ops.last is not None
    assert ops.last["op"] == "retention"
    assert ops.last["result"] == result

    versions = {uri: version(spark, uri) for uri in (bronze, quarantine)}
    assert ops.retention() == {
        "bronze_events": {"rows_deleted": 0},
        "silver_quarantine": {"rows_deleted": 0},
    }
    assert {uri: version(spark, uri) for uri in (bronze, quarantine)} == versions


def test_retention_follows_the_configured_days_and_skips_a_missing_table(
    spark: SparkSession, ctx: FakeContext
) -> None:
    settings = ctx.settings.model_copy(update={"bronze_retention_days": 2})
    ctx = FakeContext(ctx.root, settings)
    ensure_table(spark, ctx.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    rows = [bronze_row(b"x", NOW - timedelta(days=d)) for d in (2, 3)]
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, rows))

    result = ops_for(spark, ctx).retention()

    assert result == {
        "bronze_events": {"rows_deleted": 1},
        "silver_quarantine": {"skipped": "missing"},
    }


# --- backfill --------------------------------------------------------------------------------


@dataclass
class Backfilled:
    ctx: FakeContext
    first: BackfillResult
    second: BackfillResult
    third: BackfillResult
    heartbeat_txn: dict[str, Any] | None
    quarantine_txn: dict[str, Any] | None
    third_txn: dict[str, Any] | None
    versions_before: dict[str, int]
    versions_after: dict[str, int]
    silver_versions_after_first: dict[str, int]
    silver_versions_after_second: dict[str, int]
    heartbeat_ids: list[str]
    quarantined_offsets: list[int]
    late: Event
    present: Event
    clock: FakeClock


@pytest.fixture(scope="module")
def backfilled(
    spark: SparkSession,
    tmp_path_factory: pytest.TempPathFactory,
    streaming_settings: StreamingSettings,
) -> Backfilled:
    ctx = FakeContext(tmp_path_factory.mktemp("backfill"), streaming_settings)
    for spec in KNOWN_TABLES:
        ensure_table(spark, ctx.uri(spec), spec)
    late, present = event(EventType.Heartbeat), event(EventType.MeterValues)
    too_old, too_new = event(EventType.Heartbeat), event(EventType.Heartbeat)
    hour_ago = NOW - timedelta(hours=1)
    invalid = bronze_row(b'{"event_id": "truncated', hour_ago)
    rows = [
        bronze_row(encode_event(late), hour_ago),
        bronze_row(encode_event(late), hour_ago + timedelta(seconds=1)),  # a producer retry
        bronze_row(encode_event(present), hour_ago),
        invalid,
        bronze_row(encode_event(too_old), NOW - timedelta(hours=25)),  # outside the 24 hours
        bronze_row(encode_event(too_new), NOW - BACKFILL_SETTLE / 2),  # Silver may still get it
    ]
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, rows))
    # Silver already has ``present``: the stream wrote it in time.
    decoded = bronze_frame(spark, [bronze_row(encode_event(present), hour_ago)]).mapInArrow(
        decode_arrow_batches, decoded_schema()
    )
    append(spark, ctx, SILVER_METER_VALUES, typed_payload(decoded, EventType.MeterValues))
    watched = [*SILVER_TABLES, SILVER_QUARANTINE, *AGGREGATE_TABLES]
    before = {s.name: version(spark, ctx.uri(s)) for s in AGGREGATE_TABLES}
    clock = FakeClock()
    ops = ops_for(spark, ctx, clock)

    first = ops.backfill(24)
    heartbeat_txn = txn_of_last_commit(ctx.uri(SILVER_HEARTBEATS))
    quarantine_txn = txn_of_last_commit(ctx.uri(SILVER_QUARANTINE))
    after_first = {s.name: version(spark, ctx.uri(s)) for s in watched}
    second = ops.backfill(24)
    after_second = {s.name: version(spark, ctx.uri(s)) for s in watched}
    # Another late event, backfilled with the clock standing still: the version still grows.
    another = event(EventType.Heartbeat)
    more = [bronze_row(encode_event(another), hour_ago)]
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, more))
    third = ops.backfill(24)
    third_txn = txn_of_last_commit(ctx.uri(SILVER_HEARTBEATS))
    after = {s.name: version(spark, ctx.uri(s)) for s in AGGREGATE_TABLES}
    heartbeats = spark.read.format("delta").load(ctx.uri(SILVER_HEARTBEATS)).collect()
    quarantined = spark.read.format("delta").load(ctx.uri(SILVER_QUARANTINE)).collect()
    return Backfilled(
        ctx,
        first,
        second,
        third,
        heartbeat_txn,
        quarantine_txn,
        third_txn,
        before,
        after,
        after_first,
        after_second,
        sorted(r.event_id for r in heartbeats),
        [r.offset for r in quarantined],
        late,
        present,
        clock,
    )


def test_backfill_inserts_what_silver_lacks_once_and_quarantines_the_invalid_once(
    backfilled: Backfilled,
) -> None:
    first = backfilled.first
    # The two copies of ``late``, ``present`` and the invalid record: not the too old or too new.
    assert first.scanned == 4
    assert first.inserted_by_type == {"Heartbeat": 1, "MeterValues": 0}
    assert first.quarantined == 1
    assert first.duration_ms >= 0
    assert str(backfilled.late.event_id) in backfilled.heartbeat_ids
    assert len(backfilled.quarantined_offsets) == 1


def test_a_second_backfill_inserts_nothing_and_commits_nothing(backfilled: Backfilled) -> None:
    second = backfilled.second
    assert second.scanned == 4
    assert second.inserted_by_type == {"Heartbeat": 0, "MeterValues": 0}
    assert second.quarantined == 0
    assert backfilled.silver_versions_after_second == backfilled.silver_versions_after_first


def test_backfill_tags_its_appends_with_its_own_app_id_and_a_growing_version(
    backfilled: Backfilled,
) -> None:
    epoch_ms = int(backfilled.clock.current.timestamp() * 1000)
    assert txn(backfilled.heartbeat_txn) == (BACKFILL_APP_ID, epoch_ms)
    assert txn(backfilled.quarantine_txn) == (BACKFILL_APP_ID, epoch_ms)
    # The clock did not move, but the version must: Delta would skip a repeated one. Each call
    # takes the next one, the second (which wrote nothing) too.
    assert txn(backfilled.third_txn) == (BACKFILL_APP_ID, epoch_ms + 2)
    assert backfilled.third.scanned == 5
    assert backfilled.third.inserted_by_type == {"Heartbeat": 1, "MeterValues": 0}
    assert len(backfilled.heartbeat_ids) == 2


def test_backfill_writes_no_aggregate_and_no_checkpoint(backfilled: Backfilled) -> None:
    assert backfilled.versions_after == backfilled.versions_before
    assert not (backfilled.ctx.root / "_checkpoints").exists()


def test_backfill_needs_a_positive_number_of_hours(spark: SparkSession, ctx: FakeContext) -> None:
    with pytest.raises(ValueError, match="hours"):
        ops_for(spark, ctx).backfill(0)


# --- optimize and vacuum ---------------------------------------------------------------------


def typed_rows(spark: SparkSession, event_type: EventType) -> DataFrame:
    """One event of ``event_type`` as its Silver table stores it (``EVENT_TIME``'s date).

    Decoded once and then held as local rows, so that each small append needs no Python worker.
    """
    rows = [bronze_row(encode_event(event(event_type)), NOW - timedelta(hours=1))]
    typed = typed_payload(
        bronze_frame(spark, rows).mapInArrow(decode_arrow_batches, decoded_schema()), event_type
    )
    return spark.createDataFrame(typed.collect(), typed.schema)


def small_appends(
    spark: SparkSession, ctx: FakeContext, spec: TableSpec, frame: Callable[[], DataFrame], n: int
) -> None:
    ensure_table(spark, ctx.uri(spec), spec)
    for _ in range(n):
        append(spark, ctx, spec, frame().coalesce(1))


def session_rows(spark: SparkSession, start_date: date) -> DataFrame:
    schema = cast(StructType, StructType.fromDDL(CHARGING_SESSIONS.schema_ddl))
    values = {"session_id": str(uuid.uuid4()), "driver_pseudo_id": "d", "start_date": start_date}
    return spark.createDataFrame([tuple(values.get(n) for n in schema.fieldNames())], schema)


def files_in_partition(uri: str, partition: str) -> int:
    return len(list((Path(uri) / partition).glob("*.parquet")))


def test_optimize_compacts_small_files_zorders_where_set_and_spares_the_live_sessions(
    spark: SparkSession, ctx: FakeContext
) -> None:
    heartbeat = typed_rows(spark, EventType.Heartbeat)
    started = typed_rows(spark, EventType.SessionStarted)
    small_appends(spark, ctx, SILVER_HEARTBEATS, lambda: heartbeat, 4)
    small_appends(spark, ctx, SILVER_SESSION_STARTED, lambda: started, 3)
    yesterday = TODAY - timedelta(days=1)
    old, live = session_rows(spark, yesterday), session_rows(spark, TODAY)
    small_appends(spark, ctx, CHARGING_SESSIONS, lambda: old, 3)
    small_appends(spark, ctx, CHARGING_SESSIONS, lambda: live, 3)
    sessions = ctx.uri(CHARGING_SESSIONS)
    today_files = files_in_partition(sessions, f"start_date={TODAY}")
    specs = (SILVER_HEARTBEATS, SILVER_SESSION_STARTED, CHARGING_SESSIONS, SILVER_QUARANTINE)
    ops = ops_for(spark, ctx)

    result = ops.optimize(specs)

    assert result == {
        "silver_heartbeats": {"files_added": 1, "files_removed": 4},
        "silver_session_started": {"files_added": 1, "files_removed": 3},
        # only yesterday's partition: today's is the one the MERGE keeps rewriting
        "charging_sessions": {"files_added": 1, "files_removed": 3},
        "silver_quarantine": {"skipped": "missing"},
    }
    assert active_files(spark, ctx.uri(SILVER_HEARTBEATS)) == 1
    zordered = last_commit(spark, ctx.uri(SILVER_SESSION_STARTED))
    assert zordered["operation"] == "OPTIMIZE"
    assert zordered["operationParameters"]["zOrderBy"] == '["driver_pseudo_id"]'
    heartbeats = last_commit(spark, ctx.uri(SILVER_HEARTBEATS))
    assert heartbeats["operationParameters"]["zOrderBy"] == "[]"
    merged = last_commit(spark, sessions)
    assert merged["operationParameters"]["zOrderBy"] == '["driver_pseudo_id"]'
    assert "start_date" in merged["operationParameters"]["predicate"]
    assert active_files(spark, sessions) == 1 + today_files
    for spec in specs[:3]:
        assert_compatible(spark, ctx.uri(spec))

    # The files OPTIMIZE replaced are still on disk until VACUUM; Delta's check forbids 0 hours,
    # so this test (and only this test) turns it off on its own session.
    uri = ctx.uri(SILVER_HEARTBEATS)
    orphan = Path(uri) / f"event_date={EVENT_TIME.date()}" / "part-orphan.snappy.parquet"
    orphan.write_bytes(b"not referenced by the log")
    assert len(data_files(uri)) == 4 + 1 + 1
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        vacuumed = ops.vacuum((SILVER_HEARTBEATS, SILVER_QUARANTINE), retain_hours=0)
    finally:
        spark.conf.unset("spark.databricks.delta.retentionDurationCheck.enabled")

    assert vacuumed == {
        "silver_heartbeats": {"vacuumed": True},
        "silver_quarantine": {"skipped": "missing"},
    }
    assert len(data_files(uri)) == 1
    assert spark.read.format("delta").load(uri).count() == 4
    assert_compatible(spark, uri)


def test_vacuum_keeps_seven_days_by_default_and_never_disables_the_check(
    spark: SparkSession, ctx: FakeContext
) -> None:
    calls: list[float] = []

    class Table:
        def vacuum(self, hours: float) -> None:
            calls.append(hours)

    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(Table()))

    assert ops.vacuum((SILVER_HEARTBEATS,)) == {"silver_heartbeats": {"vacuumed": True}}
    assert calls == [168]
    # Only a test may switch Delta's retention check off, on its own session.
    assert "retentionDurationCheck" not in Path(maintenance.__file__).read_text()


# --- conflicts, pool and lock ----------------------------------------------------------------


class FakeDeltaTable:
    """Stands in for ``delta.tables.DeltaTable``: every path is a table, ``table`` serves it."""

    def __init__(self, table: Any, *, exists: bool = True) -> None:
        self.table = table
        self.exists = exists
        self.paths: list[str] = []

    def isDeltaTable(self, _spark: Any, _uri: str) -> bool:
        return self.exists

    def forPath(self, _spark: Any, uri: str) -> Any:
        self.paths.append(uri)
        return self.table


class Metrics:
    """The DataFrame OPTIMIZE returns, reduced to ``first()``."""

    def first(self) -> dict[str, Any]:
        return {"metrics": {"numFilesAdded": 1, "numFilesRemoved": 2}}


class ConflictingOptimize:
    """An OPTIMIZE builder that raises the next of ``errors`` and then succeeds."""

    def __init__(self, errors: list[Exception], spark: SparkSession | None = None) -> None:
        self.errors = errors
        self.spark = spark
        self.attempts = 0
        self.pools: list[str | None] = []

    def optimize(self) -> ConflictingOptimize:
        return self

    def where(self, _condition: str) -> ConflictingOptimize:
        return self

    def executeCompaction(self) -> Metrics:
        self.attempts += 1
        if self.spark is not None:
            self.pools.append(self.spark.sparkContext.getLocalProperty("spark.scheduler.pool"))
        if self.errors:
            raise self.errors.pop(0)
        return Metrics()

    def executeZOrderBy(self, *_columns: str) -> Metrics:
        return self.executeCompaction()


def conflict(kind: type[Exception] = ConcurrentAppendException) -> Exception:
    return kind(message="a concurrent MERGE rewrote a file this OPTIMIZE read")


def test_a_conflict_is_retried_once_and_a_second_one_skips_only_that_table(
    spark: SparkSession, ctx: FakeContext
) -> None:
    table = ConflictingOptimize([conflict(), conflict(ConcurrentDeleteReadException), conflict()])
    clock = FakeClock()
    ops = ops_for(spark, ctx, clock, delta_table=FakeDeltaTable(table))

    result = ops.optimize((CHARGING_SESSIONS, SILVER_HEARTBEATS))

    # charging_sessions: two conflicts, skipped; silver_heartbeats: one conflict, then done
    assert result == {
        "charging_sessions": {"skipped": "ConcurrentDeleteReadException"},
        "silver_heartbeats": {"files_added": 1, "files_removed": 2},
    }
    assert table.attempts == 4
    assert clock.slept == [1.0, 1.0]


def test_an_error_that_is_not_a_conflict_fails_the_operation_and_is_recorded(
    spark: SparkSession, ctx: FakeContext
) -> None:
    table = ConflictingOptimize([RuntimeError("the object store is gone\n\tat org.apache")])
    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(table))

    with pytest.raises(RuntimeError, match="object store"):
        ops.optimize((SILVER_HEARTBEATS,))

    assert table.attempts == 1
    assert ops.last is not None
    assert ops.last["op"] == "optimize"
    assert ops.last["error"] == "RuntimeError: the object store is gone"
    assert "result" not in ops.last
    assert ops.running is None


def test_every_operation_runs_in_the_maintenance_pool_of_its_own_thread(
    spark: SparkSession, ctx: FakeContext
) -> None:
    table = ConflictingOptimize([], spark)
    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(table))

    ops.optimize((SILVER_HEARTBEATS,))

    assert table.pools == [MAINTENANCE_POOL]
    assert spark.sparkContext.getLocalProperty("spark.scheduler.pool") is None


def test_the_optimize_targets_default_to_every_known_table(
    spark: SparkSession, ctx: FakeContext
) -> None:
    fake = FakeDeltaTable(ConflictingOptimize([]))

    result = ops_for(spark, ctx, delta_table=fake).optimize()

    assert list(result) == [spec.name for spec in KNOWN_TABLES]
    assert fake.paths == [ctx.uri(spec) for spec in KNOWN_TABLES]


def test_the_conflicts_retried_are_the_merge_ones() -> None:
    assert maintenance.CONFLICTS is CONFLICTS


def test_only_one_operation_runs_at_a_time(spark: SparkSession, ctx: FakeContext) -> None:
    entered, release = threading.Event(), threading.Event()

    class Blocking(ConflictingOptimize):
        def executeCompaction(self) -> Metrics:
            entered.set()
            release.wait(10)
            return Metrics()

    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(Blocking([])))
    worker = threading.Thread(target=ops.optimize, args=((SILVER_HEARTBEATS,),))
    worker.start()
    try:
        assert entered.wait(10)
        assert ops.running == "optimize"
        for attempt in (ops.retention, lambda: ops.backfill(1), lambda: ops.optimize()):
            with pytest.raises(MaintenanceBusyError) as excinfo:
                attempt()
            assert excinfo.value.running == "optimize"
    finally:
        release.set()
        worker.join(10)

    assert ops.running is None
    assert ops.last is not None
    assert ops.last["op"] == "optimize"
    assert ops.last["result"] == {"silver_heartbeats": {"files_added": 1, "files_removed": 2}}
    assert ops.last["started_at"] == NOW.isoformat()
    assert isinstance(ops.last["duration_ms"], int)
    json.dumps(ops.last)  # what /health shows


def test_a_finished_backfill_is_recorded_as_json(spark: SparkSession, ctx: FakeContext) -> None:
    ensure_table(spark, ctx.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    ops = ops_for(spark, ctx)

    result = ops.backfill(1)

    assert result == BackfillResult(0, {}, 0, result.duration_ms)
    assert ops.last is not None
    assert ops.last["result"] == {
        "scanned": 0,
        "inserted_by_type": {},
        "quarantined": 0,
        "duration_ms": result.duration_ms,
    }
    json.dumps(ops.last)


def test_silver_by_type_covers_every_event_type() -> None:
    # The backfill writes each decoded type to its table: a new type needs a table first.
    assert set(SILVER_BY_TYPE) == set(EventType)
