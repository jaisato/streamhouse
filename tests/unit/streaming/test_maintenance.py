"""Maintenance and backfill of the lakehouse, on local Delta tables in ``tmp_path``.

``retention``, ``backfill``, ``optimize``, ``compact`` and ``vacuum`` run on the shared Spark
session against real tables; the conflict retries and the locks use a fake ``DeltaTable`` or a
blocking operation.
"""

from __future__ import annotations

import json
import threading
import uuid
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import partial
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast
from unittest.mock import MagicMock
from urllib.parse import urlparse

import pyarrow as pa
import pytest
from delta.exceptions import ConcurrentAppendException, ConcurrentDeleteReadException
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame, DataFrameWriter, SparkSession
from pyspark.sql.types import DateType, StructType

from streamhouse.config import StreamingSettings
from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import Event
from streamhouse.contracts.serde import encode_event
from streamhouse.error_text import MAX_OPERATOR_ERROR_TEXT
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
from streamhouse.streaming.aggregations.sessions import CONFLICTS, SESSIONS_MERGE_LOCK
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.maintenance import (
    BACKFILL_APP_ID,
    MAINTENANCE_POOL,
    MAX_FILE_SIZE_CONF,
    MIN_FILE_SIZE_CONF,
    BackfillPositionError,
    BackfillResult,
    HadoopFiles,
    MaintenanceBusyError,
    MaintenanceOps,
    SilverPosition,
    nightly_zorder_scope,
    older_partitions,
    read_silver_position,
)
from streamhouse.streaming.silver.decode import decode_arrow_batches, decoded_schema
from streamhouse.streaming.silver.tables import typed_payload
from tests.unit.contracts.factories import ALL_EVENTS, EVENT_TIME

#: Where the ops' FakeClock stands: "today" for the retention and the OPTIMIZE restriction is its
#: date, not Spark's current_date(), so a run that crosses midnight changes nothing.
NOW = datetime.now(UTC).replace(microsecond=0)
TODAY = NOW.date()
BY_TYPE: dict[EventType, Event] = {event.event_type: event for event in ALL_EVENTS}
#: Spark's rows per batch of a cached DataFrame, which the backfill lowers while it runs.
CACHE_BATCH_SIZE_CONF = "spark.sql.inMemoryColumnarStorage.batchSize"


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
    """A wall clock that stands still at ``now`` and a monotonic one that only its sleeps move.

    It records what it was asked to sleep; a test may also move ``elapsed`` by hand.
    """

    def __init__(self, now: datetime = NOW) -> None:
        self.current = now
        self.elapsed = 0.0
        self.slept: list[float] = []

    def now(self) -> datetime:
        return self.current

    def monotonic(self) -> float:
        return self.elapsed

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.elapsed += seconds


def as_context(ctx: FakeContext) -> StreamingContext:
    return cast(StreamingContext, ctx)


@pytest.fixture
def ctx(tmp_path: Path, streaming_settings: StreamingSettings) -> FakeContext:
    return FakeContext(tmp_path, streaming_settings)


def ops_for(
    spark: SparkSession, ctx: FakeContext, clock: FakeClock | None = None, **kwargs: Any
) -> MaintenanceOps:
    clock = clock or FakeClock()
    kwargs.setdefault("monotonic", clock.monotonic)
    return MaintenanceOps(spark, as_context(ctx), clock=clock, **kwargs)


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


def event(event_type: EventType, *, event_time: datetime | None = None) -> Event:
    updates: dict[str, Any] = {"event_id": uuid.uuid4()}
    if event_time is not None:
        updates |= {"event_time": event_time, "produced_at": event_time}
    return BY_TYPE[event_type].model_copy(update=updates)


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
        "bronze_events": {"rows_deleted": 3, "duration_ms": 0},
        "silver_quarantine": {"rows_deleted": 2, "duration_ms": 0},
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
        "bronze_events": {"rows_deleted": 0, "duration_ms": 0},
        "silver_quarantine": {"rows_deleted": 0, "duration_ms": 0},
    }
    assert {uri: version(spark, uri) for uri in (bronze, quarantine)} == versions


def test_retention_follows_the_configured_days_and_skips_a_missing_table(
    spark: SparkSession, ctx: FakeContext
) -> None:
    settings = ctx.settings.model_copy(update={"bronze_retention_days": 2})
    ctx = FakeContext(ctx.root, settings)
    ensure_table(spark, ctx.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    # "Today" is the clock's date, not Spark's current_date(): a run that crosses midnight (or this
    # clock, ten days back) still deletes exactly what is older than the days configured.
    clock = FakeClock(NOW - timedelta(days=10))
    rows = [bronze_row(b"x", clock.current - timedelta(days=d)) for d in (2, 3)]
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, rows))

    result = ops_for(spark, ctx, clock).retention()

    assert result == {
        "bronze_events": {"rows_deleted": 1, "duration_ms": 0},
        "silver_quarantine": {"skipped": "missing", "duration_ms": 0},
    }


def _silver_rows_for_days(
    spark: SparkSession, event_type: EventType, day_offsets: tuple[int, ...]
) -> DataFrame:
    rows = []
    for day_offset in day_offsets:
        when = NOW - timedelta(days=day_offset)
        ev = event(event_type, event_time=when)
        if event_type is EventType.SessionEnded:
            ev = ev.model_copy(
                update={
                    "payload": ev.payload.model_copy(
                        update={"started_at": when - timedelta(minutes=10)}
                    )
                }
            )
        rows.append(bronze_row(encode_event(ev), when))
    decoded = bronze_frame(spark, rows).mapInArrow(decode_arrow_batches, decoded_schema())
    return typed_payload(decoded, event_type)


def _silver_row_for_day(spark: SparkSession, event_type: EventType, day_offset: int) -> DataFrame:
    return _silver_rows_for_days(spark, event_type, (day_offset,))


def test_silver_retention_is_off_by_default(spark: SparkSession, ctx: FakeContext) -> None:
    assert ctx.settings.silver_retention_days == 0
    for spec in (BRONZE_EVENTS, SILVER_QUARANTINE, SILVER_METER_VALUES, CHARGING_SESSIONS):
        ensure_table(spark, ctx.uri(spec), spec)
    append(spark, ctx, SILVER_METER_VALUES, _silver_row_for_day(spark, EventType.MeterValues, 120))
    mv_version_before = version(spark, ctx.uri(SILVER_METER_VALUES))

    result = ops_for(spark, ctx).retention()

    assert set(result) == {"bronze_events", "silver_quarantine"}
    assert version(spark, ctx.uri(SILVER_METER_VALUES)) == mv_version_before
    assert spark.read.format("delta").load(ctx.uri(SILVER_METER_VALUES)).count() == 1


def test_silver_retention_deletes_whole_partitions_older_than_its_days(
    spark: SparkSession, ctx: FakeContext
) -> None:
    from streamhouse.lakehouse.specs import CP_METRICS_1M, SITE_POWER_15M

    settings = ctx.settings.model_copy(update={"silver_retention_days": 90})
    ctx90 = FakeContext(ctx.root, settings)
    for spec in KNOWN_TABLES:
        ensure_table(spark, ctx90.uri(spec), spec)

    offsets = (95, 91, 89, 0)
    expected_kept = [TODAY - timedelta(days=89), TODAY]

    for ev_type, spec in SILVER_BY_TYPE.items():
        append(spark, ctx90, spec, _silver_rows_for_days(spark, ev_type, offsets))

    cp_schema = cast(StructType, StructType.fromDDL(CP_METRICS_1M.schema_ddl))
    sp_schema = cast(StructType, StructType.fromDDL(SITE_POWER_15M.schema_ddl))
    sess_schema = cast(StructType, StructType.fromDDL(CHARGING_SESSIONS.schema_ddl))

    cp_rows = [
        (
            "CP-1",
            1,
            NOW - timedelta(days=d),
            NOW - timedelta(days=d) + timedelta(minutes=1),
            6,
            100,
            200,
            100,
            7000.0,
            7200.0,
            50.0,
            TODAY - timedelta(days=d),
        )
        for d in offsets
    ]
    append(spark, ctx90, CP_METRICS_1M, spark.createDataFrame(cp_rows, cp_schema))

    sp_rows = [
        (
            "SITE-1",
            "MAD",
            NOW - timedelta(days=d),
            NOW - timedelta(days=d) + timedelta(minutes=15),
            1,
            7000.0,
            100,
            TODAY - timedelta(days=d),
        )
        for d in offsets
    ]
    append(spark, ctx90, SITE_POWER_15M, spark.createDataFrame(sp_rows, sp_schema))

    sess_rows = [
        (
            f"sess-{d}",
            "CP-1",
            1,
            "MAD",
            "SITE-1",
            "driver-1",
            1,
            "RFID",
            "TARIFF-1",
            None if d is None else NOW - timedelta(days=d),
            None,
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            NOW,
            None if d is None else TODAY - timedelta(days=d),
        )
        for d in (*offsets, None)
    ]
    append(spark, ctx90, CHARGING_SESSIONS, spark.createDataFrame(sess_rows, sess_schema))

    result = ops_for(spark, ctx90).retention()

    for spec in (*SILVER_TABLES, CP_METRICS_1M, SITE_POWER_15M):
        assert result[spec.name] == {"rows_deleted": 2, "duration_ms": 0}, spec.name
        kept = [
            r.event_date
            for r in spark.read.format("delta").load(ctx90.uri(spec)).select("event_date").collect()
        ]
        assert sorted(kept) == expected_kept, spec.name

    assert result[CHARGING_SESSIONS.name] == {"rows_deleted": 2, "duration_ms": 0}
    sess_kept = [
        r.start_date
        for r in spark.read.format("delta")
        .load(ctx90.uri(CHARGING_SESSIONS))
        .select("start_date")
        .collect()
    ]
    assert sess_kept.count(None) == 1
    assert sorted(d for d in sess_kept if d is not None) == expected_kept


def test_silver_retention_takes_the_sessions_merge_lock(
    spark: SparkSession, ctx: FakeContext
) -> None:
    settings = ctx.settings.model_copy(update={"silver_retention_days": 90})
    ctx90 = FakeContext(ctx.root, settings)
    ensure_table(spark, ctx90.uri(CHARGING_SESSIONS), CHARGING_SESSIONS)

    events: list[str] = []

    class RecordingLock:
        def __enter__(self) -> None:
            events.append("enter")

        def __exit__(self, *_: object) -> None:
            events.append("exit")

    ops = ops_for(spark, ctx90, sessions_lock=RecordingLock())
    result = ops.retention()

    assert result[CHARGING_SESSIONS.name] == {"rows_deleted": 0, "duration_ms": 0}
    assert events == ["enter", "exit"]


def test_a_stream_over_silver_survives_the_retention(spark: SparkSession, ctx: FakeContext) -> None:
    from streamhouse.lakehouse.specs import CP_METRICS_1M
    from streamhouse.streaming.aggregations.cp_metrics_1m import start_cp_metrics

    settings = ctx.settings.model_copy(update={"silver_retention_days": 90})
    ctx90 = FakeContext(ctx.root, settings)
    ensure_table(spark, ctx90.uri(SILVER_METER_VALUES), SILVER_METER_VALUES)
    ensure_table(spark, ctx90.uri(CP_METRICS_1M), CP_METRICS_1M)

    append(spark, ctx90, SILVER_METER_VALUES, _silver_row_for_day(spark, EventType.MeterValues, 95))
    append(spark, ctx90, SILVER_METER_VALUES, _silver_row_for_day(spark, EventType.MeterValues, 1))

    query = start_cp_metrics(spark, as_context(ctx90))
    try:
        query.processAllAvailable()
        deleted = ops_for(spark, ctx90).retention()
        assert deleted[SILVER_METER_VALUES.name]["rows_deleted"] == 1

        append(
            spark, ctx90, SILVER_METER_VALUES, _silver_row_for_day(spark, EventType.MeterValues, 0)
        )
        query.processAllAvailable()
        assert query.exception() is None
    finally:
        query.stop()


# --- backfill --------------------------------------------------------------------------------


def write_position(
    ctx: FakeContext,
    batch: int,
    reservoir_version: int,
    *,
    watermark: datetime,
    index: int = -1,
    starting: bool = False,
    committed: bool = True,
) -> Path:
    """Write Silver's ``offsets/<batch>`` (and ``commits/<batch>``) as Spark 4.1.4 does.

    Copied from a real checkpoint of a Delta source with a watermark (see the 8.4 report): a
    ``v1`` line, the metadata JSON, then the Delta source's end offset.
    """
    root = Path(ctx.checkpoint(ctx.settings.silver_checkpoint_name))
    (root / "offsets").mkdir(parents=True, exist_ok=True)
    (root / "commits").mkdir(parents=True, exist_ok=True)
    watermark_ms = int(watermark.timestamp() * 1000)
    metadata = {
        "batchWatermarkMs": watermark_ms,
        "batchTimestampMs": watermark_ms + 3_600_000,
        "conf": {"spark.sql.streaming.multipleWatermarkPolicy": "min"},
    }
    offset = {
        "sourceVersion": 1,
        "reservoirId": "6a7d1f8f-e876-4e72-835d-68e929f866c7",
        "reservoirVersion": reservoir_version,
        "index": index,
        "isStartingVersion": starting,
    }
    lines = ["v1", json.dumps(metadata, separators=(",", ":")), json.dumps(offset)]
    (root / "offsets" / str(batch)).write_text("\n".join(lines))
    (root / "offsets" / f".{batch}.crc").write_bytes(b"crc")  # Hadoop's checksum files
    if committed:
        commit = json.dumps({"nextBatchWatermarkMs": watermark_ms})
        (root / "commits" / str(batch)).write_text(f"v1\n{commit}")
        (root / "commits" / f".{batch}.crc").write_bytes(b"crc")
    return root


@dataclass
class Backfilled:
    ctx: FakeContext
    first: BackfillResult
    second: BackfillResult
    third: BackfillResult
    rolled_back: BackfillResult
    heartbeat_txn: dict[str, Any] | None
    quarantine_txn: dict[str, Any] | None
    third_txn: dict[str, Any] | None
    heartbeat_metadata: str | None
    versions_before: dict[str, int]
    versions_after: dict[str, int]
    silver_versions_after_first: dict[str, int]
    silver_versions_after_second: dict[str, int]
    heartbeat_ids: list[str]
    quarantined_offsets: list[int]
    late: Event
    ahead: Event
    waiting: Event
    rolled: Event
    clock: FakeClock
    checkpoint_files: dict[str, bytes]
    checkpoint_files_after: dict[str, bytes]


def snapshot_files(root: Path) -> dict[str, bytes]:
    return {str(f.relative_to(root)): f.read_bytes() for f in root.rglob("*") if f.is_file()}


@pytest.fixture(scope="module")
def backfilled(
    spark: SparkSession,
    tmp_path_factory: pytest.TempPathFactory,
    streaming_settings: StreamingSettings,
) -> Backfilled:
    ctx = FakeContext(tmp_path_factory.mktemp("backfill"), streaming_settings)
    for spec in KNOWN_TABLES:
        ensure_table(spark, ctx.uri(spec), spec)  # Bronze is at version 0
    watermark = NOW - timedelta(minutes=30)
    late, present = event(EventType.Heartbeat), event(EventType.MeterValues)
    too_old, waiting, rolled = (event(EventType.Heartbeat) for _ in range(3))
    # Silver's watermark has not passed it yet: a later copy could still enter Silver.
    ahead_time = NOW - timedelta(minutes=10)
    ahead = event(EventType.Heartbeat).model_copy(
        update={"event_time": ahead_time, "produced_at": ahead_time + timedelta(seconds=1)}
    )
    hour_ago = NOW - timedelta(hours=1)
    invalid = bronze_row(b'{"event_id": "truncated', hour_ago)
    rows = [
        bronze_row(encode_event(late), hour_ago),
        bronze_row(encode_event(late), hour_ago + timedelta(seconds=1)),  # a producer retry
        bronze_row(encode_event(present), hour_ago),
        invalid,
        bronze_row(encode_event(too_old), NOW - timedelta(hours=26)),  # outside the 24 hours
        bronze_row(encode_event(ahead), hour_ago),
    ]
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, rows))  # version 1
    # Version 2: ingested, but Silver has not consumed it yet.
    append(
        spark,
        ctx,
        BRONZE_EVENTS,
        bronze_frame(spark, [bronze_row(encode_event(waiting), hour_ago)]),
    )
    # Silver already has ``present``: the stream wrote it in time.
    decoded = decoded_frame(spark, [bronze_row(encode_event(present), hour_ago)])
    append(spark, ctx, SILVER_METER_VALUES, typed_payload(decoded, EventType.MeterValues))
    # Silver's batch 0 ended at version 2, index -1: versions 0 and 1 are consumed.
    checkpoint = write_position(ctx, 0, 2, watermark=watermark)
    write_position(ctx, 1, 3, watermark=watermark, committed=False)  # planned, not committed
    watched = [*SILVER_TABLES, SILVER_QUARANTINE, *AGGREGATE_TABLES]
    before = {s.name: version(spark, ctx.uri(s)) for s in AGGREGATE_TABLES}
    clock = FakeClock()
    ops = ops_for(spark, ctx, clock)
    files_before = snapshot_files(checkpoint)

    first = ops.backfill(24)
    files_after = snapshot_files(checkpoint)
    heartbeat_txn = txn_of_last_commit(ctx.uri(SILVER_HEARTBEATS))
    heartbeat_metadata = last_commit(spark, ctx.uri(SILVER_HEARTBEATS))["userMetadata"]
    quarantine_txn = txn_of_last_commit(ctx.uri(SILVER_QUARANTINE))
    after_first = {s.name: version(spark, ctx.uri(s)) for s in watched}
    second = ops.backfill(24)
    after_second = {s.name: version(spark, ctx.uri(s)) for s in watched}
    # Silver commits batch 1 (version 2 consumed); the clock stands still: the version must grow.
    write_position(ctx, 1, 3, watermark=watermark)
    third = ops.backfill(24)
    third_txn = txn_of_last_commit(ctx.uri(SILVER_HEARTBEATS))
    # A driver restarted with its clock an hour back: Delta skips the backfill's appends.
    append(
        spark, ctx, BRONZE_EVENTS, bronze_frame(spark, [bronze_row(encode_event(rolled), hour_ago)])
    )
    write_position(ctx, 2, 4, watermark=watermark)
    # And Silver's stream commits to silver_heartbeats right after the skipped append: the table
    # version moves anyway, which must not pass for the backfill's commit.
    concurrent = typed_rows(spark, EventType.Heartbeat)
    heartbeats_uri = ctx.uri(SILVER_HEARTBEATS)
    original_save = DataFrameWriter.save

    def save_then_commit_concurrently(writer: DataFrameWriter, path: str, **kwargs: Any) -> None:
        original_save(writer, path, **kwargs)
        if path == heartbeats_uri:
            original_save(concurrent.write.format("delta").mode("append"), heartbeats_uri)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(DataFrameWriter, "save", save_then_commit_concurrently)
        rolled_back = ops_for(spark, ctx, FakeClock(NOW - timedelta(hours=1))).backfill(24)
    after = {s.name: version(spark, ctx.uri(s)) for s in AGGREGATE_TABLES}
    heartbeats = spark.read.format("delta").load(ctx.uri(SILVER_HEARTBEATS)).collect()
    quarantined = spark.read.format("delta").load(ctx.uri(SILVER_QUARANTINE)).collect()
    return Backfilled(
        ctx,
        first,
        second,
        third,
        rolled_back,
        heartbeat_txn,
        quarantine_txn,
        third_txn,
        heartbeat_metadata,
        before,
        after,
        after_first,
        after_second,
        sorted(r.event_id for r in heartbeats),
        [r.offset for r in quarantined],
        late,
        ahead,
        waiting,
        rolled,
        clock,
        files_before,
        files_after,
    )


def test_backfill_inserts_what_silver_lacks_once_and_quarantines_the_invalid_once(
    backfilled: Backfilled,
) -> None:
    first = backfilled.first
    # Version 1 within the 24 hours: two copies of ``late``, ``present``, the invalid record and
    # ``ahead``; not ``too_old`` nor ``waiting`` (version 2, which Silver has not consumed).
    assert first.scanned == 5
    assert first.inserted_by_type == {"Heartbeat": 1, "MeterValues": 0}
    assert first.quarantined == 1
    assert first.skipped_by_txn == {}
    assert first.note is None
    assert first.silver_watermark_ms == int((NOW - timedelta(minutes=30)).timestamp() * 1000)
    assert first.duration_ms >= 0
    assert str(backfilled.late.event_id) in backfilled.heartbeat_ids
    assert len(backfilled.quarantined_offsets) == 1


def test_an_event_above_silvers_watermark_is_left_for_a_later_run(backfilled: Backfilled) -> None:
    # A later copy of it could still pass Silver's late filter: inserting it now could duplicate it.
    assert str(backfilled.ahead.event_id) not in backfilled.heartbeat_ids


def test_a_second_backfill_inserts_nothing_and_commits_nothing(backfilled: Backfilled) -> None:
    second = backfilled.second
    assert second.scanned == 5
    assert second.inserted_by_type == {"Heartbeat": 0, "MeterValues": 0}
    assert second.quarantined == 0
    assert backfilled.silver_versions_after_second == backfilled.silver_versions_after_first


def test_backfill_follows_what_silver_has_committed(backfilled: Backfilled) -> None:
    third = backfilled.third
    assert third.scanned == 6  # version 2 is consumed now
    assert third.inserted_by_type == {"Heartbeat": 1, "MeterValues": 0}
    assert str(backfilled.waiting.event_id) in backfilled.heartbeat_ids


def test_backfill_tags_its_appends_with_its_own_app_id_and_a_growing_version(
    backfilled: Backfilled,
) -> None:
    epoch_ms = int(backfilled.clock.current.timestamp() * 1000)
    assert txn(backfilled.heartbeat_txn) == (BACKFILL_APP_ID, epoch_ms)
    assert txn(backfilled.quarantine_txn) == (BACKFILL_APP_ID, epoch_ms)
    # The clock did not move, but the version must: Delta would skip a repeated one. Each call
    # takes the next one, the second (which wrote nothing) too.
    assert txn(backfilled.third_txn) == (BACKFILL_APP_ID, epoch_ms + 2)
    # The commit says it is the backfill's, which is how a skipped append is told apart.
    assert backfilled.heartbeat_metadata == f"backfill:{epoch_ms}"


def test_an_append_delta_skips_for_its_txn_version_is_reported_not_counted(
    backfilled: Backfilled,
) -> None:
    rolled = backfilled.rolled_back
    assert rolled.inserted_by_type == {"Heartbeat": 0, "MeterValues": 0}
    # reported although a concurrent commit moved the table version (see the fixture)
    assert rolled.skipped_by_txn == {"Heartbeat": 1}
    assert str(backfilled.rolled.event_id) not in backfilled.heartbeat_ids
    assert len(backfilled.heartbeat_ids) == 3  # late, waiting and the concurrent commit's event


def test_backfill_writes_no_aggregate_and_no_checkpoint(backfilled: Backfilled) -> None:
    assert backfilled.versions_after == backfilled.versions_before
    checkpoints = backfilled.ctx.root / "_checkpoints"
    assert [p.name for p in checkpoints.iterdir()] == [
        backfilled.ctx.settings.silver_checkpoint_name
    ]
    assert backfilled.checkpoint_files_after == backfilled.checkpoint_files


# --- Silver's position -----------------------------------------------------------------------


def position(spark: SparkSession, ctx: FakeContext) -> SilverPosition | None:
    checkpoint = ctx.checkpoint(ctx.settings.silver_checkpoint_name)
    return read_silver_position(HadoopFiles(spark), checkpoint)


def test_the_position_is_read_from_the_last_committed_batch(
    spark: SparkSession, ctx: FakeContext
) -> None:
    assert position(spark, ctx) is None  # no checkpoint
    write_position(ctx, 0, 5, watermark=NOW, committed=False)
    assert position(spark, ctx) is None  # planned only
    write_position(ctx, 0, 5, watermark=NOW - timedelta(hours=1))
    write_position(ctx, 1, 7, watermark=NOW)
    write_position(ctx, 2, 9, watermark=NOW, committed=False)

    assert position(spark, ctx) == SilverPosition(batch=1, consumed=6, watermark=NOW)


@pytest.mark.parametrize(
    ("index", "starting", "consumed"),
    [(-1, False, 6), (3, False, 6), (-1, True, 6), (3, True, None)],
)
def test_the_initial_snapshot_counts_as_consumed_only_once_read_whole(
    spark: SparkSession, ctx: FakeContext, index: int, starting: bool, consumed: int | None
) -> None:
    write_position(ctx, 0, 7, watermark=NOW, index=index, starting=starting)

    found = position(spark, ctx)

    assert found is not None
    assert found.consumed == consumed


@pytest.mark.parametrize(
    "content",
    ["v2\n{}\n{}", "v1\n{}\n{}", 'v1\n{"batchWatermarkMs": 0}', "v1\nnot json\n{}", ""],
)
def test_an_offset_file_that_is_not_a_delta_offset_is_a_clear_error(
    spark: SparkSession, ctx: FakeContext, content: str
) -> None:
    root = write_position(ctx, 0, 7, watermark=NOW)
    (root / "offsets" / "0").write_text(content)

    with pytest.raises(BackfillPositionError, match="offsets/0 is not a Delta source offset"):
        position(spark, ctx)


@pytest.mark.parametrize(
    ("setup", "note"),
    [
        (lambda ctx: None, "has not committed a batch yet"),
        (
            lambda ctx: write_position(ctx, 0, 0, watermark=NOW, index=2, starting=True),
            "initial snapshot",
        ),
        (lambda ctx: write_position(ctx, 0, 0, watermark=NOW), "no Bronze version"),
    ],
)
def test_backfill_does_nothing_until_silver_has_consumed_a_version(
    spark: SparkSession, ctx: FakeContext, setup: Callable[[FakeContext], object], note: str
) -> None:
    ensure_table(spark, ctx.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    setup(ctx)
    ops = ops_for(spark, ctx)

    result = ops.backfill(24)

    assert (result.scanned, result.inserted_by_type, result.quarantined) == (0, {}, 0)
    assert result.note is not None
    assert note in result.note
    assert result.silver_watermark_ms is None  # no bound was used
    assert ops.last is not None
    assert ops.last["result"]["note"] == result.note


def test_a_bronze_version_no_longer_kept_fails_naming_it(
    spark: SparkSession, ctx: FakeContext
) -> None:
    ensure_table(spark, ctx.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    write_position(ctx, 4, 51, watermark=NOW)  # Bronze has only version 0

    with pytest.raises(BackfillPositionError, match=r"Bronze version 50.*batch 4.*retention") as e:
        ops_for(spark, ctx).backfill(24)

    assert "is no longer readable: the version is outside Bronze's log" in str(e.value)


class PersistCounter:
    """Counts ``DataFrame.persist`` and ``unpersist`` calls: the backfill must release its cache.

    ``levels`` keeps the storage level each persisted frame got, as Spark reports it.
    """

    def __init__(self, spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
        self.persisted = 0
        self.released = 0
        self.levels: list[StorageLevel] = []
        frames = type(spark.range(1))  # the classic DataFrame, which defines both
        persist, unpersist = frames.persist, frames.unpersist

        def counted_persist(frame: DataFrame, *args: Any, **kwargs: Any) -> DataFrame:
            self.persisted += 1
            persisted = persist(frame, *args, **kwargs)
            self.levels.append(persisted.storageLevel)
            return persisted

        def counted_unpersist(frame: DataFrame, *args: Any) -> DataFrame:
            self.released += 1
            return unpersist(frame, *args)

        monkeypatch.setattr(frames, "persist", counted_persist)
        monkeypatch.setattr(frames, "unpersist", counted_unpersist)


def test_a_bronze_version_whose_files_were_vacuumed_fails_naming_it_and_releases_the_cache(
    spark: SparkSession, ctx: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    bronze = ctx.uri(BRONZE_EVENTS)
    ensure_table(spark, bronze, BRONZE_EVENTS)
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, [bronze_row(b"x", NOW)]))  # version 1
    for part in Path(bronze).rglob("*.parquet"):
        part.unlink()  # as a VACUUM past Silver's position would leave it
    write_position(ctx, 0, 2, watermark=NOW)  # version 1 consumed
    counter = PersistCounter(spark, monkeypatch)

    with pytest.raises(BackfillPositionError, match=r"Bronze version 1.*batch 0.*retention") as e:
        ops_for(spark, ctx).backfill(24)

    # It names the condition found, not the JVM's "An error occurred while calling o192.count".
    assert "is no longer readable: its data files were deleted (VACUUM)" in str(e.value)
    assert "An error occurred" not in str(e.value)
    assert counter.persisted == counter.released == 1


def test_backfill_caches_on_local_disk_only_and_releases_every_cache(
    spark: SparkSession, ctx: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    ensure_table(spark, ctx.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    hour_ago = NOW - timedelta(hours=1)
    rows = [
        bronze_row(encode_event(event(EventType.Heartbeat)), hour_ago),  # late: inserted
        bronze_row(b'{"event_id": "truncated', hour_ago),  # rejected: quarantined
    ]
    append(spark, ctx, BRONZE_EVENTS, bronze_frame(spark, rows))  # version 1
    write_position(ctx, 0, 2, watermark=NOW - timedelta(minutes=30))  # version 1 consumed
    counter = PersistCounter(spark, monkeypatch)

    result = ops_for(spark, ctx).backfill(24)

    assert (result.scanned, result.inserted_by_type, result.quarantined) == (2, {"Heartbeat": 1}, 1)
    # The decoded read, the heartbeat's append and the quarantine's: none of them in the heap.
    assert counter.levels == [StorageLevel.DISK_ONLY] * 3
    assert counter.persisted == counter.released == 3


class ConfSeenFiles:
    """A Silver checkpoint that records the session's cache batch size when it is listed.

    Then it is empty (Silver has committed nothing: nothing to backfill) or it fails with
    ``error``.
    """

    def __init__(self, spark: SparkSession, error: Exception | None = None) -> None:
        self.spark = spark
        self.error = error
        self.seen: list[str | None] = []

    def names(self, directory: str) -> list[str]:
        self.seen.append(self.spark.conf.get(CACHE_BATCH_SIZE_CONF, None))
        if self.error is not None:
            raise self.error
        return []

    def text(self, path: str) -> str:
        raise AssertionError(f"an empty checkpoint has no {path} to read")


def test_backfill_sets_its_cache_batch_size_only_while_it_runs(
    spark: SparkSession, ctx: FakeContext
) -> None:
    succeeds = ConfSeenFiles(spark)
    fails = ConfSeenFiles(spark, RuntimeError("the object store is gone"))
    spark.conf.set(CACHE_BATCH_SIZE_CONF, "777")  # set before the first run, not the second
    try:
        assert ops_for(spark, ctx, files=succeeds).backfill(1).note is not None
        after_success = spark.conf.get(CACHE_BATCH_SIZE_CONF, None)
        spark.conf.unset(CACHE_BATCH_SIZE_CONF)
        with pytest.raises(RuntimeError, match="object store"):
            ops_for(spark, ctx, files=fails).backfill(1)
        after_failure = spark.conf.get(CACHE_BATCH_SIZE_CONF, None)
    finally:
        spark.conf.unset(CACHE_BATCH_SIZE_CONF)

    assert succeeds.seen == fails.seen == ["1000"]  # rows per cached batch; Spark's default 10 000
    assert (after_success, after_failure) == ("777", None)


def test_any_other_error_reading_bronze_is_raised_as_it_is(
    spark: SparkSession, ctx: FakeContext
) -> None:
    # No Bronze table at all is not "Silver lags beyond the retention": its own error, not ours.
    write_position(ctx, 0, 2, watermark=NOW)

    with pytest.raises(Exception, match="bronze_events") as raised:
        ops_for(spark, ctx).backfill(24)

    assert not isinstance(raised.value, BackfillPositionError)


def test_no_commit_since_the_version_read_before_is_a_skipped_append(
    spark: SparkSession, ctx: FakeContext
) -> None:
    # What Delta leaves when it skips an append for its txnVersion and nothing else commits.
    uri = ctx.uri(SILVER_HEARTBEATS)
    ensure_table(spark, uri, SILVER_HEARTBEATS)

    assert not ops_for(spark, ctx)._committed_since(uri, version(spark, uri), "backfill:1")


class CommitAfterFirstRead:
    """A ``DeltaTable`` whose first ``history`` read is followed by another writer's commit."""

    def __init__(self, table: DeltaTable, on_first_read: Callable[[], None]) -> None:
        self.table = table
        self.on_first_read = on_first_read
        self.reads = 0

    def history(self, limit: int | None = None) -> DataFrame:
        rows = self.table.history(limit).localCheckpoint()  # what that read saw, fixed now
        self.reads += 1
        if self.reads == 1:
            self.on_first_read()
        return rows


def commit(spark: SparkSession, uri: str, tag: str | None = None) -> None:
    writer = typed_rows(spark, EventType.Heartbeat).write.format("delta").mode("append")
    (writer.option("userMetadata", tag) if tag else writer).save(uri)


def test_the_tagged_commit_is_found_though_it_is_not_the_latest(
    spark: SparkSession, ctx: FakeContext
) -> None:
    uri = ctx.uri(SILVER_HEARTBEATS)
    ensure_table(spark, uri, SILVER_HEARTBEATS)
    before = version(spark, uri)
    commit(spark, uri, "backfill:1")
    commit(spark, uri)  # another writer's, after the backfill's
    commit(spark, uri)
    ops = ops_for(spark, ctx)

    assert ops._committed_since(uri, before, "backfill:1")
    assert not ops._committed_since(uri, before, "backfill:2")
    assert not ops._committed_since(uri, version(spark, uri), "backfill:1")


def test_a_commit_landing_while_the_history_is_read_cannot_hide_the_tagged_one(
    spark: SparkSession, ctx: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The old two-read version took the latest version, then ``history(latest - before)``: a commit
    # between the reads pushed the tagged one (the oldest of the window) out of it.
    uri = ctx.uri(SILVER_HEARTBEATS)
    ensure_table(spark, uri, SILVER_HEARTBEATS)
    before = version(spark, uri)
    commit(spark, uri, "backfill:1")
    real = DeltaTable.forPath(spark, uri)
    table = CommitAfterFirstRead(real, lambda: commit(spark, uri))
    monkeypatch.setattr(maintenance, "DeltaTable", MagicMock(forPath=lambda *_: table))

    assert ops_for(spark, ctx)._committed_since(uri, before, "backfill:1")
    assert version(spark, uri) == before + 2  # the other commit did land


def test_a_gap_longer_than_the_history_window_widens_it(
    spark: SparkSession, ctx: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    uri = ctx.uri(SILVER_HEARTBEATS)
    ensure_table(spark, uri, SILVER_HEARTBEATS)
    before = version(spark, uri)
    commit(spark, uri, "backfill:1")
    commit(spark, uri)
    commit(spark, uri)
    monkeypatch.setattr(maintenance, "_HISTORY_WINDOW", 1)
    ops = ops_for(spark, ctx)

    assert ops._committed_since(uri, before, "backfill:1")
    assert not ops._committed_since(uri, before, "backfill:2")


def test_backfill_needs_a_positive_number_of_hours(spark: SparkSession, ctx: FakeContext) -> None:
    with pytest.raises(ValueError, match="hours"):
        ops_for(spark, ctx).backfill(0)


# --- optimize and vacuum ---------------------------------------------------------------------


def decoded_frame(spark: SparkSession, rows: list[tuple[Any, ...]]) -> DataFrame:
    """Bronze ``rows`` decoded as ``mapInArrow`` would, but in this process: no Python worker."""
    bronze = bronze_frame(spark, rows).toArrow()
    decoded = pa.Table.from_batches(list(decode_arrow_batches(bronze.to_batches())))
    return spark.createDataFrame(decoded, decoded_schema())


def typed_rows(
    spark: SparkSession, event_type: EventType, *, event_time: datetime | None = None
) -> DataFrame:
    """One event of ``event_type`` as its Silver table stores it.

    Decoded in this process and then held as local rows, so that each small append needs no
    Python worker.
    """
    encoded = encode_event(event(event_type, event_time=event_time))
    rows = [bronze_row(encoded, NOW - timedelta(hours=1))]
    typed = typed_payload(decoded_frame(spark, rows), event_type)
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
    started = typed_rows(spark, EventType.SessionStarted, event_time=NOW - timedelta(days=1))
    small_appends(spark, ctx, SILVER_HEARTBEATS, lambda: heartbeat, 2)
    small_appends(spark, ctx, SILVER_SESSION_STARTED, lambda: started, 2)
    yesterday = TODAY - timedelta(days=1)  # TODAY is the date of the ops' clock (FakeClock)
    old, live = session_rows(spark, yesterday), session_rows(spark, TODAY)
    small_appends(spark, ctx, CHARGING_SESSIONS, lambda: old, 2)
    small_appends(spark, ctx, CHARGING_SESSIONS, lambda: live, 2)
    sessions = ctx.uri(CHARGING_SESSIONS)
    today_files = files_in_partition(sessions, f"start_date={TODAY}")
    specs = (SILVER_HEARTBEATS, SILVER_SESSION_STARTED, CHARGING_SESSIONS, SILVER_QUARANTINE)
    ops = ops_for(spark, ctx)

    result = ops.optimize(specs)

    assert result == {
        "silver_heartbeats": {"files_added": 1, "files_removed": 2, "duration_ms": 0},
        "silver_session_started": {"files_added": 1, "files_removed": 2, "duration_ms": 0},
        # only yesterday's partition: today's is the one the MERGE keeps rewriting
        "charging_sessions": {"files_added": 1, "files_removed": 2, "duration_ms": 0},
        "silver_quarantine": {"skipped": "missing", "duration_ms": 0},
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
    assert len(data_files(uri)) == 2 + 1 + 1
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    try:
        vacuumed = ops.vacuum((SILVER_HEARTBEATS, SILVER_QUARANTINE), retain_hours=0)
    finally:
        spark.conf.unset("spark.databricks.delta.retentionDurationCheck.enabled")

    assert vacuumed == {
        "silver_heartbeats": {"vacuumed": True, "duration_ms": 0},
        "silver_quarantine": {"skipped": "missing", "duration_ms": 0},
    }
    assert len(data_files(uri)) == 1
    assert spark.read.format("delta").load(uri).count() == 2
    assert_compatible(spark, uri)


def test_vacuum_keeps_seven_days_by_default_and_never_disables_the_check(
    spark: SparkSession, ctx: FakeContext
) -> None:
    calls: list[float] = []

    class Table:
        def vacuum(self, hours: float) -> None:
            calls.append(hours)

    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(Table()))

    vacuumed = {"silver_heartbeats": {"vacuumed": True, "duration_ms": 0}}
    assert ops.vacuum((SILVER_HEARTBEATS,)) == vacuumed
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
        return {"metrics": {"numFilesAdded": 1, "numFilesRemoved": 2, "totalConsideredFiles": 3}}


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

    # charging_sessions: two conflicts, skipped; silver_heartbeats: one conflict, then done. The
    # one-second wait before each retry is part of the table's duration.
    assert result == {
        "charging_sessions": {"skipped": "ConcurrentDeleteReadException", "duration_ms": 1000},
        "silver_heartbeats": {"files_added": 1, "files_removed": 2, "duration_ms": 1000},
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


def test_the_recorded_error_is_bounded_and_leaves_out_the_credentials_of_a_url(
    spark: SparkSession, ctx: FakeContext
) -> None:
    error = RuntimeError("cannot list s3a://ana:s3cr3t@lakehouse/silver/x " + "y" * 1_200)
    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(ConflictingOptimize([error])))

    with pytest.raises(RuntimeError):
        ops.optimize((SILVER_HEARTBEATS,))

    assert ops.last is not None
    recorded = ops.last["error"]
    assert recorded.startswith("RuntimeError: cannot list s3a://lakehouse/silver/x yyy")
    assert len(recorded) == MAX_OPERATOR_ERROR_TEXT  # only the operator reads it
    assert "s3cr3t" not in recorded


def test_every_operation_runs_in_the_maintenance_pool_of_its_own_thread(
    spark: SparkSession, ctx: FakeContext
) -> None:
    table = ConflictingOptimize([], spark)
    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(table))
    context = spark.sparkContext
    after: list[str | None] = []

    def request_thread() -> None:
        ops.optimize((SILVER_HEARTBEATS,))
        after.append(context.getLocalProperty("spark.scheduler.pool"))

    context.setLocalProperty("spark.scheduler.pool", "silver")  # as a query's thread has it
    try:
        worker = threading.Thread(target=request_thread)
        worker.start()
        worker.join(30)
        mine = context.getLocalProperty("spark.scheduler.pool")
    finally:
        context.setLocalProperty("spark.scheduler.pool", None)  # type: ignore[arg-type]

    assert table.pools == [MAINTENANCE_POOL]
    assert after == [None]  # reset in the request thread
    assert mine == "silver"  # never leaked into, or reset in, another thread


def test_the_optimize_targets_default_to_every_known_table(
    spark: SparkSession, ctx: FakeContext
) -> None:
    fake = FakeDeltaTable(ConflictingOptimize([]))

    result = ops_for(spark, ctx, delta_table=fake).optimize()

    assert list(result) == [spec.name for spec in KNOWN_TABLES]
    assert fake.paths == [ctx.uri(spec) for spec in KNOWN_TABLES]


class TimedOptimize(ConflictingOptimize):
    """An OPTIMIZE whose attempts take the next of ``seconds`` of ``clock``'s monotonic time."""

    def __init__(self, errors: list[Exception], clock: FakeClock, seconds: list[float]) -> None:
        super().__init__(errors)
        self.clock = clock
        self.seconds = seconds

    def executeCompaction(self) -> Metrics:
        self.clock.elapsed += self.seconds.pop(0)
        return super().executeCompaction()


def test_each_table_takes_its_own_duration_from_the_monotonic_clock(
    spark: SparkSession, ctx: FakeContext
) -> None:
    clock = FakeClock()  # its wall clock stands still: only the monotonic one moves
    # charging_sessions: 0.25 s, a conflict, the 1 s wait and 0.3 + 0.2 s; silver_heartbeats: 1.5 s
    table = TimedOptimize([conflict()], clock, [0.25, 0.3, 0.2, 1.5])
    ops = ops_for(spark, ctx, clock, delta_table=FakeDeltaTable(table))

    result = ops.optimize((CHARGING_SESSIONS, SILVER_HEARTBEATS))

    assert result == {
        "charging_sessions": {"files_added": 2, "files_removed": 4, "duration_ms": 1750},
        "silver_heartbeats": {"files_added": 1, "files_removed": 2, "duration_ms": 1500},
    }
    assert ops.last is not None
    assert ops.last["duration_ms"] == 3250


def test_the_record_of_an_operation_on_tables_counts_the_tables_it_skipped(
    spark: SparkSession, ctx: FakeContext
) -> None:
    lost_twice = ConflictingOptimize([conflict(), conflict()])
    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(lost_twice))
    missing = ops_for(spark, ctx, delta_table=FakeDeltaTable(lost_twice, exists=False))

    ops.optimize((CHARGING_SESSIONS, SILVER_HEARTBEATS))
    vacuumed = missing.vacuum((BRONZE_EVENTS, SILVER_HEARTBEATS))

    assert ops.last is not None
    assert ops.last["tables_skipped"] == 1
    assert vacuumed == {
        "bronze_events": {"skipped": "missing", "duration_ms": 0},
        "silver_heartbeats": {"skipped": "missing", "duration_ms": 0},
    }
    assert missing.last is not None
    assert missing.last["tables_skipped"] == 2


class UnreadableFiles:
    """The files of a checkpoint on a store that is gone."""

    def names(self, _directory: str) -> list[str]:
        raise OSError("the object store is gone")

    def text(self, _path: str) -> str:
        raise OSError("the object store is gone")


def test_the_last_run_of_each_operation_is_kept_when_another_one_runs_after_it(
    spark: SparkSession, ctx: FakeContext
) -> None:
    # A backfill that fails at :10 and the compaction at :40: the failure must still be there.
    clock = FakeClock()
    fake = FakeDeltaTable(ConflictingOptimize([]))
    ops = ops_for(spark, ctx, clock, delta_table=fake, files=UnreadableFiles())

    with pytest.raises(OSError, match="object store"):
        ops.backfill(2)
    clock.current = NOW + timedelta(minutes=30)
    ops.compact((SILVER_HEARTBEATS,))
    clock.current = NOW + timedelta(minutes=90)
    ops.compact((SILVER_HEARTBEATS,))

    by_op = ops.last_by_op
    assert list(by_op) == ["backfill", "compact"]
    assert by_op["backfill"] == {
        "op": "backfill",
        "started_at": NOW.isoformat(),
        "duration_ms": 0,
        "error": "OSError: the object store is gone",
    }
    assert by_op["compact"] == ops.last
    assert by_op["compact"]["started_at"] == (NOW + timedelta(minutes=90)).isoformat()
    json.dumps(by_op)  # what /health shows
    by_op["backfill"]["error"] = "changed by a reader"
    assert ops.last_by_op["backfill"]["error"] == "OSError: the object store is gone"


def test_no_operation_has_run_yet() -> None:
    ops = MaintenanceOps(cast(SparkSession, None), cast(StreamingContext, None))

    assert ops.last is None
    assert ops.last_by_op == {}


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
    counts = {"files_added": 1, "files_removed": 2, "duration_ms": 0}
    assert ops.last["result"] == {"silver_heartbeats": counts}
    assert ops.last["started_at"] == NOW.isoformat()
    assert isinstance(ops.last["duration_ms"], int)
    json.dumps(ops.last)  # what /health shows


def test_a_finished_backfill_is_recorded_as_json(spark: SparkSession, ctx: FakeContext) -> None:
    ensure_table(spark, ctx.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    write_position(ctx, 0, 1, watermark=NOW)  # version 0, the empty table, is consumed
    ops = ops_for(spark, ctx)

    result = ops.backfill(1)

    watermark_ms = int(NOW.timestamp() * 1000)
    assert result == BackfillResult(0, {}, 0, result.duration_ms, silver_watermark_ms=watermark_ms)
    assert ops.last is not None
    assert ops.last["result"] == {
        "scanned": 0,
        "inserted_by_type": {},
        "quarantined": 0,
        "duration_ms": result.duration_ms,
        "skipped_by_txn": {},
        "note": None,
        "silver_watermark_ms": watermark_ms,
    }
    assert "tables_skipped" not in ops.last  # no tables to skip
    json.dumps(ops.last)


def test_silver_by_type_covers_every_event_type() -> None:
    # The backfill writes each decoded type to its table: a new type needs a table first.
    assert set(SILVER_BY_TYPE) == set(EventType)


# --- compact ---------------------------------------------------------------------------------


def dated_rows(spark: SparkSession, spec: TableSpec, day: date) -> DataFrame:
    """One row of ``spec``, all NULL but its partition columns (dates, all of them): ``day``."""
    schema = cast(StructType, StructType.fromDDL(spec.schema_ddl))
    values = dict.fromkeys(spec.partition_by, day)
    return spark.createDataFrame([tuple(values.get(n) for n in schema.fieldNames())], schema)


def live_files(spark: SparkSession, uri: str) -> dict[str, int]:
    """The data files of the table's current version: their path under ``uri`` and their bytes."""
    paths = [Path(urlparse(f).path) for f in spark.read.format("delta").load(uri).inputFiles()]
    return {str(path.relative_to(uri)): path.stat().st_size for path in paths}


def test_compact_rewrites_the_small_files_of_yesterday_and_today_and_nothing_older(
    spark: SparkSession, ctx: FakeContext
) -> None:
    days = [TODAY - timedelta(days=n) for n in range(3)]  # TODAY: the date of the ops' clock
    for day, appends in zip(days, (3, 2, 2), strict=True):
        rows = partial(dated_rows, spark, SILVER_HEARTBEATS, day)
        small_appends(spark, ctx, SILVER_HEARTBEATS, rows, appends)
    uri = ctx.uri(SILVER_HEARTBEATS)
    ops = ops_for(spark, ctx)

    result = ops.compact((SILVER_HEARTBEATS, SILVER_QUARANTINE))

    counts = {"files_added": 2, "files_removed": 5, "files_considered": 5, "duration_ms": 0}
    assert result == {
        "silver_heartbeats": counts,
        "silver_quarantine": {"skipped": "missing", "duration_ms": 0},
    }
    partitions = Counter(Path(path).parent.name for path in live_files(spark, uri))
    # the day before yesterday is left to the nightly OPTIMIZE
    assert partitions == {f"event_date={day}": n for day, n in zip(days, (1, 1, 2), strict=True)}
    compacted = last_commit(spark, uri)
    assert compacted["operation"] == "OPTIMIZE"
    assert compacted["operationParameters"]["zOrderBy"] == "[]"
    assert str(TODAY - timedelta(days=1)) in compacted["operationParameters"]["predicate"]
    assert ops.last is not None
    assert ops.last["op"] == "compact"
    assert_compatible(spark, uri)


def test_compact_leaves_alone_files_at_or_above_the_minimum_size(
    spark: SparkSession, ctx: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = partial(dated_rows, spark, SILVER_HEARTBEATS, TODAY)
    uri = ctx.uri(SILVER_HEARTBEATS)
    ops = ops_for(spark, ctx)
    small_appends(spark, ctx, SILVER_HEARTBEATS, rows, 4)
    ops.compact((SILVER_HEARTBEATS,))
    ((compacted, s1),) = live_files(spark, uri).items()
    # Delta rewrites the files strictly smaller than the minimum: one of exactly s1 bytes stays.
    sizes = {**maintenance.COMPACT_CONFS, MIN_FILE_SIZE_CONF: str(s1)}
    monkeypatch.setattr(maintenance, "COMPACT_CONFS", MappingProxyType(sizes))
    small_appends(spark, ctx, SILVER_HEARTBEATS, rows, 2)
    new = {path: size for path, size in live_files(spark, uri).items() if path != compacted}
    assert len(new) == 2
    assert all(size < s1 for size in new.values())  # one row each, against the four of s1

    result = ops.compact((SILVER_HEARTBEATS,))

    counts = {"files_added": 1, "files_removed": 2, "files_considered": 3, "duration_ms": 0}
    assert result == {"silver_heartbeats": counts}
    after = live_files(spark, uri)
    assert len(after) == 2
    assert compacted in after
    assert not set(new) & set(after)


class FileSizesSeen(ConflictingOptimize):
    """An OPTIMIZE that records Delta's file-size confs as the session has them while it runs."""

    def __init__(self, spark: SparkSession, error: Exception | None = None) -> None:
        super().__init__([] if error is None else [error], spark)
        self.seen: list[tuple[str | None, str | None]] = []

    def executeCompaction(self) -> Metrics:
        assert self.spark is not None
        self.seen.append(file_size_confs(self.spark))
        return super().executeCompaction()


def file_size_confs(spark: SparkSession) -> tuple[str | None, str | None]:
    return spark.conf.get(MIN_FILE_SIZE_CONF, None), spark.conf.get(MAX_FILE_SIZE_CONF, None)


def test_compact_sets_its_file_sizes_only_while_it_runs(
    spark: SparkSession, ctx: FakeContext
) -> None:
    succeeds = FileSizesSeen(spark)
    fails = FileSizesSeen(spark, RuntimeError("the object store is gone"))
    spark.conf.set(MAX_FILE_SIZE_CONF, "999")  # set before, unlike the minimum
    spark.conf.unset(MIN_FILE_SIZE_CONF)
    try:
        ops_for(spark, ctx, delta_table=FakeDeltaTable(succeeds)).compact((SILVER_HEARTBEATS,))
        after_success = file_size_confs(spark)
        with pytest.raises(RuntimeError, match="object store"):
            ops_for(spark, ctx, delta_table=FakeDeltaTable(fails)).compact((SILVER_HEARTBEATS,))
        after_failure = file_size_confs(spark)
    finally:
        spark.conf.unset(MAX_FILE_SIZE_CONF)

    assert succeeds.seen == fails.seen == [("33554432", "134217728")]  # 32 MiB and 128 MiB
    assert after_success == after_failure == (None, "999")


def test_compact_targets_each_table_by_its_partition_and_locks_only_the_sessions(
    spark: SparkSession, ctx: FakeContext
) -> None:
    class Recording(ConflictingOptimize):
        """Records each condition and whether the sessions lock was held while it ran."""

        def __init__(self) -> None:
            super().__init__([])
            self.condition: str | None = None
            self.calls: list[tuple[str | None, bool]] = []

        def where(self, condition: str) -> Recording:
            self.condition = condition
            return self

        def executeCompaction(self) -> Metrics:
            self.calls.append((self.condition, SESSIONS_MERGE_LOCK.locked()))
            self.condition = None
            return Metrics()

        def executeZOrderBy(self, *_columns: str) -> Metrics:
            raise AssertionError("compact never Z-orders")

    table = Recording()
    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(table))  # the default sessions lock

    ops.compact((BRONZE_EVENTS, SILVER_HEARTBEATS, CHARGING_SESSIONS))

    y = TODAY - timedelta(days=1)
    assert table.calls == [
        (f"ingest_date >= DATE'{y}'", False),
        (f"event_date >= DATE'{y}'", False),
        (f"(start_date >= DATE'{y}' OR start_date IS NULL)", True),
    ]
    assert not SESSIONS_MERGE_LOCK.locked()


def test_every_known_table_is_partitioned_first_by_a_date(spark: SparkSession) -> None:
    # compact restricts each table to yesterday and later by its first partition column: a new
    # table whose first one is not a date has to fail here, not in the driver's first pass.
    first = {
        spec.name: cast(StructType, StructType.fromDDL(spec.schema_ddl))[spec.partition_by[0]]
        for spec in KNOWN_TABLES
    }

    assert {name: field.dataType for name, field in first.items()} == dict.fromkeys(
        first, DateType()
    )


class RefusingLock:
    """A sessions lock that never waits: asking for it while it is held fails at once.

    So a hold that leaks fails the test that leaked it instead of hanging the next one.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        if not self._lock.acquire(blocking=False):
            raise AssertionError("the sessions lock is still held")
        return True

    def release(self) -> None:
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *_exc: object) -> None:
        self.release()


class LockWatchingClock(FakeClock):
    """A :class:`FakeClock` that also records, at each sleep, whether ``lock`` was held."""

    def __init__(self, lock: RefusingLock) -> None:
        super().__init__()
        self.lock = lock
        self.watched: list[tuple[float, bool]] = []

    def sleep(self, seconds: float) -> None:
        super().sleep(seconds)
        self.watched.append((seconds, self.lock.locked()))


class LockRecordingOptimize(ConflictingOptimize):
    """An OPTIMIZE that records, on each attempt, whether ``lock`` was held."""

    def __init__(self, errors: list[Exception], lock: RefusingLock) -> None:
        super().__init__(errors)
        self.lock = lock
        self.held: list[bool] = []

    def executeCompaction(self) -> Metrics:
        self.held.append(self.lock.locked())
        return super().executeCompaction()


def test_compact_lets_go_of_the_sessions_lock_before_waiting_to_retry(
    spark: SparkSession, ctx: FakeContext
) -> None:
    lock = RefusingLock()
    clock = LockWatchingClock(lock)
    table = LockRecordingOptimize([conflict()], lock)
    ops = ops_for(spark, ctx, clock, delta_table=FakeDeltaTable(table), sessions_lock=lock)

    result = ops.compact((CHARGING_SESSIONS,))

    # The one-second wait before the retry is part of the table's duration.
    counts = {"files_added": 1, "files_removed": 2, "files_considered": 3, "duration_ms": 1000}
    assert result == {"charging_sessions": counts}
    assert table.held == [True, True]  # each attempt holds it...
    assert clock.watched == [(1.0, False)]  # ...and the wait between them does not
    assert not lock.locked()


def test_compact_lets_go_of_the_sessions_lock_when_the_optimize_fails(
    spark: SparkSession, ctx: FakeContext
) -> None:
    lock = RefusingLock()
    table = LockRecordingOptimize([RuntimeError("the object store is gone")], lock)
    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(table), sessions_lock=lock)

    with pytest.raises(RuntimeError, match="object store"):
        ops.compact((CHARGING_SESSIONS,))

    assert table.held == [True]
    assert not lock.locked()


def test_compact_defaults_to_every_known_table(spark: SparkSession, ctx: FakeContext) -> None:
    fake = FakeDeltaTable(ConflictingOptimize([]))

    result = ops_for(spark, ctx, delta_table=fake).compact()

    assert list(result) == [spec.name for spec in KNOWN_TABLES]
    assert fake.paths == [ctx.uri(spec) for spec in KNOWN_TABLES]
    counts = {"files_added": 1, "files_removed": 2, "files_considered": 3, "duration_ms": 0}
    assert all(table == counts for table in result.values())


def test_compact_is_busy_while_another_operation_runs(
    spark: SparkSession, ctx: FakeContext
) -> None:
    entered, release = threading.Event(), threading.Event()

    class Blocking(ConflictingOptimize):
        def executeCompaction(self) -> Metrics:
            entered.set()
            release.wait(10)
            return Metrics()

    ops = ops_for(spark, ctx, delta_table=FakeDeltaTable(Blocking([])))
    worker = threading.Thread(target=ops.optimize, args=((SILVER_HEARTBEATS,),), daemon=True)
    worker.start()
    try:
        assert entered.wait(10)
        with pytest.raises(MaintenanceBusyError) as excinfo:
            ops.compact()
    finally:
        release.set()
        worker.join(10)

    assert excinfo.value.running == "optimize"
    assert not worker.is_alive()


# --- nightly optimize ------------------------------------------------------------------------


def _files_by_partition(files: dict[str, int]) -> dict[str, set[str]]:
    grouped: dict[str, set[str]] = {}
    for path in files:
        grouped.setdefault(Path(path).parent.name, set()).add(path)
    return grouped


def _table_properties(spark: SparkSession, uri: str) -> dict[str, str]:
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{uri}`").first()
    assert detail is not None
    return dict(detail["properties"])


def test_the_nightly_zorder_rewrites_yesterday_only_and_compacts_older_small_files(
    spark: SparkSession, ctx: FakeContext
) -> None:
    yesterday = TODAY - timedelta(days=1)
    assert nightly_zorder_scope(SILVER_SESSION_STARTED, TODAY) == (
        f"event_date >= DATE'{yesterday}' AND event_date < DATE'{TODAY}'"
    )
    assert nightly_zorder_scope(CHARGING_SESSIONS, TODAY) == (
        f"start_date >= DATE'{yesterday}' AND start_date < DATE'{TODAY}'"
    )
    assert older_partitions(SILVER_SESSION_STARTED, TODAY) == f"event_date < DATE'{yesterday}'"
    assert older_partitions(CHARGING_SESSIONS, TODAY) == f"start_date < DATE'{yesterday}'"
    assert not hasattr(maintenance, "OPTIMIZE_WHERE")

    d3, d2 = TODAY - timedelta(days=3), TODAY - timedelta(days=2)
    plan = ((d3, 1), (d2, 2), (yesterday, 3), (TODAY, 2))
    for day, appends in plan:
        rows = partial(dated_rows, spark, SILVER_SESSION_STARTED, day)
        small_appends(spark, ctx, SILVER_SESSION_STARTED, rows, appends)
    uri = ctx.uri(SILVER_SESSION_STARTED)
    before = _files_by_partition(live_files(spark, uri))
    ops = ops_for(spark, ctx)
    spark.conf.unset(MIN_FILE_SIZE_CONF)
    spark.conf.unset(MAX_FILE_SIZE_CONF)

    first = ops.optimize((SILVER_SESSION_STARTED,))

    # Z-order removes the 3 of yesterday and adds 1; older compaction removes the 2 of TODAY-2
    # and adds 1; TODAY-3 (already 1 file) and TODAY (left to hourly compaction) stay untouched.
    expected_first = {"files_added": 2, "files_removed": 5, "duration_ms": 0}
    assert first == {"silver_session_started": expected_first}
    after = _files_by_partition(live_files(spark, uri))
    assert after[f"event_date={d3}"] == before[f"event_date={d3}"]
    assert after[f"event_date={TODAY}"] == before[f"event_date={TODAY}"]
    assert len(after[f"event_date={d2}"]) == 1
    assert len(after[f"event_date={yesterday}"]) == 1
    assert file_size_confs(spark) == (None, None)

    commits = [row.asDict() for row in DeltaTable.forPath(spark, uri).history(2).collect()]
    compacted, zordered = commits[0], commits[1]
    assert zordered["operation"] == "OPTIMIZE"
    assert zordered["operationParameters"]["zOrderBy"] == '["driver_pseudo_id"]'
    assert zordered["operationMetrics"]["numRemovedFiles"] == "3"
    assert zordered["operationMetrics"]["numAddedFiles"] == "1"
    assert compacted["operation"] == "OPTIMIZE"
    assert compacted["operationParameters"]["zOrderBy"] == "[]"
    assert compacted["operationMetrics"]["numRemovedFiles"] == "2"
    assert compacted["operationMetrics"]["numAddedFiles"] == "1"

    version_after_first = version(spark, uri)
    second = ops.optimize((SILVER_SESSION_STARTED,))

    # Second pass: Z-order rewrites yesterday (1 -> 1); older compaction finds only 1-file
    # partitions and makes no commit.
    expected_second = {"files_added": 1, "files_removed": 1, "duration_ms": 0}
    assert second == {"silver_session_started": expected_second}
    assert version(spark, uri) == version_after_first + 1
    after_second = _files_by_partition(live_files(spark, uri))
    assert after_second[f"event_date={d2}"] == after[f"event_date={d2}"]
    assert after_second[f"event_date={TODAY}"] == before[f"event_date={TODAY}"]


def test_tables_without_zorder_are_compacted_as_before(
    spark: SparkSession, ctx: FakeContext
) -> None:
    for offset in range(3):
        day = TODAY - timedelta(days=offset)
        small_appends(
            spark, ctx, SILVER_HEARTBEATS, partial(dated_rows, spark, SILVER_HEARTBEATS, day), 2
        )
    uri = ctx.uri(SILVER_HEARTBEATS)
    ops = ops_for(spark, ctx)

    first = ops.optimize((SILVER_HEARTBEATS,))
    second = ops.optimize((SILVER_HEARTBEATS,))

    assert first == {"silver_heartbeats": {"files_added": 3, "files_removed": 6, "duration_ms": 0}}
    assert second == {"silver_heartbeats": {"files_added": 0, "files_removed": 0, "duration_ms": 0}}
    commit = last_commit(spark, uri)
    assert commit["operation"] == "OPTIMIZE"
    assert commit["operationParameters"]["zOrderBy"] == "[]"
    assert commit["operationParameters"].get("predicate") in (None, "[]")


def test_the_nightly_optimize_of_sessions_takes_the_merge_lock(
    spark: SparkSession, ctx: FakeContext
) -> None:
    merge_lock = threading.Lock()
    entered = threading.Event()

    class SignallingDelta(FakeDeltaTable):
        def forPath(self, _spark: Any, uri: str) -> Any:
            if uri.endswith(CHARGING_SESSIONS.name):
                entered.set()
            return super().forPath(_spark, uri)

    ops = ops_for(
        spark,
        ctx,
        delta_table=SignallingDelta(ConflictingOptimize([])),
        sessions_lock=merge_lock,
    )

    merge_lock.acquire()
    worker: threading.Thread | None = None
    try:
        # Neither a non-Z-order table nor another Z-order table waits on the sessions lock.
        other = ops.optimize((SILVER_HEARTBEATS, SILVER_SESSION_STARTED))
        assert other == {
            "silver_heartbeats": {"files_added": 1, "files_removed": 2, "duration_ms": 0},
            "silver_session_started": {"files_added": 2, "files_removed": 4, "duration_ms": 0},
        }

        worker = threading.Thread(target=ops.optimize, args=((CHARGING_SESSIONS,),), daemon=True)
        worker.start()
        assert entered.wait(10)
        worker.join(0.05)
        assert worker.is_alive()
    finally:
        merge_lock.release()
    assert worker is not None
    worker.join(10)
    assert not worker.is_alive()
    assert not merge_lock.locked()

    # And just like compact, optimize lets go of the lock before sleeping on retry and on failure.
    refusing = RefusingLock()
    clock = LockWatchingClock(refusing)
    table = LockRecordingOptimize([conflict()], refusing)
    retry_ops = ops_for(
        spark, ctx, clock, delta_table=FakeDeltaTable(table), sessions_lock=refusing
    )

    retried = retry_ops.optimize((CHARGING_SESSIONS,))

    assert retried == {
        "charging_sessions": {"files_added": 2, "files_removed": 4, "duration_ms": 1000}
    }
    assert table.held == [True, True, True]
    assert clock.watched == [(1.0, False)]
    assert not refusing.locked()


def test_the_nightly_optimize_touches_neither_protocol_nor_properties(
    spark: SparkSession, ctx: FakeContext
) -> None:
    specs = (SILVER_SESSION_STARTED, CHARGING_SESSIONS, SILVER_HEARTBEATS)
    for spec in specs:
        for offset in (2, 1):
            rows = partial(dated_rows, spark, spec, TODAY - timedelta(days=offset))
            small_appends(spark, ctx, spec, rows, 2)
    null_session = session_rows(spark, cast(date, None))
    today_session = session_rows(spark, TODAY)
    small_appends(spark, ctx, CHARGING_SESSIONS, lambda: null_session, 2)
    small_appends(spark, ctx, CHARGING_SESSIONS, lambda: today_session, 2)
    sessions_uri = ctx.uri(CHARGING_SESSIONS)
    sessions_before = _files_by_partition(live_files(spark, sessions_uri))
    before_props = {spec.name: _table_properties(spark, ctx.uri(spec)) for spec in specs}

    ops_for(spark, ctx).optimize(specs)

    for spec in specs:
        uri = ctx.uri(spec)
        assert_compatible(spark, uri)
        assert _table_properties(spark, uri) == before_props[spec.name]
    sessions_after = _files_by_partition(live_files(spark, sessions_uri))
    assert sessions_after[f"start_date={TODAY}"] == sessions_before[f"start_date={TODAY}"]
    assert (
        sessions_after["start_date=__HIVE_DEFAULT_PARTITION__"]
        == sessions_before["start_date=__HIVE_DEFAULT_PARTITION__"]
    )
