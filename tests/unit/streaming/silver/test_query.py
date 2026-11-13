"""The Silver query: a micro-batch into seven tables and the DLQ, and dedup across batches."""

from __future__ import annotations

import inspect
import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from streamhouse.config import StreamingSettings
from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import Event
from streamhouse.contracts.serde import ContractErrorReason, encode_event
from streamhouse.contracts.topics import DLQ_TOPIC
from streamhouse.lakehouse.specs import (
    BRONZE_DDL,
    BRONZE_EVENTS,
    SILVER_BY_TYPE,
    SILVER_QUARANTINE,
    SILVER_TABLES,
    TableSpec,
)
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.streaming.context import StreamingContext, kafka_client_options
from streamhouse.streaming.silver import query as silver_query
from streamhouse.streaming.silver.decode import decode_arrow_batches, decoded_schema
from streamhouse.streaming.silver.query import (
    INHERITED_PROPERTIES,
    MAX_PARALLEL_WRITES,
    QUERY_NAME,
    SILVER_POOL,
    bronze_source,
    decoded_stream,
    dlq_rows,
    publish_dlq_kafka,
    run_writes,
    start_silver,
    txn_app_id,
    write_silver_batch,
)
from tests.unit.contracts.factories import ALL_EVENTS, EVENT_TIME
from tests.unit.streaming.test_writes import files_added

INGESTED = datetime(2026, 11, 3, 10, 15, 31, tzinfo=UTC)
BY_TYPE: dict[EventType, Event] = {event.event_type: event for event in ALL_EVENTS}
SILVER_SEVEN = (*SILVER_TABLES, SILVER_QUARANTINE)
DLQ_SCHEMA = "key STRING, value BINARY, headers ARRAY<STRUCT<key: STRING, value: BINARY>>"


# --- fakes -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class FakeContext:
    """What ``write_silver_batch`` and ``start_silver`` may use of a context, on local paths."""

    root: Path
    settings: StreamingSettings
    kafka: Any = field(default_factory=lambda: SimpleNamespace(bootstrap_servers="nowhere:9092"))
    checkpoint_prefix: str = "_checkpoints"

    def uri(self, spec: TableSpec) -> str:
        return str(self.root / spec.name)

    def checkpoint(self, name: str) -> str:
        return str(self.root / self.checkpoint_prefix / name)


class CapturedDlq:
    """A ``publish_dlq`` that collects what it is given (the batch is unpersisted afterwards)."""

    def __init__(self) -> None:
        self.calls: list[list[dict[str, Any]]] = []
        self.schemas: list[StructType] = []

    def __call__(self, rows: DataFrame, ctx: StreamingContext) -> None:
        self.schemas.append(rows.schema)
        self.calls.append(rows.toArrow().to_pylist())

    @property
    def rows(self) -> list[dict[str, Any]]:
        return [row for call in self.calls for row in call]


# --- Bronze-shaped input ---------------------------------------------------------------------


@dataclass(frozen=True)
class Record:
    """One Kafka record as Bronze stores it; only what the tests vary is a field."""

    value: bytes
    key: str
    offset: int
    kafka_timestamp: datetime = INGESTED
    headers: tuple[tuple[str, str], ...] | None = (("event_type", "x"), ("producer_id", "t"))
    topic: str = "ev.telemetry.heartbeat"


def bronze_rows(spark: SparkSession, records: list[Record]) -> DataFrame:
    rows = [
        (
            r.topic,
            1,
            r.offset,
            r.kafka_timestamp,
            0,
            r.key,
            r.value,
            None if r.headers is None else list(r.headers),
            INGESTED,
            INGESTED.date(),
        )
        for r in records
    ]
    return spark.createDataFrame(rows, cast(StructType, StructType.fromDDL(BRONZE_DDL)))


def decode(spark: SparkSession, records: list[Record]) -> DataFrame:
    return bronze_rows(spark, records).mapInArrow(decode_arrow_batches, decoded_schema())


def event(event_type: EventType, **updates: Any) -> Event:
    """The factory event of ``event_type`` with a fresh ``event_id`` (the factories share one)."""
    return BY_TYPE[event_type].model_copy(update={"event_id": uuid4(), **updates})


def without(document: Event, name: str) -> bytes:
    data = json.loads(encode_event(document))
    del data[name]
    return json.dumps(data).encode()


def replaced(document: Event, **values: Any) -> bytes:
    return json.dumps({**json.loads(encode_event(document)), **values}).encode()


#: One rejected record per contract reason, with the value that causes it.
REJECTED: dict[ContractErrorReason, bytes] = {
    ContractErrorReason.INVALID_JSON: b'{"event_id": "truncated',
    ContractErrorReason.VALIDATION_FAILED: without(BY_TYPE[EventType.Heartbeat], "event_id"),
    ContractErrorReason.UNSUPPORTED_SCHEMA_VERSION: replaced(
        BY_TYPE[EventType.Heartbeat], schema_version="9.0"
    ),
    ContractErrorReason.UNKNOWN_EVENT_TYPE: replaced(
        BY_TYPE[EventType.Heartbeat], event_type="BootNotification"
    ),
}


def mixed_records() -> tuple[list[Record], dict[EventType, int]]:
    """The six event types (two meter values) and the four rejected records, offsets 0..10."""
    events = [event(t) for t in EventType] + [event(EventType.MeterValues)]
    values = [encode_event(e) for e in events] + list(REJECTED.values())
    records = [Record(value=v, key=f"key-{i}", offset=i) for i, v in enumerate(values)]
    expected = {t: 1 for t in EventType} | {EventType.MeterValues: 2}
    return records, expected


# --- the lake --------------------------------------------------------------------------------


@pytest.fixture
def ctx(tmp_path: Path, streaming_settings: StreamingSettings) -> FakeContext:
    return FakeContext(tmp_path, streaming_settings)


@pytest.fixture
def lake(spark: SparkSession, ctx: FakeContext) -> FakeContext:
    """The seven Silver tables, empty, under ``tmp_path``."""
    for spec in SILVER_SEVEN:
        ensure_table(spark, ctx.uri(spec), spec)
    return ctx


def counts(spark: SparkSession, ctx: FakeContext) -> dict[str, int]:
    return {
        spec.name: spark.read.format("delta").load(ctx.uri(spec)).count() for spec in SILVER_SEVEN
    }


def versions(spark: SparkSession, ctx: FakeContext) -> dict[str, int]:
    """The latest commit version of each table: an empty write would still add one."""
    return {
        spec.name: cast(int, DeltaTable.forPath(spark, ctx.uri(spec)).history(1).first()["version"])
        for spec in SILVER_SEVEN
    }


def shape(schema: StructType) -> list[tuple[str, str]]:
    """Names, types and order; nullability is not part of what these tests compare."""
    return [(f.name, f.dataType.simpleString()) for f in schema.fields]


def as_context(ctx: FakeContext) -> StreamingContext:
    return cast(StreamingContext, ctx)


# --- write_silver_batch ----------------------------------------------------------------------


@dataclass(frozen=True)
class MixedRun:
    """A mixed batch written as batch 0, replayed as batch 0, then written as batch 1."""

    records: list[Record]
    expected: dict[str, int]
    after_first: dict[str, int]
    after_replay: dict[str, int]
    after_next: dict[str, int]
    reasons: set[str]
    dlq: CapturedDlq
    lake: FakeContext


@pytest.fixture(scope="module")
def mixed(
    spark: SparkSession,
    streaming_settings: StreamingSettings,
    tmp_path_factory: pytest.TempPathFactory,
) -> MixedRun:
    """Run the sequence once per module: every Delta write of it costs about a second."""
    lake = FakeContext(tmp_path_factory.mktemp("mixed"), streaming_settings)
    for spec in SILVER_SEVEN:
        ensure_table(spark, lake.uri(spec), spec)
    records, by_type = mixed_records()
    batch = decode(spark, records)
    dlq = CapturedDlq()

    write_silver_batch(batch, 0, as_context(lake), publish_dlq=dlq)
    after_first = counts(spark, lake)
    reasons = {
        row.reason for row in spark.read.format("delta").load(lake.uri(SILVER_QUARANTINE)).collect()
    }
    write_silver_batch(batch, 0, as_context(lake), publish_dlq=dlq)  # a replayed batch
    after_replay = counts(spark, lake)
    write_silver_batch(batch, 1, as_context(lake), publish_dlq=dlq)

    expected = {SILVER_BY_TYPE[t].name: n for t, n in by_type.items()} | {
        SILVER_QUARANTINE.name: len(REJECTED)
    }
    after_next = counts(spark, lake)
    return MixedRun(records, expected, after_first, after_replay, after_next, reasons, dlq, lake)


def test_a_mixed_batch_fills_the_seven_tables(mixed: MixedRun) -> None:
    assert mixed.after_first == mixed.expected
    assert mixed.reasons == set(ContractErrorReason)


def test_a_replayed_batch_id_adds_nothing_and_the_next_one_adds_again(mixed: MixedRun) -> None:
    assert mixed.after_replay == mixed.expected
    assert mixed.after_next == {name: 2 * n for name, n in mixed.expected.items()}
    # The DLQ is at least once: the replay of batch 0 published its records again.
    assert len(mixed.dlq.calls) == 3


def test_the_dlq_gets_each_rejected_record_with_its_key_value_and_headers_plus_the_reason(
    mixed: MixedRun,
) -> None:
    call = mixed.dlq.calls[0]
    rejected = {r.key: r for r in mixed.records if r.value in REJECTED.values()}
    assert sorted(row["key"] for row in call) == sorted(rejected)
    reason_of = {value: reason for reason, value in REJECTED.items()}
    for row in call:
        record = rejected[row["key"]]
        assert row["value"] == record.value
        assert record.headers is not None
        assert row["headers"] == [
            *({"key": k, "value": v.encode()} for k, v in record.headers),
            {"key": "x-dlq-reason", "value": reason_of[record.value].value.encode()},
            {"key": "x-dlq-source", "value": f"{record.topic}/1/{record.offset}".encode()},
        ]
    assert shape(mixed.dlq.schemas[0]) == shape(StructType.fromDDL(DLQ_SCHEMA))


def test_a_batch_without_rejected_records_never_touches_the_quarantine_or_the_dlq(
    spark: SparkSession, lake: FakeContext
) -> None:
    records = [
        Record(encode_event(event(EventType.Heartbeat)), "a", 0),
        Record(encode_event(event(EventType.MeterValues)), "b", 1),
    ]
    before = versions(spark, lake)
    dlq = CapturedDlq()

    write_silver_batch(decode(spark, records), 0, as_context(lake), publish_dlq=dlq)

    assert dlq.calls == []
    after = versions(spark, lake)
    changed = {name for name in after if after[name] != before[name]}
    assert changed == {
        SILVER_BY_TYPE[EventType.Heartbeat].name,
        SILVER_BY_TYPE[EventType.MeterValues].name,
    }


def test_a_new_checkpoint_location_writes_batch_ids_again(
    spark: SparkSession, mixed: MixedRun
) -> None:
    # Resetting the checkpoint (another prefix) restarts the batch ids at 0: Delta must not skip
    # them as replays of the old query's batches. ``mixed`` already wrote batch 0 (and proved its
    # replay adds nothing); batch 0 again under a new prefix must add one more record.
    records = [Record(REJECTED[ContractErrorReason.INVALID_JSON], "k", 0)]
    reset = replace(mixed.lake, checkpoint_prefix="_checkpoints-2")
    before = counts(spark, mixed.lake)[SILVER_QUARANTINE.name]

    write_silver_batch(decode(spark, records), 0, as_context(reset), publish_dlq=CapturedDlq())

    assert txn_app_id(as_context(mixed.lake)) != txn_app_id(as_context(reset))
    assert counts(spark, mixed.lake)[SILVER_QUARANTINE.name] == before + 1


def test_the_txn_app_id_follows_the_silver_checkpoint_name(lake: FakeContext) -> None:
    # Silver alone is reset by renaming its checkpoint: Bronze's (same prefix) is untouched.
    renamed = replace(
        lake, settings=lake.settings.model_copy(update={"silver_checkpoint_name": "silver-2"})
    )

    assert txn_app_id(as_context(lake)) == f"silver@{lake.checkpoint('silver')}"
    assert txn_app_id(as_context(renamed)) == f"silver@{lake.checkpoint('silver-2')}"


def test_a_batch_of_rejected_records_only_writes_the_quarantine(
    spark: SparkSession, lake: FakeContext
) -> None:
    records = [Record(v, f"k{i}", i) for i, v in enumerate(REJECTED.values())]
    before = versions(spark, lake)
    dlq = CapturedDlq()

    write_silver_batch(decode(spark, records), 7, as_context(lake), publish_dlq=dlq)

    after = versions(spark, lake)
    assert {name for name in after if after[name] != before[name]} == {SILVER_QUARANTINE.name}
    assert len(dlq.rows) == len(REJECTED)


def test_an_empty_batch_writes_nothing(spark: SparkSession, lake: FakeContext) -> None:
    before = versions(spark, lake)
    dlq = CapturedDlq()

    write_silver_batch(decode(spark, []), 3, as_context(lake), publish_dlq=dlq)

    assert versions(spark, lake) == before
    assert dlq.calls == []


def test_the_batch_is_unpersisted_even_when_a_write_fails(
    spark: SparkSession, ctx: FakeContext
) -> None:
    # The DLQ raises after the quarantine write: whatever fails, the cached batch is released.
    records = [Record(REJECTED[ContractErrorReason.INVALID_JSON], "k", 0)]
    batch = decode(spark, records)

    def broken(rows: DataFrame, _ctx: StreamingContext) -> None:
        assert batch.is_cached
        raise RuntimeError("kafka is down")

    with pytest.raises(RuntimeError, match="kafka is down"):
        write_silver_batch(batch, 0, as_context(ctx), publish_dlq=broken)

    assert not batch.is_cached


def test_each_table_of_a_batch_gets_one_file_per_partition(
    spark: SparkSession, lake: FakeContext
) -> None:
    # The deduplication leaves the batch in several Spark partitions: each append still adds one
    # file per value of its table's partition column.
    records, _ = mixed_records()
    batch = decode(spark, records).repartition(4)

    write_silver_batch(batch, 0, as_context(lake), publish_dlq=CapturedDlq())

    expected = {spec.name: {str(EVENT_TIME.date()): 1} for spec in SILVER_TABLES} | {
        SILVER_QUARANTINE.name: {str(INGESTED.date()): 1}
    }
    assert {spec.name: files_added(lake.uri(spec)) for spec in SILVER_SEVEN} == expected


# --- concurrent writes ----------------------------------------------------------------------


def test_the_appends_of_a_batch_run_at_the_same_time(
    spark: SparkSession, lake: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Two tables: each append waits for the other at a barrier, so sequential writes would time out.
    barrier = threading.Barrier(2, timeout=60)
    seen: list[tuple[str, str]] = []
    original = silver_query._append

    def append(rows: DataFrame, ctx: StreamingContext, spec: TableSpec, batch_id: int) -> None:
        barrier.wait()
        seen.append((spec.name, threading.current_thread().name))
        original(rows, ctx, spec, batch_id)

    monkeypatch.setattr(silver_query, "_append", append)
    records = [
        Record(encode_event(event(EventType.Heartbeat)), "a", 0),
        Record(REJECTED[ContractErrorReason.INVALID_JSON], "b", 1),
    ]
    dlq = CapturedDlq()

    write_silver_batch(decode(spark, records), 0, as_context(lake), publish_dlq=dlq)

    assert {name for name, _ in seen} == {
        SILVER_BY_TYPE[EventType.Heartbeat].name,
        SILVER_QUARANTINE.name,
    }
    assert len({thread for _, thread in seen}) == 2
    assert threading.current_thread().name not in {thread for _, thread in seen}
    assert counts(spark, lake)[SILVER_QUARANTINE.name] == 1
    assert len(dlq.rows) == 1


def test_a_failed_append_fails_the_batch_before_the_dlq(
    spark: SparkSession, lake: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The replay of the batch is safe: the tables that committed skip it by txnVersion.
    original = silver_query._append

    def append(rows: DataFrame, ctx: StreamingContext, spec: TableSpec, batch_id: int) -> None:
        if spec == SILVER_BY_TYPE[EventType.Heartbeat]:
            raise RuntimeError("the store is down")
        original(rows, ctx, spec, batch_id)

    monkeypatch.setattr(silver_query, "_append", append)
    records = [
        Record(encode_event(event(EventType.Heartbeat)), "a", 0),
        Record(REJECTED[ContractErrorReason.INVALID_JSON], "b", 1),
    ]
    batch = decode(spark, records)
    dlq = CapturedDlq()

    with pytest.raises(RuntimeError, match="the store is down"):
        write_silver_batch(batch, 0, as_context(lake), publish_dlq=dlq)

    assert dlq.calls == []
    assert not batch.is_cached


def test_a_replay_after_a_partial_failure_completes_the_batch_and_adds_nothing_twice(
    spark: SparkSession, lake: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Batch 0 fails on Heartbeat after the quarantine may have committed; Structured Streaming
    # replays batch 0: what committed is skipped by txnVersion, the rest is written once.
    original = silver_query._append
    failing = {SILVER_BY_TYPE[EventType.Heartbeat].name}
    quarantine_committed = threading.Event()

    def append(rows: DataFrame, ctx: StreamingContext, spec: TableSpec, batch_id: int) -> None:
        if spec.name in failing:
            assert quarantine_committed.wait(60)  # the quarantine commits first
            raise RuntimeError("the store is down")
        original(rows, ctx, spec, batch_id)
        if spec == SILVER_QUARANTINE:
            quarantine_committed.set()

    monkeypatch.setattr(silver_query, "_append", append)
    records = [
        Record(encode_event(event(EventType.Heartbeat)), "a", 0),
        Record(REJECTED[ContractErrorReason.INVALID_JSON], "b", 1),
    ]
    batch = decode(spark, records)
    dlq = CapturedDlq()

    with pytest.raises(RuntimeError, match="the store is down"):
        write_silver_batch(batch, 0, as_context(lake), publish_dlq=dlq)
    assert counts(spark, lake)[SILVER_QUARANTINE.name] == 1
    assert counts(spark, lake)[SILVER_BY_TYPE[EventType.Heartbeat].name] == 0
    assert dlq.calls == []

    failing.clear()
    write_silver_batch(batch, 0, as_context(lake), publish_dlq=dlq)  # the replay
    after_replay = versions(spark, lake)
    write_silver_batch(batch, 0, as_context(lake), publish_dlq=dlq)  # and once more

    expected = {spec.name: 0 for spec in SILVER_SEVEN} | {
        SILVER_QUARANTINE.name: 1,
        SILVER_BY_TYPE[EventType.Heartbeat].name: 1,
    }
    assert counts(spark, lake) == expected
    assert versions(spark, lake) == after_replay  # the second replay committed nothing
    assert len(dlq.calls) == 2  # the DLQ is at least once: one per successful attempt


def test_the_batch_is_counted_in_one_job_without_distinct_or_is_empty(
    spark: SparkSession, lake: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbidden(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("the batch is counted with one groupBy")

    monkeypatch.setattr(DataFrame, "distinct", forbidden)
    monkeypatch.setattr(DataFrame, "isEmpty", forbidden)
    records, expected = mixed_records()

    write_silver_batch(decode(spark, records), 0, as_context(lake), publish_dlq=CapturedDlq())

    assert counts(spark, lake)[SILVER_QUARANTINE.name] == len(REJECTED)
    for event_type, n in expected.items():
        assert counts(spark, lake)[SILVER_BY_TYPE[event_type].name] == n


class FakeLocalProperties:
    """Thread-local properties like a ``SparkContext``'s, recorded per thread."""

    def __init__(self, caller: dict[str, str]) -> None:
        self.caller = threading.current_thread().name
        self.by_thread: dict[str, dict[str, str]] = {self.caller: dict(caller)}
        self.lock = threading.Lock()

    def getLocalProperty(self, key: str) -> str | None:
        with self.lock:
            return self.by_thread.get(threading.current_thread().name, {}).get(key)

    def setLocalProperty(self, key: str, value: str) -> None:
        with self.lock:
            self.by_thread.setdefault(threading.current_thread().name, {})[key] = value


def recording(seen: list[str], context: FakeLocalProperties, name: str) -> Callable[[], None]:
    def write() -> None:
        pool = context.getLocalProperty("spark.scheduler.pool")
        seen.append(f"{name}@{pool}@{context.getLocalProperty('spark.jobGroup.id')}")

    return write


def test_each_writer_thread_runs_in_the_silver_pool_with_the_batch_s_job_group() -> None:
    caller = {"spark.jobGroup.id": "run-7", "spark.job.description": "batch 3"}
    context = FakeLocalProperties(caller)
    seen: list[str] = []

    run_writes(context, [recording(seen, context, n) for n in ("a", "b", "c")])

    assert SILVER_POOL == QUERY_NAME == "silver"
    assert sorted(seen) == ["a@silver@run-7", "b@silver@run-7", "c@silver@run-7"]
    writers = {name: props for name, props in context.by_thread.items() if name != context.caller}
    assert writers
    for props in writers.values():
        assert props == {**caller, "spark.scheduler.pool": "silver"}
    assert context.by_thread[context.caller] == caller  # the caller's thread is left as it was


def test_only_the_job_properties_the_caller_has_are_carried_over() -> None:
    context = FakeLocalProperties({"spark.sql.execution.id": "12"})

    run_writes(context, [lambda: None])

    assert "spark.sql.execution.id" not in INHERITED_PROPERTIES
    (writer,) = [props for name, props in context.by_thread.items() if name != context.caller]
    assert writer == {"spark.scheduler.pool": "silver"}


def test_the_writers_are_at_most_four_threads() -> None:
    context = FakeLocalProperties({})
    threads: set[str] = set()
    lock = threading.Lock()

    def write() -> None:
        with lock:
            threads.add(threading.current_thread().name)

    run_writes(context, [write] * 7)

    assert MAX_PARALLEL_WRITES == 4
    assert 1 <= len(threads) <= 4


def test_a_failed_write_raises_the_first_error_and_skips_the_writes_not_started() -> None:
    context = FakeLocalProperties({})
    ran: list[str] = []

    def broken() -> None:
        raise ValueError("first")

    def later() -> None:
        ran.append("later")

    with pytest.raises(ValueError, match="first"):
        run_writes(context, [broken, later, later], max_workers=1)

    assert ran == []


def test_no_writes_start_no_thread() -> None:
    context = FakeLocalProperties({})

    run_writes(context, [])

    assert list(context.by_thread) == [context.caller]


@pytest.mark.parametrize("value", ["false", "FALSE", "False"])
def test_the_writes_refuse_to_run_without_pinned_threads(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    """Without PySpark's pinned-thread mode the writer threads would share JVM threads and the
    pool and job group they set would leak between them."""
    monkeypatch.setenv("PYSPARK_PIN_THREAD", value)
    ran: list[str] = []

    with pytest.raises(RuntimeError, match="PYSPARK_PIN_THREAD"):
        run_writes(FakeLocalProperties({}), [lambda: ran.append("x")])

    assert ran == []


def test_the_writes_refuse_a_gateway_that_does_not_pin_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pyspark import SparkContext

    monkeypatch.delenv("PYSPARK_PIN_THREAD", raising=False)
    monkeypatch.setattr(SparkContext, "_gateway", object())

    with pytest.raises(RuntimeError, match="pinned-thread"):
        run_writes(FakeLocalProperties({}), [lambda: None])


def test_the_writes_accept_pinned_threads_and_no_gateway_yet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from py4j.clientserver import ClientServer
    from pyspark import SparkContext

    monkeypatch.setenv("PYSPARK_PIN_THREAD", "true")
    pinned = object.__new__(ClientServer)  # never started: only its type matters
    for gateway in (None, pinned):
        monkeypatch.setattr(SparkContext, "_gateway", gateway)
        run_writes(FakeLocalProperties({}), [lambda: None])


# --- dlq_rows and the Kafka publish ----------------------------------------------------------


def test_dlq_rows_have_the_shape_the_kafka_sink_requires(spark: SparkSession) -> None:
    rejected = decode(spark, [Record(b"{", "k", 0)])

    assert shape(dlq_rows(rejected).schema) == shape(StructType.fromDDL(DLQ_SCHEMA))


def test_a_record_without_headers_still_gets_the_reason_and_source_headers(
    spark: SparkSession,
) -> None:
    rejected = decode(spark, [Record(b"{", "k", 0, headers=None), Record(b"[", "j", 1, headers=())])

    rows = dlq_rows(rejected).toArrow().to_pylist()

    def added(offset: int) -> list[dict[str, Any]]:
        return [
            {"key": "x-dlq-reason", "value": b"INVALID_JSON"},
            {"key": "x-dlq-source", "value": f"ev.telemetry.heartbeat/1/{offset}".encode()},
        ]

    assert [row["headers"] for row in rows] == [added(0), added(1)]


class FakeWriter:
    """Records the calls of ``DataFrame.write`` instead of reaching Kafka."""

    def __init__(self, rows: DataFrame) -> None:
        self.rows = rows
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def format(self, name: str) -> FakeWriter:
        self.calls.append(("format", (name,)))
        return self

    def option(self, key: str, value: str) -> FakeWriter:
        self.calls.append(("option", (key, value)))
        return self

    def options(self, **values: str) -> FakeWriter:
        for item in values.items():
            self.option(*item)
        return self

    def save(self) -> None:
        self.calls.append(("save", ()))


def test_publish_dlq_kafka_writes_the_rows_to_the_dead_letter_topic(
    spark: SparkSession, ctx: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    writers: list[FakeWriter] = []

    def write(self: DataFrame) -> FakeWriter:
        writers.append(FakeWriter(self))
        return writers[-1]

    rows = dlq_rows(decode(spark, [Record(b"{", "k", 0)]))
    monkeypatch.setattr(type(rows), "write", property(write))

    publish_dlq_kafka(rows, as_context(ctx))

    (writer,) = writers
    assert writer.rows is rows
    assert writer.calls == [
        ("format", ("kafka",)),
        *(("option", item) for item in kafka_client_options(as_context(ctx)).items()),
        ("option", ("topic", DLQ_TOPIC.name)),
        ("save", ()),
    ]


def test_write_silver_batch_publishes_to_kafka_by_default() -> None:
    default = inspect.signature(write_silver_batch).parameters["publish_dlq"].default

    assert default is publish_dlq_kafka


# --- the stream ------------------------------------------------------------------------------


def write_bronze_commit(spark: SparkSession, uri: str, records: list[Record]) -> None:
    """Append ``records`` to the Bronze table as one commit of exactly one file."""
    bronze_rows(spark, records).coalesce(1).write.format("delta").mode("append").save(uri)


def test_duplicates_collapse_and_events_older_than_the_watermark_drop_across_micro_batches(
    spark: SparkSession, lake: FakeContext
) -> None:
    """Three Bronze commits of one file each, read one per micro-batch.

    Spark filters late rows with the watermark of the previous micro-batch (since 3.4 every
    stateful operator does, so that chained ones agree); eviction uses the current one. A record
    is therefore dropped as late one micro-batch after the watermark passed it: ``early`` arrives
    in the batch right after the watermark first moves and still passes, ``stale`` one batch later
    is dropped. Both are two hours behind; the hourly backfill recovers what the stream drops.
    """
    ctx = FakeContext(
        lake.root, lake.settings.model_copy(update={"silver_max_files_per_trigger": 1})
    )
    bronze_uri = ctx.uri(BRONZE_EVENTS)
    ensure_table(spark, bronze_uri, BRONZE_EVENTS)
    t0 = EVENT_TIME
    first = [event(EventType.Heartbeat, event_time=t0 + timedelta(minutes=m)) for m in (0, 5, 10)]
    newest = t0 + timedelta(minutes=10)
    fresh = event(EventType.Heartbeat, event_time=newest + timedelta(minutes=1))
    early = event(EventType.Heartbeat, event_time=newest - timedelta(hours=2))
    stale = event(EventType.Heartbeat, event_time=newest - timedelta(hours=2))
    malformed = REJECTED[ContractErrorReason.INVALID_JSON]
    unknown = REJECTED[ContractErrorReason.UNKNOWN_EVENT_TYPE]

    def record(e: Event, offset: int) -> Record:
        return Record(encode_event(e), str(e.event_id), offset, kafka_timestamp=e.event_time)

    write_bronze_commit(spark, bronze_uri, [record(e, i) for i, e in enumerate(first)])
    write_bronze_commit(
        spark,
        bronze_uri,
        [
            record(first[1], 3),  # the same record again, as a duplicate fault sends it
            record(fresh, 4),
            Record(malformed, "bad", 5, kafka_timestamp=newest),
            # Rejected records have no event_id: their dedup key are the coordinates, so two
            # of them in one batch are both kept.
            Record(unknown, "worse", 9, kafka_timestamp=newest),
            record(early, 6),
        ],
    )
    write_bronze_commit(spark, bronze_uri, [record(stale, 7), record(first[0], 8)])
    dlq = CapturedDlq()

    query = (
        decoded_stream(bronze_source(spark, as_context(ctx)), "1 hour")
        .writeStream.foreachBatch(
            lambda b, i: write_silver_batch(b, i, as_context(ctx), publish_dlq=dlq)
        )
        .option("checkpointLocation", ctx.checkpoint("dedup"))
        .trigger(availableNow=True)
        .start()
    )
    try:
        assert query.awaitTermination(120)
    finally:
        query.stop()

    batches = [p for p in query.recentProgress if p["numInputRows"] > 0]
    assert [p["numInputRows"] for p in batches] == [3, 5, 2]
    dropped = [p["stateOperators"][0]["numRowsDroppedByWatermark"] for p in batches]
    assert dropped == [0, 0, 1]
    heartbeats = spark.read.format("delta").load(ctx.uri(SILVER_BY_TYPE[EventType.Heartbeat]))
    ids = [UUID(row.event_id) for row in heartbeats.collect()]
    assert sorted(ids) == sorted([*(e.event_id for e in first), fresh.event_id, early.event_id])
    assert stale.event_id not in ids
    quarantine = spark.read.format("delta").load(ctx.uri(SILVER_QUARANTINE)).collect()
    rejected = {("bad", malformed), ("worse", unknown)}
    assert {(row.key, bytes(row.value)) for row in quarantine} == rejected
    assert len(quarantine) == 2
    assert {(row["key"], row["value"]) for row in dlq.rows} == rejected
    assert len(dlq.rows) == 2


def test_an_event_from_a_clock_in_the_future_never_advances_the_watermark(
    spark: SparkSession, lake: FakeContext
) -> None:
    """A valid event stamped ten years ahead (a mis-set charge-point clock) in the second commit.

    Its watermark time is its Kafka timestamp (``least`` of both), so the watermark stays with the
    ingestion clock: the ordinary events after it still land, and so does the future event itself,
    with its ``event_time`` untouched. Late rows are filtered with the watermark of the previous
    micro-batch, so a watermark moved by the second batch would only drop rows from the fourth
    one: that is why there are four commits.
    """
    ctx = FakeContext(
        lake.root, lake.settings.model_copy(update={"silver_max_files_per_trigger": 1})
    )
    bronze_uri = ctx.uri(BRONZE_EVENTS)
    ensure_table(spark, bronze_uri, BRONZE_EVENTS)
    t0 = EVENT_TIME
    first = [event(EventType.Heartbeat, event_time=t0 + timedelta(minutes=m)) for m in (0, 5)]
    future = event(EventType.Heartbeat, event_time=t0 + timedelta(days=3653))
    later = [event(EventType.Heartbeat, event_time=t0 + timedelta(minutes=m)) for m in (12, 13)]
    last = [event(EventType.Heartbeat, event_time=t0 + timedelta(minutes=m)) for m in (14, 15)]

    def record(e: Event, offset: int, ingested: datetime | None = None) -> Record:
        stamp = ingested if ingested is not None else e.event_time
        return Record(encode_event(e), str(e.event_id), offset, kafka_timestamp=stamp)

    write_bronze_commit(spark, bronze_uri, [record(e, i) for i, e in enumerate(first)])
    write_bronze_commit(spark, bronze_uri, [record(future, 2, t0 + timedelta(minutes=11))])
    write_bronze_commit(spark, bronze_uri, [record(e, 3 + i) for i, e in enumerate(later)])
    write_bronze_commit(spark, bronze_uri, [record(e, 5 + i) for i, e in enumerate(last)])
    dlq = CapturedDlq()

    query = (
        decoded_stream(bronze_source(spark, as_context(ctx)), "1 hour")
        .writeStream.foreachBatch(
            lambda b, i: write_silver_batch(b, i, as_context(ctx), publish_dlq=dlq)
        )
        .option("checkpointLocation", ctx.checkpoint("future"))
        .trigger(availableNow=True)
        .start()
    )
    try:
        assert query.awaitTermination(120)
    finally:
        query.stop()

    batches = [p for p in query.recentProgress if p["numInputRows"] > 0]
    assert [p["numInputRows"] for p in batches] == [2, 1, 2, 2]
    dropped = [p["stateOperators"][0]["numRowsDroppedByWatermark"] for p in batches]
    assert dropped == [0, 0, 0, 0]
    heartbeats = spark.read.format("delta").load(ctx.uri(SILVER_BY_TYPE[EventType.Heartbeat]))
    years = {UUID(row.event_id): row.event_time.year for row in heartbeats.collect()}
    assert sorted(years) == sorted(e.event_id for e in [*first, future, *later, *last])
    assert years[future.event_id] == future.event_time.year  # stored as sent, not clamped
    assert dlq.calls == []


def test_start_silver_runs_the_named_query_on_its_checkpoint(
    spark: SparkSession, lake: FakeContext
) -> None:
    ensure_table(spark, lake.uri(BRONZE_EVENTS), BRONZE_EVENTS)
    lake = replace(
        lake, settings=lake.settings.model_copy(update={"silver_checkpoint_name": "silver-2"})
    )

    query = start_silver(spark, as_context(lake))
    try:
        query.processAllAvailable()
        assert query.name == QUERY_NAME == "silver"
        assert query.isActive
    finally:
        query.stop()

    assert (Path(lake.checkpoint("silver-2")) / "metadata").is_file()
    assert not Path(lake.checkpoint("silver")).exists()
    assert query.exception() is None
