"""``charging_sessions``: one row per session, merged from the three Silver session tables.

The merges run on local Delta tables. A sequence of four micro-batches runs once per module and
the tests read the snapshots it took; the stream runs once per module too, over one-file commits
read with ``availableNow``. The retry and the session confs are checked with a fake ``DeltaTable``.
The lock shared with the compaction is checked with a stand-in merge, and then with a real merge
that asks for it while a real compaction holds it.
"""

from __future__ import annotations

import threading
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock
from urllib.parse import urlparse

import pytest
from delta.exceptions import (
    ConcurrentAppendException,
    ConcurrentDeleteDeleteException,
    ConcurrentDeleteReadException,
    ConcurrentTransactionException,
    ConcurrentWriteException,
    DeltaConcurrentModificationException,
    MetadataChangedException,
    ProtocolChangedException,
)
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from structlog.testing import capture_logs

from streamhouse.config import RESERVED_CHECKPOINT_NAMES, StreamingSettings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import (
    AGGREGATE_TABLES,
    CHARGING_SESSIONS,
    COMPAT_PROPERTIES,
    KNOWN_TABLES,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_SESSION_ENDED,
    SILVER_SESSION_STARTED,
    TableSpec,
)
from streamhouse.lakehouse.tables import assert_compatible, ensure_table
from streamhouse.streaming.aggregations import sessions
from streamhouse.streaming.aggregations.sessions import (
    CONFLICTS,
    MERGE_ATTEMPTS,
    MERGE_RETRY_WAITS_S,
    MERGE_WAIT_LOG_S,
    SESSIONS_MERGE_LOCK,
    TXN_APP_ID_CONF,
    TXN_VERSION_CONF,
    merge_sessions,
    session_rows,
    sessions_source,
    start_sessions,
    union_kinds,
)
from streamhouse.streaming.aggregations.site_power_15m import MissingReferenceError
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.maintenance import MaintenanceOps
from streamhouse.streaming.writes import txn_app_id
from tests.unit.streaming.test_writes import files_added

T0 = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
DAY = date(2026, 11, 6)
CP1 = "CP-ES-MAD-0001"
CP2 = "CP-ES-MAD-0002"
CP9 = "CP-ES-MAD-0099"  # not in the reference
S1, S2, S3, S4, S5, S6, S7, S8 = (f"00000000-0000-4000-8000-00000000000{i}" for i in range(1, 9))


@dataclass(frozen=True)
class FakeContext:
    """What the sessions query uses of a context, on local paths."""

    root: Path
    settings: StreamingSettings

    def uri(self, spec: TableSpec) -> str:
        return str(self.root / spec.name)

    def checkpoint(self, name: str) -> str:
        return str(self.root / "_checkpoints" / name)

    def reference_uri(self, table: str) -> str:
        return str(self.root / "reference" / table)


def as_context(ctx: FakeContext) -> StreamingContext:
    return cast(StreamingContext, ctx)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def utc(value: Any) -> Any:
    """A timestamp as collected (naive, in the local time zone of Python) back in UTC."""
    return value.astimezone(UTC) if isinstance(value, datetime) else value


def schema_of(spec: TableSpec) -> StructType:
    return cast(StructType, StructType.fromDDL(spec.schema_ddl))


def shape(schema: StructType) -> list[tuple[str, str]]:
    return [(f.name, f.dataType.simpleString()) for f in schema.fields]


def version(spark: SparkSession, uri: str) -> int:
    return cast(int, DeltaTable.forPath(spark, uri).history(1).first()["version"])


# --- Silver rows -----------------------------------------------------------------------------

_offsets = iter(range(1_000_000))


def silver_row(spec: TableSpec, event_type: str, cp: str, when: datetime, **payload: Any) -> Any:
    """A row of the Silver table ``spec``: the envelope of an event at ``cp`` and ``when``."""
    offset = next(_offsets)
    envelope = {
        "event_id": f"event-{offset}",
        "event_type": event_type,
        "schema_version": "1.0",
        "event_time": when,
        "produced_at": when,
        "charge_point_id": cp,
        "region": cp.split("-")[2],
        "connector_id": 1,
        "topic": "ev.sessions",
        "partition": 0,
        "offset": offset,
        "kafka_timestamp": when,
        "ingested_at": when,
        "processed_at": when,
        "event_date": when.date(),
    }
    values = {**envelope, **payload}
    return tuple(values.get(name) for name in schema_of(spec).fieldNames())


def started(session: str, cp: str, when: datetime, *, connector: int = 1) -> Any:
    return silver_row(
        SILVER_SESSION_STARTED,
        "SessionStarted",
        cp,
        when,
        connector_id=connector,
        session_id=session,
        driver_pseudo_id=f"driver-{session[-1]}",
        pepper_version=3,
        id_tag_type="RFID",
        meter_start_wh=1_000,
        tariff_id="TARIFF-AC",
    )


def ended(
    session: str, cp: str, when: datetime, started_at: datetime, *, connector: int = 1
) -> Any:
    return silver_row(
        SILVER_SESSION_ENDED,
        "SessionEnded",
        cp,
        when,
        connector_id=connector,
        session_id=session,
        driver_pseudo_id=f"driver-{session[-1]}",
        meter_stop_wh=13_345,
        stop_reason="EVDisconnected",
        started_at=started_at,
    )


def receipt(session: str, cp: str, when: datetime, *, driver: str | None = None) -> Any:
    return silver_row(
        SILVER_PAYMENT_RECEIPTS,
        "PaymentReceipt",
        cp,
        when,
        receipt_id=f"receipt-{session[-1]}",
        session_id=session,
        driver_pseudo_id=driver or f"driver-{session[-1]}",
        energy_kwh=Decimal("12.345"),
        tariff_id="TARIFF-AC",
        price_energy=Decimal("3.70"),
        price_time=Decimal("0.50"),
        price_total=Decimal("4.20"),
        currency="EUR",
        vat_rate=Decimal("0.2100"),
        payment_method="card",
        status="captured",
    )


def batch_of(
    spark: SparkSession,
    starts: Sequence[Any] = (),
    ends: Sequence[Any] = (),
    receipts: Sequence[Any] = (),
) -> DataFrame:
    """A micro-batch as :func:`sessions_source` gives it, from rows of the three tables."""
    frames = [
        spark.createDataFrame(list(rows), schema_of(spec))
        for rows, spec in (
            (starts, SILVER_SESSION_STARTED),
            (ends, SILVER_SESSION_ENDED),
            (receipts, SILVER_PAYMENT_RECEIPTS),
        )
    ]
    return union_kinds(*frames)


REFERENCE_DDL = "charge_point_id STRING, site_id STRING, region STRING, vendor STRING"
REFERENCE = [(CP1, "SITE-MAD-01", "MAD", "Vendor"), (CP2, "SITE-MAD-02", "MAD", "Vendor")]


def reference_frame(spark: SparkSession) -> DataFrame:
    frame = spark.createDataFrame(REFERENCE, cast(StructType, StructType.fromDDL(REFERENCE_DDL)))
    return frame.select("charge_point_id", "site_id", "region")


def write_reference(spark: SparkSession, ctx: FakeContext) -> None:
    reference_frame(spark).coalesce(1).write.mode("overwrite").parquet(
        ctx.reference_uri("charge_points")
    )


def table_rows(spark: SparkSession, uri: str) -> dict[str, dict[str, Any]]:
    rows = spark.read.format("delta").load(uri).collect()
    return {r.session_id: {k: utc(v) for k, v in r.asDict().items()} for r in rows}


# --- a sequence of micro-batches -------------------------------------------------------------

#: S3 ends before it starts: its end says it started at 23:59:59 on the 6th; its start event
#: carries a time two seconds later, already on the 7th. The first known value wins.
S3_STARTED_AT = datetime(2026, 11, 6, 23, 59, 59, tzinfo=UTC)
S3_START_EVENT = datetime(2026, 11, 7, 0, 0, 1, tzinfo=UTC)


@dataclass
class Merged:
    ctx: FakeContext
    after: list[dict[str, dict[str, Any]]] = field(default_factory=list)
    versions: list[int] = field(default_factory=list)
    replayed: tuple[int, dict[str, dict[str, Any]]] | None = None
    after_empty: int | None = None


@pytest.fixture(scope="module")
def merged(
    spark: SparkSession,
    streaming_settings: StreamingSettings,
    tmp_path_factory: pytest.TempPathFactory,
) -> Merged:
    """Four micro-batches merged into one table, a snapshot of it after each.

    0. S1 starts at CP1; S3 ends before its start arrives; S4 ends with no start ever (warm start);
       S6's receipt comes before its start and end; S7's receipt comes and nothing else ever does;
    1. S1 ends and its receipt comes; S3's start arrives;
    2. S2 starts late, at CP2; S6's start arrives;
    3. S5, at a charge point the reference lacks, starts, ends and is paid in the same batch; its
       end says it started a second later than its start event, and its receipt names another
       pseudonym (as after a pepper rotation): the start's values win.
    """
    ctx = FakeContext(tmp_path_factory.mktemp("sessions"), streaming_settings)
    uri = ctx.uri(CHARGING_SESSIONS)
    ensure_table(spark, uri, CHARGING_SESSIONS)
    reference = reference_frame(spark)
    batches = [
        batch_of(
            spark,
            starts=[started(S1, CP1, at(0))],
            ends=[
                ended(S3, CP2, S3_STARTED_AT + timedelta(minutes=30), S3_STARTED_AT),
                ended(S4, CP1, at(20), at(-30), connector=2),
            ],
            receipts=[receipt(S6, CP2, at(50)), receipt(S7, CP1, at(55))],
        ),
        batch_of(
            spark,
            starts=[started(S3, CP2, S3_START_EVENT)],
            ends=[ended(S1, CP1, at(45), at(0))],
            receipts=[receipt(S1, CP1, at(46))],
        ),
        batch_of(spark, starts=[started(S2, CP2, at(5)), started(S6, CP2, at(10))]),
        batch_of(
            spark,
            starts=[started(S5, CP9, at(1))],
            ends=[ended(S5, CP9, at(31), at(1) + timedelta(seconds=1))],
            receipts=[receipt(S5, CP9, at(32), driver="driver-rotated")],
        ),
    ]
    run = Merged(ctx)
    for batch_id, batch in enumerate(batches):
        merge_sessions(batch, batch_id, as_context(ctx), reference)
        run.after.append(table_rows(spark, uri))
        run.versions.append(version(spark, uri))
    # The replay of the last batch after a crash may even carry more rows: Delta skips it as
    # already committed. Then an empty batch, which commits nothing.
    replay = batches[-1].unionByName(batch_of(spark, starts=[started(S8, CP1, at(2))]))
    merge_sessions(replay, len(batches) - 1, as_context(ctx), reference)
    run.replayed = (version(spark, uri), table_rows(spark, uri))
    merge_sessions(batches[0].limit(0), len(batches), as_context(ctx), reference)
    run.after_empty = version(spark, uri)
    return run


def test_one_row_per_session_with_the_fields_of_the_three_sources(merged: Merged) -> None:
    final = merged.after[-1]
    assert sorted(final) == [S1, S2, S3, S4, S5, S6, S7]
    s1 = dict(final[S1])
    assert isinstance(s1.pop("updated_at"), datetime)
    assert s1 == {
        "session_id": S1,
        "charge_point_id": CP1,
        "connector_id": 1,
        "region": "MAD",
        "site_id": "SITE-MAD-01",
        "driver_pseudo_id": "driver-1",
        "pepper_version": 3,
        "id_tag_type": "RFID",
        "tariff_id": "TARIFF-AC",
        "started_at": at(0),
        "ended_at": at(45),
        "stop_reason": "EVDisconnected",
        "meter_start_wh": 1_000,
        "meter_stop_wh": 13_345,
        "energy_kwh": Decimal("12.345"),
        "price_energy": Decimal("3.70"),
        "price_time": Decimal("0.50"),
        "price_total": Decimal("4.20"),
        "vat_rate": Decimal("0.2100"),
        "payment_method": "card",
        "payment_status": "captured",
        "receipt_id": "receipt-1",
        "start_date": DAY,
    }


def test_a_started_session_appears_at_once_and_is_completed_by_its_end(merged: Merged) -> None:
    first = merged.after[0][S1]
    assert (first["started_at"], first["ended_at"], first["receipt_id"]) == (at(0), None, None)
    assert merged.after[1][S1]["ended_at"] == at(45)
    assert merged.after[1][S1]["updated_at"] > first["updated_at"]


def test_a_late_start_of_another_session_adds_its_row_and_leaves_the_others(
    merged: Merged,
) -> None:
    s2 = merged.after[2][S2]
    assert (s2["site_id"], s2["started_at"], s2["ended_at"], s2["start_date"]) == (
        "SITE-MAD-02",
        at(5),
        None,
        DAY,
    )
    assert merged.after[2][S1] == merged.after[1][S1]


def test_an_end_before_its_start_inserts_a_partial_row_the_start_completes(
    merged: Merged,
) -> None:
    partial = merged.after[0][S3]
    assert (partial["started_at"], partial["start_date"]) == (S3_STARTED_AT, DAY)
    assert (partial["pepper_version"], partial["id_tag_type"], partial["meter_start_wh"]) == (
        None,
        None,
        None,
    )
    complete = merged.after[1][S3]
    assert (complete["pepper_version"], complete["id_tag_type"], complete["meter_start_wh"]) == (
        3,
        "RFID",
        1_000,
    )
    # the start event says 00:00:01 on the 7th: the time and the partition stay those of the end
    assert (complete["started_at"], complete["start_date"]) == (S3_STARTED_AT, DAY)
    assert complete["ended_at"] == S3_STARTED_AT + timedelta(minutes=30)


def test_an_orphan_end_stays_partial_with_the_start_time_it_carries(merged: Merged) -> None:
    s4 = merged.after[-1][S4]
    assert (s4["started_at"], s4["ended_at"], s4["start_date"]) == (at(-30), at(20), DAY)
    assert (s4["connector_id"], s4["site_id"], s4["pepper_version"]) == (2, "SITE-MAD-01", None)


def test_three_events_of_one_session_in_one_batch_make_one_complete_row(merged: Merged) -> None:
    s5 = merged.after[3][S5]
    # started_at is the start's event_time, not the end's copy a second off; the pseudonym is the
    # start's, not the receipt's
    assert (s5["started_at"], s5["ended_at"], s5["receipt_id"], s5["pepper_version"]) == (
        at(1),
        at(31),
        "receipt-5",
        3,
    )
    assert s5["driver_pseudo_id"] == "driver-5"
    assert len(merged.after[3]) == 7


def test_a_charge_point_absent_from_the_reference_keeps_its_session_without_a_site(
    merged: Merged,
) -> None:
    s5 = merged.after[3][S5]
    assert (s5["charge_point_id"], s5["region"], s5["site_id"]) == (CP9, "MAD", None)


RECEIPT_COLUMNS = (
    "receipt_id",
    "energy_kwh",
    "price_energy",
    "price_time",
    "price_total",
    "vat_rate",
    "payment_method",
    "payment_status",
    "tariff_id",
)


def test_a_receipt_first_row_has_its_charge_point_and_the_start_fills_the_rest(
    spark: SparkSession, merged: Merged
) -> None:
    first = merged.after[0][S6]
    assert (first["started_at"], first["start_date"], first["pepper_version"]) == (None, None, None)
    assert (first["charge_point_id"], first["connector_id"], first["region"], first["site_id"]) == (
        CP2,
        1,
        "MAD",
        "SITE-MAD-02",
    )
    filled = merged.after[2][S6]
    assert (filled["started_at"], filled["start_date"]) == (at(10), DAY)
    assert (filled["pepper_version"], filled["id_tag_type"], filled["meter_start_wh"]) == (
        3,
        "RFID",
        1_000,
    )
    assert {c: filled[c] for c in RECEIPT_COLUMNS} == {c: first[c] for c in RECEIPT_COLUMNS}
    # the update moved the row out of the NULL partition by rewriting files, not with a DV
    (fill,) = (
        DeltaTable.forPath(spark, merged.ctx.uri(CHARGING_SESSIONS))
        .history()
        .where(f"version = {merged.versions[2]}")
        .collect()
    )
    assert fill["operation"] == "MERGE"
    assert int(fill["operationMetrics"]["numTargetRowsUpdated"]) == 1
    assert int(fill["operationMetrics"]["numTargetDeletionVectorsAdded"]) == 0


def test_an_orphan_receipt_stays_in_the_null_partition_with_its_charge_point(
    merged: Merged,
) -> None:
    s7 = merged.after[-1][S7]
    assert (s7["started_at"], s7["start_date"], s7["receipt_id"]) == (None, None, "receipt-7")
    assert (s7["charge_point_id"], s7["site_id"]) == (CP1, "SITE-MAD-01")


def test_each_non_empty_batch_is_one_commit(merged: Merged) -> None:
    assert merged.versions == [1, 2, 3, 4]  # version 0 is the creation


def test_the_merged_table_stays_readable_by_duckdb_without_deletion_vectors(
    spark: SparkSession, merged: Merged
) -> None:
    uri = merged.ctx.uri(CHARGING_SESSIONS)
    protocol = assert_compatible(spark, uri)

    assert (protocol.min_reader, protocol.min_writer) == (1, 2)
    assert "deletionVectors" not in protocol.features
    history = DeltaTable.forPath(spark, uri).history().collect()
    merges = [h for h in history if h["operation"] == "MERGE"]
    assert len(merges) == 4
    assert any(int(h["operationMetrics"]["numTargetRowsUpdated"]) > 0 for h in merges)
    assert all(
        int(h["operationMetrics"].get("numTargetDeletionVectorsAdded", "0")) == 0 for h in merges
    )
    # DuckDB reads every row, the one in the NULL start_date partition included
    expected = sorted(
        (r.session_id, r.start_date)
        for r in spark.read.format("delta").load(uri).select("session_id", "start_date").collect()
    )
    con = duck.connect()
    try:
        read = con.execute(
            "SELECT session_id, start_date FROM delta_scan(?) ORDER BY session_id", [uri]
        ).fetchall()
        rows = duck.count_rows(con, uri)
    finally:
        con.close()
    assert rows == len(expected) == 7
    assert sorted(read) == expected
    assert (S7, None) in read


def test_the_merged_table_has_the_schema_of_the_spec(spark: SparkSession, merged: Merged) -> None:
    table = spark.read.format("delta").load(merged.ctx.uri(CHARGING_SESSIONS))

    assert shape(table.schema) == shape(schema_of(CHARGING_SESSIONS))


def test_the_session_confs_are_unset_after_a_merge(spark: SparkSession, merged: Merged) -> None:
    assert spark.conf.get(TXN_APP_ID_CONF, None) is None
    assert spark.conf.get(TXN_VERSION_CONF, None) is None


def test_a_merge_still_adds_one_file_per_partition(
    spark: SparkSession, tmp_path: Path, streaming_settings: StreamingSettings
) -> None:
    # The appends' writer option does not reach the MERGE, which already writes one file per
    # partition it inserts into.
    ctx = FakeContext(tmp_path, streaming_settings)
    uri = ctx.uri(CHARGING_SESSIONS)
    ensure_table(spark, uri, CHARGING_SESSIONS)
    next_day = at(24 * 60)
    batch = batch_of(
        spark,
        starts=[started(S1, CP1, at(0)), started(S2, CP2, at(5)), started(S3, CP1, next_day)],
    )

    merge_sessions(batch, 0, as_context(ctx), reference_frame(spark))

    metrics = DeltaTable.forPath(spark, uri).history(1).first()["operationMetrics"]
    assert int(metrics["numTargetFilesAdded"]) == 2
    assert files_added(uri) == {str(DAY): 1, str(next_day.date()): 1}


# --- the pure transform ----------------------------------------------------------------------


def test_session_rows_have_exactly_the_columns_and_types_of_the_spec(spark: SparkSession) -> None:
    batch = batch_of(spark, starts=[started(S1, CP1, at(0))], receipts=[receipt(S2, CP1, at(1))])

    rows = session_rows(batch, reference_frame(spark))

    assert shape(rows.schema) == shape(schema_of(CHARGING_SESSIONS))
    assert rows.count() == 2


def test_a_reference_listing_a_charge_point_twice_does_not_duplicate_the_session(
    spark: SparkSession,
) -> None:
    # MERGE rejects two source rows for one target row; the join must not create them.
    batch = batch_of(spark, starts=[started(S1, CP1, at(0))])
    twice = reference_frame(spark).unionByName(reference_frame(spark))

    assert session_rows(batch, twice).count() == 1


# --- idempotency -----------------------------------------------------------------------------


def test_a_replayed_batch_id_changes_nothing_and_the_next_one_merges(merged: Merged) -> None:
    # each batch of the fixture adds one commit; the replay of the last one and an empty batch none
    assert merged.versions == [1, 2, 3, 4]
    assert merged.replayed == (merged.versions[-1], merged.after[-1])
    assert merged.after_empty == merged.versions[-1]


# --- the confs and the retry, with a fake DeltaTable -----------------------------------------


@dataclass
class FakeMerge:
    """A ``DeltaTable`` whose ``execute`` raises ``errors`` in turn, recording the confs it saw."""

    spark: SparkSession
    errors: list[BaseException]
    seen: list[tuple[str | None, str | None]] = field(default_factory=list)
    forPath: MagicMock = field(default_factory=MagicMock)

    def __post_init__(self) -> None:
        builder = self.forPath.return_value.alias.return_value.merge.return_value
        builder.whenMatchedUpdate.return_value.whenNotMatchedInsertAll.return_value.execute = (
            self.execute
        )

    def execute(self) -> None:
        self.seen.append(
            (
                self.spark.conf.get(TXN_APP_ID_CONF, None),
                self.spark.conf.get(TXN_VERSION_CONF, None),
            )
        )
        if self.errors:
            raise self.errors.pop(0)


def conflict(kind: type[Exception] = ConcurrentDeleteReadException) -> Exception:
    return kind(message="a concurrent OPTIMIZE removed a file this merge read")


@pytest.fixture
def one_session(spark: SparkSession) -> DataFrame:
    return batch_of(spark, starts=[started(S1, CP1, at(0))])


def test_the_confs_tie_the_merge_to_the_query_and_the_batch_and_are_unset_after_a_failure(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
) -> None:
    ctx = as_context(FakeContext(tmp_path, streaming_settings))
    fake = FakeMerge(spark, [RuntimeError("the object store is gone")])
    monkeypatch.setattr(sessions, "DeltaTable", fake)
    sleeps: list[float] = []

    with pytest.raises(RuntimeError, match="object store"):
        merge_sessions(one_session, 7, ctx, reference_frame(spark), sleep=sleeps.append)

    assert fake.seen == [(txn_app_id(ctx, "charging_sessions"), "7")]
    assert (
        txn_app_id(ctx, "charging_sessions")
        == f"charging_sessions@{ctx.checkpoint('charging_sessions')}"
    )
    assert sleeps == []  # not a conflict: no retry
    assert spark.conf.get(TXN_APP_ID_CONF, None) is None
    assert spark.conf.get(TXN_VERSION_CONF, None) is None


def test_a_commit_conflict_is_retried_with_backoff_keeping_the_confs(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
) -> None:
    ctx = as_context(FakeContext(tmp_path, streaming_settings))
    fake = FakeMerge(spark, [conflict(), conflict(ConcurrentAppendException)])
    monkeypatch.setattr(sessions, "DeltaTable", fake)
    sleeps: list[float] = []

    with capture_logs() as logs:
        merge_sessions(one_session, 3, ctx, reference_frame(spark), sleep=sleeps.append)

    app_id = txn_app_id(ctx, "charging_sessions")
    assert fake.seen == [(app_id, "3")] * 3
    assert sleeps == [1, 2]
    assert spark.conf.get(TXN_APP_ID_CONF, None) is None
    retries = [log for log in logs if log["event"] == "merge_conflict_retry"]
    assert [(r["log_level"], r["query"], r["attempt"], r["error"]) for r in retries] == [
        ("warning", "charging_sessions", 1, "ConcurrentDeleteReadException"),
        ("warning", "charging_sessions", 2, "ConcurrentAppendException"),
    ]


def test_a_conflict_on_every_attempt_is_raised_after_the_last_one(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
) -> None:
    ctx = as_context(FakeContext(tmp_path, streaming_settings))
    fake = FakeMerge(spark, [conflict() for _ in range(4)])
    monkeypatch.setattr(sessions, "DeltaTable", fake)
    sleeps: list[float] = []

    with pytest.raises(ConcurrentDeleteReadException):
        merge_sessions(one_session, 0, ctx, reference_frame(spark), sleep=sleeps.append)

    assert len(fake.seen) == MERGE_ATTEMPTS == 3
    assert sleeps == list(MERGE_RETRY_WAITS_S[: MERGE_ATTEMPTS - 1]) == [1, 2]
    assert len(fake.errors) == 1
    assert spark.conf.get(TXN_APP_ID_CONF, None) is None
    assert spark.conf.get(TXN_VERSION_CONF, None) is None


def test_every_delta_commit_conflict_but_a_duplicate_writer_is_retried() -> None:
    # In Python the conflict classes are siblings, not subclasses of the base one: all are listed.
    # ConcurrentTransactionException is not one of them: see the test below.
    assert ConcurrentTransactionException not in CONFLICTS
    assert set(CONFLICTS) == {
        DeltaConcurrentModificationException,
        ConcurrentWriteException,
        MetadataChangedException,
        ProtocolChangedException,
        ConcurrentAppendException,
        ConcurrentDeleteReadException,
        ConcurrentDeleteDeleteException,
    }


def test_another_writer_with_the_same_txn_app_id_is_raised_at_once_and_logged(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
) -> None:
    # A retry would find the (app id, version) committed by the other writer and be skipped
    # silently, losing this batch's rows.
    ctx = as_context(FakeContext(tmp_path, streaming_settings))
    fake = FakeMerge(spark, [conflict(ConcurrentTransactionException), conflict()])
    monkeypatch.setattr(sessions, "DeltaTable", fake)
    sleeps: list[float] = []

    with capture_logs() as logs, pytest.raises(ConcurrentTransactionException):
        merge_sessions(one_session, 4, ctx, reference_frame(spark), sleep=sleeps.append)

    assert len(fake.seen) == 1
    assert sleeps == []
    (logged,) = [log for log in logs if log["event"] == "merge_duplicate_writer"]
    assert (logged["log_level"], logged["query"], logged["batch_id"]) == (
        "error",
        "charging_sessions",
        4,
    )
    assert "same txnAppId" in logged["detail"]
    assert "not retried" in logged["detail"]
    assert not [log for log in logs if log["event"] == "merge_conflict_retry"]
    assert spark.conf.get(TXN_APP_ID_CONF, None) is None
    assert spark.conf.get(TXN_VERSION_CONF, None) is None


def test_an_empty_batch_neither_reads_the_reference_nor_merges(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
) -> None:
    fake = FakeMerge(spark, [])
    monkeypatch.setattr(sessions, "DeltaTable", fake)

    # no reference was written: reading it would raise MissingReferenceError
    merge_sessions(one_session.limit(0), 0, as_context(FakeContext(tmp_path, streaming_settings)))

    assert fake.seen == []


def test_without_a_reference_frame_the_batch_reads_the_current_reference(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
) -> None:
    ctx = FakeContext(tmp_path, streaming_settings)
    fake = FakeMerge(spark, [])
    monkeypatch.setattr(sessions, "DeltaTable", fake)

    with pytest.raises(MissingReferenceError):
        merge_sessions(one_session, 0, as_context(ctx))
    write_reference(spark, ctx)
    merge_sessions(one_session, 0, as_context(ctx))

    assert len(fake.seen) == 1


# --- the lock shared with the compaction -----------------------------------------------------


class SignallingLock:
    """A lock that tells, through ``waiting``, that a thread has asked for it.

    The test takes it first with :meth:`hold`, which does not tell.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.waiting = threading.Event()

    def hold(self) -> None:
        self._lock.acquire()

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        self.waiting.set()
        return self._lock.acquire(blocking, timeout)

    def release(self) -> None:
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *_exc: object) -> None:
        self.release()


class SteppingClock:
    """A monotonic clock, in seconds, that moves only when the test advances it."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def waits_logged(logs: list[dict[str, Any]]) -> list[tuple[str, str, int, int]]:
    return [
        (log["log_level"], log["query"], log["batch_id"], log["waited_ms"])
        for log in logs
        if log["event"] == "merge_waited_for_compaction"
    ]


# A wait is logged from MERGE_WAIT_LOG_S (one second) on.
@pytest.mark.parametrize(("held_s", "logged_ms"), [(1.1, [1100]), (0.9, [])])
def test_a_merge_waits_while_the_sessions_lock_is_held(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
    held_s: float,
    logged_ms: list[int],
) -> None:
    ctx = as_context(FakeContext(tmp_path, streaming_settings))
    merged = threading.Event()
    monkeypatch.setattr(sessions, "_merge", lambda *_args: merged.set())
    lock, clock = SignallingLock(), SteppingClock()
    reference = reference_frame(spark)
    lock.hold()  # a compaction of the table is running
    before_waits = sessions.merge_lock_waits()
    worker = threading.Thread(
        target=merge_sessions,
        args=(one_session, 5, ctx, reference),
        kwargs={"lock": lock, "clock": clock},
        daemon=True,
    )
    with capture_logs() as logs:
        worker.start()
        try:
            assert lock.waiting.wait(30)  # the merge has asked for the lock...
            assert not merged.is_set()  # ...and waits for it without merging
            clock.advance(held_s)  # while the compaction goes on for held_s seconds
        finally:
            lock.release()
        worker.join(30)
        assert not worker.is_alive()
        assert merged.is_set()  # the lock free, it merged

        merged.clear()
        merge_sessions(one_session, 6, ctx, reference, lock=lock, clock=clock)  # with no wait
        assert merged.is_set()

    assert MERGE_WAIT_LOG_S == 1.0
    assert waits_logged(logs) == [("info", "charging_sessions", 5, ms) for ms in logged_ms]
    assert sessions.merge_lock_waits() - before_waits == len(logged_ms)


def test_the_sessions_lock_is_released_when_the_merge_fails(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
    one_session: DataFrame,
) -> None:
    ctx = as_context(FakeContext(tmp_path, streaming_settings))
    held: list[bool] = []

    def merge_that_loses(*_args: Any) -> None:
        held.append(SESSIONS_MERGE_LOCK.locked())
        raise conflict()

    monkeypatch.setattr(sessions, "_merge", merge_that_loses)
    waits: list[tuple[float, bool]] = []

    with pytest.raises(ConcurrentDeleteReadException):
        merge_sessions(
            one_session,
            0,
            ctx,
            reference_frame(spark),
            sleep=lambda s: waits.append((s, SESSIONS_MERGE_LOCK.locked())),
        )

    # The default lock, held across the three attempts and the waits between them; then free.
    assert held == [True] * MERGE_ATTEMPTS
    assert waits == [(1, True), (2, True)]
    assert not SESSIONS_MERGE_LOCK.locked()


class StillClock:
    """The operations' clock: it stands at ``T0`` (their "today" is ``DAY``), recording sleeps."""

    def __init__(self) -> None:
        self.slept: list[float] = []

    def now(self) -> datetime:
        return T0

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)


#: The longest the test waits for a step of the other thread: a bound, never what decides.
STEP_CAP_S = 60


class SequencedLock:
    """The sessions lock of one compaction and one merge, made to overlap them.

    The compaction runs in the thread ``compactor``. Once it holds the lock, it keeps it until
    the merge has asked for it (``STEP_CAP_S`` at the most), so the merge asks while the
    compaction holds it. ``asked`` records, in order, who asked for it and who held it then.
    """

    def __init__(self, compactor: int) -> None:
        self._lock = threading.Lock()
        self._compactor = compactor
        self.holder: str | None = None
        self.asked: list[tuple[str, str | None]] = []
        self.compaction_holds = threading.Event()
        self.merge_asked = threading.Event()

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        who = "compaction" if threading.get_ident() == self._compactor else "merge"
        self.asked.append((who, self.holder))
        if who == "merge":
            self.merge_asked.set()
        acquired = self._lock.acquire(blocking, timeout)
        if acquired:
            self.holder = who
            if who == "compaction":
                self.compaction_holds.set()
                self.merge_asked.wait(STEP_CAP_S)
        return acquired

    def release(self) -> None:
        self.holder = None
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *_exc: object) -> None:
        self.release()


def opened_row(session: str, when: datetime) -> tuple[Any, ...]:
    """The row of a session started at ``CP1`` at ``when``, before anything else is known."""
    values = {
        "session_id": session,
        "charge_point_id": CP1,
        "started_at": when,
        "updated_at": when,
        "start_date": when.date(),
    }
    return tuple(values.get(n) for n in schema_of(CHARGING_SESSIONS).fieldNames())


def receipt_first_row(session: str, when: datetime) -> tuple[Any, ...]:
    """The row of a session known only by its receipt at ``when``: its ``start_date`` is NULL."""
    values = {
        "session_id": session,
        "charge_point_id": CP1,
        "receipt_id": f"receipt-{session}",
        "updated_at": when,
    }
    return tuple(values.get(n) for n in schema_of(CHARGING_SESSIONS).fieldNames())


#: The partition directory of the sessions whose start is not known yet.
NULL_START_DATE = "start_date=__HIVE_DEFAULT_PARTITION__"


def files_by_partition(spark: SparkSession, uri: str, version: int) -> Counter[str]:
    """The data files of the table at ``version``, counted by their partition directory."""
    files = spark.read.format("delta").option("versionAsOf", version).load(uri).inputFiles()
    return Counter(Path(urlparse(file).path).parent.name for file in files)


def test_merges_and_compactions_together_never_conflict(
    spark: SparkSession, tmp_path: Path, streaming_settings: StreamingSettings
) -> None:
    ctx = FakeContext(tmp_path, streaming_settings)
    uri = ctx.uri(CHARGING_SESSIONS)
    ensure_table(spark, uri, CHARGING_SESSIONS)
    # 50 sessions started today and 3 known only by their receipt (NULL start_date), each in one
    # append of a file per row: what the compaction gathers. From a single partition, the round
    # robin puts exactly one row in each partition of the repartition.
    seeds = [f"seed-{i:02d}" for i in range(50)]
    rows = [opened_row(seed, at(minute)) for minute, seed in enumerate(seeds)]
    seeded = spark.createDataFrame(rows, schema_of(CHARGING_SESSIONS))
    seeded.coalesce(1).repartition(50).write.format("delta").mode("append").save(uri)
    pending = [f"pending-{i}" for i in range(3)]
    rows = [receipt_first_row(session, at(minute)) for minute, session in enumerate(pending)]
    receipts = spark.createDataFrame(rows, schema_of(CHARGING_SESSIONS))
    receipts.coalesce(1).repartition(3).write.format("delta").mode("append").save(uri)
    assert files_by_partition(spark, uri, version(spark, uri)) == {
        f"start_date={DAY}": 50,
        NULL_START_DATE: 3,
    }
    # The merge starts a session and ends a seeded one: it rewrites a file the compaction gathers.
    opened = "opened-by-the-merge"
    batch = batch_of(
        spark, starts=[started(opened, CP2, at(60))], ends=[ended(seeds[0], CP1, at(90), at(0))]
    )
    reference = reference_frame(spark)
    lock = SequencedLock(threading.get_ident())
    slept: list[float] = []
    errors: list[BaseException] = []

    def merge() -> None:
        try:
            lock.compaction_holds.wait(STEP_CAP_S)  # it asks once the compaction holds the lock
            merge_sessions(batch, 0, as_context(ctx), reference, sleep=slept.append, lock=lock)
        except BaseException as error:  # reported by the test's thread
            errors.append(error)

    clock = StillClock()
    ops = MaintenanceOps(
        spark, as_context(ctx), clock=clock, sessions_lock=lock, monotonic=lambda: 0.0
    )
    worker = threading.Thread(target=merge, daemon=True)
    worker.start()
    try:
        result = ops.compact((CHARGING_SESSIONS,))
    finally:
        lock.compaction_holds.set()  # a compaction that never took the lock leaves no one waiting
        worker.join(2 * STEP_CAP_S)

    assert not worker.is_alive()
    assert errors == []
    # The merge asked for the lock while the compaction held it, so it read the table only after
    # the OPTIMIZE had committed; neither lost a conflict, and nobody retried.
    assert lock.asked == [("compaction", None), ("merge", "compaction")]
    history = {h["operation"]: h for h in DeltaTable.forPath(spark, uri).history().collect()}
    assert history["MERGE"]["readVersion"] >= history["OPTIMIZE"]["version"]
    # One file for today's sessions and one for the NULL start_date: the pass took both.
    counts = {"files_added": 2, "files_removed": 53, "files_considered": 53, "duration_ms": 0}
    assert result == {"charging_sessions": counts}
    assert files_by_partition(spark, uri, history["OPTIMIZE"]["version"]) == {
        f"start_date={DAY}": 1,
        NULL_START_DATE: 1,
    }
    assert slept == []
    assert clock.slept == []
    table = table_rows(spark, uri)
    assert sorted(table) == sorted([*seeds, *pending, opened])
    assert {s: table[s]["ended_at"] for s in seeds} == {
        s: at(90) if s == seeds[0] else None for s in seeds
    }
    assert {s: (table[s]["start_date"], table[s]["receipt_id"]) for s in pending} == {
        s: (None, f"receipt-{s}") for s in pending
    }
    assert table[opened]["started_at"] == at(60)
    assert_compatible(spark, uri)


# --- the stream ------------------------------------------------------------------------------


@dataclass
class SessionStream:
    ctx: FakeContext
    progress: list[dict[str, Any]]
    batches: dict[int, int] = field(default_factory=dict)
    table: dict[str, dict[str, Any]] = field(default_factory=dict)


@pytest.fixture(scope="module")
def session_stream(
    spark: SparkSession,
    streaming_settings: StreamingSettings,
    tmp_path_factory: pytest.TempPathFactory,
) -> SessionStream:
    """The three Silver tables as one-file commits, merged by the stream with ``availableNow``."""
    root = tmp_path_factory.mktemp("session-stream")
    ctx = FakeContext(
        root, streaming_settings.model_copy(update={"silver_max_files_per_trigger": 1})
    )
    for spec in (
        SILVER_SESSION_STARTED,
        SILVER_SESSION_ENDED,
        SILVER_PAYMENT_RECEIPTS,
        CHARGING_SESSIONS,
    ):
        ensure_table(spark, ctx.uri(spec), spec)
    write_reference(spark, ctx)
    commits = [
        (SILVER_SESSION_STARTED, [started(S1, CP1, at(0)), started(S2, CP2, at(2))]),
        (SILVER_SESSION_ENDED, [ended(S1, CP1, at(40), at(0))]),
        (SILVER_PAYMENT_RECEIPTS, [receipt(S1, CP1, at(41))]),
        (SILVER_SESSION_ENDED, [ended(S2, CP2, at(50), at(2))]),
    ]
    for spec, rows in commits:
        frame = spark.createDataFrame(rows, schema_of(spec))
        frame.coalesce(1).write.format("delta").mode("append").save(ctx.uri(spec))
    run = SessionStream(ctx, [])

    def merge(batch: DataFrame, batch_id: int) -> None:
        run.batches[batch_id] = batch.count()
        merge_sessions(batch, batch_id, as_context(ctx), reference_frame(spark))

    query = (
        sessions_source(spark, as_context(ctx))
        .writeStream.outputMode("append")
        .foreachBatch(merge)
        .option("checkpointLocation", ctx.checkpoint("session-stream"))
        .trigger(availableNow=True)
        .start()
    )
    try:
        assert query.awaitTermination(120)
    finally:
        query.stop()
    run.progress = [cast(dict[str, Any], p) for p in query.recentProgress]
    run.table = table_rows(spark, ctx.uri(CHARGING_SESSIONS))
    return run


def test_the_stream_merges_the_three_tables_into_one_row_per_session(
    session_stream: SessionStream,
) -> None:
    assert sorted(session_stream.table) == [S1, S2]
    s1 = session_stream.table[S1]
    assert (s1["started_at"], s1["ended_at"], s1["receipt_id"], s1["site_id"]) == (
        at(0),
        at(40),
        "receipt-1",
        "SITE-MAD-01",
    )
    assert session_stream.table[S2]["ended_at"] == at(50)
    assert sum(session_stream.batches.values()) == 5
    # one file per source and batch: the four commits of the three tables take two batches,
    # and the progress of each lists the three sources
    busy = [p for p in session_stream.progress if p["numInputRows"] > 0]
    assert len(busy) == 2
    assert all(len(p["sources"]) == 3 for p in busy)
    assert [n for n in session_stream.batches.values() if n] == [4, 1]


@pytest.mark.usefixtures("spark")  # the column functions of the source need a session
def test_start_sessions_runs_the_named_query_on_its_checkpoint(
    tmp_path: Path, streaming_settings: StreamingSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The builder chain, on a mock session (the stream itself runs in ``session_stream``).
    spark = MagicMock()
    ctx = FakeContext(tmp_path, streaming_settings.model_copy(update={"trigger_seconds": 7}))
    merges: list[tuple[Any, int, Any]] = []
    monkeypatch.setattr(sessions, "merge_sessions", lambda b, i, c: merges.append((b, i, c)))

    start_sessions(spark, as_context(ctx))

    calls = [str(c) for c in spark.readStream.mock_calls]
    writer = next(c for c in spark.readStream.mock_calls if "writeStream.outputMode" in str(c))
    assert "outputMode('append')" in str(writer)
    assert any("queryName('charging_sessions')" in c for c in calls)
    checkpoint = ctx.checkpoint("charging_sessions")
    assert any(f"option('checkpointLocation', '{checkpoint}')" in c for c in calls)
    assert any("trigger(processingTime='7 seconds')" in c for c in calls)
    assert any(c.endswith(".start()") for c in calls)
    (each_batch,) = (
        call.args[0] for call in spark.readStream.mock_calls if call[0].endswith(".foreachBatch")
    )
    each_batch("batch", 3)
    assert merges == [("batch", 3, ctx)]
    assert sessions.QUERY_NAME == "charging_sessions"


# --- the spec and the registries -------------------------------------------------------------


def test_the_sessions_table_is_a_start_date_partitioned_duckdb_table_under_aggregates() -> None:
    assert CHARGING_SESSIONS.name == "charging_sessions"
    assert CHARGING_SESSIONS.path == "aggregates/charging_sessions"
    assert CHARGING_SESSIONS.partition_by == ("start_date",)
    assert CHARGING_SESSIONS.properties == COMPAT_PROPERTIES
    assert CHARGING_SESSIONS.z_order == ("driver_pseudo_id",)
    assert AGGREGATE_TABLES[-1] is CHARGING_SESSIONS
    assert CHARGING_SESSIONS in KNOWN_TABLES
    assert dict(shape(schema_of(CHARGING_SESSIONS)))["pepper_version"] == "bigint"


def test_the_sessions_checkpoint_name_is_reserved() -> None:
    assert sessions.QUERY_NAME in RESERVED_CHECKPOINT_NAMES
