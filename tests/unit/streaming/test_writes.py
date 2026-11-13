"""The Delta appends of the streaming queries: one file per partition and commit, still idempotent.

A micro-batch reaches the writer split in several Spark partitions (Silver's deduplication shuffles
it into ``shuffle_partitions``), and a plain append writes one file per Spark partition and table
partition. The tests write 3 000 Silver heartbeats split in four Spark partitions, one in ten of
the day before, to local Delta tables, and read what the newest commit of the log added.
"""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any, cast

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from streamhouse.lakehouse.specs import CP_METRICS_1M, SILVER_HEARTBEATS, TableSpec
from streamhouse.lakehouse.tables import assert_compatible, ensure_table
from streamhouse.streaming.aggregations import cp_metrics_1m, write_closed_windows
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.writes import append_idempotent

TODAY = date(2026, 11, 12)
YESTERDAY = TODAY - timedelta(days=1)
ROWS = 3_000
#: How Silver's deduplication leaves a micro-batch: one Spark partition per shuffle partition.
SPARK_PARTITIONS = 4
APP_ID = "silver@_checkpoints/silver"


@dataclass(frozen=True)
class FakeContext:
    """What the writes use of a context, on local paths."""

    root: Path

    def uri(self, spec: TableSpec) -> str:
        return str(self.root / spec.name)

    def checkpoint(self, name: str) -> str:
        return str(self.root / "_checkpoints" / name)


def as_context(ctx: FakeContext) -> StreamingContext:
    return cast(StreamingContext, ctx)


@pytest.fixture
def ctx(tmp_path: Path) -> FakeContext:
    return FakeContext(tmp_path)


# --- the Delta log ---------------------------------------------------------------------------


def last_commit(uri: str) -> list[dict[str, Any]]:
    """The actions of the newest commit of the Delta table at ``uri``, one per line of its file."""
    log = sorted((Path(uri) / "_delta_log").glob("*.json"))[-1]
    return [json.loads(line) for line in log.read_text().splitlines()]


def files_added(uri: str) -> dict[str | None, int]:
    """How many files the newest commit at ``uri`` added to each value of its partition column."""
    added: Counter[str | None] = Counter()
    for action in last_commit(uri):
        if "add" in action:
            (value,) = action["add"]["partitionValues"].values()  # the table's one column
            added[value] += 1
    return dict(added)


def version(spark: SparkSession, uri: str) -> int:
    return cast(int, DeltaTable.forPath(spark, uri).history(1).first()["version"])


# --- input frames ----------------------------------------------------------------------------


def schema_of(spec: TableSpec) -> StructType:
    return cast(StructType, StructType.fromDDL(spec.schema_ddl))


def heartbeat(offset: int) -> dict[str, Any]:
    """A Silver heartbeat of ``TODAY``, or of ``YESTERDAY`` for one offset in ten (0, 10, 20…)."""
    day = YESTERDAY if offset % 10 == 0 else TODAY
    when = datetime.combine(day, time(12), tzinfo=UTC)
    return {
        "event_id": f"event-{offset}",
        "event_type": "Heartbeat",
        "schema_version": "1.0",
        "event_time": when,
        "produced_at": when,
        "charge_point_id": "CP-ES-MAD-0001",
        "region": "MAD",
        "topic": "ev.telemetry.heartbeat",
        "partition": 0,
        "offset": offset,
        "kafka_timestamp": when,
        "ingested_at": when,
        "processed_at": when,
        "event_date": day,
        "firmware_version": "1.4.2",
        "uptime_s": offset,
        "signal_dbm": -70,
    }


def heartbeats(spark: SparkSession) -> DataFrame:
    """``ROWS`` heartbeats in ``SPARK_PARTITIONS`` Spark partitions, as a deduplicated batch."""
    schema = schema_of(SILVER_HEARTBEATS)
    values = [heartbeat(offset) for offset in range(ROWS)]
    rows = [tuple(row.get(name) for name in schema.fieldNames()) for row in values]
    return spark.createDataFrame(rows, schema).repartition(SPARK_PARTITIONS)


def closed_windows(spark: SparkSession, minutes: int = 40) -> DataFrame:
    """``minutes`` closed 1-minute windows of one connector, all of ``TODAY``, in
    ``SPARK_PARTITIONS`` Spark partitions."""
    start = datetime.combine(TODAY, time(10), tzinfo=UTC)
    rows = [
        (
            "CP-ES-MAD-0001",
            1,
            start + timedelta(minutes=minute),
            start + timedelta(minutes=minute + 1),
            6,
            1_000 + 120 * minute,
            1_120 + 120 * minute,
            120,
            7_200.0,
            7_400.0,
            50.0,
            TODAY,
        )
        for minute in range(minutes)
    ]
    return spark.createDataFrame(rows, schema_of(CP_METRICS_1M)).repartition(SPARK_PARTITIONS)


# --- append_idempotent -----------------------------------------------------------------------


def test_an_append_writes_one_file_per_partition_and_commit(
    spark: SparkSession, ctx: FakeContext
) -> None:
    rows = heartbeats(spark)
    plain = FakeContext(ctx.root / "plain").uri(SILVER_HEARTBEATS)
    for uri in (ctx.uri(SILVER_HEARTBEATS), plain):
        ensure_table(spark, uri, SILVER_HEARTBEATS)

    append_idempotent(rows, as_context(ctx), SILVER_HEARTBEATS, app_id=APP_ID, batch_id=0)
    rows.write.format("delta").mode("append").save(plain)  # the same rows, a plain append

    assert files_added(ctx.uri(SILVER_HEARTBEATS)) == {str(TODAY): 1, str(YESTERDAY): 1}
    assert files_added(plain) == {str(TODAY): SPARK_PARTITIONS, str(YESTERDAY): SPARK_PARTITIONS}


def test_a_replayed_batch_is_still_skipped(spark: SparkSession, ctx: FakeContext) -> None:
    uri = ctx.uri(SILVER_HEARTBEATS)
    ensure_table(spark, uri, SILVER_HEARTBEATS)
    rows = heartbeats(spark)

    append_idempotent(rows, as_context(ctx), SILVER_HEARTBEATS, app_id=APP_ID, batch_id=7)
    append_idempotent(rows, as_context(ctx), SILVER_HEARTBEATS, app_id=APP_ID, batch_id=7)

    assert version(spark, uri) == 1  # version 0 is the creation: one commit for the two calls
    assert spark.read.format("delta").load(uri).count() == ROWS


def test_the_option_touches_neither_protocol_nor_metadata(
    spark: SparkSession, ctx: FakeContext
) -> None:
    uri = ctx.uri(SILVER_HEARTBEATS)
    ensure_table(spark, uri, SILVER_HEARTBEATS)

    append_idempotent(
        heartbeats(spark), as_context(ctx), SILVER_HEARTBEATS, app_id=APP_ID, batch_id=0
    )

    # Neither a metaData nor a protocol action: the writer option is not stored in the table.
    assert {kind for action in last_commit(uri) for kind in action} == {"add", "commitInfo", "txn"}
    properties = spark.sql(f"DESCRIBE DETAIL delta.`{uri}`").first()["properties"]
    assert properties == dict(SILVER_HEARTBEATS.properties)
    assert "delta.autoOptimize.optimizeWrite" not in properties
    assert_compatible(spark, uri)


def test_closed_windows_are_written_as_one_file_per_partition(
    spark: SparkSession, ctx: FakeContext
) -> None:
    uri = ctx.uri(CP_METRICS_1M)
    ensure_table(spark, uri, CP_METRICS_1M)

    write_closed_windows(
        closed_windows(spark), 0, as_context(ctx), CP_METRICS_1M, cp_metrics_1m.QUERY_NAME
    )

    assert files_added(uri) == {str(TODAY): 1}
