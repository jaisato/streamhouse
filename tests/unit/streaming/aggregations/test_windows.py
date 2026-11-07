"""The two windowed aggregations: 1-minute metrics per connector and 15-minute power per site.

The pure functions are checked on static frames; the streams on local Delta tables written as
one-file commits and read one file per micro-batch with ``availableNow``, as Silver's tests do.
Every Delta write costs about a second, so each stream runs once per module and the tests read
what it recorded.
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from streamhouse.config import RESERVED_CHECKPOINT_NAMES, StreamingSettings
from streamhouse.lakehouse.specs import (
    COMPAT_PROPERTIES,
    CP_METRICS_1M,
    SILVER_METER_VALUES,
    SITE_POWER_15M,
    TableSpec,
)
from streamhouse.lakehouse.tables import assert_compatible, ensure_table
from streamhouse.streaming.aggregations import cp_metrics_1m, site_power_15m
from streamhouse.streaming.aggregations.cp_metrics_1m import (
    assigned_watermark,
    cp_metrics,
    meter_source,
    start_cp_metrics,
    write_cp_metrics_batch,
)
from streamhouse.streaming.aggregations.site_power_15m import (
    MissingReferenceError,
    charge_points_reference,
    check_reference,
    metrics_source,
    site_power,
    site_rows,
    start_site_power,
    write_site_power_batch,
)
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.writes import txn_app_id

T0 = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
DAY = date(2026, 11, 6)
CP1 = "CP-ES-MAD-0001"
CP2 = "CP-ES-MAD-0002"
CP3 = "CP-ES-BCN-0001"
CP9 = "CP-ES-MAD-0099"  # not in the reference


@dataclass(frozen=True)
class FakeContext:
    """What the aggregation queries use of a context, on local paths."""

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


def one_file_ctx(root: Path, settings: StreamingSettings) -> FakeContext:
    return FakeContext(root, settings.model_copy(update={"silver_max_files_per_trigger": 1}))


def shape(schema: StructType) -> list[tuple[str, str]]:
    """Names, types and order; nullability is not part of what these tests compare."""
    return [(f.name, f.dataType.simpleString()) for f in schema.fields]


def spec_shape(spec: TableSpec) -> list[tuple[str, str]]:
    return shape(cast(StructType, StructType.fromDDL(spec.schema_ddl)))


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def seconds(count: float) -> timedelta:
    return timedelta(seconds=count)


def utc(value: Any) -> Any:
    """A timestamp as collected (naive, in the local time zone of Python) back in UTC."""
    return value.astimezone(UTC) if isinstance(value, datetime) else value


def rows_of(frame: DataFrame) -> list[tuple[Any, ...]]:
    """The rows of ``frame`` as sorted tuples, timestamps in UTC."""
    return sorted(tuple(utc(v) for v in row) for row in frame.collect())


def version(spark: SparkSession, uri: str) -> int:
    return cast(int, DeltaTable.forPath(spark, uri).history(1).first()["version"])


# --- input frames ----------------------------------------------------------------------------


@dataclass(frozen=True)
class Reading:
    """One meter reading as Silver stores it; only what the tests vary is a field."""

    charge_point_id: str
    connector_id: int
    event_time: datetime
    meter_wh: int
    power_w: float
    soc_pct: float | None = 50.0
    kafka_timestamp: datetime | None = None  # the event time unless given


def meter_rows(spark: SparkSession, readings: list[Reading]) -> DataFrame:
    rows = []
    for i, r in enumerate(readings):
        ingested = r.kafka_timestamp or r.event_time
        envelope = (
            f"event-{i}-{r.event_time.isoformat()}",
            "MeterValues",
            "1.0",
            r.event_time,
            r.event_time,
            r.charge_point_id,
            r.charge_point_id.split("-")[2],
            r.connector_id,
            "ev.telemetry.meter-values",
            0,
            i,
            ingested,
            ingested,
            ingested,
            r.event_time.date(),
        )
        payload = ("S-1", "D-1", r.meter_wh, r.power_w, 230.0, 32.0, r.soc_pct, 25.0)
        rows.append(envelope + payload)
    schema = cast(StructType, StructType.fromDDL(SILVER_METER_VALUES.schema_ddl))
    return spark.createDataFrame(rows, schema)


@dataclass(frozen=True)
class Bucket:
    """One ``cp_metrics_1m`` row; only what the tests vary is a field."""

    charge_point_id: str
    connector_id: int
    minute: int
    samples: int
    energy_wh: int
    avg_power_w: float


def metric_rows(spark: SparkSession, buckets: list[Bucket]) -> DataFrame:
    rows = [
        (
            b.charge_point_id,
            b.connector_id,
            at(b.minute),
            at(b.minute + 1),
            b.samples,
            0,
            b.energy_wh,
            b.energy_wh,
            b.avg_power_w,
            b.avg_power_w + 100,
            40.0,
            at(b.minute).date(),
        )
        for b in buckets
    ]
    return spark.createDataFrame(
        rows, cast(StructType, StructType.fromDDL(CP_METRICS_1M.schema_ddl))
    )


REFERENCE = [
    # charge_point_id, site_id, region and two of the columns the query does not need.
    (CP1, "SITE-MAD-01", "MAD", "Vendor", 22.0),
    (CP2, "SITE-MAD-01", "MAD", "Vendor", 50.0),
    (CP3, "SITE-BCN-01", "BCN", "Vendor", 11.0),
]
REFERENCE_DDL = (
    "charge_point_id STRING, site_id STRING, region STRING, vendor STRING, max_power_kw DOUBLE"
)


def reference_frame(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(REFERENCE, cast(StructType, StructType.fromDDL(REFERENCE_DDL)))


def write_reference(spark: SparkSession, ctx: FakeContext) -> None:
    reference_frame(spark).coalesce(1).write.mode("overwrite").parquet(
        ctx.reference_uri("charge_points")
    )


# --- cp_metrics on a static frame ------------------------------------------------------------

#: Two connectors over three minutes, in no particular order.
READINGS = [
    Reading(CP1, 1, at(0) + timedelta(seconds=40), 1_080, 7_400.0, soc_pct=None),  # SOC_NULL
    Reading(CP1, 1, at(0), 1_000, 7_000.0, soc_pct=20.0),
    Reading(CP1, 2, at(0) + timedelta(seconds=10), 5_000, 11_000.0, soc_pct=50.0),
    Reading(CP1, 1, at(0) + timedelta(seconds=20), 1_040, 7_200.0, soc_pct=21.0),
    Reading(CP1, 1, at(1) + timedelta(seconds=5), 1_120, 7_000.0, soc_pct=23.0),
    Reading(CP1, 1, at(2) + timedelta(seconds=30), 1_230, 6_000.0, soc_pct=25.5),
    Reading(CP1, 1, at(2) + timedelta(seconds=10), 1_200, 6_600.0, soc_pct=25.0),
    Reading(CP1, 2, at(2) + timedelta(seconds=50), 5_090, 10_000.0, soc_pct=None),
]


def test_cp_metrics_buckets_two_connectors_per_minute(spark: SparkSession) -> None:
    result = cp_metrics(meter_rows(spark, READINGS), "1 hour")

    assert rows_of(result) == [
        # The first bucket has no previous one: its energy is the counter difference within it
        # (80 Wh), not a sum of powers. The latest SOC is NULL (a SOC_NULL fault), so the last
        # one is the latest non-null: 21 %.
        (CP1, 1, at(0), at(1), 3, 1_000, 1_080, 80, 7_200.0, 7_400.0, 21.0, DAY),
        # the next buckets count from the end of the previous one: 1 120 - 1 080, 1 230 - 1 120
        (CP1, 1, at(1), at(2), 1, 1_120, 1_120, 40, 7_000.0, 7_000.0, 23.0, DAY),
        (CP1, 1, at(2), at(3), 2, 1_200, 1_230, 110, 6_300.0, 6_600.0, 25.5, DAY),
        # connector 2 is idle in minute 1: no row, and minute 2 counts within itself
        (CP1, 2, at(0), at(1), 1, 5_000, 5_000, 0, 11_000.0, 11_000.0, 50.0, DAY),
        # a bucket whose only SOC is NULL has no last SOC
        (CP1, 2, at(2), at(3), 1, 5_090, 5_090, 0, 10_000.0, 10_000.0, None, DAY),
    ]


def ten_second_series(
    start_wh: int, minutes: int, *, connector: int = 1, first: int = 0
) -> list[Reading]:
    """A charging connector read every 10 s from minute ``first``, the meter rising unevenly."""
    readings = []
    meter = start_wh
    for i in range(minutes * 6):
        readings.append(Reading(CP1, connector, at(first) + seconds(10 * i + 3), meter, 7_000.0))
        meter += 11 + i % 4
    return readings


def test_the_buckets_add_up_to_the_exact_energy_including_what_straddles_two_minutes(
    spark: SparkSession,
) -> None:
    readings = ten_second_series(10_000, 4)

    rows = rows_of(cp_metrics(meter_rows(spark, readings), "1 hour"))

    assert [r[2] for r in rows] == [at(m) for m in range(4)]
    assert sum(r[7] for r in rows) == readings[-1].meter_wh - readings[0].meter_wh
    # the first bucket counts within itself; every other one from the end of the previous one
    assert rows[0][7] == rows[0][6] - rows[0][5]
    for previous, row in itertools.pairwise(rows):
        assert row[7] == row[6] - previous[6]
        assert row[7] > row[6] - row[5]  # the increment across the boundary is not lost
    assert [r[4] for r in rows] == [6, 6, 6, 6]


def test_an_idle_minute_has_no_row_and_the_next_session_counts_within_its_first_minute(
    spark: SparkSession,
) -> None:
    before = ten_second_series(10_000, 2)
    after = ten_second_series(before[-1].meter_wh, 1, first=4)  # idle in minutes 2 and 3

    rows = rows_of(cp_metrics(meter_rows(spark, before + after), "1 hour"))

    assert [r[2] for r in rows] == [at(0), at(1), at(4)]
    assert rows[2][7] == rows[2][6] - rows[2][5]


def test_a_counter_reset_falls_back_to_the_minute_itself_and_is_never_negative(
    spark: SparkSession,
) -> None:
    readings = [
        Reading(CP1, 1, at(0) + seconds(10), 1_000, 7_000.0),
        Reading(CP1, 1, at(0) + seconds(50), 1_050, 7_000.0),
        Reading(CP1, 1, at(1) + seconds(10), 10, 7_000.0),  # the meter was replaced
        Reading(CP1, 1, at(1) + seconds(40), 30, 7_000.0),
    ]

    rows = rows_of(cp_metrics(meter_rows(spark, readings), "1 hour"))

    assert [(r[2], r[7]) for r in rows] == [(at(0), 50), (at(1), 20)]


def test_a_counter_reset_inside_a_minute_counts_from_the_reset_and_never_the_whole_range(
    spark: SparkSession,
) -> None:
    readings = [
        Reading(CP1, 1, at(0) + seconds(5), 1_000, 7_000.0),
        Reading(CP1, 1, at(0) + seconds(15), 1_020, 7_000.0),
        Reading(CP1, 1, at(0) + seconds(25), 5, 7_000.0),  # the meter was replaced
        Reading(CP1, 1, at(0) + seconds(35), 15, 7_000.0),
    ]

    (row,) = rows_of(cp_metrics(meter_rows(spark, readings), "1 hour"))

    # first and last readings, not min and max; the increase after the reset, never 1 015
    assert row[5:8] == (1_000, 15, 10)


@pytest.mark.parametrize(
    ("setting", "seconds_"),
    [("45 second", 105), ("10 minutes", 660), ("1 hour", 3_660), ("2 days", 172_860)],
)
def test_the_window_watermark_adds_the_minute_of_the_previous_reading_copies(
    setting: str, seconds_: int
) -> None:
    assert assigned_watermark(setting) == f"{seconds_} seconds"


def test_site_power_of_the_buckets_is_the_exact_energy_of_its_connectors(
    spark: SparkSession,
) -> None:
    # Two connectors of one site within the window from 10:00 (and the two before it).
    one = ten_second_series(10_000, 3)
    two = ten_second_series(50_000, 2, connector=2, first=1)
    buckets = cp_metrics(meter_rows(spark, one + two), "1 hour")

    rows = site_rows(site_power(buckets, "1 minute"), reference_frame(spark)).collect()

    window = next(r for r in rows if utc(r.window_start) == at(0))
    exact = (one[-1].meter_wh - one[0].meter_wh) + (two[-1].meter_wh - two[0].meter_wh)
    assert (window.energy_wh, window.active_connectors) == (exact, 2)


def test_cp_metrics_has_the_schema_of_the_table(spark: SparkSession) -> None:
    result = cp_metrics(meter_rows(spark, READINGS[:1]), "1 hour")

    assert shape(result.schema) == spec_shape(CP_METRICS_1M)


def test_cp_metrics_buckets_by_the_kafka_timestamp_when_the_device_clock_runs_ahead(
    spark: SparkSession,
) -> None:
    ahead = Reading(CP1, 1, at(5) + timedelta(seconds=10), 1_000, 7_000.0, kafka_timestamp=at(0))

    (row,) = cp_metrics(meter_rows(spark, [ahead]), "1 hour").collect()

    assert (utc(row.window_start), row.event_date) == (at(0), date(2026, 11, 6))


# --- cp_metrics as a stream ------------------------------------------------------------------


@dataclass
class CpStream:
    """The 1-minute stream run once over four Silver commits, with what each batch wrote."""

    ctx: FakeContext
    progress: list[dict[str, Any]]
    written: dict[int, list[datetime]] = field(default_factory=dict)
    table: list[tuple[Any, ...]] = field(default_factory=list)
    versions: int = 0


@pytest.fixture(scope="module")
def cp_stream(
    spark: SparkSession,
    streaming_settings: StreamingSettings,
    tmp_path_factory: pytest.TempPathFactory,
) -> CpStream:
    """Seven commits, watermark 1 hour, one commit per micro-batch.

    Each reading also feeds the next minute (as its previous reading), one minute later; the
    query adds that minute back to the watermark delay, so the watermark is the latest reading
    minus exactly one hour:

    1. two readings at 10:00 (minute 10:00 opens);
    2. a reading stamped 11:05:20 by a device whose clock runs 5 minutes ahead, ingested 11:00:20:
       with ``event_time`` the watermark would reach 10:05:20 and close 10:00; with the ingestion
       time it reaches 10:00:20 and closes nothing;
    3. a reading at 11:01:30: the watermark reaches 10:01:30 and minute 10:00 closes (10:01 holds
       only the previous reading of 10:00: no row);
    4. a reading at 12:02: minutes 11:00 (with the reading from the clock ahead) and 11:01 close.

    The same commit starts the hole of the double assignment, on connector 2 (CP2's readings only
    move the watermark; their minutes never close):

    4. connector 2 reads at 11:10:05 and 11:10:50 (100 and 120 Wh), 11:11:10 and 11:11:40 (140,
       160 Wh);
    5. CP2 at 12:11:35: the watermark reaches 11:11:35 and minute 11:10 closes;
    6. CP2 at 12:11:36: one more batch, because Spark filters late rows with the watermark of the
       batch before (and evicts with the current one);
    7. connector 2's late reading at 11:10:55 (130 Wh), with the watermark in [11:11, 11:12), the
       end of its minute plus a minute: its own copy is dropped and its previous-reading copy
       enters minute 11:11, which counts from it (160 - 130 instead of 160 - 120); and CP2 at
       12:13, which closes minute 11:11.
    """
    ctx = one_file_ctx(tmp_path_factory.mktemp("cp-stream"), streaming_settings)
    silver = ctx.uri(SILVER_METER_VALUES)
    ensure_table(spark, silver, SILVER_METER_VALUES)
    ensure_table(spark, ctx.uri(CP_METRICS_1M), CP_METRICS_1M)
    commits = [
        [
            Reading(CP1, 1, at(0) + timedelta(seconds=10), 100, 7_000.0),
            Reading(CP1, 1, at(0) + timedelta(seconds=30), 130, 7_200.0),
        ],
        [Reading(CP1, 1, at(65) + seconds(20), 500, 7_000.0, kafka_timestamp=at(60) + seconds(20))],
        [Reading(CP1, 1, at(61) + timedelta(seconds=30), 520, 7_000.0)],
        [
            Reading(CP1, 1, at(122), 900, 7_000.0),
            Reading(CP1, 2, at(70) + seconds(5), 100, 7_000.0),
            Reading(CP1, 2, at(70) + seconds(50), 120, 7_000.0),
            Reading(CP1, 2, at(71) + seconds(10), 140, 7_000.0),
            Reading(CP1, 2, at(71) + seconds(40), 160, 7_000.0),
        ],
        [Reading(CP2, 1, at(131) + seconds(35), 10, 7_000.0)],
        [Reading(CP2, 1, at(131) + seconds(36), 11, 7_000.0)],
        [
            Reading(CP1, 2, at(70) + seconds(55), 130, 7_000.0),
            Reading(CP2, 1, at(133), 12, 7_000.0),
        ],
    ]
    for readings in commits:
        meter_rows(spark, readings).coalesce(1).write.format("delta").mode("append").save(silver)
    run = CpStream(ctx, [])

    def write(batch: DataFrame, batch_id: int) -> None:
        run.written[batch_id] = sorted(utc(row.window_start) for row in batch.collect())
        write_cp_metrics_batch(batch, batch_id, as_context(ctx))

    query = (
        cp_metrics(meter_source(spark, as_context(ctx)), "1 hour")
        .writeStream.outputMode("append")
        .foreachBatch(write)
        .option("checkpointLocation", ctx.checkpoint("cp-stream"))
        .trigger(availableNow=True)
        .start()
    )
    try:
        assert query.awaitTermination(120)
    finally:
        query.stop()
    run.progress = [cast(dict[str, Any], p) for p in query.recentProgress]
    table = spark.read.format("delta").load(ctx.uri(CP_METRICS_1M))
    run.table = rows_of(table)
    run.versions = version(spark, ctx.uri(CP_METRICS_1M))
    return run


def test_the_clock_ahead_neither_advances_the_watermark_nor_closes_windows_nor_is_discarded(
    cp_stream: CpStream,
) -> None:
    by_batch = {p["batchId"]: p for p in cp_stream.progress}
    inputs = [p["numInputRows"] for p in cp_stream.progress if p["numInputRows"] > 0]
    assert inputs == [2, 1, 1, 5, 1, 1, 2]
    second = next(p for p in cp_stream.progress if p["numInputRows"] == 1)
    # After the batch with the reading from the clock ahead, the watermark is its ingestion time
    # minus one hour; the progress of the next batch reports it.
    after_second = by_batch[second["batchId"] + 1]
    assert after_second["eventTime"]["watermark"] == "2026-11-06T10:00:20.000Z"
    emitted = {batch_id: starts for batch_id, starts in cp_stream.written.items() if starts}
    # minute 10:00 is not written by (or right after) the batch of the clock ahead
    assert min(emitted) > second["batchId"] + 1
    assert list(emitted.values()) == [[at(0)], [at(60), at(61)], [at(70)], [at(71)]]
    # the reading from the clock ahead is counted, in the bucket of its ingestion time, and the
    # next minute counts from it
    ahead = next(row for row in cp_stream.table if row[1] == 1 and row[2] == at(60))
    assert (ahead[4], ahead[7]) == (1, 0)
    after_ahead = next(row for row in cp_stream.table if row[1] == 1 and row[2] == at(61))
    assert after_ahead[5:8] == (520, 520, 20)


def test_a_late_reading_in_the_band_after_its_minute_loses_one_sample_interval(
    cp_stream: CpStream,
) -> None:
    # Connector 2 (commits 4 to 7 of the fixture): the reading at 11:10:55 arrived with the
    # watermark at 11:11:35, within [end of its minute, end + 1 minute). Its minute was already
    # written without it; the next one counts from it. 10 Wh, one sample interval, are lost.
    rows = [row for row in cp_stream.table if row[1] == 2]
    assert [row[2:8] for row in rows] == [
        (at(70), at(71), 2, 100, 120, 20),
        (at(71), at(72), 2, 140, 160, 30),  # 160 - 130, not 160 - 120
    ]
    received = 160 - 100
    assert received - sum(row[7] for row in rows) == 10


def test_each_window_is_written_once_and_empty_batches_add_no_commit(
    cp_stream: CpStream,
) -> None:
    assert [row[1:3] for row in cp_stream.table] == [
        (1, at(0)),
        (1, at(60)),
        (1, at(61)),
        (2, at(70)),
        (2, at(71)),
    ]
    assert cp_stream.table[0] == (
        CP1,
        1,
        at(0),
        at(1),
        2,
        100,
        130,
        30,
        7_100.0,
        7_200.0,
        50.0,
        date(2026, 11, 6),
    )
    non_empty = [batch_id for batch_id, starts in cp_stream.written.items() if starts]
    assert len(cp_stream.written) > len(non_empty)  # most batches close no window
    assert cp_stream.versions == len(non_empty)  # version 0 is the creation


def test_the_cp_metrics_table_stays_readable_by_duckdb(
    spark: SparkSession, cp_stream: CpStream
) -> None:
    protocol = assert_compatible(spark, cp_stream.ctx.uri(CP_METRICS_1M))

    assert (protocol.min_reader, protocol.min_writer) == (1, 2)


# --- site_power on a static frame ------------------------------------------------------------

BUCKETS = [
    Bucket(CP1, 1, 0, samples=3, energy_wh=80, avg_power_w=7_200.0),
    Bucket(CP1, 2, 0, samples=1, energy_wh=0, avg_power_w=11_000.0),
    Bucket(CP2, 1, 1, samples=2, energy_wh=50, avg_power_w=3_000.0),
    Bucket(CP1, 1, 7, samples=1, energy_wh=30, avg_power_w=6_000.0),
    # minute 4 ends on a 5-minute boundary: windowing on window_end would move it
    Bucket(CP2, 1, 4, samples=1, energy_wh=20, avg_power_w=4_000.0),
    Bucket(CP3, 1, 0, samples=2, energy_wh=40, avg_power_w=5_000.0),
    Bucket(CP9, 1, 0, samples=5, energy_wh=999, avg_power_w=99_999.0),
]

MAD = "SITE-MAD-01"
BCN = "SITE-BCN-01"
#: What the buckets above give per 15-minute window sliding by 5 (CP9 is not in the reference):
#: the minutes 10:00-10:04 are in the windows from 9:50, 9:55 and 10:00, minute 10:07 in those
#: from 9:55, 10:00 and 10:05. The average is weighted by the samples of each bucket.
SITE_WINDOWS = [
    (BCN, "BCN", at(-10), at(5), 1, 5_000.0, 40),
    (BCN, "BCN", at(-5), at(10), 1, 5_000.0, 40),
    (BCN, "BCN", at(0), at(15), 1, 5_000.0, 40),
    (MAD, "MAD", at(-10), at(5), 3, 42_600 / 7, 150),
    (MAD, "MAD", at(-5), at(10), 3, 48_600 / 8, 180),
    (MAD, "MAD", at(0), at(15), 3, 48_600 / 8, 180),
    (MAD, "MAD", at(5), at(20), 1, 6_000.0, 30),
]


def site_tuples(rows: list[Any]) -> list[tuple[Any, ...]]:
    return sorted(
        (
            r.site_id,
            r.region,
            utc(r.window_start),
            utc(r.window_end),
            r.active_connectors,
            pytest.approx(r.avg_power_w),
            r.energy_wh,
        )
        for r in rows
    )


def test_site_power_keeps_per_charge_point_sums_and_its_set_of_connectors(
    spark: SparkSession,
) -> None:
    # The streaming stage: no reference, one row per charge point and window. CP1's two
    # connectors read in minute 0, which falls in the windows from 9:50, 9:55 and 10:00.
    result = site_power(metric_rows(spark, BUCKETS[:2] + BUCKETS[3:4]), "1 minute")

    rows = sorted(
        (
            r.charge_point_id,
            utc(r.window_start),
            utc(r.window_end),
            r.energy_wh,
            r.power_num,
            r.samples,
            sorted(r.connectors),
        )
        for r in result.collect()
    )
    assert rows == [
        (CP1, at(-10), at(5), 80, 3 * 7_200.0 + 11_000.0, 4, [1, 2]),
        (CP1, at(-5), at(10), 110, 3 * 7_200.0 + 11_000.0 + 6_000.0, 5, [1, 2]),
        (CP1, at(0), at(15), 110, 3 * 7_200.0 + 11_000.0 + 6_000.0, 5, [1, 2]),
        (CP1, at(5), at(20), 30, 6_000.0, 1, [1]),
    ]
    assert shape(result.schema) == [
        ("charge_point_id", "string"),
        ("window_start", "timestamp"),
        ("window_end", "timestamp"),
        ("energy_wh", "bigint"),
        ("power_num", "double"),
        ("samples", "bigint"),
        ("connectors", "array<int>"),
    ]


def test_site_rows_sum_per_site_with_a_sample_weighted_average_and_exact_connectors(
    spark: SparkSession,
) -> None:
    # The batch stage: CP9 is not in the reference and counts for no site; MAD's three
    # connectors (two of CP1, one of CP2) are counted exactly.
    per_cp = site_power(metric_rows(spark, BUCKETS), "1 minute")

    result = site_rows(per_cp, reference_frame(spark))

    rows = result.collect()
    assert site_tuples(rows) == SITE_WINDOWS
    assert {r.event_date for r in rows} == {date(2026, 11, 6)}
    assert shape(result.schema) == spec_shape(SITE_POWER_15M)


def test_a_reference_listing_a_charge_point_twice_counts_it_once(spark: SparkSession) -> None:
    per_cp = site_power(metric_rows(spark, BUCKETS[:1]), "1 minute")

    rows = site_rows(per_cp, reference_frame(spark).unionAll(reference_frame(spark))).collect()

    assert {(r.active_connectors, r.energy_wh) for r in rows} == {(1, 80)}


# --- site_power as a stream ------------------------------------------------------------------


#: The reference the producer exports after a restart with a higher ``--rate``: the same three
#: charge points, CP9 at a new site and a larger fleet, in a file of the same name, larger.
GROWN_REFERENCE = [
    *REFERENCE,
    (CP9, "SITE-MAD-02", "MAD", "Vendor", 22.0),
    *((f"CP-ES-ZZZ-{i:04d}", f"SITE-ZZZ-{i % 40:02d}", "ZZZ", "Vendor", 7.4) for i in range(3_000)),
]
MAD2 = "SITE-MAD-02"
#: What the stream below writes up to 10:45 (the windows whose closing a data batch guarantees):
#: the windows of ``BUCKETS`` without CP9, those of CP3's bucket at 10:25 and those of CP9's bucket
#: at 10:30, which closes after the reference gained CP9.
STREAM_WINDOWS = sorted(
    [
        *SITE_WINDOWS,
        *((BCN, "BCN", at(s), at(s + 15), 1, 1.0, 10) for s in (15, 20, 25)),
        *((MAD2, "MAD", at(s), at(s + 15), 1, 2_000.0, 60) for s in (20, 25, 30)),
    ]
)


def export_reference(ctx: FakeContext, rows: list[tuple[Any, ...]]) -> Path:
    """Write ``rows`` as the producer does: one file, always ``part-00000.parquet``, replaced."""
    names = [f.name for f in cast(StructType, StructType.fromDDL(REFERENCE_DDL)).fields]
    table = pa.table({name: [row[i] for row in rows] for i, name in enumerate(names)})
    directory = Path(ctx.reference_uri("charge_points"))
    directory.mkdir(parents=True, exist_ok=True)
    part = directory / "part-00000.parquet"
    pq.write_table(table, directory / ".part.tmp", compression="zstd")
    (directory / ".part.tmp").replace(part)
    return part


@dataclass
class SiteStream:
    ctx: FakeContext
    name: str | None = None
    active: bool = False
    exception: Any = None
    sizes: tuple[int, int] = (0, 0)
    rows: list[Any] = field(default_factory=list)


@pytest.fixture(scope="module")
def site_stream(
    spark: SparkSession,
    streaming_settings: StreamingSettings,
    tmp_path_factory: pytest.TempPathFactory,
) -> SiteStream:
    """``start_site_power`` over five ``cp_metrics_1m`` commits, the reference growing in between.

    The query runs with a 1-second trigger and the short watermark (1 minute). The first two
    commits (``BUCKETS`` without CP9, then CP3's bucket at 10:25) are processed with the original
    reference; then the producer re-exports a larger one under the same file name, with CP9 in
    it; then CP9's bucket at 10:30 and two buckets at 10:50 and 11:10 that move the watermark to
    10:49 and close every window up to it. The windows of CP9's bucket close after the re-export:
    they must count it.
    """
    settings = streaming_settings.model_copy(update={"trigger_seconds": 1})
    ctx = FakeContext(tmp_path_factory.mktemp("site-stream"), settings)
    metrics = ctx.uri(CP_METRICS_1M)
    ensure_table(spark, metrics, CP_METRICS_1M)
    ensure_table(spark, ctx.uri(SITE_POWER_15M), SITE_POWER_15M)
    part = export_reference(ctx, REFERENCE)
    small = part.stat().st_size

    def commit(buckets: list[Bucket]) -> None:
        metric_rows(spark, buckets).coalesce(1).write.format("delta").mode("append").save(metrics)

    commit([b for b in BUCKETS if b.charge_point_id != CP9])
    commit([Bucket(CP3, 1, 25, samples=1, energy_wh=10, avg_power_w=1.0)])
    run = SiteStream(ctx)
    query = start_site_power(spark, as_context(ctx))
    try:
        query.processAllAvailable()
        export_reference(ctx, GROWN_REFERENCE)
        run.sizes = (small, part.stat().st_size)
        for buckets in (
            [Bucket(CP9, 1, 30, samples=2, energy_wh=60, avg_power_w=2_000.0)],
            [Bucket(CP1, 1, 50, samples=1, energy_wh=5, avg_power_w=1.0)],
            [Bucket(CP1, 1, 70, samples=1, energy_wh=5, avg_power_w=1.0)],
        ):
            commit(buckets)
            query.processAllAvailable()
        run.name, run.active = query.name, query.isActive
    finally:
        query.stop()
    run.exception = query.exception()
    run.rows = spark.read.format("delta").load(ctx.uri(SITE_POWER_15M)).collect()
    return run


def test_the_site_stream_emits_the_closed_15_minute_windows_once(site_stream: SiteStream) -> None:
    closed = [r for r in site_stream.rows if utc(r.window_end) <= at(45)]
    assert site_tuples(closed) == STREAM_WINDOWS
    assert len({(r.site_id, r.window_start) for r in site_stream.rows}) == len(site_stream.rows)


def test_a_charge_point_the_reference_gains_counts_from_the_next_batch(
    site_stream: SiteStream,
) -> None:
    # The producer re-exported a larger reference under the same name while the query ran: the
    # windows that close afterwards count CP9 at its new site (the I1 regression).
    assert site_stream.sizes[1] > 4 * site_stream.sizes[0]  # same name, a larger file
    assert site_stream.exception is None
    assert site_stream.active
    mad2 = [r for r in site_stream.rows if r.site_id == MAD2]
    assert sorted(utc(r.window_start) for r in mad2) == [at(20), at(25), at(30)]


def test_start_site_power_runs_the_named_query_on_its_checkpoint(site_stream: SiteStream) -> None:
    assert site_stream.name == site_power_15m.QUERY_NAME == "site_power_15m"
    assert (Path(site_stream.ctx.checkpoint("site_power_15m")) / "metadata").is_file()


def test_the_site_power_table_stays_readable_by_duckdb(
    spark: SparkSession, site_stream: SiteStream
) -> None:
    protocol = assert_compatible(spark, site_stream.ctx.uri(SITE_POWER_15M))

    assert (protocol.min_reader, protocol.min_writer) == (1, 2)


def test_the_reference_keeps_only_the_join_columns(
    spark: SparkSession, site_stream: SiteStream
) -> None:
    reference = charge_points_reference(spark, as_context(site_stream.ctx))

    assert reference.columns == ["charge_point_id", "site_id", "region"]
    assert reference.count() == len(GROWN_REFERENCE)  # as the stream left it


# --- idempotent writes -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("spec", "write", "frame"),
    [
        (CP_METRICS_1M, write_cp_metrics_batch, "metrics"),
        (SITE_POWER_15M, write_site_power_batch, "sites"),
    ],
    ids=["cp_metrics_1m", "site_power_15m"],
)
def test_a_replayed_batch_id_adds_nothing_the_next_adds_and_an_empty_batch_no_commit(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    spec: TableSpec,
    write: Any,
    frame: str,
) -> None:
    ctx = FakeContext(tmp_path, streaming_settings)
    uri = ctx.uri(spec)
    ensure_table(spark, uri, spec)
    if frame == "metrics":
        batch = metric_rows(spark, BUCKETS[:2])
        expected = batch.count()
    else:
        # The per-charge-point windows; the write reads the reference itself (written here).
        write_reference(spark, ctx)
        batch = site_power(metric_rows(spark, BUCKETS[:2]), "1 minute")
        expected = 3  # one site, three windows

    def count() -> int:
        return spark.read.format("delta").load(uri).count()

    write(batch, 0, as_context(ctx))
    assert count() == expected
    write(batch, 0, as_context(ctx))
    assert count() == expected
    write(batch, 1, as_context(ctx))
    assert count() == 2 * expected
    before = version(spark, uri)
    write(batch.limit(0), 2, as_context(ctx))
    assert version(spark, uri) == before


def test_each_query_has_its_own_txn_app_id_tied_to_its_checkpoint(
    tmp_path: Path, streaming_settings: StreamingSettings
) -> None:
    ctx = as_context(FakeContext(tmp_path, streaming_settings))

    assert txn_app_id(ctx, cp_metrics_1m.QUERY_NAME) == (
        f"cp_metrics_1m@{ctx.checkpoint('cp_metrics_1m')}"
    )
    assert txn_app_id(ctx, site_power_15m.QUERY_NAME) == (
        f"site_power_15m@{ctx.checkpoint('site_power_15m')}"
    )
    assert txn_app_id(ctx, "silver", checkpoint_name="silver-2") == (
        f"silver@{ctx.checkpoint('silver-2')}"
    )


def test_the_aggregation_checkpoint_names_are_reserved() -> None:
    # Silver's checkpoint name must never point at an aggregation's checkpoint.
    assert {cp_metrics_1m.QUERY_NAME, site_power_15m.QUERY_NAME} <= RESERVED_CHECKPOINT_NAMES


# --- starting the queries --------------------------------------------------------------------


def test_start_cp_metrics_runs_the_named_query_on_its_checkpoint_with_the_window_watermark(
    spark: SparkSession,
    tmp_path: Path,
    streaming_settings: StreamingSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ctx = FakeContext(
        tmp_path, streaming_settings.model_copy(update={"window_watermark": "7 minutes"})
    )
    for spec in (SILVER_METER_VALUES, CP_METRICS_1M):
        ensure_table(spark, ctx.uri(spec), spec)
    watermarks: list[str] = []

    def recording(df: DataFrame, watermark: str) -> DataFrame:
        watermarks.append(watermark)
        return cp_metrics(df, watermark)

    monkeypatch.setattr(cp_metrics_1m, "cp_metrics", recording)

    query = start_cp_metrics(spark, as_context(ctx))
    try:
        query.processAllAvailable()
        assert query.name == cp_metrics_1m.QUERY_NAME == "cp_metrics_1m"
        assert query.isActive
    finally:
        query.stop()

    assert (Path(ctx.checkpoint("cp_metrics_1m")) / "metadata").is_file()
    assert watermarks == ["7 minutes"]
    assert query.exception() is None


@pytest.mark.parametrize("empty_dir", [False, True], ids=["absent", "empty-directory"])
def test_a_missing_reference_fails_the_check_and_the_batch_naming_the_uri_and_the_producer(
    spark: SparkSession, tmp_path: Path, streaming_settings: StreamingSettings, empty_dir: bool
) -> None:
    # The driver's start-up check waits for it; one that vanishes while the query runs fails the
    # batch that closes windows (the query, then the driver, which restarts and waits again).
    ctx = FakeContext(tmp_path, streaming_settings)
    ensure_table(spark, ctx.uri(SITE_POWER_15M), SITE_POWER_15M)
    uri = ctx.reference_uri("charge_points")
    if empty_dir:
        Path(uri).mkdir(parents=True)
    batch = site_power(metric_rows(spark, BUCKETS[:1]), "1 minute")

    with pytest.raises(MissingReferenceError) as raised:
        check_reference(spark, as_context(ctx))
    with pytest.raises(MissingReferenceError):
        write_site_power_batch(batch, 0, as_context(ctx))

    message = str(raised.value)
    assert uri in message
    assert "producer" in message
    assert version(spark, ctx.uri(SITE_POWER_15M)) == 0
    # A reference given to the batch is used as it is (no read).
    write_site_power_batch(batch, 0, as_context(ctx), reference_frame(spark))
    assert spark.read.format("delta").load(ctx.uri(SITE_POWER_15M)).count() == 3


@pytest.mark.usefixtures("spark")  # the column functions need a session
def test_start_site_power_does_not_read_the_reference(
    tmp_path: Path, streaming_settings: StreamingSettings
) -> None:
    # The driver checks it before the start; the query reads it per batch, never at the start.
    spark = MagicMock()

    start_site_power(spark, as_context(FakeContext(tmp_path, streaming_settings)))

    spark.read.parquet.assert_not_called()


# --- the table specs -------------------------------------------------------------------------


@pytest.mark.parametrize("spec", [CP_METRICS_1M, SITE_POWER_15M], ids=lambda s: s.name)
def test_the_aggregate_tables_are_day_partitioned_duckdb_tables_under_aggregates(
    spec: TableSpec,
) -> None:
    assert spec.path == f"aggregates/{spec.name}"
    assert spec.partition_by == ("event_date",)
    assert spec.properties == COMPAT_PROPERTIES
    assert spec.z_order == ()


def test_a_reference_without_a_join_column_fails_at_once_naming_it(
    spark: SparkSession, tmp_path: Path, streaming_settings: StreamingSettings
) -> None:
    # Not an outage: retrying for two minutes would not add the column (a ValueError is not
    # retried by the driver's start-up).
    ctx = FakeContext(tmp_path, streaming_settings)
    reference_frame(spark).drop("site_id").coalesce(1).write.parquet(
        ctx.reference_uri("charge_points")
    )

    with pytest.raises(ValueError, match="site_id") as raised:
        charge_points_reference(spark, as_context(ctx))

    assert ctx.reference_uri("charge_points") in str(raised.value)
    assert not isinstance(raised.value, MissingReferenceError)


def test_any_other_error_reading_the_reference_is_raised_as_it_is(
    tmp_path: Path, streaming_settings: StreamingSettings
) -> None:
    # Only an absent table means "start the producer"; anything else (S3 denying access, say)
    # keeps its own error, which the driver's start-up treats as an outage of its own.
    spark = MagicMock()
    spark.read.parquet.side_effect = AnalysisException("Access Denied")

    with pytest.raises(AnalysisException, match="Access Denied") as raised:
        charge_points_reference(spark, as_context(FakeContext(tmp_path, streaming_settings)))

    assert not isinstance(raised.value, MissingReferenceError)


def test_the_site_query_reads_whole_cp_metrics_commits(
    tmp_path: Path, streaming_settings: StreamingSettings
) -> None:
    # Its own file cap, not Silver's: a micro-batch must hold whole commits (see the module).
    spark = MagicMock()
    ctx = FakeContext(
        tmp_path, streaming_settings.model_copy(update={"silver_max_files_per_trigger": 1})
    )

    metrics_source(spark, as_context(ctx))

    calls = [str(c) for c in spark.readStream.mock_calls]
    assert any("option('maxFilesPerTrigger', '10000')" in c for c in calls)
    assert any("option('ignoreDeletes', 'true')" in c for c in calls)
    assert site_power_15m.AGGREGATION_MAX_FILES_PER_TRIGGER == 10_000
