"""Silver's Spark side on 20 000 decoded rows: ``typed_payload`` and ``write_silver_batch``.

The rows are decoded in Python (``decode_arrow_batches``, as the executors do) and handed to Spark
with ``createDataFrame``, so the decoder (``test_bench_decode``) stays out of these numbers. The
writes go to local Delta tables. Each benchmark runs a few rounds of one call: a round takes
seconds, and the module stays under two minutes.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from itertools import count
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pytest_benchmark.fixture import BenchmarkFixture

from streamhouse.config import StreamingSettings
from streamhouse.contracts.enums import EventType
from streamhouse.lakehouse.specs import SILVER_BY_TYPE, SILVER_QUARANTINE, SILVER_TABLES, TableSpec
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.producer.faults import FaultConfig, FaultInjector
from streamhouse.streaming.context import StreamingContext
from streamhouse.streaming.silver.decode import decode_arrow_batches, decoded_schema
from streamhouse.streaming.silver.query import write_silver_batch
from streamhouse.streaming.silver.tables import typed_payload
from tests.perf.test_bench_decode import simulated_events

pytestmark = pytest.mark.perf

ROWS = 20_000
ROUNDS = 3
INGESTED = datetime(2026, 11, 3, 9, 0, tzinfo=UTC)
_TIMESTAMP = pa.timestamp("us", tz="UTC")
BRONZE_ARROW = pa.schema(
    [
        pa.field("topic", pa.string()),
        pa.field("partition", pa.int32()),
        pa.field("offset", pa.int64()),
        pa.field("kafka_timestamp", _TIMESTAMP),
        pa.field("timestamp_type", pa.int32()),
        pa.field("key", pa.string()),
        pa.field("value", pa.binary()),
        pa.field(
            "headers",
            pa.list_(pa.struct([pa.field("key", pa.string()), pa.field("value", pa.string())])),
        ),
        pa.field("ingested_at", _TIMESTAMP),
        pa.field("ingest_date", pa.date32()),
    ]
)


def bronze_batch(rows: int) -> pa.RecordBatch:
    """``rows`` Bronze records of the simulator: the six types and 2 % of malformed ones."""
    events = simulated_events(rows)
    injector = FaultInjector(FaultConfig(malformed_rate=0.02), random.Random(3), "bench")
    records = list(injector.apply(events))[:rows]
    stamp = [INGESTED + timedelta(milliseconds=i) for i in range(len(records))]
    return pa.RecordBatch.from_pydict(
        {
            "topic": [r.topic for r in records],
            "partition": [i % 6 for i in range(len(records))],
            "offset": list(range(len(records))),
            "kafka_timestamp": stamp,
            "timestamp_type": [0] * len(records),
            "key": [r.key.decode() for r in records],
            "value": [r.value for r in records],
            "headers": [[{"key": k, "value": v.decode()} for k, v in r.headers] for r in records],
            "ingested_at": stamp,
            "ingest_date": [s.date() for s in stamp],
        },
        schema=BRONZE_ARROW,
    )


@pytest.fixture(scope="module")
def decoded(spark: SparkSession) -> DataFrame:
    """The decoded rows as a cached DataFrame, built once.

    ``write_silver_batch`` persists and then unpersists its batch, so after its first round this
    cache is gone and each later round reads the rows again from the in-memory Arrow data given
    to ``createDataFrame``: cheap, local, and the same every round, so the means still compare.
    """
    table = pa.Table.from_batches(list(decode_arrow_batches(iter([bronze_batch(ROWS)]))))
    df = spark.createDataFrame(table, schema=decoded_schema()).cache()
    assert df.count() == ROWS
    return df


class Lake:
    """What ``write_silver_batch`` uses of a context, on local Delta tables."""

    def __init__(self, root: Path, settings: StreamingSettings) -> None:
        self.root = root
        self.settings = settings
        self.checkpoint_prefix = "_checkpoints"

    def uri(self, spec: TableSpec) -> str:
        return str(self.root / spec.name)

    def checkpoint(self, name: str) -> str:
        return str(self.root / self.checkpoint_prefix / name)


def _pedantic(benchmark: BenchmarkFixture, run: Callable[[], Any]) -> Any:
    return benchmark.pedantic(run, rounds=ROUNDS, iterations=1, warmup_rounds=1)


def test_typed_payload_of_20000_meter_values_rows(
    benchmark: BenchmarkFixture, decoded: DataFrame
) -> None:
    meter_values = decoded.filter(
        F.col("reason").isNull() & (F.col("event_type") == EventType.MeterValues.value)
    )
    expected = meter_values.count()

    def run() -> int:
        rows = typed_payload(meter_values, EventType.MeterValues)
        rows.write.format("noop").mode("overwrite").save()  # evaluates every column
        return expected

    assert _pedantic(benchmark, run) > ROWS // 2


def test_write_silver_batch_of_20000_rows_into_local_delta(
    benchmark: BenchmarkFixture,
    decoded: DataFrame,
    spark: SparkSession,
    streaming_settings: StreamingSettings,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    lake = Lake(tmp_path_factory.mktemp("silver-bench"), streaming_settings)
    for spec in (*SILVER_TABLES, SILVER_QUARANTINE):
        ensure_table(spark, lake.uri(spec), spec)
    batch_ids = count()
    published: list[int] = []

    def no_kafka(rows: DataFrame, _ctx: StreamingContext) -> None:
        published.append(rows.count())

    def run() -> None:
        write_silver_batch(
            decoded, next(batch_ids), cast(StreamingContext, lake), publish_dlq=no_kafka
        )

    _pedantic(benchmark, run)

    rounds = ROUNDS + 1  # the warm-up round writes too
    heartbeats = spark.read.format("delta").load(lake.uri(SILVER_BY_TYPE[EventType.Heartbeat]))
    assert heartbeats.count() % rounds == 0
    assert len(published) == rounds
    assert published[0] > 0
