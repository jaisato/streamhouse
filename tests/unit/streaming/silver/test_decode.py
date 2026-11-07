"""Bronze records are validated with the event contract inside the executors (mapInArrow)."""

from __future__ import annotations

import json
import random
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.pandas.types import to_arrow_schema
from pyspark.sql.types import StructType

from streamhouse.contracts.events import EVENT_MODELS, Event
from streamhouse.contracts.serde import (
    ContractError,
    ContractErrorReason,
    DecodeResult,
    decode_event,
    decode_event_result,
    encode_event,
)
from streamhouse.lakehouse.specs import BRONZE_DDL
from streamhouse.producer.network import build_network
from streamhouse.producer.simulator import FleetSimulator, SimulationConfig
from streamhouse.streaming.silver.decode import (
    DECODED_COLUMNS_DDL,
    decode_arrow_batches,
    decoded_schema,
)

START = datetime(2026, 11, 3, 8, 0, tzinfo=UTC)
INGESTED = datetime(2026, 11, 3, 10, 5, tzinfo=UTC)
DECODED_NAMES = [
    "event_type",
    "event_id",
    "schema_version",
    "event_time",
    "produced_at",
    "charge_point_id",
    "connector_id",
    "payload_json",
    "reason",
    "detail",
]
BRONZE_NAMES = [
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
    "timestamp_type",
    "key",
    "value",
    "headers",
    "ingested_at",
    "ingest_date",
]
NOT_UTF8 = b"\xff\xfe\x00{not json"


@pytest.fixture(scope="module")
def events() -> list[Event]:
    """One realistic event of each of the six types."""
    network = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    config = SimulationConfig(arrivals_per_connector_hour=2.0, mean_session_min=20)
    sim = FleetSimulator(network, config, random.Random(1), START, bytes(range(32)))
    produced = sim.advance(START + timedelta(hours=2))
    chosen = [next(e for e in produced if e.event_type is kind) for kind in EVENT_MODELS]
    assert len(chosen) == 6
    return chosen


def malformed(event: Event) -> dict[str, bytes]:
    """The five variants of ``FaultInjector``'s malformed records, built by hand."""
    wire = encode_event(event)

    def variant(change: Any) -> bytes:
        document = json.loads(wire)
        change(document)
        return json.dumps(document, separators=(",", ":")).encode()

    return {
        "INVALID_JSON": wire[: len(wire) // 2],
        "VALIDATION_FAILED/missing": variant(lambda d: d.pop("event_id")),
        "VALIDATION_FAILED/type": variant(lambda d: d.update(event_time=1_700_000_000)),
        "UNSUPPORTED_SCHEMA_VERSION": variant(lambda d: d.update(schema_version="9.0")),
        "UNKNOWN_EVENT_TYPE": variant(lambda d: d.update(event_type="BootNotification")),
    }


def bronze_batch(values: list[bytes | None]) -> pa.RecordBatch:
    """A Bronze-shaped Arrow batch whose ``value`` column holds ``values``."""
    n = len(values)
    return pa.RecordBatch.from_pydict(
        {
            "topic": pa.array(["ev.telemetry.status"] * n, pa.string()),
            "partition": pa.array(range(n), pa.int32()),
            "offset": pa.array(range(100, 100 + n), pa.int64()),
            "kafka_timestamp": pa.array([INGESTED] * n, pa.timestamp("us", tz="UTC")),
            "timestamp_type": pa.array([0] * n, pa.int32()),
            "key": pa.array([f"CP-{i}" for i in range(n)], pa.string()),
            "value": pa.array(values, pa.binary()),
            "headers": pa.array(
                [[{"key": "event_type", "value": "x"}]] * n,
                pa.list_(pa.struct([("key", pa.string()), ("value", pa.string())])),
            ),
            "ingested_at": pa.array([INGESTED] * n, pa.timestamp("us", tz="UTC")),
            "ingest_date": pa.array([INGESTED.date()] * n, pa.date32()),
        }
    )


def decode_rows(values: list[bytes | None]) -> list[dict[str, Any]]:
    (out,) = decode_arrow_batches(iter([bronze_batch(values)]))
    return out.to_pylist()


# --- the decoding of one message -------------------------------------------------------------


def test_a_valid_message_decodes_to_ok_with_the_typed_event(events: list[Event]) -> None:
    for event in events:
        result = decode_event_result(encode_event(event))

        assert result == DecodeResult(ok=True, event=event, reason=None, detail=None)


def test_a_text_message_is_decoded_like_its_bytes(events: list[Event]) -> None:
    assert decode_event_result(encode_event(events[0]).decode()).ok is True


@pytest.mark.parametrize(
    ("kind", "reason"),
    [
        ("INVALID_JSON", ContractErrorReason.INVALID_JSON),
        ("VALIDATION_FAILED/missing", ContractErrorReason.VALIDATION_FAILED),
        ("VALIDATION_FAILED/type", ContractErrorReason.VALIDATION_FAILED),
        ("UNSUPPORTED_SCHEMA_VERSION", ContractErrorReason.UNSUPPORTED_SCHEMA_VERSION),
        ("UNKNOWN_EVENT_TYPE", ContractErrorReason.UNKNOWN_EVENT_TYPE),
    ],
)
def test_each_malformed_variant_is_rejected_with_its_reason(
    events: list[Event], kind: str, reason: ContractErrorReason
) -> None:
    raw = malformed(events[0])[kind]

    result = decode_event_result(raw)

    assert result.ok is False
    assert result.event is None
    assert result.reason is reason
    assert result.detail
    with pytest.raises(ContractError) as expected:
        decode_event(raw)
    assert result.detail == expected.value.detail


def test_the_detail_of_a_rejection_quotes_no_input_value(events: list[Event]) -> None:
    event = events[0]
    marker = "pseudonym-" + "".join(f"{i * 37 % 256:02x}" for i in range(8))
    document = json.loads(encode_event(event))
    document["charge_point_id"] = 42
    document["payload"] = marker

    result = decode_event_result(json.dumps(document).encode())

    assert result.detail is not None
    assert marker not in result.detail
    assert str(event.event_id) not in result.detail


@pytest.mark.parametrize("raw", [NOT_UTF8, b"", b"null", b"[]", b"\x00" * 64, b"{" * 100_000])
def test_hostile_bytes_are_rejected_without_an_exception(raw: bytes) -> None:
    result = decode_event_result(raw)

    assert result.ok is False
    assert result.reason is not None


def test_one_megabyte_values_do_not_raise(events: list[Event]) -> None:
    garbage = b"x" * 1_000_000
    document = json.loads(encode_event(events[0]))
    document["padding"] = "x" * 1_000_000
    padded = json.dumps(document).encode()

    assert decode_event_result(garbage).reason is ContractErrorReason.INVALID_JSON
    # The contract ignores unknown fields, so a big but well-formed message is still valid.
    assert len(padded) > 1_000_000
    assert decode_event_result(padded).event == events[0]
    assert [r["reason"] for r in decode_rows([garbage, padded])] == ["INVALID_JSON", None]


# --- the Arrow function ----------------------------------------------------------------------


def test_the_output_keeps_the_input_columns_and_adds_the_decoded_ones(events: list[Event]) -> None:
    batch = bronze_batch([encode_event(e) for e in events] + [NOT_UTF8])

    (out,) = decode_arrow_batches(iter([batch]))

    assert out.schema.names == BRONZE_NAMES + DECODED_NAMES
    for name in BRONZE_NAMES:
        assert out.column(name) == batch.column(name)
    assert out.num_rows == 7


def test_valid_rows_carry_the_typed_envelope_and_the_canonical_payload(
    events: list[Event],
) -> None:
    rows = decode_rows([encode_event(e) for e in events])

    for event, row in zip(events, rows, strict=True):
        assert row["event_type"] == event.event_type.value
        assert row["event_id"] == str(event.event_id)
        assert row["schema_version"] == event.schema_version
        assert row["event_time"] == event.event_time
        assert row["event_time"].utcoffset() == timedelta(0)
        assert row["produced_at"] == event.produced_at
        assert row["charge_point_id"] == event.charge_point_id
        assert row["connector_id"] == event.connector_id
        assert (row["reason"], row["detail"]) == (None, None)
        # Exactly the payload as it appears on the wire, and it decodes back to the same event.
        wire = json.loads(encode_event(event))["payload"]
        assert row["payload_json"] == json.dumps(wire, separators=(",", ":"), ensure_ascii=False)
        document = json.loads(encode_event(event))
        document["payload"] = json.loads(row["payload_json"])
        assert decode_event(json.dumps(document)) == event


def test_rejected_rows_have_only_the_reason_and_the_detail(events: list[Event]) -> None:
    variants = malformed(events[0])
    rows = decode_rows([*variants.values(), NOT_UTF8, b"", None])

    assert [r["reason"] for r in rows] == [
        "INVALID_JSON",
        "VALIDATION_FAILED",
        "VALIDATION_FAILED",
        "UNSUPPORTED_SCHEMA_VERSION",
        "UNKNOWN_EVENT_TYPE",
        "INVALID_JSON",
        "INVALID_JSON",
        "INVALID_JSON",
    ]
    for row in rows:
        assert row["detail"]
        for name in DECODED_NAMES[:-2]:
            assert row[name] is None, name


def test_a_connector_less_event_has_a_null_connector_id(events: list[Event]) -> None:
    heartbeat = next(e for e in events if e.connector_id is None)

    (row,) = decode_rows([encode_event(heartbeat)])

    assert row["connector_id"] is None
    assert row["event_type"] == heartbeat.event_type.value


def test_the_output_schema_is_the_declared_one(events: list[Event]) -> None:
    mixed = [encode_event(events[0]), NOT_UTF8]
    for values in (mixed, [encode_event(events[0])], [NOT_UTF8], []):
        (out,) = decode_arrow_batches(iter([bronze_batch(values)]))
        decoded = pa.schema(list(out.schema)[len(BRONZE_NAMES) :])
        assert decoded == pa.schema(
            [
                ("event_type", pa.string()),
                ("event_id", pa.string()),
                ("schema_version", pa.string()),
                ("event_time", pa.timestamp("us", tz="UTC")),
                ("produced_at", pa.timestamp("us", tz="UTC")),
                ("charge_point_id", pa.string()),
                ("connector_id", pa.int32()),
                ("payload_json", pa.string()),
                ("reason", pa.string()),
                ("detail", pa.string()),
            ]
        )


def test_every_batch_is_decoded_lazily_and_in_order(events: list[Event]) -> None:
    seen: list[int] = []

    def source() -> Iterator[pa.RecordBatch]:
        for i in range(3):
            seen.append(i)
            yield bronze_batch([encode_event(events[i])])

    stream = decode_arrow_batches(source())

    assert seen == []
    assert [b.column("event_type")[0].as_py() for b in stream] == [
        e.event_type.value for e in events[:3]
    ]
    assert seen == [0, 1, 2]


# --- through Spark ---------------------------------------------------------------------------


def test_the_decoded_schema_is_bronze_followed_by_the_decoded_columns(
    spark: SparkSession,
) -> None:
    schema = decoded_schema()

    assert isinstance(DECODED_COLUMNS_DDL, str)
    assert schema.fieldNames() == BRONZE_NAMES + DECODED_NAMES
    assert schema.simpleString().startswith(StructType.fromDDL(BRONZE_DDL).simpleString()[:-1])
    arrow = to_arrow_schema(schema)
    out = decode_arrow_batches(iter([bronze_batch([NOT_UTF8])]))
    assert [(f.name, f.type) for f in arrow] == [(f.name, f.type) for f in next(out).schema]


def test_map_in_arrow_gives_the_same_results_as_the_pure_function(
    spark: SparkSession, events: list[Event]
) -> None:
    values: list[bytes | None] = [encode_event(e) for e in events]
    values += [*malformed(events[0]).values(), NOT_UTF8, b"", None]
    rows = decode_rows(values)
    frame = spark.createDataFrame(
        [
            (
                r["topic"],
                r["partition"],
                r["offset"],
                r["kafka_timestamp"],
                r["timestamp_type"],
                r["key"],
                v,
                [("event_type", "x")],
                r["ingested_at"],
                r["ingest_date"],
            )
            for r, v in zip(rows, values, strict=True)
        ],
        StructType.fromDDL(BRONZE_DDL),
    )

    decoded = frame.mapInArrow(decode_arrow_batches, decoded_schema()).orderBy("offset")
    # ``toArrow`` keeps the instants as UTC; ``collect`` would turn them into naive local datetimes.
    table = decoded.toArrow()

    assert table.to_pylist() == [
        {**row, "headers": [{"key": "event_type", "value": "x"}]}
        for row in sorted(rows, key=lambda r: r["offset"])
    ]
    assert table.schema.field("event_time").type == pa.timestamp("us", tz="UTC")
    assert table.schema.field("connector_id").type == pa.int32()
    assert decoded.schema == decoded_schema()
