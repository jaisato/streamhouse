"""Validation of Bronze records with the event contract, run inside the Spark executors.

:func:`decode_arrow_batches` is the function ``DataFrame.mapInArrow`` calls on every Arrow batch of
Bronze: it keeps the input columns as they are and appends the decoded ones (see
:data:`DECODED_COLUMNS_DDL`). It is a plain function of iterators, so tests and benchmarks call it
directly. The JVM never parses the JSON: the contract (Pydantic) is the single source of truth and
it lives in Python.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import Any, cast

import pyarrow as pa
from pyspark.sql.types import StructType

from streamhouse.contracts.serde import DecodeResult, decode_event_result
from streamhouse.lakehouse.specs import BRONZE_DDL

DECODED_COLUMNS_DDL = (
    "event_type STRING, event_id STRING, schema_version STRING, event_time TIMESTAMP, "
    "produced_at TIMESTAMP, charge_point_id STRING, connector_id INT, payload_json STRING, "
    "reason STRING, detail STRING"
)

#: ``TIMESTAMP`` of Spark, with the session in UTC, as Arrow sees it.
_TIMESTAMP = pa.timestamp("us", tz="UTC")

#: The decoded columns as Arrow fields; same names, order and types as :data:`DECODED_COLUMNS_DDL`.
DECODED_FIELDS: tuple[pa.Field[Any], ...] = (
    pa.field("event_type", pa.string()),
    pa.field("event_id", pa.string()),
    pa.field("schema_version", pa.string()),
    pa.field("event_time", _TIMESTAMP),
    pa.field("produced_at", _TIMESTAMP),
    pa.field("charge_point_id", pa.string()),
    pa.field("connector_id", pa.int32()),
    pa.field("payload_json", pa.string()),
    pa.field("reason", pa.string()),
    pa.field("detail", pa.string()),
)


def decoded_schema() -> StructType:
    """Return the Spark schema ``mapInArrow`` produces: Bronze's columns, then the decoded ones.

    Needs an active Spark session (``StructType.fromDDL`` parses on the JVM).
    """
    bronze = cast(StructType, StructType.fromDDL(BRONZE_DDL))
    decoded = cast(StructType, StructType.fromDDL(DECODED_COLUMNS_DDL))
    return StructType([*bronze.fields, *decoded.fields])


def decode_arrow_batches(batches: Iterable[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
    """Decode the ``value`` of every Bronze row; never raises, whatever the bytes are.

    Valid rows get the typed envelope and ``payload_json``: Pydantic's canonical re-serialization of
    the validated payload (key order of the model, compact, timestamps in UTC ``Z``), the exact
    input ``from_json`` expects; not the bytes on the wire. Rejected rows get only ``reason`` (a
    ``ContractErrorReason``) and ``detail``. The input columns are passed through untouched.
    """
    for batch in batches:
        results = [
            decode_event_result(value if value is not None else b"")
            for value in batch.column("value").to_pylist()
        ]
        columns = [*batch.columns, *_decoded_columns(results)]
        fields = [*batch.schema, *DECODED_FIELDS]
        yield pa.RecordBatch.from_arrays(columns, schema=pa.schema(fields))


def _decoded_columns(results: list[DecodeResult]) -> list[pa.Array[Any]]:
    events = [result.event for result in results]
    return [
        pa.array([e.event_type.value if e else None for e in events], pa.string()),
        pa.array([str(e.event_id) if e else None for e in events], pa.string()),
        pa.array([e.schema_version if e else None for e in events], pa.string()),
        pa.array([e.event_time if e else None for e in events], _TIMESTAMP),
        pa.array([e.produced_at if e else None for e in events], _TIMESTAMP),
        pa.array([e.charge_point_id if e else None for e in events], pa.string()),
        pa.array([e.connector_id if e else None for e in events], pa.int32()),
        pa.array([e.payload.model_dump_json() if e else None for e in events], pa.string()),
        pa.array([r.reason.value if r.reason else None for r in results], pa.string()),
        pa.array([r.detail for r in results], pa.string()),
    ]
