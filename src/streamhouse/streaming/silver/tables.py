"""Silver transformations: decoded rows into the typed table of their event type, or quarantine.

Both functions are pure DataFrame transformations (no read, no write): the stream that calls them
decides where the rows come from and go. Spark 4 runs in ANSI mode, where an invalid ``CAST``
raises and fails the whole micro-batch, so every conversion here is a ``try_`` one that yields
``NULL`` instead. The decoder has already validated the contract, so that only matters for a row
that bypassed it, but one bad row must never stop the stream.
"""

from __future__ import annotations

from typing import cast

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, TimestampType

from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import EVENT_MODELS
from streamhouse.contracts.spark_ddl import payload_ddl
from streamhouse.lakehouse.specs import (
    SILVER_ENVELOPE_DDL,
    SILVER_PAYLOAD_DDL,
    SILVER_QUARANTINE,
)

#: Position (1-based, as ``element_at`` counts) of the third segment of ``CP-ES-MAD-0001``.
_REGION_SEGMENT = 3


def typed_payload(df: DataFrame, event_type: EventType) -> DataFrame:
    """Return the rows of ``df`` as the Silver table of ``event_type`` stores them.

    ``df`` holds decoded rows of that one type (the columns :func:`decode_arrow_batches` appends
    to Bronze's). The result has exactly the columns of ``SILVER_BY_TYPE[event_type]``, in order:
    the envelope (``region`` from the charge point id, ``event_date`` from ``event_time``,
    ``processed_at`` the time of this transformation) and the payload read from ``payload_json``
    and cast to its lakehouse types. A value that does not cast becomes ``NULL``.

    Every row of ``df`` must be a valid event of ``event_type``: the caller filters on
    ``reason IS NULL`` and ``event_type`` first, because other rows would yield ``NULL`` payload
    columns without an error. ``processed_at`` is ``current_timestamp()``, evaluated on each
    execution of the plan: a batch written to several sinks should be persisted first, or each
    sink stamps its own time.
    """
    # from_json nulls the whole struct if a BIGINT member arrives as a JSON string (the decoder
    # never lets that through); the members below are then all NULL.
    payload = F.from_json("payload_json", payload_ddl(EVENT_MODELS[event_type]))
    parsed = df.withColumn("_payload", payload)
    targets = cast(StructType, StructType.fromDDL(SILVER_PAYLOAD_DDL[event_type]))
    envelope = cast(StructType, StructType.fromDDL(SILVER_ENVELOPE_DDL))
    derived = {
        "region": F.try_element_at(F.split("charge_point_id", "-"), F.lit(_REGION_SEGMENT)),
        "processed_at": F.current_timestamp(),
        "event_date": F.to_date("event_time"),
    }
    columns = [
        derived[field.name].alias(field.name)
        if field.name in derived
        else F.col(field.name).try_cast(field.dataType).alias(field.name)
        for field in envelope.fields
    ]
    columns += [_payload_column(field) for field in targets.fields]
    return parsed.select(*columns)


def quarantine_rows(df: DataFrame) -> DataFrame:
    """Return the rejected rows of ``df`` as the quarantine table stores them.

    ``df`` holds decoded rows the decoder rejected: they keep their Kafka coordinates, the
    original ``key``, ``value`` and ``headers``, and carry the ``reason`` and ``detail``. They
    stay in Bronze's ``ingest_date`` partition, so the retention of both tables lines up.
    ``quarantined_at`` is ``current_timestamp()``, evaluated on each execution of the plan, so
    persist a batch that feeds several sinks.
    """
    columns = []
    for field in _quarantine_fields():
        if field.name == "quarantined_at":
            columns.append(F.current_timestamp().alias(field.name))
        else:
            columns.append(F.col(field.name))
    return df.select(*columns)


def _payload_column(field: StructField) -> Column:
    value = F.col(f"_payload.{field.name}")
    if isinstance(field.dataType, TimestampType):
        return F.try_to_timestamp(value).alias(field.name)
    return value.try_cast(field.dataType).alias(field.name)


def _quarantine_fields() -> list[StructField]:
    return list(cast(StructType, StructType.fromDDL(SILVER_QUARANTINE.schema_ddl)).fields)
