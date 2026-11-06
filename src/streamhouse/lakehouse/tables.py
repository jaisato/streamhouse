"""Delta table specifications, idempotent creation and the protocol guard.

Every table keeps the legacy Delta protocol (reader 1, writer 2) so that DuckDB's ``delta``
extension can read it: deletion vectors, column mapping, v2 checkpoints and in-commit timestamps
all raise the protocol, so :data:`COMPAT_PROPERTIES` pins them off and :func:`assert_compatible`
fails loudly if a table drifted.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import cast

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from streamhouse.config import StreamingSettings

COMPAT_PROPERTIES: Mapping[str, str] = MappingProxyType(
    {
        "delta.enableDeletionVectors": "false",
        "delta.columnMapping.mode": "none",
        "delta.checkpointPolicy": "classic",
        "delta.enableInCommitTimestamps": "false",
    }
)

# Delta 4.4 reports these two features for every plain (1, 2) table: they are implied by writer
# version 2 (append-only and invariants), not extra capabilities. Anything else is a violation.
LEGACY_FEATURES: tuple[str, ...] = ("appendOnly", "invariants")

SUPPORTED_READER = 1
SUPPORTED_WRITER = 2

BRONZE_DDL = (
    "topic STRING, partition INT, offset BIGINT, kafka_timestamp TIMESTAMP, "
    "timestamp_type INT, key STRING, value BINARY, "
    "headers ARRAY<STRUCT<key: STRING, value: STRING>>, ingested_at TIMESTAMP, ingest_date DATE"
)


class ProtocolError(ValueError):
    """A Delta table whose protocol or properties DuckDB could not read."""


@dataclass(frozen=True)
class TableSpec:
    """A lakehouse table: where it lives, its schema, partitioning and table properties."""

    name: str
    path: str
    schema_ddl: str
    partition_by: tuple[str, ...]
    properties: Mapping[str, str]
    z_order: tuple[str, ...] = ()


@dataclass(frozen=True)
class ProtocolInfo:
    """The protocol a Delta table requires of its readers and writers."""

    min_reader: int
    min_writer: int
    features: tuple[str, ...]


BRONZE_EVENTS = TableSpec(
    "bronze_events", "bronze/events", BRONZE_DDL, ("ingest_date", "topic"), COMPAT_PROPERTIES
)
"""Raw Kafka records, partitioned by ingest date and topic.

Bronze has no ``delta.appendOnly``: the retention job deletes whole partitions with ``DELETE``,
which an append-only table forbids.
"""


#: The tables ``streamhouse lakehouse show`` lists; the next layers add theirs here.
KNOWN_TABLES: tuple[TableSpec, ...] = (BRONZE_EVENTS,)


def table_uri(settings: StreamingSettings, spec: TableSpec) -> str:
    """The ``s3a://`` location of ``spec`` in the lakehouse bucket."""
    return f"s3a://{settings.bucket}/{spec.path}"


def ensure_table(spark: SparkSession, uri: str, spec: TableSpec) -> bool:
    """Create ``spec`` empty at ``uri`` if absent; return whether this call created it.

    A second call is a no-op and does not add a table version.
    """
    if DeltaTable.isDeltaTable(spark, uri):
        return False
    builder = (
        DeltaTable.createIfNotExists(spark)
        .location(uri)
        .addColumns(cast(StructType, StructType.fromDDL(spec.schema_ddl)))
        .partitionedBy(*spec.partition_by)
    )
    for key, value in spec.properties.items():
        builder = builder.property(key, value)
    builder.execute()
    return True


def _detail(spark: SparkSession, uri: str) -> tuple[ProtocolInfo, Mapping[str, str]]:
    row = spark.sql(f"DESCRIBE DETAIL delta.`{uri}`").first()
    if row is None:  # pragma: no cover - DESCRIBE DETAIL always returns one row
        raise ProtocolError(f"{uri}: DESCRIBE DETAIL returned nothing")
    fields = row.asDict()
    protocol = ProtocolInfo(
        int(fields["minReaderVersion"]),
        int(fields["minWriterVersion"]),
        tuple(fields.get("tableFeatures") or ()),
    )
    return protocol, fields.get("properties") or {}


def read_protocol(spark: SparkSession, uri: str) -> ProtocolInfo:
    """The protocol of the Delta table at ``uri``."""
    return _detail(spark, uri)[0]


def assert_compatible(spark: SparkSession, uri: str) -> ProtocolInfo:
    """Return the protocol of ``uri`` or raise :class:`ProtocolError` naming every violation."""
    protocol, properties = _detail(spark, uri)
    problems: list[str] = []
    if protocol.min_reader != SUPPORTED_READER:
        problems.append(f"minReaderVersion is {protocol.min_reader}, expected {SUPPORTED_READER}")
    if protocol.min_writer != SUPPORTED_WRITER:
        problems.append(f"minWriterVersion is {protocol.min_writer}, expected {SUPPORTED_WRITER}")
    extra = sorted(set(protocol.features) - set(LEGACY_FEATURES))
    if extra:
        problems.append(f"table features present: {', '.join(extra)}")
    for key, expected in COMPAT_PROPERTIES.items():
        actual = properties.get(key)
        if actual != expected:
            problems.append(f"{key} is {actual!r}, expected {expected!r}")
    if problems:
        raise ProtocolError(f"{uri} is not readable by DuckDB: {'; '.join(problems)}")
    return protocol
