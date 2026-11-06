"""Delta table specifications: what each table is, with no Spark in sight.

Every table keeps the legacy Delta protocol (reader 1, writer 2) so that DuckDB's ``delta``
extension can read it: deletion vectors, column mapping, v2 checkpoints and in-commit timestamps
all raise the protocol, so :data:`COMPAT_PROPERTIES` pins them off. The Spark operations that
create and check the tables live in :mod:`streamhouse.lakehouse.tables`; this module imports
neither PySpark nor Delta, so the CLI and DuckDB readers can use it on their own.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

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


#: Bronze's own properties on top of :data:`COMPAT_PROPERTIES`. A micro-batch every few seconds
#: would otherwise leave a small file per Kafka partition and table partition: optimized writes
#: bin each batch into one file per partition, and auto compaction merges the small files of a
#: partition after a commit (an ``OPTIMIZE`` in ``DESCRIBE HISTORY``). Neither is a table feature:
#: the protocol stays (1, 2). The log keeps 7 days instead of 30; that only bounds time travel.
BRONZE_PROPERTIES: Mapping[str, str] = MappingProxyType(
    {
        **COMPAT_PROPERTIES,
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "delta.logRetentionDuration": "interval 7 days",
    }
)

BRONZE_EVENTS = TableSpec(
    "bronze_events", "bronze/events", BRONZE_DDL, ("ingest_date", "topic"), BRONZE_PROPERTIES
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
