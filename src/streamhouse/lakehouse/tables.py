"""Idempotent creation of the Delta tables and the protocol guard (the Spark side).

The specifications are in :mod:`streamhouse.lakehouse.specs` and re-exported here.
:func:`assert_compatible` fails loudly if a table drifted from the legacy protocol DuckDB reads.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import cast

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from streamhouse.lakehouse.specs import (
    BRONZE_DDL as BRONZE_DDL,
)
from streamhouse.lakehouse.specs import (
    BRONZE_EVENTS as BRONZE_EVENTS,
)
from streamhouse.lakehouse.specs import (
    COMPAT_PROPERTIES as COMPAT_PROPERTIES,
)
from streamhouse.lakehouse.specs import (
    KNOWN_TABLES as KNOWN_TABLES,
)
from streamhouse.lakehouse.specs import (
    LEGACY_FEATURES as LEGACY_FEATURES,
)
from streamhouse.lakehouse.specs import (
    SUPPORTED_READER as SUPPORTED_READER,
)
from streamhouse.lakehouse.specs import (
    SUPPORTED_WRITER as SUPPORTED_WRITER,
)
from streamhouse.lakehouse.specs import (
    ProtocolError as ProtocolError,
)
from streamhouse.lakehouse.specs import (
    ProtocolInfo,
)
from streamhouse.lakehouse.specs import (
    TableSpec as TableSpec,
)
from streamhouse.lakehouse.specs import (
    table_uri as table_uri,
)


def ensure_table(spark: SparkSession, uri: str, spec: TableSpec) -> bool:
    """Create ``spec`` empty at ``uri`` if absent; return whether this call created it.

    A second call is a no-op and does not add a table version. It does not compare an existing
    table with ``spec``: a table created before a property changed keeps its old properties, and
    a drifted protocol is caught by :func:`assert_compatible`, not here.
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
