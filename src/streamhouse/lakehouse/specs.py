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
from streamhouse.contracts.enums import EventType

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
#: bin each batch into one file per partition (not a table feature: the protocol stays (1, 2)).
#: No auto compaction: it rewrote the whole day partition after almost every batch. The files are
#: compacted by the scheduled ``OPTIMIZE`` of the control plane instead. The log keeps 7 days
#: instead of 30; that only bounds time travel.
BRONZE_PROPERTIES: Mapping[str, str] = MappingProxyType(
    {
        **COMPAT_PROPERTIES,
        "delta.autoOptimize.optimizeWrite": "true",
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


#: Columns every typed Silver table starts with; ``region`` is the third segment of the charge point
#: id (``CP-ES-MAD-0001`` is in ``MAD``), ``event_date`` the UTC date of ``event_time``.
SILVER_ENVELOPE_DDL = (
    "event_id STRING, event_type STRING, schema_version STRING, event_time TIMESTAMP, "
    "produced_at TIMESTAMP, charge_point_id STRING, region STRING, connector_id INT, "
    "topic STRING, partition INT, offset BIGINT, kafka_timestamp TIMESTAMP, "
    "ingested_at TIMESTAMP, processed_at TIMESTAMP, event_date DATE"
)

#: The payload columns of each event type, with the types the lakehouse stores (the wire format
#: types them as text, see :func:`streamhouse.contracts.spark_ddl.payload_ddl`).
SILVER_PAYLOAD_DDL: Mapping[EventType, str] = MappingProxyType(
    {
        EventType.MeterValues: (
            "session_id STRING, driver_pseudo_id STRING, meter_wh BIGINT, power_w DOUBLE, "
            "voltage_v DOUBLE, current_a DOUBLE, soc_pct DOUBLE, temperature_c DOUBLE"
        ),
        EventType.StatusNotification: "status STRING, error_code STRING, info STRING",
        EventType.Heartbeat: "firmware_version STRING, uptime_s BIGINT, signal_dbm INT",
        EventType.SessionStarted: (
            "session_id STRING, driver_pseudo_id STRING, pepper_version BIGINT, "
            "id_tag_type STRING, meter_start_wh BIGINT, tariff_id STRING"
        ),
        EventType.SessionEnded: (
            "session_id STRING, driver_pseudo_id STRING, meter_stop_wh BIGINT, "
            "stop_reason STRING, started_at TIMESTAMP"
        ),
        EventType.PaymentReceipt: (
            "receipt_id STRING, session_id STRING, driver_pseudo_id STRING, "
            "energy_kwh DECIMAL(12,3), tariff_id STRING, price_energy DECIMAL(12,2), "
            "price_time DECIMAL(12,2), price_total DECIMAL(12,2), currency STRING, "
            "vat_rate DECIMAL(5,4), payment_method STRING, status STRING"
        ),
    }
)

#: The rejected records, with the reason; ``ingest_date`` is Bronze's.
SILVER_QUARANTINE_DDL = (
    "topic STRING, partition INT, offset BIGINT, kafka_timestamp TIMESTAMP, key STRING, "
    "value BINARY, headers ARRAY<STRUCT<key: STRING, value: STRING>>, reason STRING, "
    "detail STRING, ingested_at TIMESTAMP, quarantined_at TIMESTAMP, ingest_date DATE"
)


def _silver(name: str, event_type: EventType) -> TableSpec:
    payload = SILVER_PAYLOAD_DDL[event_type]
    # The pseudonym of the driver is what the lakehouse queries filter on, where there is one.
    z_order = ("driver_pseudo_id",) if "driver_pseudo_id" in payload else ()
    return TableSpec(
        name,
        f"silver/{name.removeprefix('silver_')}",
        f"{SILVER_ENVELOPE_DDL}, {payload}",
        ("event_date",),
        COMPAT_PROPERTIES,
        z_order,
    )


SILVER_METER_VALUES = _silver("silver_meter_values", EventType.MeterValues)
SILVER_STATUS_NOTIFICATIONS = _silver("silver_status_notifications", EventType.StatusNotification)
SILVER_HEARTBEATS = _silver("silver_heartbeats", EventType.Heartbeat)
SILVER_SESSION_STARTED = _silver("silver_session_started", EventType.SessionStarted)
SILVER_SESSION_ENDED = _silver("silver_session_ended", EventType.SessionEnded)
SILVER_PAYMENT_RECEIPTS = _silver("silver_payment_receipts", EventType.PaymentReceipt)
SILVER_QUARANTINE = TableSpec(
    "silver_quarantine",
    "silver/quarantine",
    SILVER_QUARANTINE_DDL,
    ("ingest_date",),
    COMPAT_PROPERTIES,
)

#: The six typed Silver tables, in the order of :class:`~streamhouse.contracts.enums.EventType`.
SILVER_TABLES: tuple[TableSpec, ...] = (
    SILVER_METER_VALUES,
    SILVER_STATUS_NOTIFICATIONS,
    SILVER_HEARTBEATS,
    SILVER_SESSION_STARTED,
    SILVER_SESSION_ENDED,
    SILVER_PAYMENT_RECEIPTS,
)

SILVER_BY_TYPE: Mapping[EventType, TableSpec] = MappingProxyType(
    dict(zip(EventType, SILVER_TABLES, strict=True))
)

CP_METRICS_1M = TableSpec(
    "cp_metrics_1m",
    "aggregates/cp_metrics_1m",
    "charge_point_id STRING, connector_id INT, window_start TIMESTAMP, window_end TIMESTAMP, "
    "samples INT, meter_start_wh BIGINT, meter_end_wh BIGINT, energy_wh BIGINT, "
    "avg_power_w DOUBLE, max_power_w DOUBLE, "
    "last_soc_pct DOUBLE, event_date DATE",
    ("event_date",),
    COMPAT_PROPERTIES,
)
"""One row per connector and closed minute of ``silver_meter_values``.

``meter_start_wh``/``meter_end_wh`` are the first and last meter readings of the minute;
``energy_wh`` is the meter's increase since the end of the previous minute (within the minute for
the first one of a session), never a sum of powers; ``event_date`` is the UTC date of
``window_start``.
"""

SITE_POWER_15M = TableSpec(
    "site_power_15m",
    "aggregates/site_power_15m",
    "site_id STRING, region STRING, window_start TIMESTAMP, window_end TIMESTAMP, "
    "active_connectors INT, avg_power_w DOUBLE, energy_wh BIGINT, event_date DATE",
    ("event_date",),
    COMPAT_PROPERTIES,
)
"""One row per site and closed 15-minute window, sliding every 5 minutes, of ``cp_metrics_1m``."""

CHARGING_SESSIONS = TableSpec(
    "charging_sessions",
    "aggregates/charging_sessions",
    "session_id STRING, charge_point_id STRING, connector_id INT, region STRING, site_id STRING, "
    "driver_pseudo_id STRING, pepper_version BIGINT, id_tag_type STRING, tariff_id STRING, "
    "started_at TIMESTAMP, ended_at TIMESTAMP, stop_reason STRING, meter_start_wh BIGINT, "
    "meter_stop_wh BIGINT, energy_kwh DECIMAL(12,3), price_energy DECIMAL(12,2), "
    "price_time DECIMAL(12,2), price_total DECIMAL(12,2), vat_rate DECIMAL(5,4), "
    "payment_method STRING, payment_status STRING, receipt_id STRING, updated_at TIMESTAMP, "
    "start_date DATE",
    ("start_date",),
    COMPAT_PROPERTIES,
    z_order=("driver_pseudo_id",),
)
"""One row per charging session, merged from its start, its end and its payment receipt.

A row appears with the first of the three events and is completed by the others; a column, once
known, keeps its value. ``site_id`` comes from the ``charge_points`` reference (NULL for a charge
point it lacks); ``payment_status`` is the receipt's ``status``; ``updated_at`` is when the row was
last merged; ``start_date`` is the UTC date of ``started_at``, NULL until that is known (a
receipt that arrives first) and never changed after.
"""

#: The aggregations: the windowed ones in the order they feed each other, then the sessions.
AGGREGATE_TABLES: tuple[TableSpec, ...] = (CP_METRICS_1M, SITE_POWER_15M, CHARGING_SESSIONS)

#: The tables ``streamhouse lakehouse show`` lists; the next layers add theirs here.
KNOWN_TABLES: tuple[TableSpec, ...] = (
    BRONZE_EVENTS,
    *SILVER_TABLES,
    SILVER_QUARANTINE,
    *AGGREGATE_TABLES,
)


def table_uri(settings: StreamingSettings, spec: TableSpec) -> str:
    """The ``s3a://`` location of ``spec`` in the lakehouse bucket."""
    return f"s3a://{settings.bucket}/{spec.path}"
