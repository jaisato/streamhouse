"""The records of a holder: which tables are their data, and which columns of each (ADR-0012).

A holder's data are the rows of the four Silver tables of events that carry a driver whose
``driver_pseudo_id`` is theirs, and their sessions. Status notifications and heartbeats describe the
charge point alone, so they are no record type. A record exposes every column of its table but the
Kafka coordinates and the times of the pipeline (:data:`EXCLUDED_COLUMNS`): what the event says,
where and when, plus the lakehouse's ``region`` and ``event_date``. A session exposes every column
of ``charging_sessions`` and ``is_complete`` (:data:`SESSION_DERIVED_COLUMNS`).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType

from streamhouse.contracts.enums import EventType
from streamhouse.lakehouse.specs import (
    CHARGING_SESSIONS,
    SILVER_BY_TYPE,
    SILVER_ENVELOPE_DDL,
    SILVER_PAYLOAD_DDL,
    TableSpec,
)


class RecordType(StrEnum):
    """A kind of record a holder can obtain: the name of its Silver table."""

    meter_values = "meter_values"
    session_started = "session_started"
    session_ended = "session_ended"
    payment_receipts = "payment_receipts"


#: The columns of a Silver table that are no record's: where Kafka kept the event, when it was
#: produced, ingested and processed. They describe the pipeline, not the holder.
EXCLUDED_COLUMNS: tuple[str, ...] = (
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
    "ingested_at",
    "processed_at",
    "produced_at",
)

#: A comma between two columns, not the one inside a type such as ``DECIMAL(12,3)``.
_COLUMN_SEPARATOR = re.compile(r",\s*(?![^(]*\))")


def _column_names(ddl: str) -> tuple[str, ...]:
    """The column names of a flat Spark DDL (``"a STRING, b DECIMAL(12,3)"``), in order."""
    return tuple(column.split()[0] for column in _COLUMN_SEPARATOR.split(ddl.strip()))


@dataclass(frozen=True)
class RecordSpec:
    """A record type: its Silver table, the event type the table holds and the columns exposed."""

    table: TableSpec
    event_type: EventType
    columns: tuple[str, ...]


def _record(event_type: EventType) -> RecordSpec:
    ddl = f"{SILVER_ENVELOPE_DDL}, {SILVER_PAYLOAD_DDL[event_type]}"
    columns = tuple(name for name in _column_names(ddl) if name not in EXCLUDED_COLUMNS)
    return RecordSpec(SILVER_BY_TYPE[event_type], event_type, columns)


RECORD_SPECS: Mapping[RecordType, RecordSpec] = MappingProxyType(
    {
        RecordType.meter_values: _record(EventType.MeterValues),
        RecordType.session_started: _record(EventType.SessionStarted),
        RecordType.session_ended: _record(EventType.SessionEnded),
        RecordType.payment_receipts: _record(EventType.PaymentReceipt),
    }
)

#: The columns of a session stored in ``charging_sessions``: all of them, in order.
SESSION_STORED_COLUMNS: tuple[str, ...] = _column_names(CHARGING_SESSIONS.schema_ddl)
#: The columns of a session derived from the stored ones, with their SQL expression (DuckDB, over
#: ``charging_sessions``): the one definition the queries and the exports select. ``is_complete``
#: says whether the three events have all arrived; never NULL. ``started_at`` alone does not prove
#: the start event did, since the end event carries a copy of it that fills the column in, so the
#: start is told by ``meter_start_wh``, which only the start event brings.
SESSION_DERIVED_COLUMNS: Mapping[str, str] = MappingProxyType(
    {
        "is_complete": (
            "started_at IS NOT NULL AND meter_start_wh IS NOT NULL "
            "AND ended_at IS NOT NULL AND receipt_id IS NOT NULL"
        )
    }
)
#: The columns of a holder's session, one shape in both freshness modes (all read from
#: ``charging_sessions``): the stored ones, then the derived ones.
SESSION_COLUMNS: tuple[str, ...] = (*SESSION_STORED_COLUMNS, *SESSION_DERIVED_COLUMNS)
#: The select list of a session over ``charging_sessions``, one item per :data:`SESSION_COLUMNS`:
#: a stored column by its name, a derived one as ``(<expression>) AS <name>``.
SESSION_SELECT: tuple[str, ...] = (
    *SESSION_STORED_COLUMNS,
    *(f"({sql}) AS {name}" for name, sql in SESSION_DERIVED_COLUMNS.items()),
)

#: The name of a holder's sessions where a record type's would go: the scope of a grant of them
#: and the record type their cursors name.
SESSIONS = "sessions"

#: What a grant to a third party may cover: each record type and the sessions.
GRANT_SCOPES: tuple[str, ...] = (*RecordType, SESSIONS)
