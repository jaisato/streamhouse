"""Reconcile what a producer run emitted (its Parquet manifest) with what Silver holds.

The manifest says, per event, whether the broker confirmed it; Silver and the quarantine say what
the pipeline kept. :func:`reconcile` compares them with DuckDB, without Spark, and answers three
questions: was anything lost (``missing``), was anything stored twice (``duplicated``) and did
every malformed record reach the quarantine. Events that a backfill cannot restore yet (their real
time is at or after Silver's watermark, see ``BackfillResult`` of the maintenance module)
are reported apart as ``pending_late`` instead of ``missing``.

Silver keeps the event ids, so the first two questions are scoped to the run by the manifest's ids.
The quarantine rows carry no event id: with a ``producer_id`` they are scoped to the run by that
header and by their Kafka timestamp, which must lie between the run's first and last emissions
(rounded outward to the millisecond). The producer stamps each record with ``min(emit_at, now)``
truncated to the millisecond, its emission time in a real-time run and in a backfill alike, so
neither Silver's lag nor a backfill needs a slack. Only runs of the same producer whose emission
windows overlap still count each other's rejects.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import duckdb

from streamhouse.contracts.enums import MALFORMED_FAULT
from streamhouse.lakehouse.duck import delta_uri, parquet_glob

QUARANTINE = "quarantine"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
#: Ids listed per category by :meth:`Reconciliation.render` before "... and N more".
_RENDERED_IDS = 10
_EXPECTED_SQL = (
    "CREATE OR REPLACE TEMPORARY TABLE streamhouse_reconcile_expected AS "
    "SELECT DISTINCT event_type, event_id FROM read_parquet(?) "
    "WHERE delivered AND fault <> ? AND event_id IS NOT NULL"
)
_FOUND_SQL = (
    "SELECT s.event_id, count(*) FROM delta_scan(?) AS s "
    "JOIN streamhouse_reconcile_expected AS e ON e.event_id = s.event_id AND e.event_type = ? "
    "GROUP BY s.event_id"
)
_ABSENT_SQL = (
    "SELECT e.event_id FROM streamhouse_reconcile_expected AS e WHERE e.event_type = ? "
    "AND NOT EXISTS (SELECT 1 FROM delta_scan(?) AS s WHERE s.event_id = e.event_id) "
    "ORDER BY e.event_id"
)
_TYPES_SQL = "SELECT DISTINCT event_type FROM streamhouse_reconcile_expected"
_COUNT_SQL = "SELECT count(*) FROM streamhouse_reconcile_expected WHERE event_type = ?"
_MALFORMED_SQL = "SELECT count(*) FROM read_parquet(?) WHERE delivered AND fault = ?"
_QUARANTINE_SQL = "SELECT count(*) FROM delta_scan(?)"
#: The run's emission window in microseconds since the epoch, rounded outward to the millisecond
#: of the Kafka timestamps: the first emission floored, the last one ceiled.
_WINDOW_SQL = (
    "SELECT CAST(floor(epoch_us(min(emitted_at)) / 1000.0) * 1000 AS BIGINT), "
    "CAST(ceil(epoch_us(max(emitted_at)) / 1000.0) * 1000 AS BIGINT) FROM read_parquet(?)"
)
_QUARANTINE_BY_RUN_SQL = (
    "SELECT count(*) FROM delta_scan(?) "
    "WHERE len(list_filter(headers, h -> h.key = 'producer_id' AND h.value = ?)) > 0 "
    "AND epoch_us(kafka_timestamp) BETWEEN ? AND ?"
)


@dataclass(frozen=True)
class Reconciliation:
    """The comparison of one run's manifest with Silver and the quarantine.

    ``expected_by_type`` counts the distinct delivered, well-formed event ids of the manifest per
    event type; ``found_by_type`` how many of those ids Silver holds. ``missing`` are expected ids
    absent from Silver, ``duplicated`` ids Silver holds more than once and ``pending_late`` the
    absent ids whose real time (the UUIDv7 time) is at or after ``late_cutoff``, which are listed
    in ``pending_late_ids`` and do not count as missing.
    """

    run_id: str
    expected_by_type: dict[str, int]
    found_by_type: dict[str, int]
    missing: list[str]
    duplicated: list[str]
    quarantined_expected: int
    quarantined_found: int
    pending_late: int
    pending_late_ids: list[str]
    late_cutoff: datetime | None

    @property
    def ok(self) -> bool:
        """Nothing missing, nothing duplicated and every malformed record quarantined."""
        return (
            not self.missing
            and not self.duplicated
            and self.quarantined_found == self.quarantined_expected
        )

    def to_dict(self) -> dict[str, Any]:
        """A JSON-serialisable view (``late_cutoff`` as ISO 8601)."""
        return {
            "run_id": self.run_id,
            "ok": self.ok,
            "expected_by_type": dict(self.expected_by_type),
            "found_by_type": dict(self.found_by_type),
            "missing": list(self.missing),
            "duplicated": list(self.duplicated),
            "quarantined_expected": self.quarantined_expected,
            "quarantined_found": self.quarantined_found,
            "pending_late": self.pending_late,
            "pending_late_ids": list(self.pending_late_ids),
            "late_cutoff": None if self.late_cutoff is None else self.late_cutoff.isoformat(),
        }

    def render(self) -> list[str]:
        """The human-readable report, one line per entry."""
        lines = [f"run {self.run_id}: {'OK' if self.ok else 'FAILED'}"]
        width = max((len(name) for name in self.expected_by_type), default=0)
        for name, expected in self.expected_by_type.items():
            found = self.found_by_type.get(name, 0)
            lines.append(f"  {name.ljust(width)}  expected {expected}  found {found}")
        lines.append(
            f"  quarantine  expected {self.quarantined_expected}  found {self.quarantined_found}"
        )
        cutoff = "" if self.late_cutoff is None else f" (cutoff {self.late_cutoff.isoformat()})"
        for label, ids in (
            ("missing", self.missing),
            ("duplicated", self.duplicated),
            ("pending late", self.pending_late_ids),
        ):
            count = self.pending_late if label == "pending late" else len(ids)
            lines.append(f"{label}: {count}{cutoff if label == 'pending late' else ''}")
            lines.extend(f"  {event_id}" for event_id in ids[:_RENDERED_IDS])
            if len(ids) > _RENDERED_IDS:
                lines.append(f"  ... and {len(ids) - _RENDERED_IDS} more")
        return lines


def event_time_ms(event_id: str) -> int:
    """The milliseconds since the epoch in the first 48 bits of a UUIDv7 ``event_id``."""
    return int(event_id.replace("-", "")[:12], 16)


def _cutoff_ms(late_cutoff: datetime) -> int:
    aware = late_cutoff if late_cutoff.tzinfo is not None else late_cutoff.replace(tzinfo=UTC)
    return (aware - _EPOCH) // timedelta(milliseconds=1)


def reconcile(
    con: duckdb.DuckDBPyConnection,
    manifest_uri: str,
    run_id: str,
    uris: Mapping[str, str],
    *,
    late_cutoff: datetime | None = None,
    producer_id: str | None = None,
) -> Reconciliation:
    """Compare the manifest of ``run_id`` with the Silver tables and the quarantine.

    ``uris`` maps each event type value (``"MeterValues"``) to its Silver table and
    ``"quarantine"`` to the quarantine; the manifest is read from
    ``<manifest_uri>/<run_id>/*.parquet`` (local or ``s3://``, through the connection's secret).
    An event type in the manifest without a table in ``uris`` raises ``ValueError``; a run with no
    manifest files raises DuckDB's ``IOException`` instead of reporting zero events.

    ``late_cutoff`` (naive means UTC) turns the absent ids whose UUIDv7 time is at or after it into
    ``pending_late``; without it every absent id is ``missing``. The quarantine holds the rejects
    of every producer and every run, so ``producer_id`` keeps only the rows whose ``producer_id``
    header matches and whose ``kafka_timestamp`` lies within ``[floor_ms(min(emitted_at)),
    ceil_ms(max(emitted_at))]`` of the manifest, bounds included; a row without one never counts.
    Without it all rows count, whatever their time, which is right only for an isolated run (a
    quarantine that holds nothing else).
    """
    manifest = parquet_glob(f"{manifest_uri.rstrip('/')}/{run_id}")
    tables = {name: uri for name, uri in uris.items() if name != QUARANTINE}
    con.execute(_EXPECTED_SQL, [manifest, MALFORMED_FAULT])
    try:
        manifest_types = [r[0] for r in con.execute(_TYPES_SQL).fetchall()]
        unknown = sorted(set(manifest_types) - set(tables))
        if unknown:
            raise ValueError(f"the manifest has event types without a table: {', '.join(unknown)}")
        expected_by_type: dict[str, int] = {}
        found_by_type: dict[str, int] = {}
        duplicated: list[str] = []
        missing: list[str] = []
        pending: list[str] = []
        cutoff = None if late_cutoff is None else _cutoff_ms(late_cutoff)
        for name, uri in tables.items():
            table = delta_uri(uri)
            count = con.execute(_COUNT_SQL, [name])
            expected_by_type[name] = int(count.fetchone()[0])  # type: ignore[index]
            found = con.execute(_FOUND_SQL, [table, name]).fetchall()
            found_by_type[name] = len(found)
            duplicated.extend(row[0] for row in found if row[1] > 1)
            for (event_id,) in con.execute(_ABSENT_SQL, [name, table]).fetchall():
                late = cutoff is not None and event_time_ms(event_id) >= cutoff
                (pending if late else missing).append(event_id)
        quarantined_expected = _scalar(con, _MALFORMED_SQL, [manifest, MALFORMED_FAULT])
        quarantine = delta_uri(uris[QUARANTINE])
        if producer_id is None:
            quarantined_found = _scalar(con, _QUARANTINE_SQL, [quarantine])
        else:
            first, last = con.execute(_WINDOW_SQL, [manifest]).fetchall()[0]
            params = [quarantine, producer_id, first, last]
            quarantined_found = _scalar(con, _QUARANTINE_BY_RUN_SQL, params)
    finally:
        con.execute("DROP TABLE IF EXISTS streamhouse_reconcile_expected")
    return Reconciliation(
        run_id=run_id,
        expected_by_type=expected_by_type,
        found_by_type=found_by_type,
        missing=sorted(missing),
        duplicated=sorted(duplicated),
        quarantined_expected=quarantined_expected,
        quarantined_found=quarantined_found,
        pending_late=len(pending),
        pending_late_ids=sorted(pending),
        late_cutoff=late_cutoff,
    )


def _scalar(con: duckdb.DuckDBPyConnection, sql: str, params: list[Any]) -> int:
    """The single number an aggregate query without ``GROUP BY`` returns."""
    return int(con.execute(sql, params).fetchall()[0][0])
