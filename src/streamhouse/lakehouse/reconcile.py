"""Reconcile what a producer run emitted (its Parquet manifest) with what Silver holds.

The manifest says, per event, whether the broker confirmed it; Silver and the quarantine say what
the pipeline kept. :func:`reconcile` compares them with DuckDB, without Spark, and answers three
questions: was anything lost (``missing``), was anything stored twice (``duplicated``) and did
every malformed record reach the quarantine. Events that a backfill cannot restore yet (their real
time is at or after Silver's watermark, see ``BackfillResult`` of the maintenance module)
are reported apart as ``pending_late`` instead of ``missing``.

Silver keeps the event ids, so the first two questions are scoped to the run by the manifest's ids.
The quarantine rows carry no event id: with a ``producer_id`` they are scoped to the run by that
header and by time, the rows whose ``quarantined_at`` (Kafka's timestamp when it is null) lies
between the run's first emission and :data:`QUARANTINE_SLACK` after its last one, or whose Kafka
timestamp lies between its first and last emissions. The producer stamps each record with its
emission time in milliseconds, so the second test finds the rejects of a backfill run (emitted in
the past, quarantined now) too. Two runs of the same producer still count each other's rejects
when one starts less than :data:`QUARANTINE_SLACK` after the other ends, or when they overlap.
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
#: How long after a run's last emission its rejects can still reach the quarantine: Silver's lag
#: plus the backfill that may run after the drain.
QUARANTINE_SLACK = timedelta(hours=2)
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
#: The run's window in microseconds since the epoch: its first emission, floored to the
#: millisecond of the Kafka timestamp; its last emission; and the last one plus the slack.
_WINDOW_SQL = (
    "SELECT epoch_ms(min(emitted_at)) * 1000, epoch_us(max(emitted_at)), "
    "epoch_us(max(emitted_at)) + ? FROM read_parquet(?)"
)
_QUARANTINE_BY_RUN_SQL = (
    "SELECT count(*) FROM delta_scan(?) "
    "WHERE len(list_filter(headers, h -> h.key = 'producer_id' AND h.value = ?)) > 0 "
    "AND (epoch_us(coalesce(quarantined_at, kafka_timestamp)) BETWEEN ? AND ? "
    "OR epoch_us(kafka_timestamp) BETWEEN ? AND ?)"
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
    header matches and whose ``quarantined_at`` (or, when null, ``kafka_timestamp``) lies within
    ``[min(emitted_at), max(emitted_at) + QUARANTINE_SLACK]`` of the manifest, or whose
    ``kafka_timestamp`` lies within ``[min(emitted_at), max(emitted_at)]`` (a backfill run), bounds
    included and the first one floored to the millisecond. Without it all rows count, whatever
    their time, which is right only for an isolated run (a quarantine that holds nothing else).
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
            slack_us = QUARANTINE_SLACK // timedelta(microseconds=1)
            first, last, until = con.execute(_WINDOW_SQL, [slack_us, manifest]).fetchall()[0]
            params = [quarantine, producer_id, first, until, first, last]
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
