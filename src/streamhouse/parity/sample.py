"""Export a deterministic Parquet sample of Silver and reference tables with a hashed manifest."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

from streamhouse.config import S3Settings
from streamhouse.lakehouse.specs import (
    SILVER_METER_VALUES,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_SESSION_ENDED,
    SILVER_SESSION_STARTED,
    TableSpec,
)

SampleSource = Literal["fixtures", "lakehouse"]

#: Silver tables included in a parity sample (the four inputs to the batch aggregations).
SAMPLE_TABLES: tuple[str, ...] = (
    "silver_meter_values",
    "silver_session_started",
    "silver_session_ended",
    "silver_payment_receipts",
)
#: Reference tables exported alongside Silver so both engines join the exact same network snapshot.
REFERENCE_TABLES: tuple[str, ...] = ("charge_points", "sites", "tariffs")
#: Mapping from Silver table name to its :class:`TableSpec`.
SILVER_SPECS: Mapping[str, TableSpec] = MappingProxyType(
    {
        spec.name: spec
        for spec in (
            SILVER_METER_VALUES,
            SILVER_SESSION_STARTED,
            SILVER_SESSION_ENDED,
            SILVER_PAYMENT_RECEIPTS,
        )
    }
)
#: Hard size cap on an exported sample so uploads stay well inside Free Edition quotas.
MAX_SAMPLE_BYTES = 200 * 1024 * 1024
#: Half-open UTC window covering the three deterministic fixture days (2026-11-01 .. 2026-11-03).
FIXTURES_START = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
FIXTURES_END = datetime(2026, 11, 4, 0, 0, tzinfo=UTC)


def utc_iso(value: datetime) -> str:
    """Format ``value`` as ISO-8601 UTC with trailing ``Z`` (naive datetimes are treated as UTC)."""
    aware = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return aware.isoformat().replace("+00:00", "Z")


def parse_utc_iso(value: str) -> datetime:
    """Parse an ISO-8601 timestamp into an aware UTC ``datetime``."""
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65_536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _sql_literal(value: str) -> str:
    return value.replace("'", "''")


@dataclass(frozen=True)
class TableEntry:
    """Row count and per-file SHA-256 checksums of one table in a parity sample."""

    rows: int
    files: dict[str, str]

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-compatible dictionary."""
        return {"rows": self.rows, "files": dict(sorted(self.files.items()))}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TableEntry:
        """Deserialize from a parsed JSON dictionary."""
        return cls(
            rows=int(data["rows"]),
            files={str(k): str(v) for k, v in dict(data["files"]).items()},
        )


@dataclass(frozen=True)
class SampleManifest:
    """Immutable inventory of an exported parity sample, identified by its canonical SHA-256."""

    sample_id: str
    source: SampleSource
    start: str
    end: str
    tables: dict[str, TableEntry]

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-compatible dictionary."""
        return {
            "sample_id": self.sample_id,
            "source": self.source,
            "start": self.start,
            "end": self.end,
            "tables": {name: self.tables[name].to_dict() for name in sorted(self.tables)},
        }

    def canonical_json(self) -> str:
        """Canonical JSON (sorted keys, compact separators) used to compute :meth:`sha256`."""
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    def sha256(self) -> str:
        """Hex SHA-256 digest of :meth:`canonical_json`."""
        return hashlib.sha256(self.canonical_json().encode("utf-8")).hexdigest()

    def write(self, path: Path) -> None:
        """Write the manifest as formatted JSON to ``path``."""
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self.to_dict(), indent=2, sort_keys=True, ensure_ascii=False)
        path.write_text(f"{payload}\n", encoding="utf-8")

    @classmethod
    def read(cls, path: Path) -> SampleManifest:
        """Read and parse a :class:`SampleManifest` from ``path``."""
        data = json.loads(path.read_text(encoding="utf-8"))
        source = data["source"]
        if source not in ("fixtures", "lakehouse"):
            raise ValueError(f"Origen de muestra no válido en {path}: {source!r}")
        tables = {
            str(name): TableEntry.from_dict(entry) for name, entry in dict(data["tables"]).items()
        }
        return cls(
            sample_id=str(data["sample_id"]),
            source=source,
            start=str(data["start"]),
            end=str(data["end"]),
            tables=tables,
        )


def _content_id(
    source: SampleSource, start_utc: datetime, start_iso: str, end_iso: str, tables: dict[str, Any]
) -> str:
    payload = {
        "source": source,
        "start": start_iso,
        "end": end_iso,
        "tables": {name: tables[name].to_dict() for name in sorted(tables)},
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    short_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    return f"{source}-{start_utc:%Y%m%d}-{short_hash}"


def export_sample(
    *,
    lakehouse_uri: str,
    out: Path,
    start: datetime,
    end: datetime,
    source: SampleSource,
    s3: S3Settings | None = None,
    reference_prefix: str = "reference",
    max_bytes: int = MAX_SAMPLE_BYTES,
) -> SampleManifest:
    """Export Silver (in ``[start, end)`` UTC) and reference tables to ``out`` as Parquet.

    Uses DuckDB in read-only mode (no Spark, no writes to ``lakehouse_uri``). Raises
    ``ValueError`` if ``start >= end``, if any Silver or reference table yields zero rows, or if
    the total Parquet size exceeds ``max_bytes``.
    """
    start_utc = start.replace(tzinfo=UTC) if start.tzinfo is None else start.astimezone(UTC)
    end_utc = end.replace(tzinfo=UTC) if end.tzinfo is None else end.astimezone(UTC)
    if start_utc >= end_utc:
        raise ValueError(
            f"La ventana de muestra está vacía: {utc_iso(start_utc)} >= {utc_iso(end_utc)}"
        )

    start_iso = utc_iso(start_utc)
    end_iso = utc_iso(end_utc)
    from streamhouse.lakehouse import duck

    base_uri = duck.delta_uri(lakehouse_uri).rstrip("/")
    out.mkdir(parents=True, exist_ok=True)

    tables: dict[str, TableEntry] = {}
    total_bytes = 0

    con = duck.connect(s3)
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET threads = 1")
        for name in SAMPLE_TABLES:
            spec = SILVER_SPECS[name]
            short = name.removeprefix("silver_")
            uri = f"{base_uri}/{spec.path}"
            con.execute(
                "CREATE OR REPLACE TEMP TABLE _slice AS "
                "SELECT * FROM delta_scan(?) "
                "WHERE event_date >= ? AND event_date <= ? "
                "AND event_time >= ? AND event_time < ? "
                "ORDER BY event_time, event_id",
                [uri, start_utc.date(), end_utc.date(), start_utc, end_utc],
            )
            row = con.execute("SELECT count(*) FROM _slice").fetchone()
            rows = int(row[0]) if row is not None else 0
            if rows == 0:
                raise ValueError(
                    f"La tabla {name} no tiene filas en la ventana [{start_iso}, {end_iso})"
                )
            rel_path = f"silver/{short}/part-0.parquet"
            dest = out / rel_path
            dest.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"COPY _slice TO '{_sql_literal(str(dest))}' (FORMAT parquet, COMPRESSION zstd)"
            )
            total_bytes += dest.stat().st_size
            tables[name] = TableEntry(rows=rows, files={rel_path: _sha256_file(dest)})

        for ref in REFERENCE_TABLES:
            ref_glob = duck.parquet_glob(f"{base_uri}/{reference_prefix}/{ref}")
            con.execute(
                "CREATE OR REPLACE TEMP TABLE _slice AS SELECT * FROM read_parquet(?) ORDER BY ALL",
                [ref_glob],
            )
            row = con.execute("SELECT count(*) FROM _slice").fetchone()
            rows = int(row[0]) if row is not None else 0
            if rows == 0:
                raise ValueError(f"La tabla de referencia {ref} está vacía")
            rel_path = f"reference/{ref}/part-0.parquet"
            dest = out / rel_path
            dest.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"COPY _slice TO '{_sql_literal(str(dest))}' (FORMAT parquet, COMPRESSION zstd)"
            )
            total_bytes += dest.stat().st_size
            tables[ref] = TableEntry(rows=rows, files={rel_path: _sha256_file(dest)})
    finally:
        con.close()

    if total_bytes > max_bytes:
        raise ValueError(
            f"La muestra supera el límite de {max_bytes} bytes ({total_bytes} bytes exportados)"
        )

    sample_id = _content_id(source, start_utc, start_iso, end_iso, tables)
    manifest = SampleManifest(
        sample_id=sample_id,
        source=source,
        start=start_iso,
        end=end_iso,
        tables=tables,
    )
    manifest.write(out / "manifest.json")
    return manifest
