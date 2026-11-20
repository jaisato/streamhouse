"""Unit tests for parity sample export and manifest hashing."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pytest

from streamhouse.parity.sample import (
    FIXTURES_END,
    FIXTURES_START,
    REFERENCE_TABLES,
    SAMPLE_TABLES,
    SampleManifest,
    export_sample,
    parse_utc_iso,
    utc_iso,
)

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"


def test_utc_iso_and_parse_handle_naive_and_offset_datetimes() -> None:
    madrid = datetime(2026, 11, 1, 1, 0, tzinfo=ZoneInfo("Europe/Madrid"))
    naive = datetime(2026, 11, 1, 0, 0)

    assert utc_iso(madrid) == "2026-11-01T00:00:00Z"
    assert utc_iso(naive) == "2026-11-01T00:00:00Z"
    assert parse_utc_iso("2026-11-01T00:00:00") == datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    assert parse_utc_iso("2026-11-01T01:00:00+01:00") == datetime(2026, 11, 1, 0, 0, tzinfo=UTC)


def test_export_sample_is_deterministic_and_manifest_round_trips(tmp_path: Path) -> None:
    first = export_sample(
        lakehouse_uri=str(FIXTURES),
        out=tmp_path / "one",
        start=FIXTURES_START,
        end=FIXTURES_END,
        source="fixtures",
    )
    second = export_sample(
        lakehouse_uri=str(FIXTURES),
        out=tmp_path / "two",
        start=datetime(2026, 11, 1, 0, 0),
        end=datetime(2026, 11, 4, 0, 0),
        source="fixtures",
    )

    assert first == second
    assert first.sha256() == second.sha256()
    assert first.sample_id.startswith("fixtures-20261101-")
    assert set(first.tables) == set(SAMPLE_TABLES) | set(REFERENCE_TABLES)
    assert all(entry.rows > 0 for entry in first.tables.values())

    loaded = SampleManifest.read(tmp_path / "one" / "manifest.json")
    assert loaded == first
    assert loaded.sha256() == first.sha256()


def test_export_sample_rejects_empty_window_reversed_bounds_and_oversized_sample(
    tmp_path: Path,
) -> None:
    with pytest.raises(ValueError, match="vacía"):
        export_sample(
            lakehouse_uri=str(FIXTURES),
            out=tmp_path / "rev",
            start=FIXTURES_END,
            end=FIXTURES_START,
            source="fixtures",
        )

    with pytest.raises(ValueError, match="silver_meter_values"):
        export_sample(
            lakehouse_uri=str(FIXTURES),
            out=tmp_path / "empty",
            start=datetime(2025, 1, 1, tzinfo=UTC),
            end=datetime(2025, 1, 2, tzinfo=UTC),
            source="fixtures",
        )

    with pytest.raises(ValueError, match="límite"):
        export_sample(
            lakehouse_uri=str(FIXTURES),
            out=tmp_path / "small-cap",
            start=FIXTURES_START,
            end=FIXTURES_END,
            source="fixtures",
            max_bytes=10,
        )


def test_export_sample_rejects_empty_reference_table(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    shutil.copytree(FIXTURES, lake)
    con = duckdb.connect()
    try:
        empty_ref = lake / "reference" / "tariffs" / "part-00000.parquet"
        con.execute(
            f"COPY (SELECT * FROM read_parquet('{empty_ref}') LIMIT 0) "  # noqa: S608
            f"TO '{empty_ref}' (FORMAT parquet)"
        )
    finally:
        con.close()

    with pytest.raises(ValueError, match="tariffs"):
        export_sample(
            lakehouse_uri=str(lake),
            out=tmp_path / "out",
            start=FIXTURES_START,
            end=FIXTURES_END,
            source="fixtures",
        )


def test_manifest_read_rejects_unknown_source(tmp_path: Path) -> None:
    bad = tmp_path / "manifest.json"
    bad.write_text(
        json.dumps({"sample_id": "x", "source": "other", "start": "s", "end": "e", "tables": {}}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Origen de muestra no válido"):
        SampleManifest.read(bad)
