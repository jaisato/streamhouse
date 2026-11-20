"""Unit tests for parity Markdown rendering and delimited document updates."""

from __future__ import annotations

from pathlib import Path

import pytest

from streamhouse.parity.compare import ParityResult, ParityRow
from streamhouse.parity.report import END_MARKER, START_MARKER, render_table, update_doc
from streamhouse.parity.sample import SampleManifest, TableEntry


def _manifest() -> SampleManifest:
    return SampleManifest(
        sample_id="fixtures-20261101-deadbeef",
        source="fixtures",
        start="2026-11-01T00:00:00Z",
        end="2026-11-04T00:00:00Z",
        tables={"silver_meter_values": TableEntry(rows=10, files={"a.parquet": "0" * 64})},
    )


def test_render_table_formats_ok_and_failures() -> None:
    manifest = _manifest()
    ok_result = ParityResult(
        ok=True,
        rows=[
            ParityRow("cp_metrics_1m", "rows", 179, 179, "ok"),
            ParityRow("cp_metrics_1m", "sum_energy_wh", 1000, 1000, "ok"),
        ],
        expected_engine="spark-4.1.4+duckdb-1.5.6",
        actual_engine="databricks-19",
        manifest_sha256=manifest.sha256(),
    )
    rendered = render_table(ok_result, manifest, run_url="https://example.test/runs/1")

    assert "fixtures-20261101-deadbeef" in rendered
    assert "https://example.test/runs/1" in rendered
    assert "| `cp_metrics_1m` | 179 | 2 | `ok` |" in rendered
    assert "Diferencias detectadas" not in rendered

    fail_result = ParityResult(
        ok=False,
        rows=[
            ParityRow("cp_metrics_1m", "rows", 179, 178, "diff"),
            ParityRow("dim_site", "__table__", "present", None, "missing"),
        ],
        expected_engine="local",
        actual_engine="remote",
        manifest_sha256=manifest.sha256(),
    )
    failed_md = render_table(fail_result, manifest)

    assert "| `cp_metrics_1m` | 179 / 178 | 1 | `diff` |" in failed_md
    assert "| `dim_site` | - | 1 | `missing` |" in failed_md
    assert "Diferencias detectadas:" in failed_md


def test_update_doc_replaces_only_between_markers_and_rejects_missing_markers(
    tmp_path: Path,
) -> None:
    doc = tmp_path / "databricks.md"
    doc.write_text(
        f"# Paridad\n\n{START_MARKER}\nviejo\n{END_MARKER}\n\nPie.\n",
        encoding="utf-8",
    )

    update_doc(doc, "nueva tabla")

    assert doc.read_text(encoding="utf-8") == (
        f"# Paridad\n\n{START_MARKER}\n\nnueva tabla\n\n{END_MARKER}\n\nPie.\n"
    )

    broken = tmp_path / "broken.md"
    broken.write_text("# Sin marcadores\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Faltan los marcadores"):
        update_doc(broken, "tabla")
