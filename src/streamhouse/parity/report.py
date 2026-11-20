"""Render a Markdown parity table and update the delimited section of a document."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

from streamhouse.parity.compare import ParityResult, ParityRow
from streamhouse.parity.sample import SampleManifest

START_MARKER = "<!-- parity:start -->"
END_MARKER = "<!-- parity:end -->"


def _table_status(rows: list[ParityRow]) -> str:
    statuses = {row.status for row in rows}
    if "missing" in statuses:
        return "missing"
    if "diff" in statuses:
        return "diff"
    return "ok"


def _row_count_cell(rows: list[ParityRow]) -> str:
    for row in rows:
        if row.metric == "rows":
            if row.expected == row.actual:
                return str(row.actual)
            return f"{row.expected} / {row.actual}"
    return "-"


def render_table(
    result: ParityResult, manifest: SampleManifest, *, run_url: str | None = None
) -> str:
    """Render ``result`` and ``manifest`` as a Markdown summary table."""
    by_table: dict[str, list[ParityRow]] = defaultdict(list)
    for row in result.rows:
        by_table[row.table].append(row)

    estado = "OK (paridad exacta dentro de tolerancia)" if result.ok else "FALLO (hay diferencias)"
    lines = [
        f"- **Muestra**: `{manifest.sample_id}` (`{manifest.source}`, "
        f"`{manifest.start}` → `{manifest.end}`)",
        f"- **Manifiesto (SHA-256)**: `{manifest.sha256()[:16]}`",
        f"- **Esperado**: `{result.expected_engine}`",
        f"- **Real**: `{result.actual_engine}`",
    ]
    if run_url:
        lines.append(f"- **Ejecución**: {run_url}")
    lines.append(f"- **Resultado**: {estado}")
    lines.append("")
    lines.append("| Tabla | Filas | Métricas comprobadas | Estado |")
    lines.append("| --- | ---: | ---: | --- |")
    for table in sorted(by_table):
        t_rows = by_table[table]
        status = _table_status(t_rows)
        lines.append(f"| `{table}` | {_row_count_cell(t_rows)} | {len(t_rows)} | `{status}` |")

    failed = [row for row in result.rows if row.status != "ok"]
    if failed:
        lines.append("")
        lines.append("Diferencias detectadas:")
        lines.append("")
        lines.append("| Tabla | Métrica | Esperado | Real | Estado |")
        lines.append("| --- | --- | --- | --- | --- |")
        for row in failed:
            lines.append(
                f"| `{row.table}` | `{row.metric}` | `{row.expected}` | `{row.actual}` "
                f"| `{row.status}` |"
            )

    return "\n".join(lines)


def update_doc(doc: Path, table: str) -> None:
    """Replace the block between :data:`START_MARKER` and :data:`END_MARKER` in ``doc``."""
    text = doc.read_text(encoding="utf-8")
    start_idx = text.find(START_MARKER)
    end_idx = text.find(END_MARKER)
    if start_idx == -1 or end_idx == -1 or end_idx < start_idx:
        raise ValueError(f"Faltan los marcadores {START_MARKER} y {END_MARKER} en {doc}")
    before = text[: start_idx + len(START_MARKER)]
    after = text[end_idx:]
    updated = f"{before}\n\n{table.strip()}\n\n{after}"
    doc.write_text(updated, encoding="utf-8")
