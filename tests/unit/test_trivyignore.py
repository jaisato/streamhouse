"""House rules of ``.trivyignore.yaml``: every ignored CVE states why and expires within 90 days."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
MAX_EXPIRY_DAYS = 90


def validate_trivyignore(data: dict[str, Any], *, today: date) -> None:
    """Validate a parsed ``.trivyignore.yaml`` mapping against project policy."""
    if not isinstance(data, dict) or set(data) - {"vulnerabilities"}:
        raise ValueError(".trivyignore.yaml solo puede contener la clave 'vulnerabilities'")
    entries = data.get("vulnerabilities", [])
    if not isinstance(entries, list):
        raise ValueError("'vulnerabilities' debe ser una lista")
    latest = today + timedelta(days=MAX_EXPIRY_DAYS)
    for entry in entries:
        vuln_id = str(entry.get("id") or "").strip()
        statement = str(entry.get("statement") or "").strip()
        raw_expiry = entry.get("expired_at")
        if not vuln_id:
            raise ValueError("cada entrada debe tener un 'id' no vacío")
        if not statement:
            raise ValueError(f"{vuln_id} debe explicar el motivo en 'statement'")
        if isinstance(raw_expiry, datetime):
            expiry = raw_expiry.date()
        elif isinstance(raw_expiry, date):
            expiry = raw_expiry
        elif isinstance(raw_expiry, str) and raw_expiry.strip():
            expiry = date.fromisoformat(raw_expiry.strip()[:10])
        else:
            raise ValueError(f"{vuln_id} debe fijar 'expired_at'")
        if expiry < today:
            raise ValueError(f"{vuln_id} tiene 'expired_at' vencida ({expiry})")
        if expiry > latest:
            raise ValueError(f"{vuln_id} supera el máximo de {MAX_EXPIRY_DAYS} días ({expiry})")


def test_the_repo_trivyignore_satisfies_expiry_and_statement_rules() -> None:
    path = ROOT / ".trivyignore.yaml"
    assert path.is_file()
    data = yaml.safe_load(path.read_text())

    validate_trivyignore(data, today=datetime.now(UTC).date())


def test_an_empty_trivyignore_is_valid() -> None:
    validate_trivyignore({"vulnerabilities": []}, today=date(2026, 11, 15))


@pytest.mark.parametrize(
    ("entry", "match"),
    [
        ({"id": "", "statement": "x", "expired_at": date(2026, 12, 1)}, "id"),
        ({"id": "CVE-2026-0001", "statement": "  ", "expired_at": date(2026, 12, 1)}, "statement"),
        ({"id": "CVE-2026-0001", "statement": "x"}, "expired_at"),
        (
            {"id": "CVE-2026-0001", "statement": "x", "expired_at": date(2026, 11, 14)},
            "vencida",
        ),
        (
            {"id": "CVE-2026-0001", "statement": "x", "expired_at": date(2027, 3, 1)},
            "90 días",
        ),
    ],
)
def test_invalid_trivyignore_entries_are_rejected(entry: dict[str, Any], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        validate_trivyignore({"vulnerabilities": [entry]}, today=date(2026, 11, 15))
