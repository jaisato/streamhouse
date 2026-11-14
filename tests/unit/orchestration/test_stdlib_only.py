"""The Airflow image installs ``streamhouse`` with ``--no-deps``: orchestration is stdlib only."""

from __future__ import annotations

import subprocess
import sys

MODULES = ("versions", "control_client", "schedules", "tasks", "alerts")
#: Modules outside orchestration that it imports: they are stdlib only too.
SHARED = (
    "streamhouse.http",
    "streamhouse.error_text",
    "streamhouse.observability.exposition",
)
THIRD_PARTY = (
    "pydantic",
    "pydantic_settings",
    "typer",
    "structlog",
    "pyspark",
    "duckdb",
    "prometheus_client",
)


def test_importing_orchestration_loads_no_third_party_package() -> None:
    names = [*SHARED, *(f"streamhouse.orchestration.{name}" for name in MODULES)]
    imports = "\n".join(f"import {name}" for name in names)
    code = (
        "import sys\n"
        f"{imports}\n"
        f"loaded = sorted(set({THIRD_PARTY!r}) & {{m.split('.')[0] for m in sys.modules}})\n"
        "assert not loaded, loaded\n"
    )

    result = subprocess.run(
        [sys.executable, "-I", "-c", code], check=False, capture_output=True, text=True
    )

    assert result.returncode == 0, result.stderr
