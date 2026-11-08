"""The Spark session of the micro-benchmarks: the unit tests' one (same jars, same settings).

Imported fixtures are registered in this conftest's namespace, so ``tests/perf`` gets the session
fixtures of ``tests/unit/conftest.py`` without moving them.
"""

from __future__ import annotations

from tests.unit.conftest import s3_settings, spark, streaming_settings

__all__ = ["s3_settings", "spark", "streaming_settings"]
