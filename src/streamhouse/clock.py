"""The source of time shared by the long-running components; tests replace it with a fake.

It lives outside the producer package so that the Spark driver can use it without importing the
Kafka and Parquet libraries, which the Spark image does not install.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Protocol


class Clock(Protocol):
    """The source of time of a loop that waits; tests replace it with a fake."""

    def now(self) -> datetime:
        """Return the current instant as an aware UTC datetime."""

    def sleep(self, seconds: float) -> None:
        """Wait for ``seconds``."""


class SystemClock:
    """The real clock: ``datetime.now(UTC)`` and ``time.sleep``."""

    def now(self) -> datetime:
        """Return the current instant as an aware UTC datetime."""
        return datetime.now(UTC)

    def sleep(self, seconds: float) -> None:
        """Wait for ``seconds``."""
        time.sleep(seconds)
