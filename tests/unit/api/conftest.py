"""Fixtures of the API tests: a migrated in-memory SQLite database per test and a clock to move."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import Engine, create_engine
from sqlalchemy.pool import StaticPool

from streamhouse.api.migrate import upgrade

START = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)


class FakeClock:
    """Stands still until a test moves it."""

    def __init__(self, now: datetime = START) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    def sleep(self, seconds: float) -> None:
        self.advance(timedelta(seconds=seconds))

    def advance(self, delta: timedelta) -> None:
        self._now += delta

    def set(self, now: datetime) -> None:
        self._now = now


def memory_engine() -> Engine:
    """An empty in-memory SQLite database.

    ``StaticPool`` hands out one connection to every checkout: an in-memory database lives as long
    as its connection, so a pool that opened a second one would see an empty database.
    """
    return create_engine("sqlite://", poolclass=StaticPool)


@pytest.fixture
def engine() -> Iterator[Engine]:
    """A database of its own, migrated to the head revision."""
    engine = memory_engine()
    upgrade(engine)
    yield engine
    engine.dispose()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()
