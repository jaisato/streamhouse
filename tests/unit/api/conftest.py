"""Fixtures of the API tests: a migrated in-memory SQLite database, a clock to move and the app.

``ctx`` is a context on a database of its own (:func:`~tests.unit.api.support.api_context`) and
``client`` a test client of the app over it; a test that needs other parts (probes, a rate limit,
a broken database) makes its own context with ``api_context``.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine
from sqlalchemy.pool import StaticPool

from streamhouse.api.app import create_app
from streamhouse.api.context import ApiContext
from streamhouse.api.migrate import upgrade
from tests.unit.api.support import FakeClock, api_context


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


@pytest.fixture
def ctx(clock: FakeClock) -> Iterator[ApiContext]:
    with api_context(clock) as ctx:
        yield ctx


@pytest.fixture
def client(ctx: ApiContext) -> Iterator[TestClient]:
    with TestClient(create_app(ctx)) as client:
        yield client
