"""Fixtures of the dashboard tests: a reader over the session's Gold build and a reference.

``reader`` is the code under test; ``db`` answers the same questions with its own SQL over the
same marts, in a UTC session, for the tests to compare against. ``stub`` and ``closed_url`` are
the HTTP server of :mod:`tests.unit.orchestration.stub_server`, which the API client talks to.
"""

from __future__ import annotations

from collections.abc import Iterator

import duckdb
import pytest

from streamhouse.dashboard.data import GoldReader
from tests.unit.conftest import Gold
from tests.unit.orchestration.stub_server import closed_url, stub

__all__ = ["closed_url", "stub"]

MARTS = (
    "dim_charge_point",
    "dim_site",
    "dim_driver",
    "dim_tariff",
    "dim_date",
    "dim_time",
    "fact_charging_session",
    "fact_meter_reading_1min",
)


@pytest.fixture
def built(gold: Gold) -> Gold:
    """The session's Gold build, which must have succeeded."""
    assert gold.exit_code == 0, gold.output
    return gold


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    """The process's one connection, as the dashboard keeps it: the reader takes a cursor of it."""
    connection = duckdb.connect()
    yield connection
    connection.close()


@pytest.fixture
def reader(built: Gold, con: duckdb.DuckDBPyConnection) -> GoldReader:
    return GoldReader(lambda: con, str(built.root))


@pytest.fixture
def db(built: Gold) -> Iterator[duckdb.DuckDBPyConnection]:
    """The marts as views named after them, in a UTC session."""
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    for mart in MARTS:
        connection.read_parquet(str(built.root / f"{mart}.parquet")).create_view(mart)
    yield connection
    connection.close()
