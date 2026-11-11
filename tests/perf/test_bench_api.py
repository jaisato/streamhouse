"""Costs every request of the API pays (``make bench``): the audit chain's hash and a holder's page.

The audit chain is pure CPU: the canonical JSON of a typical entry (a holder reading a page of its
data, with the details the data routes record) and its chained SHA-256. The database round trips
of an append are not measured here: the integration tests run those against Postgres.

A holder's page is ``fetch_page`` over one million meter values laid out as Silver lays them out:
Parquet in a directory per ``event_date`` (30 days), each day sorted by ``driver_pseudo_id`` as the
Z-order sorts it, every column of ``silver_meter_values``. It is read with ``read_parquet`` (writing
Delta would need Spark in the benchmark) on a cursor of a ``DuckPool`` with the API's memory limit
and threads, as a route gets one.
2 000 holders share the rows; the measured one has 1 % of them, ten pages of 1 000, so the second
benchmark reads a page from the middle of its walk (``after`` its 5 000th row, which also prunes
the days before that row). The rows are generated once per session with ``pyarrow`` from seed 42;
how long that took is in each page benchmark's ``extra_info`` (``generation_s``).
"""

from __future__ import annotations

import hashlib
import json
import secrets
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from pytest_benchmark.fixture import BenchmarkFixture

from streamhouse.api.audit import AuditAction, AuditEntry, canonical_json, chain_hash
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.query import Page, fetch_page
from streamhouse.api.portability.records import RECORD_SPECS, RecordType
from streamhouse.api.portability.sources import relation_sql
from streamhouse.lakehouse import duck

pytestmark = pytest.mark.perf

#: A floor that only catches a broken chain: a hash takes microseconds on a laptop and a request
#: pays one; the CI's regression gate is the comparison with the reference.
TARGET_PER_SECOND = 10_000
#: A ceiling that only catches a broken page (a full scan, a lost bound): a page takes tens of
#: milliseconds on a laptop; the CI's regression gate is the comparison with the reference.
MAX_PAGE_SECONDS = 2.0

#: A data read as the routes of the holder audit it: who, about whom, and what was returned.
ENTRY = AuditEntry(
    occurred_at=datetime(2026, 11, 10, 12, 0, 0, 123456, tzinfo=UTC),
    request_id="0b6f4b9e-3c1d-4a8e-9f2a-5d7c8e1b2a3f",
    actor_key_id="9f86d081884c7d65",
    actor_role="holder",
    action=AuditAction.DATA_READ,
    holder=hashlib.sha256(b"a driver of the benchmark").hexdigest(),
    grant_id=None,
    outcome="allowed",
    details={
        "type": "meter_values",
        "format": "json",
        "freshness": "settled",
        "rows": 1000,
        "as_of": "2026-11-10T10:00:00.000000Z",
    },
)
#: The ``row_hash`` of the row before: any 32 bytes.
PREVIOUS = hashlib.sha256(b"the row before").digest()

ROWS = 1_000_000
HOLDERS = 2_000
DAYS = 30
SEED = 42
PAGE = 1_000
#: The rows of the measured holder: ten pages. The other 1 999 holders share the rest at random
#: (about 495 rows each, under a page).
HEAVY_ROWS = 10_000
CHARGE_POINTS = 48
START = datetime(2026, 10, 1, tzinfo=UTC)
AS_OF = START + timedelta(days=DAYS)
CURSOR_KEY = secrets.token_bytes(32)
_TIMESTAMP = pa.timestamp("us", tz="UTC")
_REGIONS = ("MAD", "BCN", "VLC", "SVQ", "BIO", "ZAZ")


def _record_rate(benchmark: BenchmarkFixture) -> None:
    if benchmark.stats is not None:  # None with --benchmark-disable
        per_second = 1 / benchmark.stats.stats.mean
        benchmark.extra_info["per_second"] = round(per_second)
        assert per_second >= TARGET_PER_SECOND, f"{per_second:.0f}/s"


def test_canonical_json_of_a_data_read_entry(benchmark: BenchmarkFixture) -> None:
    serialised = benchmark(canonical_json, ENTRY)

    assert json.loads(serialised)["details"]["rows"] == 1000
    _record_rate(benchmark)


def test_chain_hash_of_a_data_read_entry(benchmark: BenchmarkFixture) -> None:
    digest = benchmark(chain_hash, PREVIOUS, ENTRY)

    assert digest == hashlib.sha256(PREVIOUS + canonical_json(ENTRY)).digest()
    _record_rate(benchmark)


@dataclass(frozen=True)
class SilverCopy:
    """The generated rows: where, the measured holder and the key its middle page starts after."""

    pattern: str
    holder: str
    middle: tuple[datetime, str]
    generation_s: float


def _uniform(seed: int, size: int, scale: float) -> pa.Array:
    """``size`` doubles in ``[0, scale)``, the same ones for the same seed."""
    return pc.multiply(pc.random(size, initializer=seed), scale)


def _index(seed: int, size: int, count: int) -> pa.Array:
    """``size`` integers in ``[0, count)``, the same ones for the same seed."""
    return pc.cast(pc.floor(_uniform(seed, size, count)), pa.int64())


def _meter_values(holders: list[str]) -> pa.Table:
    """The million rows of ``silver_meter_values``: the measured holder's, then the others'."""
    others = pc.add(_index(SEED, ROWS - HEAVY_ROWS, HOLDERS - 1), 1)
    holder = pa.concat_arrays([pa.array([0] * HEAVY_ROWS, pa.int64()), others])
    micros = _index(SEED + 1, ROWS, DAYS * 86_400 * 1_000_000)
    start_us = int(START.timestamp()) * 1_000_000
    event_time = pc.cast(pc.add(micros, start_us), _TIMESTAMP)
    point = _index(SEED + 2, ROWS, CHARGE_POINTS)
    points = [f"CP-ES-{_REGIONS[i % len(_REGIONS)]}-{i + 1:04d}" for i in range(CHARGE_POINTS)]
    sessions = [f"{s:08x}-5e55-7000-8000-{SEED:012x}" for s in range(ROWS // 40)]
    return pa.table(
        {
            "event_id": pa.array([f"{i:08x}-0000-7000-8000-{SEED:012x}" for i in range(ROWS)]),
            "event_type": pa.repeat("MeterValues", ROWS),
            "schema_version": pa.repeat("1.0", ROWS),
            "event_time": event_time,
            "produced_at": event_time,
            "charge_point_id": pa.array(points).take(point),
            "region": pa.array([p.split("-")[2] for p in points]).take(point),
            "connector_id": pc.cast(pc.add(_index(SEED + 3, ROWS, 2), 1), pa.int32()),
            "topic": pa.repeat("ev.telemetry.meter_values", ROWS),
            "partition": pc.cast(_index(SEED + 4, ROWS, 12), pa.int32()),
            "offset": pa.array(range(ROWS), pa.int64()),
            "kafka_timestamp": event_time,
            "ingested_at": event_time,
            "processed_at": event_time,
            "event_date": pc.cast(event_time, pa.date32()),
            "session_id": pa.array(sessions).take(_index(SEED + 5, ROWS, len(sessions))),
            "driver_pseudo_id": pa.array(holders).take(holder),
            "meter_wh": _index(SEED + 6, ROWS, 100_000_000),
            "power_w": _uniform(SEED + 7, ROWS, 150_000.0),
            "voltage_v": _uniform(SEED + 8, ROWS, 800.0),
            "current_a": _uniform(SEED + 9, ROWS, 250.0),
            "soc_pct": _uniform(SEED + 10, ROWS, 100.0),
            "temperature_c": _uniform(SEED + 11, ROWS, 60.0),
        }
    )


@pytest.fixture(scope="session")
def silver_copy(tmp_path_factory: pytest.TempPathFactory) -> SilverCopy:
    """One million meter values as Silver lays them out, written once for the session."""
    started = time.perf_counter()
    root: Path = tmp_path_factory.mktemp("silver_meter_values")
    holders = [hashlib.sha256(f"holder {i}".encode()).hexdigest() for i in range(HOLDERS)]
    table = _meter_values(holders).sort_by(
        [
            ("event_date", "ascending"),
            ("driver_pseudo_id", "ascending"),
            ("event_time", "ascending"),
        ]
    )
    for day in pc.unique(table["event_date"]).to_pylist():
        part = table.filter(pc.equal(table["event_date"], pa.scalar(day, pa.date32())))
        directory = root / f"event_date={day.isoformat()}"
        directory.mkdir()
        pq.write_table(part.drop_columns(["event_date"]), directory / "part-00000.parquet")
    heavy = table.filter(pc.equal(table["driver_pseudo_id"], holders[0])).sort_by(
        [("event_time", "ascending"), ("event_id", "ascending")]
    )
    middle = HEAVY_ROWS // 2 - 1
    after = (heavy["event_time"][middle].as_py(), heavy["event_id"][middle].as_py())
    return SilverCopy(
        f"{root}/*/*.parquet", holders[0], after, round(time.perf_counter() - started, 2)
    )


@pytest.fixture(scope="session")
def api_duckdb() -> Iterator[duckdb.DuckDBPyConnection]:
    """A cursor of a pool whose connection has the API's DuckDB limits (256 MB, two threads)."""

    def connect() -> duckdb.DuckDBPyConnection:
        con = duck.connect()
        con.execute("SET memory_limit = '256MB'")
        con.execute("SET threads = 2")
        return con

    pool = DuckPool(connect, max_concurrent=1)
    with pool.cursor() as cursor:
        yield cursor
    pool.close()


def _page(
    con: duckdb.DuckDBPyConnection, data: SilverCopy, after: tuple[datetime, str] | None
) -> Page:
    return fetch_page(
        con,
        relation_sql(data.pattern),
        [data.pattern],
        columns=RECORD_SPECS[RecordType.meter_values].columns,
        holder=data.holder,
        as_of=AS_OF,
        complete_until=AS_OF,
        after=after,
        limit=PAGE,
        cursor_key=CURSOR_KEY,
        record_type=str(RecordType.meter_values),
        freshness="settled",
    )


def _check_page(benchmark: BenchmarkFixture, page: Page, data: SilverCopy) -> None:
    assert page.rows.num_rows == PAGE
    assert page.next_cursor is not None
    assert set(page.rows["driver_pseudo_id"].to_pylist()) == {data.holder}
    benchmark.extra_info["rows"] = ROWS
    benchmark.extra_info["generation_s"] = data.generation_s
    if benchmark.stats is not None:  # None with --benchmark-disable
        mean = benchmark.stats.stats.mean
        assert mean <= MAX_PAGE_SECONDS, f"{mean:.3f} s"


def test_first_page_of_a_holder_in_a_million_rows(
    benchmark: BenchmarkFixture, api_duckdb: duckdb.DuckDBPyConnection, silver_copy: SilverCopy
) -> None:
    page = benchmark(_page, api_duckdb, silver_copy, None)

    _check_page(benchmark, page, silver_copy)


def test_middle_page_of_a_holder_in_a_million_rows(
    benchmark: BenchmarkFixture, api_duckdb: duckdb.DuckDBPyConnection, silver_copy: SilverCopy
) -> None:
    page = benchmark(_page, api_duckdb, silver_copy, silver_copy.middle)

    _check_page(benchmark, page, silver_copy)
    first = (page.rows["event_time"][0].as_py(), page.rows["event_id"][0].as_py())
    assert first > silver_copy.middle
