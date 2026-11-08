"""Throughput of the contract decoder that runs inside the executors (``make bench``)."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pytest
from pytest_benchmark.fixture import BenchmarkFixture

from streamhouse.contracts.events import Event
from streamhouse.producer.faults import FaultConfig, FaultInjector
from streamhouse.producer.network import build_network
from streamhouse.producer.simulator import FleetSimulator, SimulationConfig
from streamhouse.streaming.silver.decode import decode_arrow_batches

pytestmark = pytest.mark.perf

MESSAGES = 10_000
#: A floor that only catches a broken decoder: a GitHub runner is slower than a laptop (about
#: 50 000 msg/s locally), and the CI's regression gate is the comparison with the reference.
TARGET_PER_SECOND = 2_000
START = datetime(2026, 11, 3, 8, 0, tzinfo=UTC)


def simulated_events(count: int) -> list[Event]:
    network = build_network(7, n_sites=3, cps_per_site=4, n_drivers=200)
    config = SimulationConfig(arrivals_per_connector_hour=2.0, mean_session_min=20)
    sim = FleetSimulator(network, config, random.Random(1), START, bytes(range(32)))
    events: list[Event] = []
    now = START
    while len(events) < count:
        now += timedelta(hours=1)
        events.extend(sim.advance(now))
    return events[:count]


@pytest.fixture(scope="module")
def batch() -> pa.RecordBatch:
    """10 000 mixed messages: the six event types and 2 % of malformed ones."""
    events = simulated_events(MESSAGES)
    injector = FaultInjector(FaultConfig(malformed_rate=0.02), random.Random(3), "bench")
    values = [record.value for record in injector.apply(events)][:MESSAGES]
    assert len(values) == MESSAGES
    return pa.RecordBatch.from_pydict({"value": pa.array(values, pa.binary())})


def test_decode_10000_mixed_messages(benchmark: BenchmarkFixture, batch: pa.RecordBatch) -> None:
    def run() -> int:
        return sum(out.num_rows for out in decode_arrow_batches(iter([batch])))

    rows = benchmark(run)

    assert rows == MESSAGES
    if benchmark.stats is not None:  # None with --benchmark-disable
        per_second = MESSAGES / benchmark.stats.stats.mean
        benchmark.extra_info["messages_per_second"] = round(per_second)
        assert per_second >= TARGET_PER_SECOND, f"{per_second:.0f} messages/s"
