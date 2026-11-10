"""Cost of the audit chain's hashing, which every audited request pays once (``make bench``).

Pure CPU: the canonical JSON of a typical entry (a holder reading a page of its data, with the
details the data routes record) and its chained SHA-256. The database round trips of an append
are not measured here: the integration tests run those against Postgres.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

import pytest
from pytest_benchmark.fixture import BenchmarkFixture

from streamhouse.api.audit import AuditAction, AuditEntry, canonical_json, chain_hash

pytestmark = pytest.mark.perf

#: A floor that only catches a broken chain: a hash takes microseconds on a laptop and a request
#: pays one; the CI's regression gate is the comparison with the reference.
TARGET_PER_SECOND = 10_000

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
