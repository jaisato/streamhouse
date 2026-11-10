"""The readiness probes of ``/ready``: Postgres at the head revision and the lakehouse readable.

Each probe runs in a thread of its own and all of them share one deadline (:func:`run_probes`),
so a dependency that hangs costs ``/ready`` the deadline, never more. A probe that raises is down
with the type of its error as the detail: ``/ready`` answers anyone, and the text of an error can
name hosts, users or buckets, so that text only goes to the log.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Protocol

import duckdb
from sqlalchemy import Engine, text

from streamhouse.api.migrate import HEAD, current_revision
from streamhouse.lakehouse.duck import read_log
from streamhouse.logging import get_logger

#: How long ``/ready`` waits for its probes, all of them together.
PROBE_TIMEOUT_S = 3.0
#: The longest error text a failed probe logs: the first line of some errors is a whole query.
_MAX_LOGGED_ERROR = 300

_log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class ProbeResult:
    """What a probe found: whether the dependency ``name`` is ready, and a short ``detail``."""

    name: str
    ok: bool
    detail: str


class Probe(Protocol):
    """A readiness check of one dependency: calling it says whether the dependency is ready.

    The probe has its ``name`` before it runs, so one that runs out of time is still reported
    under it.
    """

    @property
    def name(self) -> str:
        """The name the probe reports under, e.g. ``postgres``."""
        ...

    def __call__(self) -> ProbeResult:
        """Check the dependency; raising means it is not ready."""
        ...


@dataclass(frozen=True, slots=True)
class _Check:
    """A probe made of a name and a function that returns whether it passed and a detail."""

    name: str
    check: Callable[[], tuple[bool, str]]

    def __call__(self) -> ProbeResult:
        ok, detail = self.check()
        return ProbeResult(self.name, ok, detail)


def postgres_probe(engine: Engine) -> Probe:
    """Ready when the database of ``engine`` answers ``SELECT 1`` and is at :data:`HEAD`."""

    def check() -> tuple[bool, str]:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        revision = current_revision(engine)
        if revision != HEAD:
            return False, f"revision {revision or 'none'}, expected {HEAD}"
        return True, f"revision {HEAD}"

    return _Check("postgres", check)


def lakehouse_probe(connect: Callable[[], duckdb.DuckDBPyConnection], uri: str) -> Probe:
    """Ready when the Delta table at ``uri`` has a transaction log.

    Each call opens a connection with ``connect`` and closes it before returning, whatever
    happens.
    """

    def check() -> tuple[bool, str]:
        con = connect()
        try:
            log = read_log(con, uri)
        finally:
            con.close()
        if log is None:
            return False, "no Delta table"
        return True, f"version {log.version}"

    return _Check("lakehouse", check)


def run_probes(probes: Sequence[Probe], timeout_s: float = PROBE_TIMEOUT_S) -> list[ProbeResult]:
    """Run each probe in a thread of its own; return their results in the order of ``probes``.

    The probes run at the same time and get ``timeout_s`` in all. One still running then is not
    ready, with ``timeout`` as the detail, and its thread (a daemon, so it never holds the
    process up) is left to finish on its own; one that raised is not ready either, with the type
    of its error as the detail.
    """
    results: list[ProbeResult | None] = [None] * len(probes)

    def run(index: int, probe: Probe) -> None:
        results[index] = _outcome(probe)

    threads = [
        threading.Thread(target=run, args=(index, probe), name=f"probe-{probe.name}", daemon=True)
        for index, probe in enumerate(probes)
    ]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + timeout_s
    for thread in threads:
        thread.join(max(0.0, deadline - time.monotonic()))
    reported = []
    for probe, result in zip(probes, results, strict=True):
        if result is None:
            _log.warning("api_probe_timed_out", probe=probe.name, timeout_s=timeout_s)
            result = ProbeResult(probe.name, False, "timeout")
        reported.append(result)
    return reported


def _outcome(probe: Probe) -> ProbeResult:
    """The result of ``probe``, or a failed one if it raises."""
    try:
        return probe()
    except Exception as error:  # any failure of a dependency means it is not ready
        lines = str(error).strip().splitlines()
        message = f"{type(error).__name__}: {lines[0] if lines else ''}"
        _log.warning("api_probe_failed", probe=probe.name, error=message[:_MAX_LOGGED_ERROR])
        return ProbeResult(probe.name, False, type(error).__name__)
