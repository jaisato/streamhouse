"""The readiness probes of ``/ready``: Postgres migrated for this code and the lakehouse readable.

Each probe runs in a thread of its own, at most one execution of it at a time, under a deadline,
and the result of an execution is kept for :data:`PROBE_CACHE_S` (:class:`ProbeRunner`): a
dependency that hangs costs ``/ready`` the deadline and one thread per probe, never more, and
asking ``/ready`` in a loop runs each probe once every two seconds at most. The lakehouse probe is
one more query of the API's DuckDB pool, so it never competes for more than one of its slots. A
probe that raises is down with the type of its error as the detail: ``/ready`` answers anyone, and
the text of an error can name hosts, users or buckets, so that text only goes to the log, and
without the places it names (:func:`~streamhouse.api.error_text.log_fields`), as a failed page's.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Protocol

from sqlalchemy import Engine, text

from streamhouse.api.error_text import log_fields
from streamhouse.api.migrate import HEAD, Standing, UnknownRevision, current_revision, standing
from streamhouse.api.portability.duckpool import DuckPool, PoolBusy
from streamhouse.lakehouse.duck import read_log
from streamhouse.logging import get_logger

#: How long ``/ready`` waits for an execution of its probes, from the start of that execution.
PROBE_TIMEOUT_S = 3.0
#: How long the result of an execution is kept, from its end: calls within it get that result.
PROBE_CACHE_S = 2.0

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
    """Ready when the database of ``engine`` answers ``SELECT 1`` and is not behind :data:`HEAD`.

    A database ahead of :data:`HEAD`, migrated by later code, is ready: this code runs on it
    (:mod:`streamhouse.api.migrate`). One at a revision that is not four digits, or that is
    ``0000``, is not.
    """

    def check() -> tuple[bool, str]:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        revision = current_revision(engine)
        try:
            where = standing(revision)
        except UnknownRevision:
            return False, f"revision {revision} not recognised"
        if where is Standing.BEHIND:
            return False, f"revision {revision or 'none'}, expected {HEAD}"
        if where is Standing.AHEAD:
            return True, f"revision {revision} ahead of code {HEAD}"
        return True, f"revision {HEAD}"

    return _Check("postgres", check)


def lakehouse_probe(pool: DuckPool, uri: str) -> Probe:
    """Ready when the Delta table at ``uri`` has a transaction log, read on a cursor of ``pool``.

    The probe takes a slot of the pool as a query of the API does and gives it back whatever
    happens. While every slot stays taken for the pool's wait, the lakehouse is not ready, with
    ``busy`` as the detail.
    """

    def check() -> tuple[bool, str]:
        try:
            with pool.cursor() as con:
                log = read_log(con, uri)
        except PoolBusy:
            return False, "busy"
        if log is None:
            return False, "no Delta table"
        return True, f"version {log.version}"

    return _Check("lakehouse", check)


@dataclass(slots=True, eq=False)
class _Flight:
    """One execution of a probe, which every call that joins it waits for; ``ended`` once done."""

    started: float
    done: threading.Event = field(default_factory=threading.Event)
    result: ProbeResult | None = None
    riders: int = 1
    ended: float = 0.0


class ProbeRunner:
    """Runs ``probes`` for ``/ready`` with at most one execution of each in flight.

    A call gets the result of each probe whose last execution ended less than ``cache_s`` ago;
    for any other, it starts an execution, in a thread of its own, if the probe has none in
    flight, or joins the one in flight, and waits for it until that execution's deadline: its
    start plus ``timeout_s``. Every call that joined an execution gets its result, so calls at the
    same time cost one execution, and calls one after another cost one every ``cache_s``. A probe
    whose execution is past its deadline is a ``timeout`` at once, and is not run again until that
    execution ends: however many calls come, at once or one after another, a dependency that
    hangs holds one thread (and one connection) per probe, never more. The threads are daemons,
    so a hung one never holds the process up. ``monotonic`` is the clock of the deadlines and of
    the results kept; tests replace it.
    """

    def __init__(
        self,
        probes: Sequence[Probe],
        timeout_s: float = PROBE_TIMEOUT_S,
        *,
        cache_s: float = PROBE_CACHE_S,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.probes = tuple(probes)
        self.timeout_s = timeout_s
        self.cache_s = cache_s
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._in_flight: dict[int, _Flight] = {}
        self._last: dict[int, _Flight] = {}

    def run(self) -> list[ProbeResult]:
        """The result of each probe, in the order of ``probes``: kept, or of an execution now.

        One still running at its deadline is not ready, with ``timeout`` as the detail; one that
        raised is not ready either, with the type of its error as the detail.
        """
        flights = [self._board(index, probe) for index, probe in enumerate(self.probes)]
        return [
            self._wait(probe, flight) for probe, flight in zip(self.probes, flights, strict=True)
        ]

    def in_flight(self) -> dict[str, int]:
        """The probes running now, each with the number of calls that joined its execution."""
        with self._lock:
            return {
                self.probes[index].name: flight.riders for index, flight in self._in_flight.items()
            }

    def _board(self, index: int, probe: Probe) -> _Flight:
        """The last execution of ``probe`` if recent, else the one in flight, else a new one.

        A thread that cannot start (the process has no room for one more) raises here, and the
        execution it was for is dropped: no later call waits for an execution nobody runs.
        """
        with self._lock:
            last = self._last.get(index)
            if last is not None and self._monotonic() - last.ended < self.cache_s:
                return last
            flight = self._in_flight.get(index)
            if flight is not None:
                flight.riders += 1
                return flight
            flight = _Flight(started=self._monotonic())
            self._in_flight[index] = flight
            try:
                threading.Thread(
                    target=self._fly,
                    args=(index, probe, flight),
                    name=f"probe-{probe.name}",
                    daemon=True,
                ).start()
            except BaseException:
                del self._in_flight[index]
                raise
            return flight

    def _fly(self, index: int, probe: Probe, flight: _Flight) -> None:
        """Run ``probe`` for ``flight``, and end the flight whatever happens.

        Should anything escape :func:`_outcome`, the riders get a failed result (``error``) and
        the error goes on to the thread's excepthook; either way the result is kept, and once it
        is ``cache_s`` old the next call runs the probe again.
        """
        result = ProbeResult(probe.name, False, "error")
        try:
            result = _outcome(probe)
        finally:
            with self._lock:
                flight.result = result
                flight.ended = self._monotonic()
                del self._in_flight[index]
                self._last[index] = flight
            flight.done.set()

    def _wait(self, probe: Probe, flight: _Flight) -> ProbeResult:
        remaining = flight.started + self.timeout_s - self._monotonic()
        flight.done.wait(max(0.0, remaining))
        with self._lock:
            result = flight.result
        if result is not None:
            return result
        _log.warning(
            "api_probe_timed_out",
            probe=probe.name,
            timeout_s=self.timeout_s,
            running_s=round(self._monotonic() - flight.started, 3),
        )
        return ProbeResult(probe.name, False, "timeout")


def run_probes(probes: Sequence[Probe], timeout_s: float = PROBE_TIMEOUT_S) -> list[ProbeResult]:
    """Run each probe once, in a thread of its own, with ``timeout_s`` for all of them.

    A one-off run in a :class:`ProbeRunner` of its own: it shares no execution with other
    calls. ``/ready`` uses the runner of its context instead.
    """
    return ProbeRunner(probes, timeout_s).run()


def _outcome(probe: Probe) -> ProbeResult:
    """The result of ``probe``, or a failed one if it raises."""
    try:
        return probe()
    except Exception as error:  # any failure of a dependency means it is not ready
        _log.warning("api_probe_failed", probe=probe.name, **log_fields(error))
        return ProbeResult(probe.name, False, type(error).__name__)
