"""Reproducible chaos run on an isolated compose stack, ending in a backfill and a reconciliation.

``make chaos`` runs it; ``make chaos-plan`` (``--plan``) only prints the schedule and the commands.

The run, in order:

1. Starts an isolated compose project (``-p streamhouse-chaos`` by default, fresh volumes, no host
   ports) with Kafka, the object store, Postgres, the Spark master and worker and the two
   initialisation jobs; the network is renamed after the project by a small extra compose file
   written in a temporary directory, because ``compose.yaml`` names it ``streamhouse``.
2. Starts the producer as a one-off container (``--run-id chaos-<ts>``, ``--rate``, ``--minutes``)
   and then the streaming driver.
3. At three instants fixed by the seed it crashes ``spark-worker``, then ``streaming``, then
   ``kafka``, and waits until each one is back and healthy. A crash is a SIGKILL of the container's
   main process from a helper container in the host PID namespace: ``docker kill`` marks the
   container as stopped by hand, and ``restart: unless-stopped`` would then leave it down. The
   container is inspected again right before the kill, and left alone if its PID or restart count
   changed meanwhile. Killing host PIDs makes this a tool for a development machine only.
4. After the producer ends (the memory is still sampled while it runs), waits for Bronze and
   Silver to drain, runs ``streaming control backfill --hours 1`` and then a strict ``lakehouse
   reconcile``: no ``--late-cutoff``, so every expected event absent from Silver counts as missing
   (the backfill's ``silver_watermark_ms`` is kept in the report as information only). Writes the
   report (fixed keys, :data:`REPORT_KEYS`).
5. Removes the project and its volumes, unless ``--keep``.

Exit code 0 when every service recovered, the producer delivered everything and the strict
reconciliation is ``ok`` with no ``pending_late``; 1 otherwise; 2 on a usage error. One line
per step goes to stderr with a UTC timestamp; nothing reads or prints the
values of the env file, which only compose reads (``--env-file``).
"""

from __future__ import annotations

import argparse
import json
import random
import shlex
import sys
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from _stack import (
    DEFAULT_FAULTS,
    DEFAULT_PRODUCER_ID,
    DRAIN_QUERIES,
    DRAIN_QUIET_POLLS,
    JOBS,
    NETWORK_FILE,
    SERVICES,
    Background,
    Clock,
    Completed,
    Runner,
    ServiceState,
    Spawner,
    StackRun,
    SystemClock,
    Timeouts,
    batches,
    compose,
    container_id_command,
    control_command,
    down_command,
    drained,
    find_key,
    iso,
    network_override,
    parse_memory_mib,
    parse_ps,
    popen_spawner,
    producer_progress,
    producer_summary,
    ps_command,
    reconcile_command,
    service_of,
    stack_ready,
    stats_command,
    subprocess_runner,
    tail,
    up_infra_command,
    up_streaming_command,
)
from _stack import producer_command as _producer_command

#: The shared pieces this script re-exports: its tests, and anyone reading it, use these names.
__all__ = [
    "DRAIN_QUIET_POLLS",
    "JOBS",
    "SERVICES",
    "Completed",
    "ServiceState",
    "batches",
    "compose",
    "drained",
    "parse_memory_mib",
    "parse_ps",
    "ps_command",
    "service_of",
    "stack_ready",
    "stats_command",
]

#: Services crashed by the run, in order, with the fraction of the producer's duration at which
#: each one is planned (before the seed's jitter).
TARGETS: tuple[tuple[str, float], ...] = (
    ("spark-worker", 0.25),
    ("streaming", 0.50),
    ("kafka", 0.75),
)
#: Fraction of the producer's duration at which ``--scenario store`` stops ``objectstore``.
STORE_FRACTION = 0.40
#: Default outage duration (seconds) for ``--scenario store``.
DEFAULT_OUTAGE_S = 60.0
#: Maximum jitter, as a fraction of the duration, added to or subtracted from each instant.
JITTER = 0.05
#: Image of the helper that sends the SIGKILL: the object store's, already pulled by the stack
#: (tests/unit/test_chaos_script.py checks it matches compose.yaml).
KILLER_IMAGE = "chrislusf/seaweedfs:4.51@sha256:f7a49e3f3972ebed5be2ed4befa4a0c68eb7bdddba6e692d42729ceb545134b8"  # noqa: E501
#: Hours of Bronze the final backfill looks back on.
BACKFILL_HOURS = 1
#: Keys of the report, always all of them.
REPORT_KEYS: tuple[str, ...] = (
    "run_id",
    "seed",
    "rate",
    "minutes",
    "project",
    "started_at",
    "events",
    "producer",
    "drained_at",
    "backfill",
    "reconciliation",
    "memory_peaks_mib",
    "failures",
    "finished_at",
    "ok",
)
#: Keys of each event of the report.
EVENT_KEYS: tuple[str, ...] = (
    "service",
    "status",
    "planned_s",
    "killed_s",
    "killed_at",
    "healthy_at",
    "recovery_s",
    "late_event",
    "load_before",
    "load_after",
)
# --------------------------------------------------------------------------------------------
# The plan: deterministic by seed.


@dataclass(frozen=True)
class KillEvent:
    """One crash: ``service`` at ``at_s`` seconds after the producer starts."""

    service: str
    at_s: float


@dataclass(frozen=True)
class OutageEvent:
    """One planned service stop/start outage of ``down_s`` seconds at ``at_s``."""

    service: str
    at_s: float
    down_s: float


@dataclass(frozen=True)
class ChaosPlan:
    """Everything a run does, decided before it starts."""

    run_id: str
    seed: int
    rate: float
    minutes: float
    project: str
    env_file: str
    network_file: str
    bucket: str
    producer_id: str
    events: tuple[KillEvent | OutageEvent, ...]
    faults: str = DEFAULT_FAULTS
    scenario: str = "default"

    @property
    def duration_s(self) -> int:
        """Seconds the producer runs."""
        return round(self.minutes * 60)


def kill_schedule(seed: int, minutes: float) -> tuple[KillEvent, ...]:
    """The three crashes: each target at its fraction of the duration, jittered by ``seed``."""
    rng = random.Random(seed)  # noqa: S311 - reproducible from the seed, not a secret
    duration = minutes * 60
    return tuple(
        KillEvent(service, round((fraction + rng.uniform(-JITTER, JITTER)) * duration, 1))
        for service, fraction in TARGETS
    )


def outage_schedule(
    seed: int, minutes: float, down_s: float = DEFAULT_OUTAGE_S
) -> tuple[OutageEvent, ...]:
    """One ``objectstore`` outage around 40 % of the duration, jittered by ``seed``."""
    rng = random.Random(seed)  # noqa: S311 - reproducible from the seed, not a secret
    duration = minutes * 60
    at_s = round((STORE_FRACTION + rng.uniform(-JITTER, JITTER)) * duration, 1)
    return (OutageEvent("objectstore", at_s, float(down_s)),)


def make_plan(
    *,
    run_id: str,
    seed: int,
    rate: float,
    minutes: float,
    project: str,
    env_file: str,
    network_file: str,
    bucket: str = "lakehouse",
    producer_id: str = DEFAULT_PRODUCER_ID,
    faults: str = DEFAULT_FAULTS,
    scenario: str = "default",
    outage_s: float = DEFAULT_OUTAGE_S,
) -> ChaosPlan:
    """The plan of a run; same arguments, same plan."""
    events: tuple[KillEvent | OutageEvent, ...]
    if scenario == "store":
        events = outage_schedule(seed, minutes, outage_s)
    elif scenario == "default":
        events = kill_schedule(seed, minutes)
    else:
        raise ValueError(f"unknown scenario: {scenario!r}")
    return ChaosPlan(
        run_id=run_id,
        seed=seed,
        rate=rate,
        minutes=minutes,
        project=project,
        env_file=env_file,
        network_file=network_file,
        bucket=bucket,
        producer_id=producer_id,
        events=events,
        faults=faults,
        scenario=scenario,
    )


# --------------------------------------------------------------------------------------------
# The commands: argv lists, never a shell.


def producer_command(plan: ChaosPlan) -> list[str]:
    """The producer as a one-off container, with compose's options plus the run's own."""
    return _producer_command(
        plan,
        rate=plan.rate,
        duration_s=plan.duration_s,
        seed=plan.seed,
        run_id=plan.run_id,
        faults=plan.faults,
        bucket=plan.bucket,
    )


def inspect_command(container_id: str) -> list[str]:
    """Restart count, main PID, status and health of a container; nothing of its environment."""
    fmt = (
        "{{.RestartCount}} {{.State.Pid}} {{.State.Status}} "
        "{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}"
    )
    return ["docker", "inspect", "--format", fmt, container_id]


def crash_command(pid: int) -> list[str]:
    """SIGKILL of a host PID from the host PID namespace: a crash, as an OOM kill would be."""
    return [
        "docker", "run", "--rm", "--pid=host", "--entrypoint", "kill", KILLER_IMAGE,
        "-KILL", str(pid),
    ]  # fmt: skip


def stop_service_command(plan: ChaosPlan, service: str) -> list[str]:
    """Stops ``service`` cleanly through compose."""
    return [*compose(plan), "stop", service]


def start_service_command(plan: ChaosPlan, service: str) -> list[str]:
    """Starts ``service`` again through compose."""
    return [*compose(plan), "start", service]


def plan_lines(plan: ChaosPlan) -> list[str]:
    """The script of the run, as ``--plan`` prints it."""
    lines = [
        f"run_id={plan.run_id} seed={plan.seed} rate={plan.rate:g} minutes={plan.minutes:g} "
        f"project={plan.project}",
        "kills (seconds after the producer starts):",
        *(f"  {event.at_s:7.1f}  {event.service}" for event in plan.events),
        "commands:",
        f"  {shlex.join(up_infra_command(plan))}",
        f"  {shlex.join(producer_command(plan))}  &",
        f"  {shlex.join(up_streaming_command(plan))}",
    ]
    for event in plan.events:
        if isinstance(event, OutageEvent):
            lines += [
                f"  # at {event.at_s:.1f} s: stop {event.service} for {event.down_s:g} s",
                f"  {shlex.join(stop_service_command(plan, event.service))}",
                f"  # sleep {event.down_s:g} s",
                f"  {shlex.join(start_service_command(plan, event.service))}",
            ]
        else:
            lines += [
                f"  # at {event.at_s:.1f} s: crash {event.service}",
                f"  {shlex.join(container_id_command(plan, event.service))}",
                f"  {shlex.join(inspect_command('<container-id>'))}",
                f"  {shlex.join(crash_command(0)[:-1])} <pid>",
            ]
    lines += [
        "  # after the producer exits: drain, backfill, strict reconcile (no late cutoff)",
        f"  {shlex.join(control_command(plan, 'queries'))}",
        f"  {shlex.join(control_command(plan, 'backfill', '--hours', str(BACKFILL_HOURS)))}",
        f"  {shlex.join(reconcile_command(plan))}",
        f"  {shlex.join(down_command(plan))}  (unless --keep)",
    ]
    return lines


# --------------------------------------------------------------------------------------------
# Parsing what docker answers.


@dataclass(frozen=True)
class Inspection:
    """What :func:`inspect_command` prints."""

    restarts: int
    pid: int
    status: str
    health: str

    @property
    def healthy(self) -> bool:
        return self.status == "running" and self.health == "healthy"


def parse_inspect(text: str) -> Inspection:
    restarts, pid, status, health = text.split()
    return Inspection(int(restarts), int(pid), status, health)


# --------------------------------------------------------------------------------------------
# The run.


@dataclass
class EventRecord:
    """What happened to one planned crash or outage."""

    service: str
    planned_s: float
    #: ``recovered``, ``failed`` (killed or attempted, never healthy again) or ``not_executed``.
    status: str = "failed"
    killed_s: float | None = None
    killed_at: str | None = None
    healthy_at: str | None = None
    recovery_s: float | None = None
    #: The crash or the recovery fell after the producer's planned end.
    late_event: bool = False
    #: Load right before the crash and right after the recovery: the producer's last progress
    #: line and the last ``input_rows`` of Bronze and Silver.
    load_before: dict[str, Any] | None = None
    load_after: dict[str, Any] | None = None
    down_s: float | None = None
    driver_restarts: int | None = None

    def to_dict(self) -> dict[str, Any]:
        out = {key: getattr(self, key) for key in EVENT_KEYS}
        if self.down_s is not None:
            out["down_s"] = self.down_s
            out["driver_restarts"] = self.driver_restarts
        return out


@dataclass
class Report:
    """The report; :meth:`to_dict` has exactly :data:`REPORT_KEYS`."""

    run_id: str
    seed: int
    rate: float
    minutes: float
    project: str
    started_at: str | None = None
    events: list[EventRecord] = field(default_factory=list)
    producer: dict[str, Any] = field(default_factory=dict)
    drained_at: str | None = None
    backfill: dict[str, Any] = field(default_factory=dict)
    reconciliation: dict[str, Any] = field(default_factory=dict)
    memory_peaks_mib: dict[str, float] = field(default_factory=dict)
    failures: list[str] = field(default_factory=list)
    finished_at: str | None = None
    scenario: str = "default"

    @property
    def ok(self) -> bool:
        """Every crash/outage recovered, nothing else failed, and the strict reconciliation is
        ``ok`` with no ``pending_late``."""
        recovered = all(event.status == "recovered" for event in self.events)
        reconciled = (
            self.reconciliation.get("ok") is True and self.reconciliation.get("pending_late") == 0
        )
        if self.scenario == "store":
            stats = self.producer.get("stats")
            producer_ok = (
                self.producer.get("exit_code") == 0
                and isinstance(stats, dict)
                and stats.get("failed") == 0
            )
            restarts_ok = all((event.driver_restarts or 0) <= 1 for event in self.events)
            return recovered and not self.failures and reconciled and producer_ok and restarts_ok
        return recovered and not self.failures and reconciled

    def to_dict(self) -> dict[str, Any]:
        values = {
            "run_id": self.run_id,
            "seed": self.seed,
            "rate": self.rate,
            "minutes": self.minutes,
            "project": self.project,
            "started_at": self.started_at,
            "events": [event.to_dict() for event in self.events],
            "producer": self.producer,
            "drained_at": self.drained_at,
            "backfill": self.backfill,
            "reconciliation": self.reconciliation,
            "memory_peaks_mib": {k: round(v, 1) for k, v in sorted(self.memory_peaks_mib.items())},
            "failures": self.failures,
            "finished_at": self.finished_at,
            "ok": self.ok,
        }
        return {key: values[key] for key in REPORT_KEYS}


def write_report(report: Report, path: Path) -> None:
    """Writes the report as indented JSON."""
    path.write_text(json.dumps(report.to_dict(), indent=2) + "\n", encoding="utf-8")


class Chaos(StackRun):
    """One chaos run of ``plan``: the steps, with their effects behind ``runner`` and ``spawn``."""

    name = "chaos"

    def __init__(
        self,
        plan: ChaosPlan,
        runner: Runner,
        spawn: Spawner,
        clock: Clock,
        *,
        producer_log: Path,
        timeouts: Timeouts | None = None,
        log: Callable[[str], None] | None = None,
    ) -> None:
        super().__init__(plan, runner, clock, timeouts=timeouts, log=log)
        self.plan = plan
        self.spawn = spawn
        self.producer_log = producer_log
        self.report = Report(
            plan.run_id,
            plan.seed,
            plan.rate,
            plan.minutes,
            plan.project,
            scenario=plan.scenario,
        )
        self._producer: Background | None = None

    def fail(self, message: str) -> None:
        self.report.failures.append(message)

    def sample(self) -> None:
        self.sample_memory()

    def sample_memory(self) -> None:
        """Keeps the peak memory per service of the project; a failed sample is skipped."""
        usage = self.stats()
        for service, sample in (usage or {}).items():
            if sample.memory_mib is None:
                continue
            peaks = self.report.memory_peaks_mib
            peaks[service] = max(peaks.get(service, 0.0), sample.memory_mib)

    def inspect(self, service: str) -> Inspection | None:
        found = self.run(container_id_command(self.plan, service))
        container = found.stdout.strip().splitlines()
        if found.code != 0 or len(container) != 1:
            return None
        done = self.run(inspect_command(container[0]))
        if done.code != 0:
            return None
        try:
            return parse_inspect(done.stdout)
        except ValueError:
            return None

    def changed_since(self, service: str, before: Inspection) -> str | None:
        """What changed in ``service`` since ``before``, inspected again right before the kill.

        Loading ``/queries`` between the two inspections takes seconds: if the container restarted
        meanwhile, its old PID may belong to another process of the host by now. ``None`` when the
        PID and the restart count are the same.
        """
        now = self.inspect(service)
        if now is None:
            return "cannot inspect it again"
        if now.pid != before.pid:
            return f"pid {before.pid} -> {now.pid}"
        if now.restarts != before.restarts:
            return f"restarts {before.restarts} -> {now.restarts}"
        return None

    def wait_recovered(self, service: str, restarts_before: int) -> bool:
        """Until the container restarted (its count went up) and is healthy again."""

        def back() -> bool:
            seen = self.inspect(service)
            return seen is not None and seen.restarts > restarts_before and seen.healthy

        return self.wait_until(back, self.timeouts.recovery, self.timeouts.poll)

    # -- steps -----------------------------------------------------------------------------

    def start_run(self) -> tuple[Background, float] | None:
        self.log(f"starting producer run {self.plan.run_id} ({self.plan.duration_s} s)")
        self.report.started_at = iso(self.clock.now())
        t0 = self.clock.monotonic()
        producer = self.spawn(producer_command(self.plan), self.producer_log)
        self._producer = producer
        if not self.start_streaming():
            return None
        return producer, t0

    def load(self) -> dict[str, Any]:
        """What flows now: the producer's last progress and the last Bronze/Silver batch rows."""
        progress = None if self._producer is None else producer_progress(self._producer.output())
        queries = self.queries() or {}
        snapshot: dict[str, Any] = dict(progress or {"produced": None, "delivered": None})
        for name in DRAIN_QUERIES:
            query = queries.get(name)
            rows = query.get("input_rows") if isinstance(query, dict) else None
            snapshot[f"{name}_input_rows"] = rows
        return snapshot

    def crash(self, event: KillEvent, t0: float) -> EventRecord:
        record = EventRecord(event.service, event.at_s)
        self.report.events.append(record)
        while self.clock.monotonic() - t0 < event.at_s:
            self.pause(min(self.timeouts.poll, event.at_s - (self.clock.monotonic() - t0)))
        if not self.wait_until(self.stack_ready, self.timeouts.recovery, self.timeouts.poll):
            self.fail(f"the stack was not healthy before crashing {event.service}")
            return record
        before = self.inspect(event.service)
        if before is None or before.pid <= 0:
            self.fail(f"cannot find the main process of {event.service}")
            return record
        record.load_before = self.load()
        changed = self.changed_since(event.service, before)
        if changed is not None:
            self.fail(f"{event.service} changed before the crash ({changed}): not killed")
            return record
        killed = self.clock.monotonic()
        record.killed_s = round(killed - t0, 1)
        record.killed_at = iso(self.clock.now())
        done = self.run(crash_command(before.pid))
        if done.code != 0:
            self.fail(f"crashing {event.service} failed: {tail(done.stderr)}")
            return record
        self.log(f"crashed {event.service} at {record.killed_s} s (pid {before.pid})")
        if not self.wait_recovered(event.service, before.restarts):
            self.fail(f"{event.service} not healthy {self.timeouts.recovery:g} s after the crash")
            self.log(f"{event.service} did not recover")
            return record
        record.healthy_at = iso(self.clock.now())
        record.recovery_s = round(self.clock.monotonic() - killed, 1)
        record.status = "recovered"
        self.log(f"{event.service} healthy again after {record.recovery_s} s")
        record.load_after = self.load()
        self.log(f"load before {record.load_before}, after {record.load_after}")
        healthy_s = self.clock.monotonic() - t0
        if healthy_s > self.plan.duration_s:
            record.late_event = True
            self.log(
                f"late event: {event.service} was killed at {record.killed_s} s and healthy at "
                f"{healthy_s:.1f} s, after the producer's planned end ({self.plan.duration_s} s)"
            )
        return record

    def outage(self, event: OutageEvent, t0: float) -> EventRecord:
        record = EventRecord(event.service, event.at_s, down_s=event.down_s)
        self.report.events.append(record)
        while self.clock.monotonic() - t0 < event.at_s:
            self.pause(min(self.timeouts.poll, event.at_s - (self.clock.monotonic() - t0)))
        if not self.wait_until(self.stack_ready, self.timeouts.recovery, self.timeouts.poll):
            self.fail(f"the stack was not healthy before stopping {event.service}")
            return record
        driver_before = self.inspect("streaming")
        if driver_before is None:
            self.fail("cannot inspect streaming before the store outage")
            return record
        record.load_before = self.load()
        stopped_mono = self.clock.monotonic()
        record.killed_s = round(stopped_mono - t0, 1)
        record.killed_at = iso(self.clock.now())
        stopped = self.run(stop_service_command(self.plan, event.service), self.timeouts.operation)
        if stopped.code != 0:
            self.fail(f"stopping {event.service} failed: {tail(stopped.stderr)}")
            return record
        self.log(f"stopped {event.service} at {record.killed_s} s for {event.down_s:g} s")
        while self.clock.monotonic() - stopped_mono < event.down_s:
            self.pause(
                min(self.timeouts.poll, event.down_s - (self.clock.monotonic() - stopped_mono))
            )
        started_mono = self.clock.monotonic()
        started = self.run(start_service_command(self.plan, event.service), self.timeouts.operation)
        if started.code != 0:
            self.fail(f"starting {event.service} failed: {tail(started.stderr)}")
            return record

        def store_and_driver_back() -> bool:
            svc = self.inspect(event.service)
            drv = self.inspect("streaming")
            return svc is not None and svc.healthy and drv is not None and drv.healthy

        if not self.wait_until(store_and_driver_back, self.timeouts.recovery, self.timeouts.poll):
            self.fail(
                f"{event.service} or streaming not healthy {self.timeouts.recovery:g} s after start"
            )
            return record
        driver_after = self.inspect("streaming")
        restarts = (
            0 if driver_after is None else max(0, driver_after.restarts - driver_before.restarts)
        )
        record.driver_restarts = restarts
        if restarts > 1:
            self.fail(f"streaming restarted {restarts} times during store outage (at most 1)")
        record.healthy_at = iso(self.clock.now())
        record.recovery_s = round(self.clock.monotonic() - started_mono, 1)
        record.status = "recovered"
        record.load_after = self.load()
        self.log(
            f"{event.service} healthy again after {record.recovery_s} s "
            f"(driver_restarts={restarts})"
        )
        healthy_s = self.clock.monotonic() - t0
        if healthy_s > self.plan.duration_s:
            record.late_event = True
        return record

    def finish_producer(self, producer: Background, t0: float) -> None:
        """Polls the producer until it exits, sampling the memory meanwhile (every
        ``timeouts.memory_every`` seconds, as during the crashes); after its planned end plus
        ``timeouts.producer_grace`` it is stopped. The run fails unless it exits 0 having
        delivered everything."""
        remaining = self.plan.duration_s - (self.clock.monotonic() - t0)
        self.log("waiting for the producer to end")
        limit = max(remaining, 0) + self.timeouts.producer_grace
        self.wait_until(lambda: producer.poll() is not None, limit, self.timeouts.poll)
        code = producer.wait(0)  # its exit code, or stopped now if it is still running
        stats = producer_summary(producer.output())
        self.report.producer = {"exit_code": code, "stats": stats, "log": str(self.producer_log)}
        self.log(f"producer ended with exit code {code}")
        if code is None:
            self.fail("the producer did not end")
        elif code != 0:
            self.fail(f"the producer exited with code {code}")
        if stats is None:
            self.fail("the producer printed no totals")
        elif stats.get("failed") != 0:
            self.fail(f"the producer failed to deliver {stats.get('failed')}")

    def drain(self) -> bool:
        if not super().drain():
            return False
        self.report.drained_at = iso(self.clock.now())
        return True

    def backfill(self) -> int | None:
        self.log(f"backfill of the last {BACKFILL_HOURS} h")
        argv = control_command(self.plan, "backfill", "--hours", str(BACKFILL_HOURS))
        done = self.run(argv, self.timeouts.operation)
        try:
            answer = json.loads(done.stdout)
        except ValueError:
            answer = None
        if done.code != 0 or not isinstance(answer, dict):
            self.fail(f"backfill failed: {tail(done.stderr)}")
            return None
        self.report.backfill = answer
        watermark = find_key(answer, "silver_watermark_ms")
        self.log(f"backfill done; silver_watermark_ms={watermark} (information only)")
        return watermark if isinstance(watermark, int) else None

    def reconcile(self) -> None:
        self.log("reconciling the manifest with Silver, strictly (no late cutoff)")
        done = self.run(reconcile_command(self.plan), self.timeouts.operation)
        try:
            answer = json.loads(done.stdout)
        except ValueError:
            answer = None
        if not isinstance(answer, dict):
            self.report.reconciliation = {"ok": False, "error": tail(done.stderr)}
            self.log("the reconciler did not answer JSON")
            return
        self.report.reconciliation = answer
        self.log(
            f"reconciliation ok={answer.get('ok')} missing={len(answer.get('missing') or [])} "
            f"duplicated={len(answer.get('duplicated') or [])} "
            f"pending_late={answer.get('pending_late')}"
        )

    def execute(self) -> Report:
        """The whole run but the teardown."""
        if not self.start_infra():
            return self.report
        started = self.start_run()
        if started is None:
            return self.report
        producer, t0 = started
        for index, event in enumerate(self.plan.events):
            record = (
                self.outage(event, t0) if isinstance(event, OutageEvent) else self.crash(event, t0)
            )
            if record.status != "recovered":
                for skipped in self.plan.events[index + 1 :]:
                    self.report.events.append(
                        EventRecord(skipped.service, skipped.at_s, status="not_executed")
                    )
                break
        self.finish_producer(producer, t0)
        if self.report.failures:
            return self.report
        if not self.drain():
            return self.report
        self.backfill()
        if self.report.failures:
            return self.report
        self.reconcile()
        return self.report


# --------------------------------------------------------------------------------------------
# Command line.


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--seed", type=int, default=42, help="seed of the kill instants and data")
    parser.add_argument("--rate", type=float, default=200, help="producer events per second")
    parser.add_argument("--minutes", type=float, default=6, help="minutes the producer runs")
    parser.add_argument("--project", default="streamhouse-chaos", help="compose project name")
    parser.add_argument(
        "--env-file", default=".env", help="env file compose reads (never read here)"
    )
    parser.add_argument("--bucket", default="lakehouse", help="STREAMHOUSE_S3_LAKEHOUSE_BUCKET")
    parser.add_argument("--producer-id", default=DEFAULT_PRODUCER_ID, help="producer_id header")
    parser.add_argument(
        "--faults", default=DEFAULT_FAULTS, help="producer faults file inside the app image"
    )
    parser.add_argument("--run-id", help="producer run id (default: chaos-<UTC timestamp>)")
    parser.add_argument("--keep", action="store_true", help="leave the stack and volumes up")
    parser.add_argument("--plan", action="store_true", help="print the script and exit")
    parser.add_argument("--report", default="chaos-report.json", help="where to write the report")
    parser.add_argument(
        "--scenario",
        choices=("default", "store"),
        default="default",
        help="chaos scenario: default (3 SIGKILLs) or store (1 objectstore outage)",
    )
    parser.add_argument(
        "--outage-s",
        type=float,
        default=DEFAULT_OUTAGE_S,
        help="seconds objectstore stays stopped in --scenario store",
    )
    args = parser.parse_args(argv)
    if args.minutes <= 0 or args.rate <= 0 or args.outage_s <= 0:
        parser.error("--minutes, --rate and --outage-s must be positive")
    if args.project == "streamhouse":
        parser.error("--project streamhouse is the local stack: pick another name")
    return args


def main(
    argv: Sequence[str] | None = None,
    *,
    runner: Runner = subprocess_runner,
    spawn: Spawner = popen_spawner,
    clock: Clock | None = None,
) -> int:
    args = parse_args(argv)
    clock = clock or SystemClock()
    report_path = Path(args.report)
    if args.plan:
        return _print_plan(args, clock)
    if not Path(args.env_file).is_file():
        print(f"chaos: no env file at {args.env_file} (make env, or --env-file)", file=sys.stderr)
        return 2
    with tempfile.TemporaryDirectory(prefix="streamhouse-chaos-") as scratch:
        network_file = Path(scratch) / NETWORK_FILE
        network_file.write_text(network_override(args.project), encoding="utf-8")
        return _run(args, clock, runner, spawn, report_path, network_file)


def _plan_from(args: argparse.Namespace, clock: Clock, network_file: str) -> ChaosPlan:
    return make_plan(
        run_id=args.run_id or f"chaos-{clock.now():%Y%m%dT%H%M%SZ}",
        seed=args.seed,
        rate=args.rate,
        minutes=args.minutes,
        project=args.project,
        env_file=args.env_file,
        network_file=network_file,
        bucket=args.bucket,
        producer_id=args.producer_id,
        faults=args.faults,
        scenario=args.scenario,
        outage_s=args.outage_s,
    )


def _print_plan(args: argparse.Namespace, clock: Clock) -> int:
    print("\n".join(plan_lines(_plan_from(args, clock, f"<tmpdir>/{NETWORK_FILE}"))))
    return 0


def _run(
    args: argparse.Namespace,
    clock: Clock,
    runner: Runner,
    spawn: Spawner,
    report_path: Path,
    network_file: Path,
) -> int:
    plan = _plan_from(args, clock, str(network_file))
    chaos = Chaos(plan, runner, spawn, clock, producer_log=report_path.with_suffix(".producer.log"))
    for line in plan_lines(plan)[: 2 + len(plan.events)]:
        chaos.log(line)
    try:
        chaos.execute()
    finally:
        chaos.teardown(args.keep)
        chaos.report.finished_at = iso(clock.now())
        write_report(chaos.report, report_path)
    report = chaos.report
    for failure in report.failures:
        chaos.log(f"FAILED: {failure}")
    chaos.log(f"report in {report_path}: ok={report.ok}")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
