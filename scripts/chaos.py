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
   container as stopped by hand, and ``restart: unless-stopped`` would then leave it down.
4. After the producer ends, waits for Bronze and Silver to drain, runs ``streaming control
   backfill --hours 1`` and then a strict ``lakehouse reconcile``: no ``--late-cutoff``, so every
   expected event absent from Silver counts as missing (the backfill's ``silver_watermark_ms``
   is kept in the report as information only). Writes the report (fixed keys,
   :data:`REPORT_KEYS`).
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
import re
import shlex
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, Protocol

#: Services crashed by the run, in order, with the fraction of the producer's duration at which
#: each one is planned (before the seed's jitter).
TARGETS: tuple[tuple[str, float], ...] = (
    ("spark-worker", 0.25),
    ("streaming", 0.50),
    ("kafka", 0.75),
)
#: Maximum jitter, as a fraction of the duration, added to or subtracted from each instant.
JITTER = 0.05
#: Long-running services of the run; the producer is a one-off container, not one of them.
SERVICES: tuple[str, ...] = (
    "kafka",
    "objectstore",
    "postgres",
    "spark-master",
    "spark-worker",
    "streaming",
)
#: Initialisation jobs: they must end with exit code 0.
JOBS: tuple[str, ...] = ("topics-init", "objectstore-init")
#: Image of the helper that sends the SIGKILL: the object store's, already pulled by the stack
#: (tests/unit/test_chaos_script.py checks it matches compose.yaml).
KILLER_IMAGE = "chrislusf/seaweedfs:4.51"
#: Queries whose progress tells that the pipeline drained.
DRAIN_QUERIES: tuple[str, ...] = ("bronze", "silver")
#: The producer's faults file inside the app image: the default defects without bursts. The burst
#: schedule of config/faults.yaml is aligned to the wall clock and stops emitting for 270 s before
#: each burst, so a crash could land on an idle Kafka and a run could drop its queued tail.
DEFAULT_FAULTS = "/app/config/faults-steady.yaml"
#: Hours of Bronze the final backfill looks back on.
BACKFILL_HOURS = 1
#: The ``producer_id`` header of compose's producer (the default of
#: ``STREAMHOUSE_PRODUCER_PRODUCER_ID``, which compose does not set).
DEFAULT_PRODUCER_ID = "streamhouse-simulator"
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
#: Polls in a row in which Bronze and Silver must show the same batch to count as drained.
DRAIN_QUIET_POLLS = 3

# --------------------------------------------------------------------------------------------
# The plan: deterministic by seed.


@dataclass(frozen=True)
class KillEvent:
    """One crash: ``service`` at ``at_s`` seconds after the producer starts."""

    service: str
    at_s: float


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
    events: tuple[KillEvent, ...]
    faults: str = DEFAULT_FAULTS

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
) -> ChaosPlan:
    """The plan of a run; same arguments, same plan."""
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
        events=kill_schedule(seed, minutes),
        faults=faults,
    )


def network_override(project: str) -> str:
    """The extra compose file: the default network named after the project, not ``streamhouse``."""
    return f"networks:\n  default:\n    name: {project}\n"


# --------------------------------------------------------------------------------------------
# The commands: argv lists, never a shell.


def compose(plan: ChaosPlan) -> list[str]:
    """``docker compose`` for the isolated project: no override with host ports."""
    return [
        "docker", "compose", "-p", plan.project,
        "-f", "compose.yaml", "-f", plan.network_file,
        "--env-file", plan.env_file,
        "--profile", "core", "--profile", "streaming",
    ]  # fmt: skip


def up_infra_command(plan: ChaosPlan) -> list[str]:
    """Everything but the producer and the driver, which start later and in order."""
    return [*compose(plan), "up", "-d", *(s for s in SERVICES if s != "streaming"), *JOBS]


def producer_command(plan: ChaosPlan) -> list[str]:
    """The producer as a one-off container, with compose's options plus the run's own."""
    bucket = plan.bucket
    return [
        *compose(plan), "run", "--rm", "-T", "--no-deps", "producer",
        "produce",
        "--rate", f"{plan.rate:g}",
        "--duration", str(plan.duration_s),
        "--seed", str(plan.seed),
        "--run-id", plan.run_id,
        "--faults", plan.faults,
        "--manifest", f"s3://{bucket}/manifests",
        "--reference", f"s3://{bucket}/reference",
    ]  # fmt: skip


def up_streaming_command(plan: ChaosPlan) -> list[str]:
    """The driver; its dependencies are already up."""
    return [*compose(plan), "up", "-d", "--no-deps", "streaming"]


def ps_command(plan: ChaosPlan) -> list[str]:
    """State and health of every container of the project, one JSON object per line."""
    return [*compose(plan), "ps", "--all", "--format", "json"]


def container_id_command(plan: ChaosPlan, service: str) -> list[str]:
    """The id of the service's container (the restart policy keeps it)."""
    return [*compose(plan), "ps", "--all", "-q", service]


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


def control_command(plan: ChaosPlan, *action: str) -> list[str]:
    """``streamhouse streaming control`` inside the driver's container (its token, its port)."""
    return [
        *compose(plan),
        "exec",
        "-T",
        "streaming",
        "streamhouse",
        "streaming",
        "control",
        *action,
    ]


def reconcile_command(plan: ChaosPlan) -> list[str]:
    """The strict reconciler in a one-off container of the Spark image, which has DuckDB.

    No ``--late-cutoff``: after the drain and the backfill every expected event absent from
    Silver is missing, none is merely pending. ``HOME=/tmp``: DuckDB keeps its extensions under
    the home directory, and the image's root file system is read-only.
    """
    return [
        *compose(plan), "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp", "streaming",
        "driver", "lakehouse", "reconcile",
        "--run-id", plan.run_id,
        "--manifest", f"s3://{plan.bucket}/manifests",
        "--producer-id", plan.producer_id,
        "--json",
    ]  # fmt: skip


def stats_command() -> list[str]:
    """Memory of every running container, one JSON object per line."""
    return ["docker", "stats", "--no-stream", "--format", "{{json .}}"]


def down_command(plan: ChaosPlan) -> list[str]:
    """Removes the project, its one-off containers and its volumes."""
    return [*compose(plan), "down", "-v", "--remove-orphans"]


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
# What the run talks to: commands, a background process and a clock, all injectable.


@dataclass(frozen=True)
class Completed:
    """The outcome of a command."""

    code: int
    stdout: str
    stderr: str


class Runner(Protocol):
    """Runs a command to completion."""

    def __call__(self, argv: Sequence[str], timeout_s: float) -> Completed: ...


class Background(Protocol):
    """A command left running: the producer."""

    def poll(self) -> int | None: ...

    def wait(self, timeout_s: float) -> int | None: ...

    def output(self) -> str: ...


Spawner = Callable[[Sequence[str], Path], Background]


class Clock(Protocol):
    """Monotonic seconds for waits, UTC wall time for the report, and a sleep."""

    def monotonic(self) -> float: ...

    def now(self) -> datetime: ...

    def sleep(self, seconds: float) -> None: ...


class SystemClock:
    """The real clock."""

    def monotonic(self) -> float:
        return time.monotonic()

    def now(self) -> datetime:
        return datetime.now(UTC)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


def subprocess_runner(argv: Sequence[str], timeout_s: float) -> Completed:
    """Runs ``argv`` and captures its output; a timeout is exit code 124, like ``timeout(1)``."""
    try:
        done = subprocess.run(  # noqa: S603 - argv lists built by this script, never a shell
            list(argv), capture_output=True, text=True, timeout=timeout_s, check=False
        )
    except subprocess.TimeoutExpired:
        return Completed(124, "", f"timed out after {timeout_s:g} s")
    return Completed(done.returncode, done.stdout, done.stderr)


class _Process:
    """A :class:`Background` over :class:`subprocess.Popen`, stdout and stderr to a log file.

    Nothing goes through a pipe, so a chatty process can never block on a full one.
    """

    def __init__(self, argv: Sequence[str], log: Path) -> None:
        self._path = log
        self._log: IO[str] = log.open("w", encoding="utf-8")
        self._process = subprocess.Popen(  # noqa: S603 - argv list built by this script
            list(argv), stdout=self._log, stderr=subprocess.STDOUT, text=True
        )

    def poll(self) -> int | None:
        return self._process.poll()

    def wait(self, timeout_s: float) -> int | None:
        """The exit code; on a timeout, the process is stopped and ``None`` returned."""
        try:
            return self._process.wait(timeout=timeout_s)
        except subprocess.TimeoutExpired:
            self._process.terminate()
            try:
                self._process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait()
            return None
        finally:
            self._log.close()

    def output(self) -> str:
        return self._path.read_text(encoding="utf-8", errors="replace")


def popen_spawner(argv: Sequence[str], log: Path) -> Background:
    """Starts ``argv`` in the background."""
    return _Process(argv, log)


# --------------------------------------------------------------------------------------------
# Parsing what docker answers.


@dataclass(frozen=True)
class ServiceState:
    """What ``compose ps`` says of a service's container."""

    state: str
    health: str
    exit_code: int


def parse_ps(text: str) -> dict[str, ServiceState]:
    """``compose ps --format json``: one object per line (compose 2.21+) or one JSON array.

    Raises ``ValueError`` on an answer that is not that JSON.
    """
    text = text.strip()
    if not text:
        return {}
    if text.startswith("["):
        rows: list[Any] = json.loads(text)
    else:
        rows = [json.loads(line) for line in text.splitlines() if line.strip()]
    try:
        return {
            row["Service"]: ServiceState(
                str(row.get("State", "")), str(row.get("Health", "")), int(row.get("ExitCode", 0))
            )
            for row in rows
        }
    except (KeyError, TypeError, AttributeError) as error:
        raise ValueError(f"unexpected compose ps row: {error}") from None


def _json_lines(output: str) -> list[dict[str, Any]]:
    documents: list[dict[str, Any]] = []
    for line in output.strip().splitlines():
        try:
            document = json.loads(line)
        except ValueError:
            continue
        if isinstance(document, dict):
            documents.append(document)
    return documents


def producer_summary(output: str) -> dict[str, Any] | None:
    """The producer's final totals: the last JSON line with ``produced`` that is not a log event.

    Its progress lines carry the same counters plus ``event``: a producer killed before printing
    its totals has none.
    """
    for document in reversed(_json_lines(output)):
        if "produced" in document and "event" not in document:
            return dict(document)
    return None


def producer_progress(output: str) -> dict[str, Any] | None:
    """``produced`` and ``delivered`` of the last ``producer_progress`` line (one every 10 s)."""
    for document in reversed(_json_lines(output)):
        if document.get("event") == "producer_progress":
            return {"produced": document.get("produced"), "delivered": document.get("delivered")}
    return None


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


def stack_ready(states: Mapping[str, ServiceState], services: Sequence[str]) -> bool:
    """Every long-running service healthy and every job ended with exit code 0."""
    for name in services:
        state = states.get(name)
        if state is None or state.state != "running" or state.health != "healthy":
            return False
    for job in JOBS:
        state = states.get(job)
        if state is None or state.state != "exited" or state.exit_code != 0:
            return False
    return True


_UNITS = {"b": 1, "kb": 1e3, "mb": 1e6, "gb": 1e9, "kib": 1024, "mib": 1024**2, "gib": 1024**3}
_SIZE = re.compile(r"([\d.]+)\s*([a-zA-Z]+)")


def parse_memory_mib(usage: str) -> float | None:
    """The used part of ``docker stats``' ``MemUsage`` (``"512.3MiB / 3GiB"``) in MiB."""
    match = _SIZE.match(usage.strip())
    if match is None or match.group(2).lower() not in _UNITS:
        return None
    return float(match.group(1)) * _UNITS[match.group(2).lower()] / 1024**2


def service_of(container: str, project: str) -> str | None:
    """``<project>-<service>-1`` or ``<project>-<service>-run-<hex>`` to ``<service>``."""
    prefix = f"{project}-"
    if not container.startswith(prefix):
        return None
    rest = container[len(prefix) :]
    run = re.fullmatch(r"(.+)-run-[0-9a-f]+", rest)
    if run is not None:
        return run.group(1)
    return rest.rsplit("-", 1)[0]


def find_key(document: Any, key: str) -> Any:
    """The first value of ``key`` anywhere in a JSON document, or ``None``."""
    if isinstance(document, dict):
        if key in document:
            return document[key]
        for value in document.values():
            found = find_key(value, key)
            if found is not None:
                return found
    elif isinstance(document, list):
        for value in document:
            found = find_key(value, key)
            if found is not None:
                return found
    return None


def batches(answer: Mapping[str, Any], names: Sequence[str]) -> tuple[int | None, ...] | None:
    """The last ``batch_id`` of each query in ``names``; ``None`` if one is untracked or unhealthy.

    A tracked query without a ``batch_id`` has run no batch since the driver started: after a
    restart with nothing new in Kafka, that is how an idle query looks.
    """
    seen: list[int | None] = []
    for name in names:
        progress = answer.get(name)
        if not isinstance(progress, dict) or progress.get("healthy") is False:
            return None
        batch = progress.get("batch_id")
        seen.append(batch if isinstance(batch, int) else None)
    return tuple(seen)


def drained(answers: Sequence[Mapping[str, Any]], names: Sequence[str]) -> bool:
    """Whether the last :data:`DRAIN_QUIET_POLLS` ``/queries`` answers show the same batches.

    No batch ran in Bronze or Silver for that long. ``input_rows`` is not a signal: the
    listener keeps the last progress through idle events, so after the last batch with data
    it stays at that batch's rows forever.
    """
    if len(answers) < DRAIN_QUIET_POLLS:
        return False
    last = [batches(answer, names) for answer in answers[-DRAIN_QUIET_POLLS:]]
    return last[0] is not None and all(seen == last[0] for seen in last)


# --------------------------------------------------------------------------------------------
# The run.


@dataclass
class EventRecord:
    """What happened to one planned crash."""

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

    def to_dict(self) -> dict[str, Any]:
        return {key: getattr(self, key) for key in EVENT_KEYS}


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

    @property
    def ok(self) -> bool:
        """Every crash recovered, nothing else failed, and the strict reconciliation is ``ok``
        with no ``pending_late``."""
        recovered = all(event.status == "recovered" for event in self.events)
        reconciled = (
            self.reconciliation.get("ok") is True and self.reconciliation.get("pending_late") == 0
        )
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


def _iso(moment: datetime) -> str:
    return moment.isoformat(timespec="seconds").replace("+00:00", "Z")


@dataclass
class Timeouts:
    """Bounded waits, in seconds."""

    startup: float = 600
    recovery: float = 300
    drain: float = 600
    producer_grace: float = 180
    command: float = 120
    operation: float = 3600
    poll: float = 5
    drain_poll: float = 15
    memory_every: float = 20


class Chaos:
    """One chaos run of ``plan``: the steps, with their effects behind ``runner`` and ``spawn``."""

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
        self.plan = plan
        self.runner = runner
        self.spawn = spawn
        self.clock = clock
        self.producer_log = producer_log
        self.timeouts = timeouts or Timeouts()
        self._log = log or self._stderr
        self.report = Report(plan.run_id, plan.seed, plan.rate, plan.minutes, plan.project)
        self._last_sample: float | None = None
        self._ps_warned = False
        self._producer: Background | None = None

    def _stderr(self, message: str) -> None:
        print(f"{_iso(self.clock.now())} chaos: {message}", file=sys.stderr, flush=True)

    def log(self, message: str) -> None:
        self._log(message)

    # -- primitives ------------------------------------------------------------------------

    def run(self, argv: Sequence[str], timeout_s: float | None = None) -> Completed:
        """Runs a command; the argv never holds a secret, so it is logged as is."""
        return self.runner(argv, self.timeouts.command if timeout_s is None else timeout_s)

    def pause(self, seconds: float) -> None:
        """Sleeps, sampling the memory of the stack first when a sample is due."""
        now = self.clock.monotonic()
        if self._last_sample is None or now - self._last_sample >= self.timeouts.memory_every:
            self._last_sample = now
            self.sample_memory()
        self.clock.sleep(seconds)

    def sample_memory(self) -> None:
        """Keeps the peak memory per service of the project; a failed sample is skipped."""
        done = self.run(stats_command())
        if done.code != 0:
            return
        for line in done.stdout.splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            service = service_of(str(row.get("Name", "")), self.plan.project)
            used = parse_memory_mib(str(row.get("MemUsage", "")))
            if service is None or used is None:
                continue
            peaks = self.report.memory_peaks_mib
            peaks[service] = max(peaks.get(service, 0.0), used)

    def wait_until(self, check: Callable[[], bool], timeout_s: float, every_s: float) -> bool:
        """Polls ``check`` until it holds or ``timeout_s`` passes."""
        deadline = self.clock.monotonic() + timeout_s
        while True:
            if check():
                return True
            if self.clock.monotonic() >= deadline:
                return False
            self.pause(every_s)

    def ps_ready(self, services: Sequence[str] = SERVICES) -> bool:
        """``stack_ready`` over ``compose ps``; an answer that is not JSON is "not ready"."""
        done = self.run(ps_command(self.plan))
        if done.code != 0:
            return False
        try:
            states = parse_ps(done.stdout)
        except ValueError as error:
            if not self._ps_warned:
                self._ps_warned = True
                self.log(f"compose ps did not answer JSON ({error}): taken as not ready")
            return False
        return stack_ready(states, services)

    def stack_ready(self) -> bool:
        return self.ps_ready(SERVICES)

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

    def wait_recovered(self, service: str, restarts_before: int) -> bool:
        """Until the container restarted (its count went up) and is healthy again."""

        def back() -> bool:
            seen = self.inspect(service)
            return seen is not None and seen.restarts > restarts_before and seen.healthy

        return self.wait_until(back, self.timeouts.recovery, self.timeouts.poll)

    # -- steps -----------------------------------------------------------------------------

    def start_infra(self) -> bool:
        self.log("starting kafka, objectstore, postgres, spark-master, spark-worker and the jobs")
        done = self.run(up_infra_command(self.plan), self.timeouts.startup)
        if done.code != 0:
            self.report.failures.append(f"compose up failed: {_tail(done.stderr)}")
            return False
        services = [s for s in SERVICES if s != "streaming"]
        if not self.wait_until(
            lambda: self.ps_ready(services), self.timeouts.startup, self.timeouts.poll
        ):
            self.report.failures.append("the stack did not become healthy")
            return False
        self.log("stack healthy")
        return True

    def start_run(self) -> tuple[Background, float] | None:
        self.log(f"starting producer run {self.plan.run_id} ({self.plan.duration_s} s)")
        self.report.started_at = _iso(self.clock.now())
        t0 = self.clock.monotonic()
        producer = self.spawn(producer_command(self.plan), self.producer_log)
        self._producer = producer
        self.log("starting the streaming driver")
        done = self.run(up_streaming_command(self.plan), self.timeouts.startup)
        if done.code != 0:
            self.report.failures.append(f"starting streaming failed: {_tail(done.stderr)}")
            return None
        return producer, t0

    def load(self) -> dict[str, Any]:
        """What flows now: the producer's last progress and the last Bronze/Silver batch rows."""
        progress = None if self._producer is None else producer_progress(self._producer.output())
        done = self.run(control_command(self.plan, "queries"))
        try:
            queries = json.loads(done.stdout)["queries"] if done.code == 0 else {}
        except (ValueError, KeyError, TypeError):
            queries = {}
        if not isinstance(queries, dict):
            queries = {}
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
            self.report.failures.append(
                f"the stack was not healthy before crashing {event.service}"
            )
            return record
        before = self.inspect(event.service)
        if before is None or before.pid <= 0:
            self.report.failures.append(f"cannot find the main process of {event.service}")
            return record
        record.load_before = self.load()
        killed = self.clock.monotonic()
        record.killed_s = round(killed - t0, 1)
        record.killed_at = _iso(self.clock.now())
        done = self.run(crash_command(before.pid))
        if done.code != 0:
            self.report.failures.append(f"crashing {event.service} failed: {_tail(done.stderr)}")
            return record
        self.log(f"crashed {event.service} at {record.killed_s} s (pid {before.pid})")
        if not self.wait_recovered(event.service, before.restarts):
            self.report.failures.append(
                f"{event.service} not healthy {self.timeouts.recovery:g} s after the crash"
            )
            self.log(f"{event.service} did not recover")
            return record
        record.healthy_at = _iso(self.clock.now())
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

    def finish_producer(self, producer: Background, t0: float) -> None:
        """Waits for the producer; the run fails unless it exits 0 having delivered everything."""
        remaining = self.plan.duration_s - (self.clock.monotonic() - t0)
        self.log("waiting for the producer to end")
        code = producer.wait(max(remaining, 0) + self.timeouts.producer_grace)
        stats = producer_summary(producer.output())
        self.report.producer = {"exit_code": code, "stats": stats, "log": str(self.producer_log)}
        self.log(f"producer ended with exit code {code}")
        if code is None:
            self.report.failures.append("the producer did not end")
        elif code != 0:
            self.report.failures.append(f"the producer exited with code {code}")
        if stats is None:
            self.report.failures.append("the producer printed no totals")
        elif stats.get("failed") != 0:
            self.report.failures.append(f"the producer failed to deliver {stats.get('failed')}")

    def drain(self) -> bool:
        self.log("waiting for Bronze and Silver to drain")
        if not self.wait_until(self.stack_ready, self.timeouts.recovery, self.timeouts.poll):
            self.report.failures.append("the stack was not healthy after the run")
            return False
        answers: list[dict[str, Any]] = []

        def settled() -> bool:
            done = self.run(control_command(self.plan, "queries"))
            try:
                current = json.loads(done.stdout)["queries"] if done.code == 0 else None
            except (ValueError, KeyError, TypeError):
                current = None
            if not isinstance(current, dict):
                answers.clear()
                return False
            answers.append(current)
            seen = batches(current, DRAIN_QUERIES)
            self.log(f"drain poll: last batches {seen} of {', '.join(DRAIN_QUERIES)}")
            return drained(answers, DRAIN_QUERIES)

        if not self.wait_until(settled, self.timeouts.drain, self.timeouts.drain_poll):
            self.report.failures.append(f"the pipeline did not drain in {self.timeouts.drain:g} s")
            return False
        self.report.drained_at = _iso(self.clock.now())
        self.log("drained")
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
            self.report.failures.append(f"backfill failed: {_tail(done.stderr)}")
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
            self.report.reconciliation = {"ok": False, "error": _tail(done.stderr)}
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
            record = self.crash(event, t0)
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

    def teardown(self, keep: bool) -> None:
        if keep:
            self.log(
                f"keeping project {self.plan.project}: "
                f"talk to it with {shlex.join(compose(self.plan))}"
                f" after writing {self.plan.network_file} again as: "
                f"{network_override(self.plan.project)!r} (the temporary copy is removed)"
            )
            return
        self.log("removing the project and its volumes")
        done = self.run(down_command(self.plan), self.timeouts.startup)
        if done.code != 0:
            self.log(f"compose down failed: {_tail(done.stderr)}")


def _tail(text: str, lines: int = 5) -> str:
    return " | ".join(text.strip().splitlines()[-lines:])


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
    args = parser.parse_args(argv)
    if args.minutes <= 0 or args.rate <= 0:
        parser.error("--minutes and --rate must be positive")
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


#: Name of the generated compose file with the network, in a temporary directory.
NETWORK_FILE = "network.compose.yaml"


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
        chaos.report.finished_at = _iso(clock.now())
        write_report(chaos.report, report_path)
    report = chaos.report
    for failure in report.failures:
        chaos.log(f"FAILED: {failure}")
    chaos.log(f"report in {report_path}: ok={report.ok}")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
