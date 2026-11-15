"""What the scripts that drive an isolated compose stack share: ``chaos.py`` and ``perf.py``.

Not a package module: each script imports it from its own directory (``python scripts/x.py``
puts ``scripts/`` first on ``sys.path``), and the tests load it the same way. It holds:

- the commands, as argv lists over ``docker compose -p <project> -f compose.yaml -f <network
  file> --env-file <env file>`` (no override with host ports; the network renamed after the
  project by :func:`network_override`);
- the effects behind small protocols (a runner, a background process, a clock), so the tests
  replace them with fakes;
- the parsers of what docker and the driver answer (``compose ps``, ``docker stats``,
  ``/queries``, the producer's log, a container's own cgroup);
- :class:`ClockSampler`, which pairs the wall clock with the monotonic one while a run lasts;
- :class:`StackRun`, the steps every run shares: start the infrastructure, wait until it is
  healthy, poll, drain, tear down.

Nothing here reads or prints the env file: only compose reads it (``--env-file``).
"""

from __future__ import annotations

import json
import re
import shlex
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, Protocol

#: Long-running services of a run; the producer is a one-off container, not one of them.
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
#: Queries whose progress tells that the pipeline drained.
DRAIN_QUERIES: tuple[str, ...] = ("bronze", "silver")
#: Polls in a row in which Bronze and Silver must be idle on the same batch to count as drained.
DRAIN_QUIET_POLLS = 3
#: The query whose Kafka lag (``max_offsets_behind_latest``) must be 0 to count as drained.
DRAIN_LAG_QUERY = "bronze"
#: Warnings of :func:`drained` when the answer cannot show all it checks.
NO_STATUS_WARNING = (
    "the driver's /queries has no status (an older driver): drained only by unchanged batch ids,"
    " which cannot tell a batch in flight"
)
NO_LAG_WARNING = (
    f"{DRAIN_LAG_QUERY} has no max_offsets_behind_latest: its Kafka offsets could not be checked"
)
#: The producer's faults file inside the app image: the default defects without bursts. The burst
#: schedule of config/faults.yaml is aligned to the wall clock and stops emitting for 270 s before
#: each burst, so a run could land on an idle Kafka and drop its queued tail.
DEFAULT_FAULTS = "/app/config/faults-steady.yaml"
#: The ``producer_id`` header of compose's producer (the default of
#: ``STREAMHOUSE_PRODUCER_PRODUCER_ID``, which compose does not set).
DEFAULT_PRODUCER_ID = "streamhouse-simulator"
#: Name of the generated compose file with the network, in a temporary directory.
NETWORK_FILE = "network.compose.yaml"


class StackTarget(Protocol):
    """What the commands need of a run's plan: the project and the two files compose reads."""

    @property
    def project(self) -> str: ...

    @property
    def env_file(self) -> str: ...

    @property
    def network_file(self) -> str: ...


class RunTarget(StackTarget, Protocol):
    """A target whose producer run can be reconciled: its id, its bucket and its producer."""

    @property
    def run_id(self) -> str: ...

    @property
    def bucket(self) -> str: ...

    @property
    def producer_id(self) -> str: ...


def network_override(project: str) -> str:
    """The extra compose file: the default network named after the project, not ``streamhouse``."""
    return f"networks:\n  default:\n    name: {project}\n"


# --------------------------------------------------------------------------------------------
# The commands: argv lists, never a shell.


def compose(target: StackTarget, *profiles: str) -> list[str]:
    """``docker compose`` for the isolated project: no override with host ports.

    Always with the ``core`` and ``streaming`` profiles; ``profiles`` adds others (``serving``,
    for the API).
    """
    return [
        "docker", "compose", "-p", target.project,
        "-f", "compose.yaml", "-f", target.network_file,
        "--env-file", target.env_file,
        "--profile", "core", "--profile", "streaming",
        *(argument for profile in profiles for argument in ("--profile", profile)),
    ]  # fmt: skip


def up_infra_command(target: StackTarget) -> list[str]:
    """Everything but the producer and the driver, which start later and in order."""
    return [*compose(target), "up", "-d", *(s for s in SERVICES if s != "streaming"), *JOBS]


def up_streaming_command(target: StackTarget) -> list[str]:
    """The driver; its dependencies are already up."""
    return [*compose(target), "up", "-d", "--no-deps", "streaming"]


def up_api_command(target: StackTarget) -> list[str]:
    """The API (``serving`` profile) and the migration it waits for; the rest is already up."""
    return [*compose(target, "serving"), "up", "-d", "api"]


def producer_command(
    target: StackTarget,
    *,
    rate: float,
    duration_s: int,
    seed: int,
    run_id: str,
    faults: str,
    bucket: str,
) -> list[str]:
    """The producer as a one-off container, with compose's options plus the run's own."""
    return [
        *compose(target), "run", "--rm", "-T", "--no-deps", "producer",
        "produce",
        "--rate", f"{rate:g}",
        "--duration", str(duration_s),
        "--seed", str(seed),
        "--run-id", run_id,
        "--faults", faults,
        "--manifest", f"s3://{bucket}/manifests",
        "--reference", f"s3://{bucket}/reference",
    ]  # fmt: skip


def ps_command(target: StackTarget, *profiles: str) -> list[str]:
    """State and health of every container of the project, one JSON object per line."""
    return [*compose(target, *profiles), "ps", "--all", "--format", "json"]


def container_id_command(target: StackTarget, service: str) -> list[str]:
    """The id of the service's container (the restart policy keeps it)."""
    return [*compose(target), "ps", "--all", "-q", service]


def control_command(target: StackTarget, *action: str) -> list[str]:
    """``streamhouse streaming control`` inside the driver's container (its token, its port)."""
    return [
        *compose(target),
        "exec",
        "-T",
        "streaming",
        "streamhouse",
        "streaming",
        "control",
        *action,
    ]


def reconcile_command(target: RunTarget) -> list[str]:
    """The strict reconciler in a one-off container of the Spark image, which has DuckDB.

    No ``--late-cutoff``: after the drain and the backfill every expected event absent from
    Silver is missing, none is merely pending. ``HOME=/tmp``: DuckDB keeps its extensions under
    the home directory, and the image's root file system is read-only.
    """
    return [
        *compose(target), "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp", "streaming",
        "driver", "lakehouse", "reconcile",
        "--run-id", target.run_id,
        "--manifest", f"s3://{target.bucket}/manifests",
        "--producer-id", target.producer_id,
        "--json",
    ]  # fmt: skip


def logs_command(target: StackTarget, service: str) -> list[str]:
    """The whole log of a service, without colours or the ``service |`` prefix."""
    return [*compose(target), "logs", "--no-color", "--no-log-prefix", service]


def project_containers_command(target: StackTarget) -> list[str]:
    """The ids of the project's running containers, one per line."""
    return [*compose(target), "ps", "-q"]


def stats_command(*containers: str) -> list[str]:
    """Memory and CPU of ``containers``, one JSON object per line.

    Always with the containers named: without them ``docker stats`` reads every container of the
    host, which is slower and, under load, can outlast the sample's timeout.
    """
    return ["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers]


def down_command(target: StackTarget, *profiles: str) -> list[str]:
    """Removes the project, its one-off containers and its volumes.

    ``profiles``: those of the services the run started besides ``core`` and ``streaming``.
    """
    return [*compose(target, *profiles), "down", "-v", "--remove-orphans"]


#: Where a container sees its own cgroup (v2, with a cgroup namespace).
CGROUP_DIR = "/sys/fs/cgroup"
#: What :data:`CGROUP_SCRIPT` reads of the cgroup, in order.
CGROUP_FILES: tuple[str, ...] = (
    "memory.stat",
    "memory.peak",
    "memory.events",
    "memory.swap.current",
    "memory.max",
)
#: Prints ``== <file>`` and the file's content, for each of :data:`CGROUP_FILES`. A file that
#: does not exist (no swap accounting, say) leaves its header empty and the rest is read: the
#: script always ends with 0.
CGROUP_SCRIPT = (
    f"for f in {' '.join(CGROUP_FILES)}; do "
    f'echo "== $f"; cat "{CGROUP_DIR}/$f" 2>/dev/null; '
    "done; true"
)


def cgroup_command(container: str) -> list[str]:
    """The memory files of ``container``'s own cgroup, read from inside it."""
    return ["docker", "exec", container, "sh", "-c", CGROUP_SCRIPT]


# --------------------------------------------------------------------------------------------
# What a run talks to: commands, a background process and a clock, all injectable.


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

    def stop(self) -> None: ...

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
        done = subprocess.run(  # noqa: S603 - argv lists built by the scripts, never a shell
            list(argv), capture_output=True, text=True, timeout=timeout_s, check=False
        )
    except subprocess.TimeoutExpired:
        return Completed(124, "", f"timed out after {timeout_s:g} s")
    return Completed(done.returncode, done.stdout, done.stderr)


class BackgroundProcess:
    """A :class:`Background` over :class:`subprocess.Popen`, stdout and stderr to a log file.

    Nothing goes through a pipe, so a chatty process can never block on a full one.
    """

    def __init__(self, argv: Sequence[str], log: Path) -> None:
        self._path = log
        self._log: IO[str] = log.open("w", encoding="utf-8")
        self._process = subprocess.Popen(  # noqa: S603 - argv list built by the scripts
            list(argv), stdout=self._log, stderr=subprocess.STDOUT, text=True
        )

    def stop(self) -> None:
        """Asks the process to stop cleanly (SIGTERM); :meth:`wait` collects its exit code."""
        if self._process.poll() is None:
            self._process.terminate()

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
    return BackgroundProcess(argv, log)


class ClockSampling(Protocol):
    """What the simulated day needs of :class:`ClockSampler`."""

    def start(self) -> None: ...

    def stop(self) -> list[tuple[float, float]]: ...


class ClockSampler:
    """Pairs the wall clock with the monotonic one, every ``every_s`` seconds, from a daemon thread.

    The wall clock of a WSL machine steps back and forth when it resyncs with Windows; the
    monotonic one never does. The pairs say when the wall clock stepped, and by how much, so a
    figure measured as the difference of two wall times can be read with that in mind. One pair is
    taken as it starts and one as it stops, so even a run shorter than ``every_s`` has two.
    """

    def __init__(
        self,
        every_s: float = 1.0,
        *,
        wall: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.every_s = every_s
        self._wall = wall
        self._monotonic = monotonic
        self._samples: list[tuple[float, float]] = []
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _take(self) -> None:
        self._samples.append((self._wall(), self._monotonic()))

    def _loop(self) -> None:
        while not self._stop.wait(self.every_s):
            self._take()

    def start(self) -> None:
        self._take()
        self._thread = threading.Thread(target=self._loop, name="clock-sampler", daemon=True)
        self._thread.start()

    def stop(self) -> list[tuple[float, float]]:
        """Stops the thread and returns every ``(wall, monotonic)`` pair, in order."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        self._take()
        return list(self._samples)


# --------------------------------------------------------------------------------------------
# Parsing what docker and the driver answer.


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


def json_lines(output: str) -> list[dict[str, Any]]:
    """The lines of ``output`` that are JSON objects; any other line is skipped."""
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
    for document in reversed(json_lines(output)):
        if "produced" in document and "event" not in document:
            return dict(document)
    return None


def producer_progress(output: str) -> dict[str, Any] | None:
    """``produced`` and ``delivered`` of the last ``producer_progress`` line (one every 10 s)."""
    for document in reversed(json_lines(output)):
        if document.get("event") == "producer_progress":
            return {"produced": document.get("produced"), "delivered": document.get("delivered")}
    return None


def stack_ready(
    states: Mapping[str, ServiceState], services: Sequence[str], jobs: Sequence[str] = JOBS
) -> bool:
    """Every long-running service healthy and every job ended with exit code 0."""
    for name in services:
        state = states.get(name)
        if state is None or state.state != "running" or state.health != "healthy":
            return False
    for job in jobs:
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


def parse_cpu_percent(value: str) -> float | None:
    """``docker stats``' ``CPUPerc`` (``"153.27%"``: 100 % is one core) as a number."""
    text = value.strip().removesuffix("%")
    try:
        return float(text)
    except ValueError:
        return None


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


@dataclass(frozen=True)
class Usage:
    """One ``docker stats`` sample of a service: memory in MiB and CPU in % of one core."""

    memory_mib: float | None
    cpu_percent: float | None


def parse_stats(output: str, project: str) -> dict[str, Usage]:
    """``docker stats --format '{{json .}}'``: the services of ``project`` and their usage."""
    usage: dict[str, Usage] = {}
    for row in json_lines(output):
        service = service_of(str(row.get("Name", "")), project)
        if service is None:
            continue
        usage[service] = Usage(
            parse_memory_mib(str(row.get("MemUsage", ""))),
            parse_cpu_percent(str(row.get("CPUPerc", ""))),
        )
    return usage


@dataclass(frozen=True)
class CgroupSample:
    """What a container's cgroup says of its memory, in MiB.

    ``peak_mib`` is the highest charge since the container started (``memory.peak``), also the one
    that falls between two samples; ``limit_mib`` is ``None`` without a limit (``max``), and
    ``swap_mib`` without swap accounting. ``max_events`` (the limit was hit) and ``oom_kills``
    are the counters of ``memory.events`` since the container started.
    """

    anon_mib: float
    file_mib: float
    peak_mib: float
    limit_mib: float | None
    max_events: int
    oom_kills: int
    swap_mib: float | None


def _cgroup_sections(text: str) -> dict[str, list[str]]:
    sections: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in text.splitlines():
        if line.startswith("== "):
            current = sections.setdefault(line[3:].strip(), [])
        elif current is not None and line.strip():
            current.append(line.strip())
    return sections


def _cgroup_pairs(lines: Sequence[str]) -> dict[str, str]:
    """``<key> <value>`` lines (``memory.stat``, ``memory.events``) as a map."""
    pairs: dict[str, str] = {}
    for line in lines:
        key, _, value = line.partition(" ")
        if value.strip():
            pairs[key] = value.strip()
    return pairs


def parse_cgroup(text: str) -> CgroupSample:
    """What :data:`CGROUP_SCRIPT` prints, read; ``ValueError`` naming the file that is missing.

    ``memory.stat``, ``memory.peak`` and ``memory.events`` must be there; the swap and the limit
    may not.
    """
    sections = _cgroup_sections(text)
    try:
        stat = _cgroup_pairs(sections["memory.stat"])
        anon, file = int(stat["anon"]), int(stat["file"])
    except (KeyError, ValueError):
        raise ValueError("memory.stat has no anon and file") from None
    try:
        peak = int(sections["memory.peak"][0])
    except (KeyError, IndexError, ValueError):
        raise ValueError("memory.peak has no value") from None
    try:
        events = _cgroup_pairs(sections["memory.events"])
        max_events, oom_kills = int(events["max"]), int(events["oom_kill"])
    except (KeyError, ValueError):
        raise ValueError("memory.events has no max and oom_kill") from None
    swap = sections.get("memory.swap.current") or []
    limit = sections.get("memory.max") or []
    return CgroupSample(
        anon_mib=anon / 1024**2,
        file_mib=file / 1024**2,
        peak_mib=peak / 1024**2,
        limit_mib=int(limit[0]) / 1024**2 if limit and limit[0].isdigit() else None,
        max_events=max_events,
        oom_kills=oom_kills,
        swap_mib=int(swap[0]) / 1024**2 if swap and swap[0].isdigit() else None,
    )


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


def parse_queries(done: Completed) -> dict[str, Any] | None:
    """The ``queries`` map of a ``streaming control queries`` answer; ``None`` if it has none."""
    if done.code != 0:
        return None
    try:
        queries = json.loads(done.stdout)["queries"]
    except (ValueError, KeyError, TypeError):
        return None
    return queries if isinstance(queries, dict) else None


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


def idle(status: Any) -> bool:
    """Whether a ``/queries`` ``status`` shows no trigger running and no data waiting for one."""
    return (
        isinstance(status, dict)
        and status.get("is_trigger_active") is False
        and status.get("is_data_available") is False
    )


def drained(
    answers: Sequence[Mapping[str, Any]],
    names: Sequence[str],
    warn: Callable[[str], None] = lambda _message: None,
) -> bool:
    """Whether the last :data:`DRAIN_QUIET_POLLS` ``/queries`` answers show a drained pipeline.

    In each of them, every query of ``names`` is idle (its ``status``: no trigger active, no data
    available), on the same batch as in the others, and :data:`DRAIN_LAG_QUERY` has no Kafka
    offsets left (``max_offsets_behind_latest`` 0). An unchanged ``batch_id`` alone does not tell
    an idle query from one in the middle of a long batch: the listener only updates it when a batch
    ends. ``input_rows`` is not a signal either: the listener keeps the last progress through idle
    events, so after the last batch with data it stays at that batch's rows forever.

    Only ever late, never early, with two fallbacks that ``warn``: an answer without ``status`` (a
    driver older than the field) is judged by the batch ids alone, and a lag that is ``None`` (no
    batch since the driver started, or a source without the metric) is not checked.
    """
    if len(answers) < DRAIN_QUIET_POLLS:
        return False
    window = answers[-DRAIN_QUIET_POLLS:]
    last = [batches(answer, names) for answer in window]
    if last[0] is None or any(seen != last[0] for seen in last):
        return False
    no_status = no_lag = False
    for answer in window:
        for name in names:
            progress = answer[name]  # a dict: batches() said so
            if "status" not in progress:
                no_status = True
            elif not idle(progress["status"]):
                return False
            if name != DRAIN_LAG_QUERY:
                continue
            behind = progress.get("max_offsets_behind_latest")
            if behind is None:
                no_lag = True
            elif behind != 0:
                return False
    if no_status:
        warn(NO_STATUS_WARNING)
    if no_lag:
        warn(NO_LAG_WARNING)
    return True


def iso(moment: datetime) -> str:
    """``2026-11-08T10:00:00Z``."""
    return moment.isoformat(timespec="seconds").replace("+00:00", "Z")


def tail(text: str, lines: int = 5) -> str:
    """The last lines of a command's output, on one line."""
    return " | ".join(text.strip().splitlines()[-lines:])


# --------------------------------------------------------------------------------------------
# The steps every run shares.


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
    #: Each command of a sample (``compose ps``, ``docker stats``, ``/queries``): short, so a slow
    #: sample is skipped instead of stalling the run's waits.
    sample: float = 30


class StackRun:
    """A run on the isolated project of ``target``: its commands go through ``runner``.

    A subclass records failures (:meth:`fail`) and samples the stack (:meth:`sample`, called by
    :meth:`pause` at most every ``timeouts.memory_every`` seconds).
    """

    #: Prefix of every log line.
    name = "stack"
    #: Profiles of the services the run starts besides ``core`` and ``streaming``: the teardown
    #: removes them too.
    profiles: tuple[str, ...] = ()

    def __init__(
        self,
        target: StackTarget,
        runner: Runner,
        clock: Clock,
        *,
        timeouts: Timeouts | None = None,
        log: Callable[[str], None] | None = None,
    ) -> None:
        self.target = target
        self.runner = runner
        self.clock = clock
        self.timeouts = timeouts or Timeouts()
        self._log = log or self._stderr
        self._last_sample: float | None = None
        self._ps_warned = False

    def _stderr(self, message: str) -> None:
        print(f"{iso(self.clock.now())} {self.name}: {message}", file=sys.stderr, flush=True)

    def log(self, message: str) -> None:
        self._log(message)

    def fail(self, message: str) -> None:
        """Records a failure of the run; the base class only logs it."""
        self.log(f"failure: {message}")

    def sample(self) -> None:
        """Samples the stack while the run waits; nothing by default."""

    # -- primitives ------------------------------------------------------------------------

    def run(self, argv: Sequence[str], timeout_s: float | None = None) -> Completed:
        """Runs a command; the argv never holds a secret, so it can be logged as is."""
        return self.runner(argv, self.timeouts.command if timeout_s is None else timeout_s)

    def pause(self, seconds: float) -> None:
        """Sleeps, sampling the stack first when a sample is due."""
        now = self.clock.monotonic()
        if self._last_sample is None or now - self._last_sample >= self.timeouts.memory_every:
            self._last_sample = now
            self.sample()
        self.clock.sleep(seconds)

    def stats(self) -> dict[str, Usage] | None:
        """One ``docker stats`` sample of the project's containers; ``None`` if it failed.

        Both commands are bounded by ``timeouts.sample``.
        """
        found = self.run(project_containers_command(self.target), self.timeouts.sample)
        if found.code != 0:
            return None
        containers = found.stdout.split()
        if not containers:
            return {}
        done = self.run(stats_command(*containers), self.timeouts.sample)
        if done.code != 0:
            return None
        return parse_stats(done.stdout, self.target.project)

    def queries(self, timeout_s: float | None = None) -> dict[str, Any] | None:
        """The driver's ``/queries`` answer, or ``None``."""
        return parse_queries(self.run(control_command(self.target, "queries"), timeout_s))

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
        done = self.run(ps_command(self.target))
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

    # -- steps -----------------------------------------------------------------------------

    def start_infra(self) -> bool:
        self.log("starting kafka, objectstore, postgres, spark-master, spark-worker and the jobs")
        done = self.run(up_infra_command(self.target), self.timeouts.startup)
        if done.code != 0:
            self.fail(f"compose up failed: {tail(done.stderr)}")
            return False
        services = [s for s in SERVICES if s != "streaming"]
        if not self.wait_until(
            lambda: self.ps_ready(services), self.timeouts.startup, self.timeouts.poll
        ):
            self.fail("the stack did not become healthy")
            return False
        self.log("stack healthy")
        return True

    def start_streaming(self) -> bool:
        """Starts the driver; it is not waited for."""
        self.log("starting the streaming driver")
        done = self.run(up_streaming_command(self.target), self.timeouts.startup)
        if done.code != 0:
            self.fail(f"starting streaming failed: {tail(done.stderr)}")
            return False
        return True

    def drain(self) -> bool:
        """Until :func:`drained` holds for Bronze and Silver, within ``timeouts.drain``.

        Each poll is ``timeouts.drain_poll`` apart, so the queries must stay idle on the same
        batches for at least ``(DRAIN_QUIET_POLLS - 1) * drain_poll`` seconds.
        """
        self.log("waiting for Bronze and Silver to drain")
        if not self.wait_until(self.stack_ready, self.timeouts.recovery, self.timeouts.poll):
            self.fail("the stack was not healthy after the run")
            return False
        answers: list[dict[str, Any]] = []
        warned: set[str] = set()

        def warn(message: str) -> None:
            if message not in warned:  # one line per drain, not one per poll
                warned.add(message)
                self.log(f"warning: {message}")

        def settled() -> bool:
            current = self.queries()
            if current is None:
                answers.clear()
                return False
            answers.append(current)
            seen = batches(current, DRAIN_QUERIES)
            self.log(f"drain poll: last batches {seen} of {', '.join(DRAIN_QUERIES)}")
            return drained(answers, DRAIN_QUERIES, warn)

        if not self.wait_until(settled, self.timeouts.drain, self.timeouts.drain_poll):
            self.fail(f"the pipeline did not drain in {self.timeouts.drain:g} s")
            return False
        self.log("drained")
        return True

    def teardown(self, keep: bool) -> None:
        if keep:
            self.log(
                f"keeping project {self.target.project}: "
                f"talk to it with {shlex.join(compose(self.target, *self.profiles))}"
                f" after writing {self.target.network_file} again as: "
                f"{network_override(self.target.project)!r} (the temporary copy is removed)"
            )
            return
        self.log("removing the project and its volumes")
        done = self.run(down_command(self.target, *self.profiles), self.timeouts.startup)
        if done.code != 0:
            self.log(f"compose down failed: {tail(done.stderr)}")
