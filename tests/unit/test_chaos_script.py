"""scripts/chaos.py without Docker: the plan, the commands, the waits and the report.

The script is not part of the package, so it is loaded by path like scripts/poc/s3_compat_check.py.
The run itself (``make chaos``) is checked by hand; here the effects are fakes: a runner that
answers each command from a script, a background producer and a clock that only moves on sleep.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

from tests.unit.script_modules import FakeClock, FakeProducer, script

ROOT = Path(__file__).resolve().parents[2]
RUN = "chaos-20261108T100000Z"


@pytest.fixture(scope="module")
def chaos() -> Iterator[ModuleType]:
    """Load the script as a module, with the ``_stack`` it imports."""
    with script("chaos") as module:
        yield module


def plan_of(chaos: ModuleType, seed: int = 42, **overrides: Any) -> Any:
    options: dict[str, Any] = {
        "run_id": RUN,
        "seed": seed,
        "rate": 200,
        "minutes": 6,
        "project": "streamhouse-chaos",
        "env_file": ".env",
        "network_file": "chaos-report.compose.yaml",
    }
    options.update(overrides)
    return chaos.make_plan(**options)


BASE = [
    "docker", "compose", "-p", "streamhouse-chaos",
    "-f", "compose.yaml", "-f", "chaos-report.compose.yaml",
    "--env-file", ".env", "--profile", "core", "--profile", "streaming",
]  # fmt: skip


# -- the plan --------------------------------------------------------------------------------


def test_the_same_seed_gives_the_same_plan(chaos: ModuleType) -> None:
    assert plan_of(chaos) == plan_of(chaos)
    assert chaos.plan_lines(plan_of(chaos)) == chaos.plan_lines(plan_of(chaos))


def test_another_seed_moves_the_instants_but_not_the_targets(chaos: ModuleType) -> None:
    first, second = plan_of(chaos, 42).events, plan_of(chaos, 7).events

    assert [e.at_s for e in first] != [e.at_s for e in second]
    assert [e.service for e in first] == [e.service for e in second]


@pytest.mark.parametrize("seed", range(20))
def test_each_kill_stays_near_its_quarter_and_in_order(chaos: ModuleType, seed: int) -> None:
    events = plan_of(chaos, seed).events

    assert [e.service for e in events] == ["spark-worker", "streaming", "kafka"]
    for event, fraction in zip(events, (0.25, 0.5, 0.75), strict=True):
        assert abs(event.at_s - fraction * 360) <= chaos.JITTER * 360 + 0.05
    assert events[0].at_s < events[1].at_s < events[2].at_s


def test_the_producer_runs_the_minutes_of_the_plan(chaos: ModuleType) -> None:
    assert plan_of(chaos, minutes=6).duration_s == 360
    assert plan_of(chaos, minutes=0.5).duration_s == 30


# -- the commands ----------------------------------------------------------------------------


def test_every_compose_command_targets_the_isolated_project(chaos: ModuleType) -> None:
    plan = plan_of(chaos)

    assert chaos.compose(plan) == BASE
    assert "compose.override.yaml" not in chaos.compose(plan)


def test_the_network_file_renames_the_network_after_the_project(chaos: ModuleType) -> None:
    assert yaml.safe_load(chaos.network_override("streamhouse-chaos")) == {
        "networks": {"default": {"name": "streamhouse-chaos"}}
    }


def test_the_infrastructure_starts_without_the_producer_and_the_driver(chaos: ModuleType) -> None:
    assert chaos.up_infra_command(plan_of(chaos)) == [
        *BASE, "up", "-d",
        "kafka", "objectstore", "postgres", "spark-master", "spark-worker",
        "topics-init", "objectstore-init",
    ]  # fmt: skip
    assert chaos.up_streaming_command(plan_of(chaos)) == [
        *BASE,
        "up",
        "-d",
        "--no-deps",
        "streaming",
    ]


def test_the_producer_is_a_one_off_container_with_the_run_options(chaos: ModuleType) -> None:
    assert chaos.producer_command(plan_of(chaos)) == [
        *BASE, "run", "--rm", "-T", "--no-deps", "producer", "produce",
        "--rate", "200", "--duration", "360", "--seed", "42", "--run-id", RUN,
        "--faults", "/app/config/faults-steady.yaml",
        "--manifest", "s3://lakehouse/manifests", "--reference", "s3://lakehouse/reference",
    ]  # fmt: skip


def test_the_producer_keeps_compose_s_destinations(chaos: ModuleType) -> None:
    """The one-off run replaces compose's command: it must keep what compose passes."""
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    command = compose["services"]["producer"]["command"]
    ours = chaos.producer_command(plan_of(chaos))

    for option in ("--manifest", "--reference"):
        theirs = (
            command[command.index(option) + 1]
            .replace("${STREAMHOUSE_S3_LAKEHOUSE_BUCKET:-lakehouse}", "lakehouse")
            .replace("${STREAMHOUSE_STREAMING_REFERENCE_PREFIX:-reference}", "reference")
        )
        assert ours[ours.index(option) + 1] == theirs


def test_the_producer_runs_without_bursts_by_default_and_faults_can_be_changed(
    chaos: ModuleType,
) -> None:
    """The burst schedule is aligned to the wall clock: its 270 s offline window could swallow
    the crashes, so the chaos produces under sustained load."""
    assert chaos.DEFAULT_FAULTS == "/app/config/faults-steady.yaml"
    assert (ROOT / "config" / "faults-steady.yaml").is_file()
    custom = chaos.producer_command(plan_of(chaos, faults="/app/config/faults.yaml"))
    assert custom[custom.index("--faults") + 1] == "/app/config/faults.yaml"
    assert "--faults /app/config/faults-steady.yaml" in "\n".join(chaos.plan_lines(plan_of(chaos)))
    args = chaos.parse_args(["--faults", "/app/config/faults.yaml"])
    assert args.faults == "/app/config/faults.yaml"
    assert chaos.parse_args([]).faults == chaos.DEFAULT_FAULTS


def test_the_crash_is_a_sigkill_from_the_host_pid_namespace(chaos: ModuleType) -> None:
    assert chaos.crash_command(4242) == [
        "docker", "run", "--rm", "--pid=host", "--entrypoint", "kill", chaos.KILLER_IMAGE,
        "-KILL", "4242",
    ]  # fmt: skip


def test_the_killer_image_is_one_the_stack_already_pulls(chaos: ModuleType) -> None:
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))

    assert compose["services"]["objectstore"]["image"] == chaos.KILLER_IMAGE


def test_the_inspection_reads_no_environment(chaos: ModuleType) -> None:
    argv = chaos.inspect_command("abc123")

    assert argv[:3] == ["docker", "inspect", "--format"]
    assert argv[-1] == "abc123"
    assert "Env" not in argv[3]
    assert "Config" not in argv[3]


def test_the_control_and_reconcile_commands(chaos: ModuleType) -> None:
    plan = plan_of(chaos)

    assert chaos.control_command(plan, "backfill", "--hours", "1") == [
        *BASE, "exec", "-T", "streaming", "streamhouse", "streaming", "control",
        "backfill", "--hours", "1",
    ]  # fmt: skip
    assert chaos.reconcile_command(plan) == [
        *BASE, "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp", "streaming",
        "driver", "lakehouse", "reconcile", "--run-id", RUN,
        "--manifest", "s3://lakehouse/manifests",
        "--producer-id", "streamhouse-simulator", "--json",
    ]  # fmt: skip


def test_the_reconciliation_is_strict_without_a_late_cutoff(chaos: ModuleType) -> None:
    """After the drain and the backfill every absent expected event must count as missing."""
    assert "--late-cutoff" not in chaos.reconcile_command(plan_of(chaos))
    assert "--late-cutoff" not in "\n".join(chaos.plan_lines(plan_of(chaos)))


def test_down_removes_the_volumes(chaos: ModuleType) -> None:
    assert chaos.down_command(plan_of(chaos)) == [*BASE, "down", "-v", "--remove-orphans"]


def test_the_printed_plan_lists_the_kills_and_the_commands(chaos: ModuleType) -> None:
    lines = chaos.plan_lines(plan_of(chaos))
    text = "\n".join(lines)

    for event in plan_of(chaos).events:
        assert f"{event.at_s:7.1f}  {event.service}" in text
    assert "run --rm -T --no-deps producer produce" in text
    assert "control backfill --hours 1" in text
    assert "lakehouse reconcile" in text
    assert "down -v --remove-orphans" in text


# -- parsing ---------------------------------------------------------------------------------


def ps_line(service: str, state: str = "running", health: str = "healthy", code: int = 0) -> str:
    return json.dumps({"Service": service, "State": state, "Health": health, "ExitCode": code})


def ps_all(**overrides: tuple[str, str, int]) -> str:
    lines = []
    for service in [
        "kafka", "objectstore", "postgres", "spark-master", "spark-worker", "streaming",
    ]:  # fmt: skip
        state, health, code = overrides.get(service.replace("-", "_"), ("running", "healthy", 0))
        lines.append(ps_line(service, state, health, code))
    lines.append(ps_line("topics-init", "exited", "", 0))
    lines.append(ps_line("objectstore-init", "exited", "", 0))
    return "\n".join(lines)


def test_ps_reads_json_lines_and_a_json_array(chaos: ModuleType) -> None:
    lines = ps_all()
    array = json.dumps([json.loads(line) for line in lines.splitlines()])

    assert chaos.parse_ps(lines) == chaos.parse_ps(array)
    assert chaos.parse_ps(lines)["kafka"] == chaos.ServiceState("running", "healthy", 0)
    assert chaos.parse_ps("") == {}
    assert chaos.parse_ps("[]") == {}


@pytest.mark.parametrize("text", ["not json", '{"Service": "kafka"', "[1, 2]", '{"State": "x"}'])
def test_ps_refuses_an_answer_that_is_not_its_json(chaos: ModuleType, text: str) -> None:
    with pytest.raises(ValueError):  # noqa: PT011 - any ValueError: the caller only needs that
        chaos.parse_ps(text)


def test_the_stack_is_ready_only_with_everything_healthy_and_the_jobs_done(
    chaos: ModuleType,
) -> None:
    services = chaos.SERVICES

    assert chaos.stack_ready(chaos.parse_ps(ps_all()), services)
    starting = ps_all(streaming=("running", "starting", 0))
    assert not chaos.stack_ready(chaos.parse_ps(starting), services)
    restarting = ps_all(kafka=("restarting", "", 137))
    assert not chaos.stack_ready(chaos.parse_ps(restarting), services)
    failed_job = ps_all().replace(
        ps_line("topics-init", "exited", "", 0), ps_line("topics-init", "exited", "", 1)
    )
    assert not chaos.stack_ready(chaos.parse_ps(failed_job), services)
    missing = "\n".join(line for line in ps_all().splitlines() if '"streaming"' not in line)
    assert not chaos.stack_ready(chaos.parse_ps(missing), services)
    assert chaos.stack_ready(chaos.parse_ps(missing), [s for s in services if s != "streaming"])


def test_inspect_and_memory_parsing(chaos: ModuleType) -> None:
    seen = chaos.parse_inspect("2 4242 running healthy\n")

    assert seen == chaos.Inspection(2, 4242, "running", "healthy")
    assert seen.healthy
    assert not chaos.parse_inspect("0 0 restarting none").healthy
    assert chaos.parse_memory_mib("512MiB / 3GiB") == 512
    assert chaos.parse_memory_mib("1.5GiB / 3.5GiB") == 1536
    assert chaos.parse_memory_mib("1000kB / 1GB") == pytest.approx(0.954, abs=1e-3)
    assert chaos.parse_memory_mib("--") is None
    assert chaos.parse_memory_mib("3 parsecs") is None


def test_service_of_a_container_name(chaos: ModuleType) -> None:
    project = "streamhouse-chaos"

    assert chaos.service_of("streamhouse-chaos-spark-worker-1", project) == "spark-worker"
    assert chaos.service_of("streamhouse-chaos-producer-run-3f2a9c1b", project) == "producer"
    assert chaos.service_of("streamhouse-kafka-1", project) is None


def test_find_key_digs_into_the_backfill_answer(chaos: ModuleType) -> None:
    answer = {"op": "backfill", "result": {"scanned": 3, "silver_watermark_ms": 17}}

    assert chaos.find_key(answer, "silver_watermark_ms") == 17
    assert chaos.find_key([{"a": 1}, {"b": {"silver_watermark_ms": 5}}], "silver_watermark_ms") == 5
    assert chaos.find_key({"result": {"scanned": 0}}, "silver_watermark_ms") is None


def progress(batch: int | None, rows: int | None) -> dict[str, Any]:
    return {"at": "x", "batch_id": batch, "input_rows": rows, "healthy": True}


def test_drained_needs_three_answers_with_the_same_batches(chaos: ModuleType) -> None:
    names = ("bronze", "silver")
    a = {"bronze": progress(10, 50), "silver": progress(7, 40)}
    b = {"bronze": progress(10, 50), "silver": progress(8, 0)}

    assert chaos.DRAIN_QUIET_POLLS == 3
    assert not chaos.drained([a, a], names)
    assert chaos.drained([a, a, a], names)  # rows of the last batch stay: not a signal
    assert not chaos.drained([a, a, b], names)  # silver ran a batch, even without rows
    assert chaos.drained([a, b, b, b], names)
    assert not chaos.drained([b, b, {"bronze": None, "silver": progress(8, 0)}], names)
    untracked = {"bronze": None, "silver": progress(8, 0)}
    assert not chaos.drained([untracked] * 3, names)
    # Restarted while nothing arrives: no batch since the driver started, and that is quiet.
    idle = {"bronze": progress(None, None), "silver": progress(None, None)}
    assert chaos.drained([idle, idle, idle], names)
    assert not chaos.drained([idle, idle, {**idle, "bronze": progress(0, 7)}], names)
    unhealthy = {**idle, "silver": {**progress(None, None), "healthy": False}}
    assert not chaos.drained([unhealthy] * 3, names)


def status(*, trigger: bool = False, data: bool = False) -> dict[str, Any]:
    return {"is_trigger_active": trigger, "is_data_available": data, "message": "x"}


def live(
    batch: int | None,
    *,
    trigger: bool = False,
    data: bool = False,
    lag: int | None = 0,
) -> dict[str, Any]:
    """The progress of a driver that reports ``status`` (and Bronze's lag)."""
    return {
        **progress(batch, 5),
        "max_offsets_behind_latest": lag,
        "status": status(trigger=trigger, data=data),
    }


NAMES = ("bronze", "silver")


def test_a_batch_in_flight_is_not_drained_however_long_its_batch_id_stays(
    chaos: ModuleType,
) -> None:
    busy = {"bronze": live(10), "silver": live(7, trigger=True, data=True)}
    warnings: list[str] = []

    for polls in range(3, 12):
        assert not chaos.drained([busy] * polls, NAMES, warnings.append)
    idle = {"bronze": live(10), "silver": live(7)}
    assert not chaos.drained([busy, busy, idle, idle], NAMES, warnings.append)
    assert chaos.drained([busy, idle, idle, idle], NAMES, warnings.append)
    data_waiting = {**idle, "silver": live(7, data=True)}  # the next trigger will take it
    assert not chaos.drained([data_waiting] * 3, NAMES, warnings.append)
    unreadable = {**idle, "silver": {**live(7), "status": None}}
    assert not chaos.drained([unreadable] * 3, NAMES, warnings.append)
    assert warnings == []


def test_an_idle_bronze_with_kafka_lag_left_is_not_drained(chaos: ModuleType) -> None:
    lagging = {"bronze": live(10, lag=250), "silver": live(7)}
    warnings: list[str] = []

    assert not chaos.drained([lagging] * 5, NAMES, warnings.append)
    caught_up = {"bronze": live(10, lag=0), "silver": live(7)}
    assert not chaos.drained([lagging, caught_up, caught_up], NAMES, warnings.append)
    assert warnings == []


def test_idle_queries_with_no_lag_and_the_same_batches_three_times_are_drained(
    chaos: ModuleType,
) -> None:
    quiet = {"bronze": live(10), "silver": live(7)}
    warnings: list[str] = []

    assert not chaos.drained([quiet, quiet], NAMES, warnings.append)
    assert chaos.drained([quiet] * 3, NAMES, warnings.append)
    moved = {"bronze": live(10), "silver": live(8)}  # a batch ended between two polls
    assert not chaos.drained([quiet, quiet, moved], NAMES, warnings.append)
    assert warnings == []


def test_an_answer_without_status_falls_back_to_the_batch_ids_and_warns(
    chaos: ModuleType,
) -> None:
    old = {"bronze": progress(10, 5), "silver": progress(7, 5)}  # a driver before ``status``
    warnings: list[str] = []

    assert chaos.drained([old] * 3, NAMES, warnings.append)
    assert any("status" in warning for warning in warnings)
    assert not chaos.drained([old, old, {**old, "silver": progress(8, 0)}], NAMES)


def test_a_bronze_lag_that_is_null_drains_without_the_offsets_and_warns(
    chaos: ModuleType,
) -> None:
    unknown = {"bronze": live(None, lag=None), "silver": live(None)}  # no batch since the start
    warnings: list[str] = []

    assert chaos.drained([unknown] * 3, NAMES, warnings.append)
    assert len(warnings) == 1
    assert "offsets" in warnings[0]


# -- the run, with fakes ---------------------------------------------------------------------


class FakeDocker:
    """Answers the commands of a run; ``crashed`` services come back after ``recovery_s``."""

    def __init__(self, chaos: ModuleType, clock: FakeClock, recovery_s: float = 30) -> None:
        self.chaos = chaos
        self.clock = clock
        self.recovery_s = recovery_s
        self.calls: list[list[str]] = []
        self.restarts: dict[str, int] = {}
        self.down_since: dict[str, float] = {}
        self.ids = {f"id-{name}": name for name in chaos.SERVICES}
        self.batch = 0
        self.queries_answers = 0
        self.backfill: dict[str, Any] = {
            "op": "backfill",
            "result": {"scanned": 5, "silver_watermark_ms": 1762596000123},
        }
        self.reconciliation: dict[str, Any] = {
            "ok": True, "missing": [], "duplicated": [], "pending_late": 0,
        }  # fmt: skip
        self.never_back: set[str] = set()

    def healthy(self, service: str) -> bool:
        since = self.down_since.get(service)
        if since is None:
            return True
        if service in self.never_back:
            return False
        return self.clock.t - since >= self.recovery_s

    def __call__(self, argv: Sequence[str], timeout_s: float) -> Any:
        argv = list(argv)
        self.calls.append(argv)
        ok = self.chaos.Completed
        if argv[:2] == ["docker", "stats"]:
            name = "streamhouse-chaos-spark-worker-1"
            return ok(0, json.dumps({"Name": name, "MemUsage": "2GiB / 3.5GiB"}) + "\n", "")
        if argv[:2] == ["docker", "inspect"]:
            service = self.ids[argv[-1]]
            health = "healthy" if self.healthy(service) else "starting"
            pid = 4000 + self.chaos.SERVICES.index(service)
            return ok(0, f"{self.restarts.get(service, 0)} {pid} running {health}", "")
        if argv[:3] == ["docker", "run", "--rm"]:
            return ok(0, "", "")
        tail = argv[len(BASE) :]
        if tail == ["ps", "-q"]:  # the project's running containers, for docker stats
            return ok(0, "id-spark-worker\n", "")
        if tail[:2] == ["ps", "--all"] and tail[2] == "-q":
            return ok(0, f"id-{tail[3]}\n", "")
        if tail[:2] == ["ps", "--all"]:
            overrides = {
                s.replace("-", "_"): ("running", "starting", 0)
                for s in self.chaos.SERVICES
                if not self.healthy(s)
            }
            return ok(0, ps_all(**overrides), "")
        if tail[:2] == ["exec", "-T"] and tail[-1] == "queries":
            self.queries_answers += 1
            rows = 0 if self.queries_answers > 1 else 10
            body = {"queries": {"bronze": progress(3, rows), "silver": progress(3, rows)}}
            return ok(0, json.dumps(body), "")
        if tail[:2] == ["exec", "-T"] and "backfill" in tail:
            return ok(0, json.dumps(self.backfill), "")
        if "reconcile" in tail:
            code = 0 if self.reconciliation.get("ok") else 1
            return ok(code, json.dumps(self.reconciliation), "")
        return ok(0, "", "")

    def crash(self, service: str) -> None:
        self.down_since[service] = self.clock.t
        self.restarts[service] = self.restarts.get(service, 0) + 1


@pytest.fixture
def world(chaos: ModuleType, tmp_path: Path) -> dict[str, Any]:
    clock = FakeClock()
    docker = FakeDocker(chaos, clock)
    plan = plan_of(chaos)
    original = docker.__call__

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        argv = list(argv)
        if argv[:4] == ["docker", "run", "--rm", "--pid=host"]:
            docker.crash(chaos.SERVICES[int(argv[-1]) - 4000])
        return original(argv, timeout_s)

    spawned: list[list[str]] = []

    producer = FakeProducer()

    def spawn(argv: Sequence[str], log: Path) -> Any:
        spawned.append(list(argv))
        return producer

    return {
        "clock": clock,
        "docker": docker,
        "plan": plan,
        "runner": runner,
        "spawn": spawn,
        "spawned": spawned,
        "producer": producer,
        "messages": [],
        "producer_log": tmp_path / "producer.log",
    }


def make_chaos(chaos: ModuleType, world: dict[str, Any], **timeouts: float) -> Any:
    return chaos.Chaos(
        world["plan"],
        world["runner"],
        world["spawn"],
        world["clock"],
        producer_log=world["producer_log"],
        timeouts=chaos.Timeouts(**timeouts),
        log=world["messages"].append,
    )


def test_a_full_run_records_each_recovery_and_reconciles(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    run = make_chaos(chaos, world)

    report = run.execute()

    assert report.ok, report.failures
    assert world["spawned"] == [chaos.producer_command(world["plan"])]
    assert [e.service for e in report.events] == ["spark-worker", "streaming", "kafka"]
    for event, planned in zip(report.events, world["plan"].events, strict=True):
        assert event.planned_s == planned.at_s
        assert event.killed_s >= planned.at_s
        assert 30 <= event.recovery_s <= 30 + run.timeouts.poll
        assert event.status == "recovered"
        assert not event.late_event
        for load in (event.load_before, event.load_after):
            assert set(load) == {"produced", "delivered", "bronze_input_rows", "silver_input_rows"}
            assert load["delivered"] == 3
    assert report.events[0].load_before["bronze_input_rows"] == 10  # the first /queries answer
    assert report.backfill == world["docker"].backfill  # its watermark: information only
    assert report.drained_at is not None
    assert report.producer["exit_code"] == 0
    assert report.producer["stats"] == {"produced": 10, "delivered": 10, "failed": 0}
    assert report.memory_peaks_mib == {"spark-worker": 2048}
    reconcile = [c for c in world["docker"].calls if "reconcile" in c]
    assert reconcile == [chaos.reconcile_command(world["plan"])]


def test_pending_late_events_fail_the_strict_run(chaos: ModuleType, world: dict[str, Any]) -> None:
    """The reconciler alone calls this ok with a warning; the chaos run does not."""
    world["docker"].reconciliation = {
        "ok": True,
        "missing": [],
        "duplicated": [],
        "pending_late": 2,
    }

    report = make_chaos(chaos, world).execute()

    assert report.failures == []
    assert report.reconciliation["ok"] is True
    assert not report.ok


@pytest.mark.parametrize(
    ("code", "totals", "failure"),
    [
        (1, {"produced": 10, "delivered": 9, "failed": 1}, "the producer exited with code 1"),
        (0, {"produced": 10, "delivered": 9, "failed": 1}, "the producer failed to deliver 1"),
        (0, None, "the producer printed no totals"),
        (None, None, "the producer did not end"),
    ],
)
def test_a_producer_that_did_not_deliver_everything_fails_the_run(
    chaos: ModuleType,
    world: dict[str, Any],
    code: int | None,
    totals: dict[str, Any] | None,
    failure: str,
) -> None:
    world["producer"].code = code
    world["producer"].totals = totals

    report = make_chaos(chaos, world).execute()

    assert not report.ok
    assert failure in report.failures
    assert report.reconciliation == {}


def test_a_crash_or_recovery_after_the_producer_s_end_is_flagged(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    world["plan"] = plan_of(chaos, minutes=4.6)  # kafka planned near 207 s, healthy past 276 s
    world["docker"].recovery_s = 90

    report = make_chaos(chaos, world).execute()

    assert report.ok, report.failures
    flags = {event.service: event.late_event for event in report.events}
    assert flags == {"spark-worker": False, "streaming": False, "kafka": True}
    assert any(m.startswith("late event: kafka") for m in world["messages"])


def test_a_ps_answer_that_is_not_json_is_not_ready_and_is_logged_once(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    original = world["docker"].__call__

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        if list(argv)[-2:] == ["--format", "json"]:
            return chaos.Completed(0, "Error: garbled\n", "")
        return original(argv, timeout_s)

    world["runner"] = runner
    run = make_chaos(chaos, world, startup=30)

    report = run.execute()

    assert report.failures == ["the stack did not become healthy"]
    assert sum("compose ps did not answer JSON" in m for m in world["messages"]) == 1


def test_a_reconciliation_that_is_not_ok_fails_the_run(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    world["docker"].reconciliation = {"ok": False, "missing": ["e1"], "duplicated": []}

    report = make_chaos(chaos, world).execute()

    assert not report.ok
    assert report.reconciliation["missing"] == ["e1"]


def test_a_service_that_never_recovers_fails_the_run_and_stops_the_chaos(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    world["docker"].never_back.add("spark-worker")

    report = make_chaos(chaos, world, recovery=60).execute()

    assert not report.ok
    assert [(e.service, e.status) for e in report.events] == [
        ("spark-worker", "failed"),
        ("streaming", "not_executed"),
        ("kafka", "not_executed"),
    ]
    assert report.to_dict()["events"][1]["status"] == "not_executed"
    assert report.events[1].killed_at is None
    assert report.events[0].recovery_s is None
    assert report.events[0].killed_at is not None
    assert any("spark-worker not healthy 60 s after the crash" in f for f in report.failures)
    assert report.reconciliation == {}
    assert not any("reconcile" in call for call in world["docker"].calls)


class TimedProducer:
    """A producer that runs until the fake clock reaches ``end_t``."""

    totals: dict[str, Any] | None = {"produced": 10, "delivered": 10, "failed": 0}  # noqa: RUF012

    def __init__(self, clock: FakeClock, end_t: float) -> None:
        self.clock = clock
        self.end_t = end_t
        self.waits: list[float] = []

    def poll(self) -> int | None:
        return 0 if self.clock.t >= self.end_t else None

    def wait(self, timeout_s: float) -> int | None:
        self.waits.append(timeout_s)
        return self.poll()

    def output(self) -> str:
        return f"{json.dumps(self.totals)}\n" if self.poll() is not None else ""


def test_the_memory_is_still_sampled_while_the_producer_runs_after_the_last_crash(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    clock = world["clock"]
    producer = TimedProducer(clock, world["plan"].duration_s)
    world["spawn"] = lambda argv, log: producer
    sampled: list[float] = []
    runner = world["runner"]

    def timed(argv: Sequence[str], timeout_s: float) -> Any:
        if list(argv)[:2] == ["docker", "stats"]:
            sampled.append(clock.t)
        return runner(argv, timeout_s)

    world["runner"] = timed

    report = make_chaos(chaos, world).execute()

    assert report.ok, report.failures
    last_healthy = max(e.recovery_s + e.killed_s for e in report.events)
    tail_samples = [t for t in sampled if last_healthy < t <= producer.end_t]
    every = chaos.Timeouts().memory_every
    assert len(tail_samples) >= int((producer.end_t - last_healthy) // every) - 1 >= 2
    assert producer.end_t - max(tail_samples) <= every + chaos.Timeouts().poll
    assert report.producer["exit_code"] == 0


def test_a_producer_that_never_ends_is_stopped_after_its_grace(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    clock = world["clock"]
    producer = TimedProducer(clock, float("inf"))
    world["spawn"] = lambda argv, log: producer

    report = make_chaos(chaos, world, producer_grace=60).execute()

    assert "the producer did not end" in report.failures
    assert clock.t >= world["plan"].duration_s + 60
    assert producer.waits == [0]  # no second wait: the poll loop already spent the grace


def _changes_after_the_load(
    world: dict[str, Any], change: Callable[[Any, str], str]
) -> Callable[[Sequence[str], float], Any]:
    """A runner whose ``docker inspect`` answers go through ``change`` after the first load."""
    runner = world["runner"]
    loaded = {"done": False}

    def wrapped(argv: Sequence[str], timeout_s: float) -> Any:
        argv = list(argv)
        answer = runner(argv, timeout_s)
        if argv[-1] == "queries":
            loaded["done"] = True
        if loaded["done"] and argv[:2] == ["docker", "inspect"]:
            return type(answer)(answer.code, change(answer, argv[-1]), answer.stderr)
        return answer

    return wrapped


@pytest.mark.parametrize(
    ("change", "what"),
    [
        (lambda answer, _id: answer.stdout.replace("4004", "9999"), "pid 4004 -> 9999"),
        (lambda answer, _id: "1" + answer.stdout[1:], "restarts 0 -> 1"),
        (lambda answer, _id: "garbage", "cannot inspect it again"),
    ],
    ids=["pid", "restart", "unreadable"],
)
def test_the_pid_is_inspected_again_right_before_the_kill(
    chaos: ModuleType, world: dict[str, Any], change: Callable[[Any, str], str], what: str
) -> None:
    """Between the first inspection and the SIGKILL the run loads ``/queries``: the container may
    have restarted, and its old PID may belong to another process by then."""
    world["runner"] = _changes_after_the_load(world, change)

    report = make_chaos(chaos, world).execute()

    assert not report.ok
    assert report.events[0].service == "spark-worker"
    assert report.events[0].status == "failed"
    assert report.events[0].killed_at is None
    assert any(
        f"spark-worker changed before the crash ({what}): not killed" in f for f in report.failures
    ), report.failures
    assert not any(c[:4] == ["docker", "run", "--rm", "--pid=host"] for c in world["docker"].calls)


def test_a_pipeline_that_never_drains_fails_after_its_timeout(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    docker = world["docker"]
    original = docker.__call__

    def busy(argv: Sequence[str], timeout_s: float) -> Any:
        if list(argv)[-1] == "queries":
            docker.batch += 1
            body = {"queries": {"bronze": progress(docker.batch, 9), "silver": progress(1, 0)}}
            return chaos.Completed(0, json.dumps(body), "")
        return original(argv, timeout_s)

    world["runner"] = busy
    run = make_chaos(chaos, world, drain=120)
    start = world["clock"].t

    assert not run.drain()
    assert world["clock"].t - start >= 120
    assert run.report.failures == ["the pipeline did not drain in 120 s"]


def test_the_drain_needs_three_quiet_answers_in_a_row(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    answers = iter(
        [
            {"bronze": progress(1, 5), "silver": progress(1, 5)},
            {"bronze": progress(1, 5), "silver": progress(1, 5)},  # same once
            {"bronze": progress(2, 1), "silver": progress(1, 5)},  # bronze ran a batch
            {"bronze": progress(2, 1), "silver": progress(1, 5)},
            "not json",  # starts the count again
            {"bronze": progress(2, 1), "silver": progress(1, 5)},
            {"bronze": progress(2, 1), "silver": progress(1, 5)},
            {"bronze": progress(2, 1), "silver": progress(1, 5)},  # third in a row: drained
        ]
    )
    original = world["docker"].__call__
    seen = 0

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        nonlocal seen
        if list(argv)[-1] == "queries":
            seen += 1
            answer = next(answers)
            text = answer if isinstance(answer, str) else json.dumps({"queries": answer})
            return chaos.Completed(0, text, "")
        return original(argv, timeout_s)

    world["runner"] = runner
    run = make_chaos(chaos, world)

    assert run.drain()
    assert seen == 8
    # A driver before ``status``: one warning for the whole drain, not one per poll.
    fallback = [m for m in world["messages"] if "status" in m and "warning" in m]
    assert len(fallback) == 1


def test_the_healthy_wait_times_out_on_a_stack_that_never_starts(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    docker = world["docker"]
    docker.down_since["kafka"] = 0.0
    docker.never_back.add("kafka")
    run = make_chaos(chaos, world, startup=90)

    report = run.execute()

    assert not report.ok
    assert report.failures == ["the stack did not become healthy"]
    assert world["spawned"] == []
    assert world["clock"].t >= 90


def test_a_failed_compose_up_and_a_failed_backfill_are_failures(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    original = world["docker"].__call__

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        if "up" in argv and "--no-deps" not in argv:
            return chaos.Completed(1, "", "no such image\n")
        return original(argv, timeout_s)

    world["runner"] = runner
    report = make_chaos(chaos, world).execute()
    assert report.failures == ["compose up failed: no such image"]

    def no_backfill(argv: Sequence[str], timeout_s: float) -> Any:
        if "backfill" in argv:
            return chaos.Completed(1, "", "409 busy\n")
        return original(argv, timeout_s)

    world["runner"] = no_backfill
    run = make_chaos(chaos, world)
    assert run.backfill() is None
    assert run.report.failures == ["backfill failed: 409 busy"]


def test_a_reconciler_without_json_is_not_ok(chaos: ModuleType, world: dict[str, Any]) -> None:
    original = world["docker"].__call__

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        if "reconcile" in argv:
            return chaos.Completed(1, "", "lakehouse reconcile failed: boom\n")
        return original(argv, timeout_s)

    world["runner"] = runner
    run = make_chaos(chaos, world)
    run.reconcile()

    assert run.report.reconciliation == {"ok": False, "error": "lakehouse reconcile failed: boom"}


# -- the report and the command line ---------------------------------------------------------


def test_the_report_has_the_fixed_keys_and_ok_follows_the_reconciliation(
    chaos: ModuleType, tmp_path: Path
) -> None:
    report = chaos.Report(RUN, 42, 200, 6, "streamhouse-chaos")
    report.events.append(
        chaos.EventRecord(
            "kafka", 270.0, "recovered", killed_s=271.0, killed_at="a", healthy_at="b",
            recovery_s=12.5,
        )
    )  # fmt: skip
    path = tmp_path / "report.json"

    report.reconciliation = {"ok": True, "pending_late": 0}
    chaos.write_report(report, path)
    written = json.loads(path.read_text(encoding="utf-8"))

    assert list(written) == list(chaos.REPORT_KEYS)
    assert {"run_id", "seed", "rate", "minutes", "started_at", "events", "drained_at"} <= set(
        written
    )
    assert list(written["events"][0]) == list(chaos.EVENT_KEYS)
    assert written["ok"] is True

    report.reconciliation = {"ok": False, "pending_late": 0}
    assert chaos.Report.to_dict(report)["ok"] is False
    report.reconciliation = {"ok": True, "pending_late": 1}
    assert report.to_dict()["ok"] is False
    report.reconciliation = {"ok": True}  # no pending_late at all: not strict evidence
    assert report.to_dict()["ok"] is False
    report.reconciliation = {"ok": True, "pending_late": 0}
    report.events.append(chaos.EventRecord("streaming", 180.0, "not_executed"))
    assert report.to_dict()["ok"] is False


def test_plan_prints_the_script_and_touches_nothing(
    chaos: ModuleType, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    calls: list[Any] = []

    def runner(argv: Sequence[str], timeout_s: float) -> Any:
        calls.append(argv)
        raise AssertionError("no command in --plan")

    code = chaos.main(
        ["--plan", "--run-id", RUN, "--report", str(tmp_path / "r.json")],
        runner=runner,
        spawn=lambda argv, log: pytest.fail("no producer in --plan"),
        clock=FakeClock(),
    )

    assert code == 0
    assert calls == []
    out = capsys.readouterr().out
    assert f"run_id={RUN} seed=42 rate=200 minutes=6" in out
    assert "<tmpdir>/network.compose.yaml" in out
    assert list(tmp_path.iterdir()) == []


def test_main_runs_tears_down_and_writes_the_report(
    chaos: ModuleType, world: dict[str, Any], tmp_path: Path
) -> None:
    env = tmp_path / "env"
    env.write_text("", encoding="utf-8")
    report_path = tmp_path / "chaos-report.json"
    runner: Callable[..., Any] = world["runner"]
    networks: dict[str, Any] = {}

    def plan_runner(argv: Sequence[str], timeout_s: float) -> Any:
        # main() names its own env and network files: read the latter, then map both back.
        argv = [str(a) for a in argv]
        for a in argv:
            if a.endswith("network.compose.yaml") and Path(a).exists():
                networks[a] = yaml.safe_load(Path(a).read_text(encoding="utf-8"))
        argv = [".env" if a == str(env) else a for a in argv]
        argv = [
            "chaos-report.compose.yaml" if a.endswith("network.compose.yaml") else a for a in argv
        ]
        return runner(argv, timeout_s)

    code = chaos.main(
        ["--run-id", RUN, "--env-file", str(env), "--report", str(report_path)],
        runner=plan_runner,
        spawn=world["spawn"],
        clock=world["clock"],
    )

    assert code == 0
    written = json.loads(report_path.read_text(encoding="utf-8"))
    assert written["ok"] is True
    assert written["finished_at"] is not None
    assert world["docker"].calls[-1][-3:] == ["down", "-v", "--remove-orphans"]
    [(path, network)] = networks.items()
    assert network == {"networks": {"default": {"name": "streamhouse-chaos"}}}
    assert not Path(path).parent.is_relative_to(tmp_path)
    assert not Path(path).exists()  # the temporary directory is gone
    assert not (tmp_path / "chaos-report.compose.yaml").exists()


def test_main_returns_1_when_not_ok_and_keep_skips_the_teardown(
    chaos: ModuleType, world: dict[str, Any], tmp_path: Path
) -> None:
    env = tmp_path / "env"
    env.write_text("", encoding="utf-8")
    world["docker"].reconciliation = {"ok": False, "missing": ["x"]}
    runner: Callable[..., Any] = world["runner"]

    def plan_runner(argv: Sequence[str], timeout_s: float) -> Any:
        argv = [str(a) for a in argv]
        argv = [".env" if a == str(env) else a for a in argv]
        argv = ["chaos-report.compose.yaml" if a.endswith(".compose.yaml") else a for a in argv]
        return runner(argv, timeout_s)

    code = chaos.main(
        ["--run-id", RUN, "--env-file", str(env), "--report", str(tmp_path / "r.json"), "--keep"],
        runner=plan_runner,
        spawn=world["spawn"],
        clock=world["clock"],
    )

    assert code == 1
    assert not any("down" in call for call in world["docker"].calls)


def test_usage_errors(
    chaos: ModuleType, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as error:
        chaos.main(["--minutes", "0"])
    assert error.value.code == 2
    with pytest.raises(SystemExit) as error:
        chaos.main(["--project", "streamhouse"])
    assert error.value.code == 2
    assert chaos.main(["--env-file", str(tmp_path / "missing")], clock=FakeClock()) == 2
    assert "no env file" in capsys.readouterr().err


# -- the real background process (M4) ---------------------------------------------------------


def test_the_producer_process_writes_everything_to_its_log(
    chaos: ModuleType, tmp_path: Path
) -> None:
    """More than a pipe buffer on both streams: nothing blocks, and the totals are found."""
    log = tmp_path / "producer.log"
    code = (
        "import sys\n"
        "for i in range(3000): print('x' * 60, file=sys.stderr)\n"
        "for i in range(3000): print('y' * 60)\n"
        'print(\'{"produced": 3, "delivered": 3, "failed": 0}\')\n'
    )
    process = chaos.popen_spawner([sys.executable, "-c", code], log)

    assert process.wait(60) == 0
    output = process.output()
    assert len(output) > 2 * 64 * 1024
    assert chaos.producer_summary(output) == {"produced": 3, "delivered": 3, "failed": 0}


def test_a_producer_process_past_its_time_is_stopped(chaos: ModuleType, tmp_path: Path) -> None:
    log = tmp_path / "producer.log"
    process = chaos.popen_spawner([sys.executable, "-c", "import time; time.sleep(60)"], log)

    assert process.wait(0.5) is None
    assert process.poll() is not None
    assert process._log.closed


def test_producer_summary_takes_the_last_totals(chaos: ModuleType) -> None:
    lines = '{"produced": 1}\nlog line\n{"produced": 2, "failed": 0}\n{"event": "x"}\n[1]\n'

    assert chaos.producer_summary(lines) == {"produced": 2, "failed": 0}
    assert chaos.producer_summary("nothing\n") is None
    progress_only = '{"produced": 5, "delivered": 5, "failed": 0, "event": "producer_progress"}\n'
    assert chaos.producer_summary(progress_only) is None  # a killed producer printed no totals


def test_producer_progress_takes_the_last_progress_line(chaos: ModuleType) -> None:
    lines = (
        '{"produced": 5, "delivered": 4, "event": "producer_progress"}\n'
        "librdkafka noise\n"
        '{"produced": 9, "delivered": 8, "event": "producer_progress"}\n'
        '{"produced": 9, "delivered": 9, "failed": 0}\n'
    )

    assert chaos.producer_progress(lines) == {"produced": 9, "delivered": 8}
    assert chaos.producer_progress("") is None


def test_the_store_scenario_plans_one_outage(chaos: ModuleType) -> None:
    plan = plan_of(chaos, seed=42, minutes=8, scenario="store", outage_s=60)

    assert len(plan.events) == 1
    (event,) = plan.events
    assert isinstance(event, chaos.OutageEvent)
    assert event.service == "objectstore"
    assert event.down_s == 60
    duration_s = 8 * 60
    assert abs(event.at_s - 0.40 * duration_s) <= chaos.JITTER * duration_s + 0.05

    script_text = "\n".join(chaos.plan_lines(plan))
    assert "stop objectstore" in script_text
    assert "start objectstore" in script_text


def test_the_default_scenario_is_unchanged(chaos: ModuleType) -> None:
    default_plan = plan_of(chaos, seed=42, minutes=6)
    explicit_plan = plan_of(chaos, seed=42, minutes=6, scenario="default")

    assert default_plan == explicit_plan
    assert [e.service for e in default_plan.events] == ["spark-worker", "streaming", "kafka"]


def test_the_store_report_needs_a_live_producer_and_a_clean_reconciliation(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    store_plan = plan_of(chaos, seed=42, minutes=8, scenario="store", outage_s=60)
    world["plan"] = store_plan
    docker = world["docker"]
    original = docker.__call__

    def store_runner(argv: Sequence[str], timeout_s: float) -> Any:
        argv = list(argv)
        if argv[-2:] == ["stop", "objectstore"]:
            docker.down_since["objectstore"] = world["clock"].t
            docker.never_back.add("objectstore")
            return chaos.Completed(0, "", "")
        if argv[-2:] == ["start", "objectstore"]:
            docker.never_back.discard("objectstore")
            docker.down_since["objectstore"] = world["clock"].t - docker.recovery_s
            docker.restarts["streaming"] = 1  # one driver restart is tolerated
            return chaos.Completed(0, "", "")
        return original(argv, timeout_s)

    world["runner"] = store_runner
    ok_report = make_chaos(chaos, world).execute()
    assert ok_report.ok, ok_report.failures
    assert ok_report.events[0].service == "objectstore"
    assert ok_report.events[0].down_s == 60
    assert ok_report.events[0].driver_restarts == 1

    # Producer exiting non-zero makes the store report fail.
    bad_prod = chaos.Report(RUN, 42, 200, 8, "streamhouse-chaos-store", scenario="store")
    bad_prod.events.append(
        chaos.EventRecord(
            "objectstore",
            190.0,
            "recovered",
            killed_s=190.0,
            killed_at="a",
            healthy_at="b",
            recovery_s=5.0,
            down_s=60.0,
            driver_restarts=0,
        )
    )
    bad_prod.producer = {"exit_code": 1, "stats": {"produced": 10, "delivered": 10, "failed": 0}}
    bad_prod.reconciliation = {"ok": True, "pending_late": 0}
    assert bad_prod.ok is False

    # Dirty reconciliation makes the store report fail.
    bad_rec = chaos.Report(RUN, 42, 200, 8, "streamhouse-chaos-store", scenario="store")
    bad_rec.events = list(bad_prod.events)
    bad_rec.producer = {"exit_code": 0, "stats": {"produced": 10, "delivered": 10, "failed": 0}}
    bad_rec.reconciliation = {"ok": False, "pending_late": 0}
    assert bad_rec.ok is False
