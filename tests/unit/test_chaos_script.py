"""scripts/chaos.py without Docker: the plan, the commands, the waits and the report.

The script is not part of the package, so it is loaded by path like scripts/poc/s3_compat_check.py.
The run itself (``make chaos``) is checked by hand; here the effects are fakes: a runner that
answers each command from a script, a background producer and a clock that only moves on sleep.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "chaos.py"
RUN = "chaos-20261108T100000Z"


@pytest.fixture(scope="module")
def chaos() -> Iterator[ModuleType]:
    """Load the script as a module (dataclasses need it in ``sys.modules`` while it loads)."""
    spec = importlib.util.spec_from_file_location("chaos_script", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        del sys.modules[spec.name]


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
        "--faults", "/app/config/faults.yaml",
        "--manifest", "s3://lakehouse/manifests", "--reference", "s3://lakehouse/reference",
    ]  # fmt: skip


def test_the_producer_keeps_compose_s_faults_and_destinations(chaos: ModuleType) -> None:
    """The one-off run replaces compose's command: it must keep what compose passes."""
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    command = compose["services"]["producer"]["command"]
    ours = chaos.producer_command(plan_of(chaos))

    for option in ("--faults", "--manifest", "--reference"):
        theirs = command[command.index(option) + 1].replace(
            "${STREAMHOUSE_S3_LAKEHOUSE_BUCKET:-lakehouse}", "lakehouse"
        )
        assert ours[ours.index(option) + 1] == theirs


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
    assert chaos.reconcile_command(plan, 1762596000123) == [
        *BASE, "run", "--rm", "-T", "--no-deps", "-e", "HOME=/tmp", "streaming",
        "driver", "lakehouse", "reconcile", "--run-id", RUN,
        "--manifest", "s3://lakehouse/manifests", "--late-cutoff", "1762596000123",
        "--producer-id", "streamhouse-simulator", "--json",
    ]  # fmt: skip
    assert "--late-cutoff" not in chaos.reconcile_command(plan, None)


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


def test_a_query_is_quiet_without_rows_or_without_a_new_batch(chaos: ModuleType) -> None:
    names = ("bronze", "silver")
    busy = {"bronze": progress(10, 50), "silver": progress(7, 40)}
    idle = {"bronze": progress(10, 50), "silver": progress(8, 0)}

    assert not chaos.drained(None, busy, names)
    assert chaos.drained(busy, idle, names)  # bronze: same batch; silver: no rows
    assert not chaos.drained(idle, {**idle, "bronze": progress(11, 3)}, names)
    assert not chaos.drained(idle, {"bronze": None, "silver": progress(8, 0)}, names)
    assert not chaos.drained(
        idle, {"bronze": progress(None, None), "silver": progress(8, 0)}, names
    )


# -- the run, with fakes ---------------------------------------------------------------------


class FakeClock:
    """Starts on 2026-11-08 10:00 UTC and only moves when slept."""

    def __init__(self) -> None:
        self.t = 0.0
        self.start = datetime(2026, 11, 8, 10, 0, tzinfo=UTC)

    def monotonic(self) -> float:
        return self.t

    def now(self) -> datetime:
        return self.start + timedelta(seconds=self.t)

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        self.t += max(seconds, 0.001)


class FakeProducer:
    def __init__(self, code: int | None = 0) -> None:
        self.code = code

    def poll(self) -> int | None:
        return self.code

    def wait(self, timeout_s: float) -> int | None:
        return self.code

    def stdout(self) -> str:
        return '{"emitted": 10, "failed": 0}\n' if self.code is not None else ""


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
            "ok": True, "missing": [], "duplicated": [], "pending_late": 2,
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

    def spawn(argv: Sequence[str], log: Path) -> Any:
        spawned.append(list(argv))
        return FakeProducer()

    return {
        "clock": clock,
        "docker": docker,
        "plan": plan,
        "runner": runner,
        "spawn": spawn,
        "spawned": spawned,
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
    assert report.backfill == world["docker"].backfill
    assert report.reconciliation["pending_late"] == 2
    assert report.drained_at is not None
    assert report.producer["exit_code"] == 0
    assert report.producer["stats"] == {"emitted": 10, "failed": 0}
    assert report.memory_peaks_mib == {"spark-worker": 2048}
    reconcile = [c for c in world["docker"].calls if "reconcile" in c]
    assert reconcile == [chaos.reconcile_command(world["plan"], 1762596000123)]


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
    assert [e.service for e in report.events] == ["spark-worker"]
    assert report.events[0].recovery_s is None
    assert report.events[0].killed_at is not None
    assert any("spark-worker not healthy 60 s after the crash" in f for f in report.failures)
    assert report.reconciliation == {}
    assert not any("reconcile" in call for call in world["docker"].calls)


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


def test_the_drain_needs_two_quiet_answers_in_a_row(
    chaos: ModuleType, world: dict[str, Any]
) -> None:
    answers = iter(
        [
            {"bronze": progress(1, 5), "silver": progress(1, 5)},
            {"bronze": progress(1, 5), "silver": progress(2, 0)},  # quiet
            {"bronze": progress(2, 1), "silver": progress(2, 0)},  # busy again
            "not json",
            {"bronze": progress(2, 1), "silver": progress(3, 0)},  # no previous: busy
            {"bronze": progress(2, 1), "silver": progress(4, 0)},  # quiet
            {"bronze": progress(3, 0), "silver": progress(5, 0)},  # quiet: drained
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
    assert seen == 7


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
    run.reconcile(None)

    assert run.report.reconciliation == {"ok": False, "error": "lakehouse reconcile failed: boom"}


# -- the report and the command line ---------------------------------------------------------


def test_the_report_has_the_fixed_keys_and_ok_follows_the_reconciliation(
    chaos: ModuleType, tmp_path: Path
) -> None:
    report = chaos.Report(RUN, 42, 200, 6, "streamhouse-chaos")
    report.events.append(chaos.EventRecord("kafka", 270.0, 271.0, "a", "b", 12.5))
    path = tmp_path / "report.json"

    report.reconciliation = {"ok": True}
    chaos.write_report(report, path)
    written = json.loads(path.read_text(encoding="utf-8"))

    assert list(written) == list(chaos.REPORT_KEYS)
    assert {"run_id", "seed", "rate", "minutes", "started_at", "events", "drained_at"} <= set(
        written
    )
    assert list(written["events"][0]) == list(chaos.EVENT_KEYS)
    assert written["ok"] is True

    report.reconciliation = {"ok": False}
    assert chaos.Report.to_dict(report)["ok"] is False
    report.reconciliation = {"ok": True}
    report.events.append(chaos.EventRecord("streaming", 180.0))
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
    assert not (tmp_path / "r.compose.yaml").exists()


def test_main_runs_tears_down_and_writes_the_report(
    chaos: ModuleType, world: dict[str, Any], tmp_path: Path
) -> None:
    env = tmp_path / "env"
    env.write_text("", encoding="utf-8")
    report_path = tmp_path / "chaos-report.json"
    runner: Callable[..., Any] = world["runner"]

    def plan_runner(argv: Sequence[str], timeout_s: float) -> Any:
        # The plan of main() names the env and network files under tmp_path: map them back.
        argv = [str(a) for a in argv]
        argv = [".env" if a == str(env) else a for a in argv]
        argv = [
            "chaos-report.compose.yaml" if a == str(tmp_path / "chaos-report.compose.yaml") else a
            for a in argv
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
    network = yaml.safe_load((tmp_path / "chaos-report.compose.yaml").read_text(encoding="utf-8"))
    assert network == {"networks": {"default": {"name": "streamhouse-chaos"}}}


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
