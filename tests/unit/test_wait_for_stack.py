"""Behaviour of scripts/wait-for-stack.sh against a fake ``docker``: no Docker, no real waiting.

The fake answers ``docker compose ps`` with a script of polls, one list of lines per call (the
last one repeats), and ``docker inspect`` with the restart policy of each container.
"""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "wait-for-stack.sh"

FAKE_DOCKER = """\
import json
import os
import sys
from pathlib import Path

state_file = Path(os.environ["FAKE_STATE"])
state = json.loads(state_file.read_text())
args = sys.argv[1:]

if args[:2] == ["compose", "ps"]:
    polls = state["polls"]
    for line in polls[min(state["ps_calls"], len(polls) - 1)]:
        print(line)
    state["ps_calls"] += 1
elif args[:1] == ["inspect"]:
    print(state["restart"].get(args[-1], "unless-stopped"))
elif args[:2] == ["compose", "logs"]:
    state["logs"].append(args[-1])
    print(f"fake logs of {args[-1]}", file=sys.stderr)
state_file.write_text(json.dumps(state))
"""

FAKE_SLEEP = """\
#!/bin/sh
exec /bin/sleep 0.2
"""

# Lines as the script asks `docker compose ps` for them: service, state, health, exit code, name.
KAFKA = "kafka running healthy 0 streamhouse-kafka-1"
INIT_RUNNING = "objectstore-init running - 0 streamhouse-objectstore-init-1"
INIT_DONE = "objectstore-init exited - 0 streamhouse-objectstore-init-1"
INIT_FAILED = "objectstore-init exited - 1 streamhouse-objectstore-init-1"
ONE_SHOT = {"streamhouse-objectstore-init-1": "no"}


def wait_for_stack(
    tmp_path: Path,
    polls: list[list[str]],
    *,
    restart: dict[str, str] | None = None,
    timeout_s: int = 60,
) -> tuple[subprocess.CompletedProcess[str], dict[str, object]]:
    """Run the script with the fakes first on PATH; return its result and the fake's final state."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(f"#!{sys.executable}\n{FAKE_DOCKER}")
    sleep = bin_dir / "sleep"
    sleep.write_text(FAKE_SLEEP)
    for fake in (docker, sleep):
        fake.chmod(0o755)
    state = tmp_path / "state.json"
    state.write_text(
        json.dumps({"polls": polls, "restart": restart or {}, "ps_calls": 0, "logs": []})
    )

    result = subprocess.run(
        ["bash", str(SCRIPT)],
        env={
            "PATH": f"{bin_dir}:/usr/bin:/bin",
            "FAKE_STATE": str(state),
            "WAIT_TIMEOUT": str(timeout_s),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    return result, json.loads(state.read_text())


def test_is_ready_when_services_are_healthy_and_jobs_have_finished(tmp_path: Path) -> None:
    result, state = wait_for_stack(tmp_path, [[KAFKA, INIT_DONE]], restart=ONE_SHOT)

    assert result.returncode == 0, result.stderr
    assert "Stack listo" in result.stdout
    assert state["ps_calls"] == 1


def test_waits_for_a_one_shot_job_that_is_still_running(tmp_path: Path) -> None:
    # A job that is still running has no healthcheck, but the stack is not ready until it exits.
    result, state = wait_for_stack(
        tmp_path,
        [[KAFKA, INIT_RUNNING], [KAFKA, INIT_RUNNING], [KAFKA, INIT_DONE]],
        restart=ONE_SHOT,
    )

    assert result.returncode == 0, result.stderr
    assert state["ps_calls"] == 3


def test_times_out_naming_the_job_that_never_ends(tmp_path: Path) -> None:
    result, _ = wait_for_stack(tmp_path, [[KAFKA, INIT_RUNNING]], restart=ONE_SHOT, timeout_s=1)

    assert result.returncode == 1
    assert "Tiempo agotado" in result.stderr
    assert "objectstore-init" in result.stderr


def test_a_long_running_service_without_a_healthcheck_is_ready_once_running(
    tmp_path: Path,
) -> None:
    ui = "kafka-ui running - 0 streamhouse-kafka-ui-1"

    result, state = wait_for_stack(tmp_path, [[KAFKA, ui]], restart={})

    assert result.returncode == 0, result.stderr
    assert state["ps_calls"] == 1


def test_waits_for_services_that_are_not_healthy_yet(tmp_path: Path) -> None:
    starting = "kafka running starting 0 streamhouse-kafka-1"

    result, state = wait_for_stack(tmp_path, [[starting], [KAFKA]])

    assert result.returncode == 0, result.stderr
    assert state["ps_calls"] == 2


def test_a_job_that_fails_stops_the_wait_and_shows_its_logs(tmp_path: Path) -> None:
    result, state = wait_for_stack(tmp_path, [[KAFKA, INIT_FAILED]], restart=ONE_SHOT)

    assert result.returncode == 1
    assert "objectstore-init(exit 1)" in result.stderr
    assert state["logs"] == ["objectstore-init"]
