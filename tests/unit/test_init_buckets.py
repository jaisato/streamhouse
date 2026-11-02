"""Behaviour of deploy/seaweedfs/init-buckets.sh against a fake ``curl``: no Docker, no network.

The fake answers each ``METHOD /path`` from a script of status codes (or a timeout, which is what
``curl --max-time`` produces) and records every call, so the tests can check what the script
sent and how it reacts to each answer.
"""

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy" / "seaweedfs" / "init-buckets.sh"
BUCKETS = ["lakehouse", "exports", "quality"]
SECRET_KEY = "claveDePrueba"

FAKE_CURL = """\
import json
import os
import sys
from pathlib import Path

args = sys.argv[1:]
method = args[args.index("-X") + 1]
route = f"{method} /{args[-1].split('/', 3)[3]}"
max_time = args[args.index("--max-time") + 1] if "--max-time" in args else None

state_file = Path(os.environ["FAKE_STATE"])
state = json.loads(state_file.read_text())
state["calls"].append({"route": route, "max_time": max_time})
queue = state["responses"].get(route, [])
result = queue.pop(0) if queue else {"PUT": 200, "DELETE": 204}[method]
state_file.write_text(json.dumps(state))

if result == "timeout":
    print("000", end="")  # what -w '%{http_code}' prints when curl gives up
    sys.exit(28)
print(result, end="")
"""

FAKE_SLEEP = """\
#!/bin/sh
echo "$@" >> "$FAKE_SLEEP_LOG"
"""


def run_init(
    tmp_path: Path,
    responses: dict[str, list[int | str]] | None = None,
    *,
    without: str | None = None,
) -> tuple[subprocess.CompletedProcess[str], list[dict[str, Any]], list[str]]:
    """Run the script with the fakes first on PATH; return its result, curl calls and sleeps.

    ``without`` names an environment variable to leave unset.
    """
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    curl = bin_dir / "curl"
    curl.write_text(f"#!{sys.executable}\n{FAKE_CURL}")
    sleep = bin_dir / "sleep"
    sleep.write_text(FAKE_SLEEP)
    for fake in (curl, sleep):
        fake.chmod(0o755)
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"calls": [], "responses": responses or {}}))
    sleeps = tmp_path / "sleeps.log"

    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "STREAMHOUSE_S3_ACCESS_KEY": "accesoDePrueba",
        "STREAMHOUSE_S3_SECRET_KEY": SECRET_KEY,
        "STREAMHOUSE_S3_BUCKETS": " ".join(BUCKETS),
        "FAKE_STATE": str(state),
        "FAKE_SLEEP_LOG": str(sleeps),
    }
    if without is not None:
        del env[without]

    result = subprocess.run(
        ["sh", str(SCRIPT)], env=env, capture_output=True, text=True, check=False
    )
    calls = json.loads(state.read_text())["calls"]
    pauses = sleeps.read_text().splitlines() if sleeps.exists() else []
    return result, calls, pauses


def routes(calls: list[dict[str, Any]]) -> list[str]:
    return [call["route"] for call in calls]


def test_creates_every_bucket_and_then_warms_each_one_up(tmp_path: Path) -> None:
    result, calls, _ = run_init(tmp_path)

    assert result.returncode == 0, result.stderr
    # The cheap and fail-fast part goes first; the warm-up can wait for the master.
    assert routes(calls) == [
        *(f"PUT /{bucket}" for bucket in BUCKETS),
        *(
            route
            for bucket in BUCKETS
            for route in (f"PUT /{bucket}/_init/warmup", f"DELETE /{bucket}/_init/warmup")
        ),
    ]
    assert SECRET_KEY not in result.stdout + result.stderr


def test_existing_buckets_are_not_an_error(tmp_path: Path) -> None:
    result, calls, _ = run_init(tmp_path, {f"PUT /{bucket}": [409] for bucket in BUCKETS})

    assert result.returncode == 0, result.stderr
    assert result.stdout.count("ya existía") == len(BUCKETS)
    assert len(calls) == 3 + 2 * len(BUCKETS)


def test_a_bucket_error_fails_before_any_warm_up(tmp_path: Path) -> None:
    result, calls, _ = run_init(tmp_path, {"PUT /exports": [500]})

    assert result.returncode == 1
    assert "exports" in result.stderr
    assert "500" in result.stderr
    assert routes(calls) == ["PUT /lakehouse", "PUT /exports"]


def test_warm_up_waits_for_the_master_with_a_generous_timeout(tmp_path: Path) -> None:
    # The first write after a restart can block for about 25 s while the master grows volumes.
    _, calls, _ = run_init(tmp_path)

    timeouts = [call["max_time"] for call in calls if call["route"].endswith("/_init/warmup")]
    assert timeouts
    assert all(value is not None and int(value) >= 30 for value in timeouts)


def test_warm_up_is_retried_after_a_timeout(tmp_path: Path) -> None:
    result, calls, pauses = run_init(tmp_path, {"PUT /lakehouse/_init/warmup": ["timeout", 200]})

    assert result.returncode == 0, result.stderr
    assert routes(calls).count("PUT /lakehouse/_init/warmup") == 2
    assert len(pauses) == 1  # it pauses between attempts instead of hammering the store


def test_warm_up_is_retried_when_the_probe_cannot_be_deleted(tmp_path: Path) -> None:
    result, calls, _ = run_init(tmp_path, {"DELETE /lakehouse/_init/warmup": [500, 204]})

    assert result.returncode == 0, result.stderr
    assert routes(calls).count("DELETE /lakehouse/_init/warmup") == 2


def test_warm_up_gives_up_after_a_bounded_number_of_attempts(tmp_path: Path) -> None:
    result, calls, pauses = run_init(tmp_path, {"PUT /quality/_init/warmup": ["timeout"] * 10})

    assert result.returncode == 1
    assert "quality" in result.stderr
    assert routes(calls).count("PUT /quality/_init/warmup") == 3
    assert len(pauses) == 2
    assert SECRET_KEY not in result.stdout + result.stderr


@pytest.mark.parametrize("missing", ["STREAMHOUSE_S3_ACCESS_KEY", "STREAMHOUSE_S3_SECRET_KEY"])
def test_a_missing_credential_fails_before_any_request(tmp_path: Path, missing: str) -> None:
    result, calls, _ = run_init(tmp_path, without=missing)

    assert result.returncode != 0
    assert missing in result.stderr
    assert calls == []
