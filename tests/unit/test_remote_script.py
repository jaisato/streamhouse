from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
REMOTE_SCRIPT = ROOT / "deploy" / "scripts" / "remote.sh"
FAKES_BIN = ROOT / "tests" / "unit" / "fakes" / "bin"


def _setup(
    tmp_path: Path, cfg: dict[str, Any] | None = None
) -> tuple[Path, Path, Path, dict[str, str]]:
    key_file = tmp_path / "deploy_key"
    sentinel_key = "PRIVATE-KEY-SENTINEL-" + ("k" * 24)
    key_file.write_text(f"{sentinel_key}\n", encoding="utf-8")
    key_file.chmod(0o600)

    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("203.0.113.10 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAI\n", encoding="utf-8")
    known_hosts.chmod(0o600)

    cfg_file = tmp_path / "fake-cfg.json"
    cfg_file.write_text(json.dumps(cfg or {}), encoding="utf-8")
    log_file = tmp_path / "fake.jsonl"

    env = {
        "PATH": f"{FAKES_BIN}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "DEPLOY_HOST": "203.0.113.10",
        "DEPLOY_SSH_KEY_FILE": str(key_file),
        "DEPLOY_KNOWN_HOSTS_FILE": str(known_hosts),
        "FAKE_SCRIPT": str(cfg_file),
        "FAKE_LOG": str(log_file),
    }
    return key_file, known_hosts, log_file, env


def _run_remote(
    env: dict[str, str],
    *args: str,
    overrides: dict[str, str | None] | None = None,
) -> subprocess.CompletedProcess[str]:
    assert REMOTE_SCRIPT.is_file(), "deploy/scripts/remote.sh does not exist yet"
    merged = dict(env)
    for k, v in (overrides or {}).items():
        if v is None:
            merged.pop(k, None)
        else:
            merged[k] = v
    return subprocess.run(
        ["/bin/bash", str(REMOTE_SCRIPT), *args],
        env=merged,
        capture_output=True,
        text=True,
        check=False,
    )


def _ssh_calls(log_file: Path) -> list[dict[str, Any]]:
    if not log_file.is_file():
        return []
    return [
        json.loads(line)
        for line in log_file.read_text(encoding="utf-8").splitlines()
        if line.strip() and json.loads(line)["tool"] == "ssh"
    ]


def test_sync_passes_the_package_on_stdin_with_strict_options(tmp_path: Path) -> None:
    key_file, known_hosts, log_file, env = _setup(tmp_path)
    pkg = tmp_path / "v0.1.0.tar"
    payload = "TAR-PACKAGE-PAYLOAD\n"
    pkg.write_text(payload, encoding="utf-8")

    res = _run_remote(env, "sync", "v0.1.0", str(pkg))

    assert res.returncode == 0, res.stderr
    calls = _ssh_calls(log_file)
    assert len(calls) == 1
    assert calls[0]["argv"] == [
        "-i",
        str(key_file),
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-o",
        "ConnectTimeout=20",
        "-o",
        "ServerAliveInterval=30",
        "-o",
        "ServerAliveCountMax=6",
        "deploy@203.0.113.10",
        "sync v0.1.0",
    ]
    assert calls[0]["stdin_utf8"] == payload


def test_deploy_and_status_orders(tmp_path: Path) -> None:
    _, _, log_file, env = _setup(tmp_path)

    dep = _run_remote(env, "deploy", "v0.1.0")
    assert dep.returncode == 0, dep.stderr

    st = _run_remote(env, "status")
    assert st.returncode == 0, st.stderr

    calls = _ssh_calls(log_file)
    assert [c["argv"][-2:] for c in calls] == [
        ["deploy@203.0.113.10", "deploy v0.1.0"],
        ["deploy@203.0.113.10", "status"],
    ]
    assert all(c["stdin_len"] == 0 for c in calls)


@pytest.mark.parametrize(
    ("args", "overrides"),
    [
        (("deploy", "v0.1"), {}),
        (("deploy", "v0.1.0;rm -rf /"), {}),
        (("deploy", "v01.2.3"), {}),
        (("sync", "v0.1.0", "/nonexistent/pkg.tar"), {}),
        (("deploy", "v0.1.0"), {"DEPLOY_HOST": None}),
        (("deploy", "v0.1.0"), {"DEPLOY_HOST": "bad;host"}),
        (("deploy", "v0.1.0"), {"DEPLOY_HOST": "-oProxyCommand=evil"}),
        (("status", "extra"), {}),
        (("unknown",), {}),
    ],
)
def test_a_bad_tag_or_host_never_reaches_ssh(
    tmp_path: Path,
    args: tuple[str, ...],
    overrides: dict[str, str | None],
) -> None:
    _, _, log_file, env = _setup(tmp_path)

    res = _run_remote(env, *args, overrides=overrides)

    assert res.returncode == 2
    assert _ssh_calls(log_file) == []


@pytest.mark.parametrize(
    ("code", "expected_snippet"),
    [
        (1, "/opt/streamhouse/logs"),
        (2, "rechazó"),
        (3, "vuelta atrás"),
        (4, "digests"),
        (4, "descargar"),
        (4, "versión verificada"),
        (4, "directorio de estado"),
        (5, "disco"),
        (6, "cerrojo"),
        (255, "ssh"),
    ],
)
def test_exit_codes_are_explained(tmp_path: Path, code: int, expected_snippet: str) -> None:
    _, _, _, env = _setup(tmp_path, {"ssh_rc": code})

    plain = _run_remote(env, "deploy", "v0.1.0")
    assert plain.returncode == code
    assert expected_snippet in plain.stderr.lower()
    assert "::error::" not in plain.stderr

    gha = _run_remote(env, "deploy", "v0.1.0", overrides={"GITHUB_ACTIONS": "true"})
    assert gha.returncode == code
    assert "::error::" in gha.stderr
    assert expected_snippet in gha.stderr.lower()


def test_exit_4_only_promises_that_the_last_verified_release_was_not_touched(
    tmp_path: Path,
) -> None:
    # A retried first deploy that fails again stops and brings up `current` before exiting 4:
    # what was running does not always stay as it was, the last verified release always does.
    _, _, _, env = _setup(tmp_path, {"ssh_rc": 4})

    res = _run_remote(env, "deploy", "v0.1.0")

    assert res.returncode == 4
    assert "nunca toca la última versión verificada" in res.stderr.lower()
    assert "sigue igual" not in res.stderr.lower()


def test_exit_1_does_not_claim_the_server_is_healthy(tmp_path: Path) -> None:
    _, _, _, env = _setup(tmp_path, {"ssh_rc": 1})

    res = _run_remote(env, "deploy", "v0.1.0")

    assert res.returncode == 1
    assert "sana" not in res.stderr.lower()


def test_remote_never_prints_the_key(tmp_path: Path) -> None:
    key_file, _, _, env = _setup(tmp_path, {"ssh_rc": 255})
    secret_material = key_file.read_text(encoding="utf-8").strip()

    res = _run_remote(env, "deploy", "v0.1.0", overrides={"GITHUB_ACTIONS": "true"})

    assert res.returncode == 255
    assert secret_material not in (res.stdout + res.stderr)
    raw_script = REMOTE_SCRIPT.read_text(encoding="utf-8")
    assert "set -x" not in raw_script
