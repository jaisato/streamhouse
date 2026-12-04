"""Unit tests for ``deploy/scripts/*.sh`` executed with fake CLI doubles in ``PATH``."""

from __future__ import annotations

import base64
import datetime as dt
import fcntl
import hashlib
import json
import os
import shutil
import stat
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
DEPLOY_SCRIPTS = ROOT / "deploy" / "scripts"
FAKES_BIN = ROOT / "tests" / "unit" / "fakes" / "bin"

_SECRET_NAMES = (
    "POSTGRES_PASSWORD",
    "STREAMHOUSE_DB_PASSWORD",
    "STREAMHOUSE_DB_APP_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "STREAMHOUSE_S3_ACCESS_KEY",
    "STREAMHOUSE_S3_SECRET_KEY",
    "STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY",
    "STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY",
    "STREAMHOUSE_S3_API_ACCESS_KEY",
    "STREAMHOUSE_S3_API_SECRET_KEY",
    "STREAMHOUSE_S3_SIGNER_ACCESS_KEY",
    "STREAMHOUSE_S3_SIGNER_SECRET_KEY",
    "STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY",
    "STREAMHOUSE_S3_DASHBOARD_SECRET_KEY",
    "STREAMHOUSE_S3_TASKS_ACCESS_KEY",
    "STREAMHOUSE_S3_TASKS_SECRET_KEY",
    "STREAMHOUSE_PRODUCER_PEPPER",
    "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
    "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN",
    "STREAMHOUSE_API_KEY_PEPPER",
    "STREAMHOUSE_API_METRICS_TOKEN",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_JWT_SECRET",
    "AIRFLOW_API_SECRET_KEY",
    "AIRFLOW_ADMIN_PASSWORD",
    "AIRFLOW_DEMO_PASSWORD",
)

SAMPLE_SECRETS: dict[str, str] = {
    name: (
        base64.urlsafe_b64encode(b"z" * 32).decode("ascii")
        if name == "AIRFLOW_FERNET_KEY"
        else f"sentinel-{idx:02d}-" + ("z" * 16)
    )
    for idx, name in enumerate(_SECRET_NAMES, start=1)
}


def _default_digests_for(tag: str) -> dict[str, str]:
    return {
        kind: "sha256:" + hashlib.sha256(f"{tag}:{kind}".encode()).hexdigest()
        for kind in ("app", "spark", "airflow")
    }


def _format_images_env(tag: str, digests: dict[str, str] | None = None) -> str:
    d = digests or _default_digests_for(tag)
    return (
        f"STREAMHOUSE_RELEASE_TAG={tag}\n"
        f"STREAMHOUSE_APP_DIGEST={d['app']}\n"
        f"STREAMHOUSE_SPARK_DIGEST={d['spark']}\n"
        f"STREAMHOUSE_AIRFLOW_DIGEST={d['airflow']}\n"
    )


class Harness:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.deploy_root = tmp_path / "opt-streamhouse"
        self.backup_root = tmp_path / "var-backups-streamhouse"
        self.log_file = tmp_path / "fake.jsonl"
        self.cfg_file = tmp_path / "fake-cfg.json"
        self.outputs: list[str] = []

        (self.deploy_root / "releases").mkdir(parents=True)
        self.backup_root.mkdir(parents=True)
        self._write_env(self.deploy_root / ".env")
        self.set_config({})

    def _write_env(self, path: Path, *, domain: str = "streamhouse.example.test") -> Path:
        lines = [
            "STREAMHOUSE_ENV=production",
            "COMPOSE_PROFILES=core,streaming,orchestration,serving",
            f"STREAMHOUSE_DOMAIN={domain}",
            "ACME_EMAIL=ops@streamhouse.example.test",
            "STREAMHOUSE_TLS_MODE=acme",
            "STREAMHOUSE_IMAGE=ghcr.io/jaisato/streamhouse-app",
            "STREAMHOUSE_SPARK_IMAGE=ghcr.io/jaisato/streamhouse-spark",
            "STREAMHOUSE_AIRFLOW_IMAGE=ghcr.io/jaisato/streamhouse-airflow",
            *[f"{k}={v}" for k, v in SAMPLE_SECRETS.items()],
        ]
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        path.chmod(0o600)
        return path

    def set_config(self, data: dict[str, Any]) -> None:
        self.cfg_file.write_text(json.dumps(data), encoding="utf-8")

    def install_release(
        self,
        tag: str,
        *,
        make_current: bool = False,
        deployed: bool = False,
        previous: str | None = None,
        caddyfile: str = "{}\n",
        seaweed_entrypoint: str = "#!/bin/sh\nexit 0\n",
        images_env: str | None = "default",
    ) -> Path:
        rel = self.deploy_root / "releases" / tag
        (rel / "deploy" / "scripts").mkdir(parents=True, exist_ok=True)
        (rel / "deploy" / "caddy").mkdir(parents=True, exist_ok=True)
        (rel / "deploy" / "seaweedfs").mkdir(parents=True, exist_ok=True)
        (rel / "scripts").mkdir(parents=True, exist_ok=True)
        (rel / "compose.yaml").write_text("services: {}\n", encoding="utf-8")
        (rel / "compose.prod.yaml").write_text("services: {}\n", encoding="utf-8")
        (rel / "deploy" / "caddy" / "Caddyfile").write_text(caddyfile, encoding="utf-8")
        if images_env == "default":
            (rel / "deploy" / "images.env").write_text(_format_images_env(tag), encoding="utf-8")
        elif images_env is not None:
            (rel / "deploy" / "images.env").write_text(images_env, encoding="utf-8")
        (rel / "deploy" / "caddy" / "entrypoint.sh").write_text(
            '#!/bin/sh\nexec caddy "$@"\n', encoding="utf-8"
        )
        (rel / "deploy" / "seaweedfs" / "entrypoint.sh").write_text(
            seaweed_entrypoint, encoding="utf-8"
        )
        (rel / "deploy" / "seaweedfs" / "init-buckets.sh").write_text(
            "#!/bin/sh\nexit 0\n", encoding="utf-8"
        )
        shutil.copy(ROOT / "scripts" / "wait-for-stack.sh", rel / "scripts" / "wait-for-stack.sh")
        (rel / "scripts" / "wait-for-stack.sh").chmod(0o755)
        if DEPLOY_SCRIPTS.is_dir():
            for script in DEPLOY_SCRIPTS.glob("*.sh"):
                dst = rel / "deploy" / "scripts" / script.name
                shutil.copy(script, dst)
                dst.chmod(0o755)
        if make_current:
            cur = self.deploy_root / "current"
            if cur.is_symlink() or cur.exists():
                cur.unlink()
            cur.symlink_to(rel)
        if deployed:
            (self.deploy_root / ".deployed-tag").write_text(f"{tag}\n", encoding="utf-8")
        if previous is not None:
            (self.deploy_root / ".previous-tag").write_text(f"{previous}\n", encoding="utf-8")
        return rel

    def run(
        self,
        script_name: str,
        *args: str,
        stdin: str = "",
        extra_env: dict[str, str] | None = None,
        from_release: str | None = None,
        umask: int = -1,
    ) -> subprocess.CompletedProcess[str]:
        script_path = (
            self.deploy_root / "releases" / from_release / "deploy" / "scripts" / script_name
            if from_release
            else DEPLOY_SCRIPTS / script_name
        )
        env = {
            "PATH": f"{FAKES_BIN}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "HOME": str(self.tmp_path),
            "STREAMHOUSE_DEPLOY_ROOT": str(self.deploy_root),
            "STREAMHOUSE_BACKUP_ROOT": str(self.backup_root),
            "STREAMHOUSE_HEALTH_TIMEOUT_S": "0",
            "STREAMHOUSE_READY_TIMEOUT_S": "0",
            "FAKE_LOG": str(self.log_file),
            "FAKE_SCRIPT": str(self.cfg_file),
        }
        if extra_env:
            env.update(extra_env)
        res = subprocess.run(
            ["/bin/bash", str(script_path), *args],
            input=stdin,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            umask=umask,
        )
        self.outputs.append(res.stdout + res.stderr)
        return res

    def calls(self, tool: str | None = None) -> list[dict[str, Any]]:
        if not self.log_file.exists():
            return []
        items = [
            json.loads(line)
            for line in self.log_file.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        return [c for c in items if tool is None or c["tool"] == tool]


def _assert_no_secret_leaked(text: str) -> None:
    for name, secret in SAMPLE_SECRETS.items():
        assert secret not in text, f"Secreto filtrado ({name})"


_COMPOSE_FLAGS_WITH_VALUE = frozenset(
    {"--env-file", "-f", "--profile", "-p", "--project-name", "--project-directory"}
)
_COMPOSE_STEP_COMMANDS = frozenset({"pull", "stop", "up", "start"})


def _compose_subcommand(argv: list[str]) -> str:
    """Return the subcommand of a recorded ``docker compose`` call, past its global flags."""
    idx = 1
    while idx < len(argv) and argv[idx] in _COMPOSE_FLAGS_WITH_VALUE:
        idx += 2
    return argv[idx] if idx < len(argv) else ""


def _compose_steps(h: Harness) -> list[tuple[str, str]]:
    """``(subcommand, IMAGE_TAG)`` of each compose pull/stop/up/start call, in order."""
    steps: list[tuple[str, str]] = []
    for call in h.calls("docker"):
        if call["argv"][:1] != ["compose"]:
            continue
        sub = _compose_subcommand(call["argv"])
        if sub in _COMPOSE_STEP_COMMANDS:
            steps.append((sub, call["env"].get("IMAGE_TAG", "")))
    return steps


def _current_tag(h: Harness) -> str:
    return (h.deploy_root / "current").resolve().name


def _read_tag_file(h: Harness, name: str) -> str:
    return (h.deploy_root / name).read_text(encoding="utf-8").strip()


def test_compose_runs_with_the_digests_and_files_of_the_current_release(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.2.0", make_current=True, deployed=True)

    res = h.run("compose.sh", "ps")

    assert res.returncode == 0, res.stderr
    docker_calls = h.calls("docker")
    assert len(docker_calls) == 1
    call = docker_calls[0]
    expected_digests = _default_digests_for("v0.2.0")
    assert call["env"]["IMAGE_TAG"] == "v0.2.0"
    assert call["env"]["STREAMHOUSE_APP_DIGEST"] == expected_digests["app"]
    assert call["env"]["STREAMHOUSE_SPARK_DIGEST"] == expected_digests["spark"]
    assert call["env"]["STREAMHOUSE_AIRFLOW_DIGEST"] == expected_digests["airflow"]
    assert call["env"]["COMPOSE_PROJECT_NAME"] == "streamhouse"
    expected_files = (
        f"{h.deploy_root / 'current' / 'compose.yaml'}:"
        f"{h.deploy_root / 'current' / 'compose.prod.yaml'}"
    )
    assert call["env"]["COMPOSE_FILE"] == expected_files
    _assert_no_secret_leaked(res.stdout + res.stderr)


def test_deploy_switches_release_and_records_both_tags(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 0, res.stderr
    assert (h.deploy_root / ".deployed-tag").read_text(encoding="utf-8").strip() == "v0.2.0"
    assert (h.deploy_root / ".previous-tag").read_text(encoding="utf-8").strip() == "v0.1.0"
    expected_cur = (h.deploy_root / "releases" / "v0.2.0").resolve()
    assert (h.deploy_root / "current").resolve() == expected_cur
    _assert_no_secret_leaked(res.stdout + res.stderr)


def test_a_failed_ready_rolls_back_and_exits_1(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")
    h.set_config({"fail_ready_tags": ["v0.2.0"]})

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 1
    assert (h.deploy_root / ".deployed-tag").read_text(encoding="utf-8").strip() == "v0.1.0"
    expected_cur = (h.deploy_root / "releases" / "v0.1.0").resolve()
    assert (h.deploy_root / "current").resolve() == expected_cur
    up_tags = [
        c["env"].get("IMAGE_TAG")
        for c in h.calls("docker")
        if c["argv"][:1] == ["compose"] and "up" in c["argv"]
    ]
    assert up_tags == ["v0.2.0", "v0.1.0"]


def test_both_failing_exit_3(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")
    h.set_config({"fail_ready_tags": ["v0.2.0", "v0.1.0"]})

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 3


def test_the_first_deploy_needs_no_previous(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")

    res = h.run("deploy.sh", "v0.1.0", from_release="v0.1.0")

    assert res.returncode == 0, res.stderr
    assert (h.deploy_root / ".deployed-tag").read_text(encoding="utf-8").strip() == "v0.1.0"
    assert not (h.deploy_root / ".previous-tag").exists()


def test_deploy_creates_the_state_directory_before_touching_anything(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    state_dir = h.deploy_root / "state"
    assert not state_dir.exists()

    # The driver reads the directory as another user, whatever the umask the deploy runs with.
    res = h.run("deploy.sh", "v0.1.0", from_release="v0.1.0", umask=0o077)

    assert res.returncode == 0, res.stdout + res.stderr
    assert state_dir.is_dir()
    assert stat.S_IMODE(state_dir.stat().st_mode) == 0o755
    steps = [
        c
        for c in h.calls("docker")
        if c["argv"][:1] == ["compose"] and _compose_subcommand(c["argv"]) in _COMPOSE_STEP_COMMANDS
    ]
    assert [_compose_subcommand(c["argv"]) for c in steps] == ["pull", "up"]
    assert all(c["env"]["STREAMHOUSE_STATE_DIR"] == str(state_dir) for c in steps)
    assert all(c["state_dir_exists"] is True for c in steps)


_AS_ROOT = os.geteuid() == 0


def _a_directory_of_another_user(tmp_path: Path) -> Path:
    """The nearest ancestor of ``tmp_path`` this user does not own (``/tmp`` or ``/``, root's)."""
    return next(p for p in tmp_path.parents if p.stat().st_uid != os.geteuid())


def _make_state_path_unusable(h: Harness, kind: str) -> Path:
    """Leave the state path in a state the deploy and the backup cannot use; return that path."""
    if kind == "a-file":
        state_path = h.deploy_root / "state"
        state_path.write_text("not a directory\n", encoding="utf-8")
    elif kind == "an-unwritable-parent":
        parent = h.tmp_path / "read-only-parent"
        parent.mkdir(mode=0o555)
        state_path = parent / "state"
    else:
        state_path = _a_directory_of_another_user(h.tmp_path)
    return state_path


_UNUSABLE_STATE_PATHS = [
    "a-file",
    pytest.param(
        "an-unwritable-parent",
        marks=pytest.mark.skipif(_AS_ROOT, reason="root writes in a 0555 directory"),
    ),
    pytest.param(
        "a-directory-of-another-user",
        marks=pytest.mark.skipif(_AS_ROOT, reason="root owns every directory it may use"),
    ),
]


@pytest.mark.parametrize("kind", _UNUSABLE_STATE_PATHS)
def test_an_unusable_state_directory_stops_the_deploy_before_the_download(
    tmp_path: Path, kind: str
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")
    state_path = _make_state_path_unusable(h, kind)

    res = h.run(
        "deploy.sh",
        "v0.2.0",
        from_release="v0.2.0",
        extra_env={"STREAMHOUSE_STATE_DIR": str(state_path)},
    )

    assert res.returncode == 4, res.stdout + res.stderr
    assert _compose_steps(h) == []
    assert _current_tag(h) == "v0.1.0"
    assert _read_tag_file(h, ".deployed-tag") == "v0.1.0"
    assert not (h.deploy_root / ".previous-tag").exists()
    # The detached deploy writes to its log, which the session relays on stdout.
    output = res.stdout + res.stderr
    assert f"directorio de estado {state_path}" in output
    assert "no se ha tocado la versión en marcha" in output


def test_a_rollback_with_an_unusable_state_directory_exits_4_and_touches_nothing(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, deployed=True, previous="v0.1.0")
    _make_state_path_unusable(h, "a-file")

    res = h.run("deploy.sh", "rollback", from_release="v0.2.0")

    assert res.returncode == 4, res.stdout + res.stderr
    assert _compose_steps(h) == []
    assert _current_tag(h) == "v0.2.0"
    assert _read_tag_file(h, ".deployed-tag") == "v0.2.0"
    assert _read_tag_file(h, ".previous-tag") == "v0.1.0"


def test_a_first_deploy_that_fails_exits_4(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.set_config({"fail_ready_tags": ["v0.1.0"]})

    res = h.run("deploy.sh", "v0.1.0", from_release="v0.1.0")

    assert res.returncode == 4


def test_rollback_without_previous_exits_4(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)

    res = h.run("deploy.sh", "rollback", from_release="v0.1.0")

    assert res.returncode == 4


def test_a_missing_release_exits_4(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)

    res = h.run("deploy.sh", "v9.9.9", from_release="v0.1.0")

    assert res.returncode == 4


def test_a_full_disk_stops_before_touching_anything(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.set_config({"df_used_pct": 90})

    res = h.run("deploy.sh", "v0.1.0", from_release="v0.1.0")

    assert res.returncode == 5
    assert h.calls("docker") == []


def test_rollback_returns_to_the_previous_release_and_never_migrates_down(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, deployed=True, previous="v0.1.0")

    res = h.run("deploy.sh", "rollback", from_release="v0.2.0")

    assert res.returncode == 0, res.stderr
    assert (h.deploy_root / ".deployed-tag").read_text(encoding="utf-8").strip() == "v0.1.0"
    for call in h.calls("docker"):
        joined = " ".join(call["argv"])
        assert "downgrade" not in joined
        assert "migrate --revision" not in joined


def test_redeploying_the_current_version_keeps_the_previous_one(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, deployed=True, previous="v0.1.0")

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 0, res.stderr
    assert (h.deploy_root / ".deployed-tag").read_text(encoding="utf-8").strip() == "v0.2.0"
    assert (h.deploy_root / ".previous-tag").read_text(encoding="utf-8").strip() == "v0.1.0"


def test_deploy_and_backup_never_overlap(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")

    lock_path = h.deploy_root / ".lock"
    with lock_path.open("w", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            dep = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")
            assert dep.returncode == 6

            today = dt.datetime.now(dt.UTC).strftime("%Y-%m-%d")
            (h.backup_root / "snapshots" / today).mkdir(parents=True)
            rest = h.run("restore.sh", today, "--yes", from_release="v0.1.0")
            assert rest.returncode == 6

            bak = h.run(
                "backup.sh",
                from_release="v0.1.0",
                extra_env={"STREAMHOUSE_LOCK_WAIT_S": "1"},
            )
            assert bak.returncode == 6
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    assert h.calls("docker") == []


def test_deploy_removes_images_by_id_keeping_current_and_previous(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, deployed=True, previous="v0.1.0")
    h.install_release("v0.3.0")
    d1 = _default_digests_for("v0.1.0")
    d2 = _default_digests_for("v0.2.0")
    d3 = _default_digests_for("v0.3.0")
    h.set_config(
        {
            "image_ids_by_ref": {
                f"ghcr.io/jaisato/streamhouse-app:v0.1.0@{d1['app']}": "sha256:a1",
                f"ghcr.io/jaisato/streamhouse-spark:v0.1.0@{d1['spark']}": "sha256:a2",
                f"ghcr.io/jaisato/streamhouse-airflow:v0.1.0@{d1['airflow']}": "sha256:a3",
                f"ghcr.io/jaisato/streamhouse-app:v0.2.0@{d2['app']}": "sha256:b1",
                f"ghcr.io/jaisato/streamhouse-spark:v0.2.0@{d2['spark']}": "sha256:b2",
                f"ghcr.io/jaisato/streamhouse-airflow:v0.2.0@{d2['airflow']}": "sha256:b3",
                f"ghcr.io/jaisato/streamhouse-app:v0.3.0@{d3['app']}": "sha256:c1",
                f"ghcr.io/jaisato/streamhouse-spark:v0.3.0@{d3['spark']}": "sha256:c2",
                f"ghcr.io/jaisato/streamhouse-airflow:v0.3.0@{d3['airflow']}": "sha256:c3",
            },
            "repo_image_ids": {
                "ghcr.io/jaisato/streamhouse-app": ["sha256:a1", "sha256:b1", "sha256:c1"],
                "ghcr.io/jaisato/streamhouse-spark": ["sha256:a2", "sha256:b2", "sha256:c2"],
                "ghcr.io/jaisato/streamhouse-airflow": ["sha256:a3", "sha256:b3", "sha256:c3"],
            },
        }
    )

    res = h.run("deploy.sh", "v0.3.0", from_release="v0.3.0")

    assert res.returncode == 0, res.stderr
    removed = [
        arg
        for c in h.calls("docker")
        if c["argv"][:2] == ["image", "rm"]
        for arg in c["argv"][2:]
        if not arg.startswith("-")
    ]
    assert sorted(removed) == ["sha256:a1", "sha256:a2", "sha256:a3"]
    prunes = [c for c in h.calls("docker") if c["argv"][:2] == ["image", "prune"]]
    assert len(prunes) == 1


def test_backup_copies_anchors_before_the_database_and_the_lakehouse_with_the_driver_stopped(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)

    res = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode == 0, res.stderr
    steps: list[str] = []
    for c in h.calls("docker"):
        joined = " ".join(c["argv"])
        if "rclone/rclone:" in joined and "s3:quality" in joined:
            steps.append("rclone:quality")
        elif "pg_dump" in c["argv"] and c["argv"][-1] == "streamhouse":
            steps.append("pg_dump:streamhouse")
        elif "pg_dump" in c["argv"] and c["argv"][-1] == "airflow":
            steps.append("pg_dump:airflow")
        elif c["argv"][0] == "compose" and c["argv"][-2:] == ["stop", "streaming"]:
            steps.append("stop:streaming")
        elif "rclone/rclone:" in joined and "s3:lakehouse" in joined:
            steps.append("rclone:lakehouse")
        elif c["argv"][0] == "compose" and c["argv"][-2:] == ["start", "streaming"]:
            steps.append("start:streaming")

    assert steps == [
        "rclone:quality",
        "pg_dump:streamhouse",
        "pg_dump:airflow",
        "stop:streaming",
        "rclone:lakehouse",
        "start:streaming",
    ]
    last_line = json.loads(res.stdout.strip().splitlines()[-1])
    for key in ("started_at", "duration_s", "driver_stopped_s", "bytes", "snapshot"):
        assert key in last_line


def test_backup_starts_streaming_again_even_when_the_copy_fails(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.set_config({"fail_rclone_lakehouse": True})

    res = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode != 0
    compose_tails = [c["argv"][-2:] for c in h.calls("docker") if c["argv"][0] == "compose"]
    assert ["stop", "streaming"] in compose_tails
    assert ["start", "streaming"] in compose_tails
    assert compose_tails.index(["stop", "streaming"]) < compose_tails.index(["start", "streaming"])


def test_backup_snapshots_by_hard_links_and_keeps_seven_days(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)

    today = dt.datetime.now(dt.UTC).date()
    old_day = (today - dt.timedelta(days=8)).isoformat()
    recent_day = (today - dt.timedelta(days=6)).isoformat()
    for day in (old_day, recent_day):
        (h.backup_root / "snapshots" / day).mkdir(parents=True)
        (h.backup_root / "postgres" / day).mkdir(parents=True)

    res = h.run("backup.sh", from_release="v0.1.0")
    assert res.returncode == 0, res.stderr

    current_anchor = h.backup_root / "current" / "quality" / "audit" / "anchors" / "000001.json"
    snap_anchor = (
        h.backup_root
        / "snapshots"
        / today.isoformat()
        / "quality"
        / "audit"
        / "anchors"
        / "000001.json"
    )
    assert current_anchor.stat().st_ino == snap_anchor.stat().st_ino
    assert not (h.backup_root / "snapshots" / old_day).exists()
    assert not (h.backup_root / "postgres" / old_day).exists()
    assert (h.backup_root / "snapshots" / recent_day).exists()
    assert (h.backup_root / "postgres" / recent_day).exists()


def test_backup_without_a_deployment_does_nothing_and_says_so(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")

    res = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode == 0
    assert "nada desplegado" in (res.stdout + res.stderr).lower()
    assert "se omite la copia nocturna" in res.stdout
    assert h.calls("docker") == []


@pytest.mark.parametrize(
    ("current", "verified"),
    [
        pytest.param("dangling", True, id="a-dangling-current-and-a-verified-release"),
        pytest.param("missing", True, id="no-current-and-a-verified-release"),
        pytest.param("dangling", False, id="a-dangling-current-and-no-verified-release"),
    ],
)
def test_backup_with_a_broken_current_fails_instead_of_skipping(
    tmp_path: Path, current: str, verified: bool
) -> None:
    h = Harness(tmp_path)
    # No script removes them: someone deleted the release under `current`, or `current` itself.
    rel = h.install_release("v0.1.0", make_current=True, deployed=verified)
    shutil.rmtree(rel)
    if current == "missing":
        (h.deploy_root / "current").unlink()

    res = h.run("backup.sh")

    assert res.returncode == 4, res.stdout + res.stderr
    assert "nada desplegado" not in (res.stdout + res.stderr).lower()
    assert f"Falta el enlace o directorio activo {h.deploy_root / 'current'}" in res.stderr
    assert h.calls("docker") == []


def test_backup_never_puts_credentials_in_arguments(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)

    res = h.run("backup.sh", from_release="v0.1.0")
    assert res.returncode == 0, res.stderr

    raw_log = h.log_file.read_text(encoding="utf-8")
    _assert_no_secret_leaked(raw_log)
    rclone_calls = [c for c in h.calls("docker") if "env_file_mode" in c]
    assert rclone_calls
    assert all(c["env_file_mode"] == 0o600 for c in rclone_calls)


def test_backup_records_its_success_in_the_state_directory(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    state_dir = h.deploy_root / "state"

    # The driver reads both as another user, whatever the umask the copy runs with.
    res = h.run("backup.sh", from_release="v0.1.0", umask=0o077)

    assert res.returncode == 0, res.stdout + res.stderr
    marker = state_dir / "backup.json"
    assert stat.S_IMODE(marker.stat().st_mode) == 0o644
    assert marker.read_text(encoding="utf-8") == res.stdout.splitlines()[-1] + "\n"
    assert [p.name for p in state_dir.iterdir()] == ["backup.json"]
    assert stat.S_IMODE(state_dir.stat().st_mode) == 0o755


def test_a_failed_backup_leaves_the_state_directory_untouched(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    state_dir = h.deploy_root / "state"
    state_dir.mkdir()
    marker = state_dir / "backup.json"
    marker.write_text('{"snapshot":"2001-09-09"}\n', encoding="utf-8")
    os.utime(marker, (1_000_000_100, 1_000_000_100))
    os.utime(state_dir, (1_000_000_000, 1_000_000_000))
    h.set_config({"fail_rclone_lakehouse": True})

    res = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode != 0
    assert marker.stat().st_mtime == 1_000_000_100
    assert state_dir.stat().st_mtime == 1_000_000_000
    assert [p.name for p in state_dir.iterdir()] == ["backup.json"]
    assert marker.read_text(encoding="utf-8") == '{"snapshot":"2001-09-09"}\n'


def test_backup_recreates_a_missing_state_directory_before_stopping_the_driver(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    state_dir = h.deploy_root / "state"
    assert not state_dir.exists()

    res = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode == 0, res.stdout + res.stderr
    # The driver's mount needs it: without it, starting `streaming` again would fail.
    driver_calls = [
        c
        for c in h.calls("docker")
        if c["argv"][:1] == ["compose"] and c["argv"][-1:] == ["streaming"]
    ]
    assert [_compose_subcommand(c["argv"]) for c in driver_calls] == ["stop", "start"]
    assert all(c["state_dir_exists"] is True for c in driver_calls)
    assert (state_dir / "backup.json").is_file()


def test_backup_refuses_a_state_path_that_is_not_a_directory_before_touching_anything(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    state_path = _make_state_path_unusable(h, "a-file")

    res = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode == 4, res.stdout + res.stderr
    assert h.calls("docker") == []
    assert state_path.read_text(encoding="utf-8") == "not a directory\n"
    assert not (h.backup_root / "logs" / "backup.jsonl").exists()
    assert f"directorio de estado {state_path}" in res.stderr


def test_a_backup_that_cannot_leave_its_marker_says_so_and_leaves_the_state_directory_untouched(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    # The state directory may live on another disk: the marker is prepared next to it, never in it.
    state_dir = tmp_path / "host-state-disk" / "state"
    state_dir.mkdir(parents=True, mode=0o755)
    marker = state_dir / "backup.json"
    marker.write_text('{"snapshot":"2001-09-09"}\n', encoding="utf-8")
    os.utime(marker, (1_000_000_100, 1_000_000_100))
    os.utime(state_dir, (1_000_000_000, 1_000_000_000))
    # A `mv` that fails only on the marker's last step, after the copy itself is complete.
    failing_bin = tmp_path / "failing-bin"
    failing_bin.mkdir()
    attempts = tmp_path / "marker-moves.txt"
    fake_mv = failing_bin / "mv"
    fake_mv.write_text(
        "#!/bin/sh\n"
        'for arg in "$@"; do\n'
        '  case "$arg" in\n'
        f"    *.backup-state.*) printf '%s\\n' \"$arg\" >> '{attempts}'; exit 1 ;;\n"
        "  esac\n"
        "done\n"
        f'exec {shutil.which("mv")} "$@"\n',
        encoding="utf-8",
    )
    fake_mv.chmod(0o755)

    res = h.run(
        "backup.sh",
        from_release="v0.1.0",
        extra_env={
            "PATH": f"{failing_bin}{os.pathsep}{FAKES_BIN}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "STREAMHOUSE_STATE_DIR": str(state_dir),
        },
    )

    assert res.returncode not in (0, 4, 5, 6), res.stdout + res.stderr
    assert f"La copia se completó, pero no se pudo dejar constancia en {state_dir}" in res.stderr
    assert (h.backup_root / "logs" / "backup.jsonl").is_file()
    [attempted] = attempts.read_text(encoding="utf-8").splitlines()
    assert Path(attempted).parent == state_dir.parent
    assert [p.name for p in state_dir.iterdir()] == ["backup.json"]
    assert state_dir.stat().st_mtime == 1_000_000_000
    assert marker.stat().st_mtime == 1_000_000_100
    assert marker.read_text(encoding="utf-8") == '{"snapshot":"2001-09-09"}\n'
    for parent in (state_dir.parent, h.deploy_root):
        assert list(parent.glob(".backup-state.*")) == []


def test_backup_runs_when_current_exists_without_a_verified_release(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    # A first deploy that failed (exit 4) leaves `current` and part of the stack, but no tag.
    h.install_release("v0.1.0", make_current=True)

    res = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode == 0, res.stdout + res.stderr
    assert "nada desplegado" not in (res.stdout + res.stderr).lower()
    assert "Aviso: current apunta a v0.1.0 y .deployed-tag dice nada; se usa v0.1.0" in res.stderr
    compose_calls = [c for c in h.calls("docker") if c["argv"][:1] == ["compose"]]
    assert {c["env"].get("IMAGE_TAG") for c in compose_calls} == {"v0.1.0"}


def test_restore_needs_yes_and_a_date(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)

    no_args = h.run("restore.sh", from_release="v0.1.0")
    assert no_args.returncode == 2

    no_yes = h.run("restore.sh", "2026-11-15", from_release="v0.1.0")
    assert no_yes.returncode == 2
    assert h.calls("docker") == []


def _prepare_backup_for_restore(h: Harness, date_str: str) -> None:
    snap = h.backup_root / "snapshots" / date_str
    (snap / "lakehouse").mkdir(parents=True)
    (snap / "quality" / "audit" / "anchors").mkdir(parents=True)
    pg_dir = h.backup_root / "postgres" / date_str
    pg_dir.mkdir(parents=True)
    (pg_dir / "streamhouse.dump").write_text("PG1\n", encoding="utf-8")
    (pg_dir / "airflow.dump").write_text("PG2\n", encoding="utf-8")


def test_restore_sets_aside_the_anchors_newer_than_the_backup(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    _prepare_backup_for_restore(h, "2026-11-15")

    res = h.run("restore.sh", "2026-11-15", "--yes", from_release="v0.1.0")

    assert res.returncode == 0, res.stderr
    rclone_args = [
        " ".join(c["argv"]) for c in h.calls("docker") if "rclone/rclone:" in " ".join(c["argv"])
    ]
    assert any("audit/anchors-set-aside/restore-" in line for line in rclone_args)


def test_restore_without_snapshot_anchors_still_sets_aside_existing_store_anchors(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    _prepare_backup_for_restore(h, "2026-11-15")
    shutil.rmtree(h.backup_root / "snapshots" / "2026-11-15" / "quality" / "audit")

    res = h.run("restore.sh", "2026-11-15", "--yes", from_release="v0.1.0")

    assert res.returncode == 0, res.stderr
    rclone_args = [
        " ".join(c["argv"]) for c in h.calls("docker") if "rclone/rclone:" in " ".join(c["argv"])
    ]
    assert any(
        "s3:quality/audit/anchors" in line and "audit/anchors-set-aside/restore-" in line
        for line in rclone_args
    )
    assert not list(h.deploy_root.glob(".empty-anchors.*"))


def test_restore_with_fresh_kafka_starts_the_driver_once_without_failing_on_data_loss(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    _prepare_backup_for_restore(h, "2026-11-15")

    res = h.run("restore.sh", "2026-11-15", "--yes", "--fresh-kafka", from_release="v0.1.0")

    assert res.returncode == 0, res.stderr
    loss_overrides = [
        c["env"].get("STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS")
        for c in h.calls("docker")
        if "STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS" in c["env"]
    ]
    assert "false" in loss_overrides
    # Final steady-state up restores normal mode (no false override)
    up_calls = [c for c in h.calls("docker") if c["argv"][:1] == ["compose"] and "up" in c["argv"]]
    assert up_calls[-1]["env"].get("STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS", "true") != "false"


def test_restore_recreates_a_missing_state_directory_before_stopping_anything(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    _prepare_backup_for_restore(h, "2026-11-15")
    state_dir = h.deploy_root / "state"
    assert not state_dir.exists()

    res = h.run("restore.sh", "2026-11-15", "--yes", from_release="v0.1.0")

    assert res.returncode == 0, res.stdout + res.stderr
    # The driver's mount needs it: without it, the stack would stay stopped after the restore.
    steps = [
        c
        for c in h.calls("docker")
        if c["argv"][:1] == ["compose"] and _compose_subcommand(c["argv"]) in _COMPOSE_STEP_COMMANDS
    ]
    assert _compose_subcommand(steps[0]["argv"]) == "stop"
    assert all(c["state_dir_exists"] is True for c in steps)
    assert stat.S_IMODE(state_dir.stat().st_mode) == 0o755


def test_restore_refuses_a_state_path_that_is_not_a_directory_before_touching_anything(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    _prepare_backup_for_restore(h, "2026-11-15")
    state_path = _make_state_path_unusable(h, "a-file")

    res = h.run("restore.sh", "2026-11-15", "--yes", from_release="v0.1.0")

    assert res.returncode == 4, res.stdout + res.stderr
    assert h.calls("docker") == []
    assert state_path.read_text(encoding="utf-8") == "not a directory\n"
    assert f"directorio de estado {state_path}" in res.stderr
    assert list(h.deploy_root.glob(".rclone-env.*")) == []


def test_bootstrap_refuses_an_open_or_in_repo_env_file(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    open_env = tmp_path / "open.env"
    h._write_env(open_env)
    open_env.chmod(0o644)

    res_open = h.run("bootstrap.sh", "203.0.113.10", str(open_env), "jaisato", stdin="ghp_tok\n")
    assert res_open.returncode == 2

    fake_repo = tmp_path / "repo"
    fake_repo.mkdir()
    in_repo_env = h._write_env(fake_repo / "prod.env")
    h.set_config({"git_toplevel": str(fake_repo)})
    res_in_repo = h.run(
        "bootstrap.sh", "203.0.113.10", str(in_repo_env), "jaisato", stdin="ghp_tok\n"
    )
    assert res_in_repo.returncode == 2

    no_domain_env = tmp_path / "nodomain.env"
    h._write_env(no_domain_env, domain="")
    h.set_config({"git_toplevel": str(fake_repo)})
    res_no_dom = h.run(
        "bootstrap.sh", "203.0.113.10", str(no_domain_env), "jaisato", stdin="ghp_tok\n"
    )
    assert res_no_dom.returncode == 2
    assert h.calls("ssh") == []


def test_bootstrap_passes_the_token_only_through_stdin(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    fake_repo = tmp_path / "repo"
    fake_repo.mkdir()
    h.set_config({"git_toplevel": str(fake_repo)})
    ext_env = h._write_env(tmp_path / "outside.env")
    token = "ghp_SuperSecretRegistryToken999"

    res = h.run("bootstrap.sh", "203.0.113.10", str(ext_env), "jaisato", stdin=f"{token}\n")

    assert res.returncode == 0, res.stderr
    assert token not in (res.stdout + res.stderr)
    ssh_calls = h.calls("ssh")
    assert len(ssh_calls) == 2
    for call in ssh_calls:
        assert token not in " ".join(call["argv"])
    login_call = next(c for c in ssh_calls if "--password-stdin" in " ".join(c["argv"]))
    assert login_call["stdin_utf8"].strip() == token


def test_bootstrap_env_only_never_logs_in(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    fake_repo = tmp_path / "repo"
    fake_repo.mkdir()
    h.set_config({"git_toplevel": str(fake_repo)})
    ext_env = h._write_env(tmp_path / "outside.env")

    res = h.run("bootstrap.sh", "--env-only", "203.0.113.10", str(ext_env))

    assert res.returncode == 0, res.stderr
    ssh_calls = h.calls("ssh")
    assert len(ssh_calls) == 1
    assert "/opt/streamhouse/.env" in " ".join(ssh_calls[0]["argv"])
    assert "docker login" not in " ".join(ssh_calls[0]["argv"])
    assert "STREAMHOUSE_DOMAIN=streamhouse.example.test" in ssh_calls[0]["stdin_utf8"]


def test_sync_packs_the_digests_of_the_release(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.set_config({"ssh_gate_passthrough": str(ROOT / "deploy" / "ssh" / "ssh-gate.sh")})
    images_file = tmp_path / "images.env"
    images_text = _format_images_env("v1.2.3")
    images_file.write_text(images_text, encoding="utf-8")

    res = h.run("sync.sh", "203.0.113.10", "v1.2.3", str(images_file))

    assert res.returncode == 0, res.stderr
    ssh_calls = h.calls("ssh")
    assert len(ssh_calls) == 1
    assert "/usr/local/lib/streamhouse/ssh-gate sync v1.2.3" in " ".join(ssh_calls[0]["argv"])
    synced_dir = h.deploy_root / "releases" / "v1.2.3"
    assert (synced_dir / "compose.prod.yaml").is_file()
    assert (synced_dir / "deploy" / "images.env").read_text(encoding="utf-8") == images_text


@pytest.mark.parametrize("broken", [False, True])
def test_server_check_reports_ok_and_fails_when_a_check_breaks(
    tmp_path: Path, broken: bool
) -> None:
    h = Harness(tmp_path)
    good_report = "\n".join(
        [
            "OK docker 29.9.3",
            "OK swap 2.0G",
            "OK sudo denegado",
            "OK PasswordAuthentication no",
            "OK fail2ban active",
            "OK timer enabled",
            "OK timezone Etc/UTC",
            "OK /opt/streamhouse deploy:deploy 750",
        ]
    )
    if broken:
        report = good_report.replace("OK fail2ban active", "FALLA fail2ban inactive")
        h.set_config(
            {
                "ssh_responses": {
                    "root@": {"rc": 255, "stderr": "Permission denied\n"},
                    "deploy@": {"rc": 1, "stdout": report + "\n"},
                }
            }
        )
    else:
        h.set_config(
            {
                "ssh_responses": {
                    "root@": {"rc": 255, "stderr": "Permission denied\n"},
                    "deploy@": {"rc": 0, "stdout": good_report + "\n"},
                }
            }
        )

    res = h.run("server-check.sh", "203.0.113.10")
    if broken:
        # A failed check (exit 1) keeps the report line by line, unlike a session that never opened.
        assert res.returncode == 1
        assert res.stdout.splitlines() == [
            "OK ssh root@203.0.113.10 denegado",
            *report.splitlines(),
        ]
    else:
        assert res.returncode == 0
        assert res.stdout.splitlines() == [
            "OK ssh root@203.0.113.10 denegado",
            *good_report.splitlines(),
        ]


def test_server_check_fails_when_it_cannot_log_in_as_deploy(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.set_config(
        {
            "ssh_responses": {
                "root@": {"rc": 255, "stderr": "Permission denied (publickey).\n"},
                "deploy@": {"rc": 255, "stderr": "Permission denied (publickey).\n"},
            }
        }
    )

    res = h.run("server-check.sh", "203.0.113.10")

    assert res.returncode == 1
    assert "FALLA ssh deploy@203.0.113.10" in res.stdout
    assert "OK ssh root@" not in res.stdout
    assert len(res.stdout.splitlines()) == 1


def test_server_check_shows_what_arrived_when_the_deploy_session_drops(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.set_config(
        {
            "ssh_responses": {
                "root@": {"rc": 255, "stderr": "Permission denied (publickey).\n"},
                "deploy@": {
                    "rc": 255,
                    "stdout": "OK docker 29.9.3\nOK swap 2.0G\n",
                    "stderr": "Connection to 203.0.113.10 closed by remote host.\n",
                },
            }
        }
    )

    res = h.run("server-check.sh", "203.0.113.10")

    assert res.returncode == 1
    assert res.stdout.splitlines() == [
        "OK docker 29.9.3",
        "OK swap 2.0G",
        "FALLA ssh deploy@203.0.113.10: no se pudo entrar o la sesión se cortó"
        " (¿clave sin cargar? ssh-add <clave>)",
    ]


def test_no_output_ever_carries_a_secret(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")

    assert h.run("status.sh", from_release="v0.1.0").returncode == 0
    assert h.run("deploy.sh", "v0.2.0", from_release="v0.2.0").returncode == 0
    assert h.run("backup.sh", from_release="v0.2.0").returncode == 0

    for out in h.outputs:
        _assert_no_secret_leaked(out)


def test_deploy_and_rollback_refresh_release_bound_config_digests(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release(
        "v0.1.0",
        make_current=True,
        deployed=True,
        caddyfile="# caddy v0.1.0\n",
        seaweed_entrypoint="#!/bin/sh\n# seaweed v0.1.0\n",
    )
    h.install_release(
        "v0.2.0",
        caddyfile="# caddy v0.2.0\n",
        seaweed_entrypoint="#!/bin/sh\n# seaweed v0.2.0\n",
    )

    up_res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")
    assert up_res.returncode == 0, up_res.stderr

    ps_res = h.run("compose.sh", "ps", from_release="v0.2.0")
    assert ps_res.returncode == 0, ps_res.stderr

    rb_res = h.run("deploy.sh", "rollback", from_release="v0.2.0")
    assert rb_res.returncode == 0, rb_res.stderr

    up_calls = [c for c in h.calls("docker") if c["argv"][:1] == ["compose"] and "up" in c["argv"]]
    assert len(up_calls) == 2
    v2_env = up_calls[0]["env"]
    v1_env = up_calls[1]["env"]
    assert len(v2_env["STREAMHOUSE_CADDY_CONFIG_SHA256"]) == 64
    assert len(v1_env["STREAMHOUSE_CADDY_CONFIG_SHA256"]) == 64
    assert v2_env["STREAMHOUSE_CADDY_CONFIG_SHA256"] != v1_env["STREAMHOUSE_CADDY_CONFIG_SHA256"]
    assert (
        v2_env["STREAMHOUSE_SEAWEEDFS_CONFIG_SHA256"]
        != v1_env["STREAMHOUSE_SEAWEEDFS_CONFIG_SHA256"]
    )

    ps_call = next(
        c for c in h.calls("docker") if c["argv"][:1] == ["compose"] and c["argv"][-1:] == ["ps"]
    )
    assert (
        ps_call["env"]["STREAMHOUSE_CADDY_CONFIG_SHA256"]
        == (v2_env["STREAMHOUSE_CADDY_CONFIG_SHA256"])
    )


def test_ssh_wrappers_forward_ssh_opts_when_set(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    fake_repo = tmp_path / "repo"
    fake_repo.mkdir()
    h.set_config(
        {
            "git_toplevel": str(fake_repo),
            "ssh_gate_passthrough": str(ROOT / "deploy" / "ssh" / "ssh-gate.sh"),
        }
    )
    ext_env = h._write_env(tmp_path / "outside.env")
    key_path = str(tmp_path / "streamhouse_admin")
    ssh_opts = {"SSH_OPTS": f"-i {key_path} -p 2222"}

    boot = h.run("bootstrap.sh", "--env-only", "203.0.113.10", str(ext_env), extra_env=ssh_opts)
    assert boot.returncode == 0, boot.stderr

    images_file = tmp_path / "images-v1.2.3.env"
    images_file.write_text(_format_images_env("v1.2.3"), encoding="utf-8")
    sync = h.run("sync.sh", "203.0.113.10", "v1.2.3", str(images_file), extra_env=ssh_opts)
    assert sync.returncode == 0, sync.stderr

    ssh_calls = h.calls("ssh")
    assert len(ssh_calls) == 2
    for call in ssh_calls:
        assert call["argv"][:4] == ["-i", key_path, "-p", "2222"]


def test_deploy_loads_the_digests_of_the_release(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    custom_digests = {
        "app": "sha256:" + ("a" * 64),
        "spark": "sha256:" + ("b" * 64),
        "airflow": "sha256:" + ("c" * 64),
    }
    h.install_release("v0.2.0", images_env=_format_images_env("v0.2.0", custom_digests))

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 0, res.stderr
    up_call = next(
        c for c in h.calls("docker") if c["argv"][:1] == ["compose"] and "up" in c["argv"]
    )
    assert up_call["env"]["STREAMHOUSE_APP_DIGEST"] == custom_digests["app"]
    assert up_call["env"]["STREAMHOUSE_SPARK_DIGEST"] == custom_digests["spark"]
    assert up_call["env"]["STREAMHOUSE_AIRFLOW_DIGEST"] == custom_digests["airflow"]


@pytest.mark.parametrize(
    ("case_id", "images_env"),
    [
        ("missing", None),
        ("extra_key", _format_images_env("v0.2.0") + "FOO=bar\n"),
        ("wrong_tag", _format_images_env("v0.0.9")),
        (
            "bad_digest",
            "STREAMHOUSE_RELEASE_TAG=v0.2.0\n"
            "STREAMHOUSE_APP_DIGEST=sha256:abc\n"
            + "STREAMHOUSE_SPARK_DIGEST=sha256:"
            + ("2" * 64)
            + "\n"
            + "STREAMHOUSE_AIRFLOW_DIGEST=sha256:"
            + ("3" * 64)
            + "\n",
        ),
    ],
)
def test_a_release_without_valid_digests_exits_4(
    tmp_path: Path, case_id: str, images_env: str | None
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0", images_env=images_env)

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 4, case_id
    up_calls = [c for c in h.calls("docker") if c["argv"][:1] == ["compose"] and "up" in c["argv"]]
    assert up_calls == []


def test_the_release_refs_carry_the_digests(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    rel = h.install_release("v0.2.0")
    digests = _default_digests_for("v0.2.0")

    env = {
        "PATH": f"{FAKES_BIN}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "STREAMHOUSE_DEPLOY_ROOT": str(h.deploy_root),
    }
    proc = subprocess.run(
        [
            "/bin/bash",
            "-c",
            'source "$1" && release_image_refs "$2"',
            "bash",
            str(DEPLOY_SCRIPTS / "lib.sh"),
            str(rel),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.splitlines() == [
        f"ghcr.io/jaisato/streamhouse-app:v0.2.0@{digests['app']}",
        f"ghcr.io/jaisato/streamhouse-spark:v0.2.0@{digests['spark']}",
        f"ghcr.io/jaisato/streamhouse-airflow:v0.2.0@{digests['airflow']}",
    ]


def test_deploy_survives_the_loss_of_its_ssh_session(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    rel_v2 = h.install_release("v0.2.0")
    h.set_config({"up_sleep_s": 2.0})

    env = {
        "PATH": f"{FAKES_BIN}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "HOME": str(tmp_path),
        "STREAMHOUSE_DEPLOY_ROOT": str(h.deploy_root),
        "STREAMHOUSE_BACKUP_ROOT": str(h.backup_root),
        "STREAMHOUSE_HEALTH_TIMEOUT_S": "0",
        "STREAMHOUSE_READY_TIMEOUT_S": "0",
        "FAKE_LOG": str(h.log_file),
        "FAKE_SCRIPT": str(h.cfg_file),
    }
    parent = subprocess.Popen(
        ["/bin/bash", str(rel_v2 / "deploy" / "scripts" / "deploy.sh"), "v0.2.0"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    time.sleep(0.5)
    parent.kill()
    parent.wait(timeout=5)

    deadline = time.monotonic() + 15.0
    deployed_file = h.deploy_root / ".deployed-tag"
    while time.monotonic() < deadline:
        if (
            deployed_file.is_file()
            and deployed_file.read_text(encoding="utf-8").strip() == "v0.2.0"
        ):
            break
        time.sleep(0.1)

    assert deployed_file.read_text(encoding="utf-8").strip() == "v0.2.0"
    logs = sorted((h.deploy_root / "logs").glob("deploy-*-v0.2.0*.log"))
    assert logs
    log_lines = [line for line in logs[-1].read_text(encoding="utf-8").splitlines() if line.strip()]
    assert log_lines[-1] == "Versión v0.2.0 desplegada y verificada"


def test_deploy_exit_code_reaches_the_ssh_session(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")
    h.set_config({"fail_ready_tags": ["v0.2.0"]})

    bad_ready = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")
    assert bad_ready.returncode == 1

    lock_path = h.deploy_root / ".lock"
    with lock_path.open("w", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            busy = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")
            assert busy.returncode == 6
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def test_status_shows_the_digests_in_use(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")
    assert h.run("deploy.sh", "v0.2.0", from_release="v0.2.0").returncode == 0

    status = h.run("status.sh", from_release="v0.2.0")
    assert status.returncode == 0, status.stderr
    d1 = _default_digests_for("v0.1.0")
    d2 = _default_digests_for("v0.2.0")
    for digest in (*d2.values(), *d1.values()):
        assert digest in status.stdout
    assert str(h.deploy_root / "logs" / "deploy-") in status.stdout


def test_deploy_pulls_the_new_release_before_stopping_the_driver(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    rel_v2 = h.install_release("v0.2.0")

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 0, res.stdout + res.stderr
    assert _compose_steps(h) == [("pull", "v0.2.0"), ("stop", "v0.1.0"), ("up", "v0.2.0")]
    pull_call = next(
        c
        for c in h.calls("docker")
        if c["argv"][:1] == ["compose"] and _compose_subcommand(c["argv"]) == "pull"
    )
    assert pull_call["env"]["COMPOSE_FILE"] == (
        f"{rel_v2 / 'compose.yaml'}:{rel_v2 / 'compose.prod.yaml'}"
    )
    assert pull_call["env"]["STREAMHOUSE_APP_DIGEST"] == _default_digests_for("v0.2.0")["app"]


def test_a_failed_pull_exits_4_and_touches_nothing(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")
    # A server where v0.1.0 is deployed already has its state directory, with the backup's marker.
    state_dir = h.deploy_root / "state"
    state_dir.mkdir(mode=0o755)
    marker = state_dir / "backup.json"
    marker.write_text('{"snapshot":"2001-09-09"}\n', encoding="utf-8")
    os.utime(marker, (1_000_000_100, 1_000_000_100))
    os.utime(state_dir, (1_000_000_000, 1_000_000_000))
    h.set_config({"fail_pull_tags": ["v0.2.0"]})

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 4, res.stdout + res.stderr
    assert _compose_steps(h) == [("pull", "v0.2.0")]
    assert _current_tag(h) == "v0.1.0"
    assert _read_tag_file(h, ".deployed-tag") == "v0.1.0"
    assert not (h.deploy_root / ".previous-tag").exists()
    assert [p.name for p in state_dir.iterdir()] == ["backup.json"]
    assert state_dir.stat().st_mtime == 1_000_000_000
    assert marker.stat().st_mtime == 1_000_000_100
    assert "no se pudieron descargar las imágenes de v0.2.0" in (res.stdout + res.stderr).lower()


def test_a_first_deploy_whose_pull_fails_leaves_no_current_and_an_empty_state_directory(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.set_config({"fail_pull_tags": ["v0.1.0"]})
    state_dir = h.deploy_root / "state"

    res = h.run("deploy.sh", "v0.1.0", from_release="v0.1.0", umask=0o077)

    assert res.returncode == 4, res.stdout + res.stderr
    current = h.deploy_root / "current"
    assert not current.exists()
    assert not current.is_symlink()
    assert not (h.deploy_root / ".deployed-tag").exists()
    # The state directory is checked, and so created, before the download: nothing was running.
    assert state_dir.is_dir()
    assert list(state_dir.iterdir()) == []
    assert stat.S_IMODE(state_dir.stat().st_mode) == 0o755


def test_the_automatic_rollback_never_pulls(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True, deployed=True)
    h.install_release("v0.2.0")
    h.set_config({"fail_ready_tags": ["v0.2.0"], "fail_pull_tags": ["v0.1.0"]})

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 1, res.stdout + res.stderr
    assert _compose_steps(h) == [
        ("pull", "v0.2.0"),
        ("stop", "v0.1.0"),
        ("up", "v0.2.0"),
        ("stop", "v0.2.0"),
        ("up", "v0.1.0"),
    ]
    assert _current_tag(h) == "v0.1.0"
    assert _read_tag_file(h, ".deployed-tag") == "v0.1.0"


def test_a_manual_rollback_never_pulls(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, deployed=True, previous="v0.1.0")
    h.set_config({"fail_pull_tags": ["v0.1.0", "v0.2.0"]})

    res = h.run("deploy.sh", "rollback", from_release="v0.2.0")

    assert res.returncode == 0, res.stdout + res.stderr
    assert _compose_steps(h) == [("stop", "v0.2.0"), ("up", "v0.1.0")]


def test_a_failed_manual_rollback_returns_to_the_last_verified_release(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, deployed=True, previous="v0.1.0")
    h.set_config({"fail_ready_tags": ["v0.1.0"]})

    res = h.run("deploy.sh", "rollback", from_release="v0.2.0")

    assert res.returncode == 1, res.stdout + res.stderr
    assert _compose_steps(h) == [
        ("stop", "v0.2.0"),
        ("up", "v0.1.0"),
        ("stop", "v0.1.0"),
        ("up", "v0.2.0"),
    ]
    assert _current_tag(h) == "v0.2.0"
    assert _read_tag_file(h, ".deployed-tag") == "v0.2.0"
    assert _read_tag_file(h, ".previous-tag") == "v0.1.0"


def test_a_manual_rollback_that_cannot_return_exits_3_with_current_where_it_was(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, deployed=True, previous="v0.1.0")
    h.set_config({"fail_ready_tags": ["v0.1.0", "v0.2.0"]})

    res = h.run("deploy.sh", "rollback", from_release="v0.2.0")

    assert res.returncode == 3, res.stdout + res.stderr
    assert _current_tag(h) == "v0.2.0"
    assert _read_tag_file(h, ".deployed-tag") == "v0.2.0"


def test_a_rollback_without_a_verified_release_exits_4_and_touches_nothing(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    h.install_release("v0.2.0", make_current=True, previous="v0.1.0")

    res = h.run("deploy.sh", "rollback", from_release="v0.2.0")

    assert res.returncode == 4, res.stdout + res.stderr
    assert _compose_steps(h) == []
    assert _current_tag(h) == "v0.2.0"
    assert not (h.deploy_root / ".deployed-tag").exists()
    assert "versión verificada" in (res.stdout + res.stderr).lower()


def test_deploy_stops_the_driver_under_current_even_without_a_deployed_tag(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release("v0.1.0", make_current=True)
    h.install_release("v0.2.0")

    res = h.run("deploy.sh", "v0.2.0", from_release="v0.2.0")

    assert res.returncode == 0, res.stdout + res.stderr
    assert _compose_steps(h) == [("pull", "v0.2.0"), ("stop", "v0.1.0"), ("up", "v0.2.0")]


def _install_an_interrupted_deploy(h: Harness) -> None:
    """``.deployed-tag`` says v0.1.0 but the worker died after pointing ``current`` at v0.2.0."""
    h.install_release("v0.1.0", deployed=True)
    h.install_release("v0.2.0", make_current=True)


def test_a_deploy_after_an_interrupted_one_returns_to_the_last_verified_release(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    _install_an_interrupted_deploy(h)
    h.install_release("v0.3.0")
    h.set_config({"fail_ready_tags": ["v0.3.0"]})

    res = h.run("deploy.sh", "v0.3.0", from_release="v0.3.0")

    assert res.returncode == 1, res.stdout + res.stderr
    assert _compose_steps(h) == [
        ("pull", "v0.3.0"),
        ("stop", "v0.2.0"),
        ("up", "v0.3.0"),
        ("stop", "v0.3.0"),
        ("up", "v0.1.0"),
    ]
    assert _current_tag(h) == "v0.1.0"
    assert _read_tag_file(h, ".deployed-tag") == "v0.1.0"


def test_status_and_compose_work_while_current_and_the_deployed_tag_differ(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    _install_an_interrupted_deploy(h)

    ps = h.run("compose.sh", "ps", from_release="v0.2.0")

    assert ps.returncode == 0, ps.stderr
    docker_calls = h.calls("docker")
    assert len(docker_calls) == 1
    assert docker_calls[0]["env"]["IMAGE_TAG"] == "v0.2.0"
    assert "Aviso: current apunta a v0.2.0 y .deployed-tag dice v0.1.0; se usa v0.2.0" in ps.stderr

    status = h.run("status.sh", from_release="v0.2.0")

    assert status.returncode == 0, status.stderr
    assert "Aviso: current apunta a v0.2.0" in status.stdout
    assert "=== Servicios" in status.stdout
    assert "=== Última copia nocturna" in status.stdout


def test_status_reports_to_the_end_when_the_release_under_current_is_broken(
    tmp_path: Path,
) -> None:
    h = Harness(tmp_path)
    h.install_release(
        "v0.1.0",
        make_current=True,
        deployed=True,
        images_env="STREAMHOUSE_RELEASE_TAG=v0.1.0\n",
    )

    res = h.run("status.sh", from_release="v0.1.0")

    assert res.returncode == 0, res.stderr
    assert "=== Servicios" in res.stdout
    assert "=== Uso de disco" in res.stdout
    assert "=== Última copia nocturna" in res.stdout
    assert h.calls("docker") == []


def test_backup_runs_after_an_interrupted_deploy_and_says_so(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    _install_an_interrupted_deploy(h)

    res = h.run("backup.sh", from_release="v0.2.0")

    assert res.returncode == 0, res.stderr
    assert "Aviso: current apunta a v0.2.0" in res.stderr
    compose_calls = [c for c in h.calls("docker") if c["argv"][:1] == ["compose"]]
    assert compose_calls
    assert {c["env"].get("IMAGE_TAG") for c in compose_calls} == {"v0.2.0"}


def test_backup_takes_the_lock_before_checking_the_deployment(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    # `current` points at a release whose digests are broken: checking it exits 4.
    h.install_release(
        "v0.1.0",
        make_current=True,
        deployed=True,
        images_env="STREAMHOUSE_RELEASE_TAG=v0.1.0\n",
    )

    lock_path = h.deploy_root / ".lock"
    with lock_path.open("w", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            res = h.run(
                "backup.sh",
                from_release="v0.1.0",
                extra_env={"STREAMHOUSE_LOCK_WAIT_S": "1"},
            )
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
    unlocked = h.run("backup.sh", from_release="v0.1.0")

    assert res.returncode == 6, res.stdout + res.stderr
    assert unlocked.returncode == 4, unlocked.stdout + unlocked.stderr
    assert h.calls("docker") == []


def test_every_script_runs_compose_with_the_state_directory_of_the_deploy(
    tmp_path: Path,
) -> None:
    # The driver's mount comes from this variable: another value in any script would make Compose
    # recreate `streaming` with a different host directory.
    h = Harness(tmp_path)
    h.install_release("v0.1.0")
    # Yesterday's, not a fixed day: backup.sh runs before restore.sh and purges, by the real
    # clock, the copies of more than seven days ago.
    backup_day = (dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)).isoformat()
    _prepare_backup_for_restore(h, backup_day)
    runs = [
        ("deploy.sh", "v0.1.0"),
        ("compose.sh", "ps"),
        ("status.sh",),
        ("backup.sh",),
        ("restore.sh", backup_day, "--yes"),
    ]

    state_dirs_by_script: dict[str, set[str | None]] = {}
    for script, *args in runs:
        seen = len(h.calls("docker"))
        res = h.run(script, *args, from_release="v0.1.0")
        assert res.returncode == 0, f"{script}: {res.stdout}{res.stderr}"
        state_dirs_by_script[script] = {
            c["env"].get("STREAMHOUSE_STATE_DIR")
            for c in h.calls("docker")[seen:]
            if c["argv"][:1] == ["compose"]
        }

    expected = {str(h.deploy_root / "state")}
    assert state_dirs_by_script == {script: expected for script, *_ in runs}
