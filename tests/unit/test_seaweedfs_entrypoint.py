"""Unit tests for ``deploy/seaweedfs/entrypoint.sh`` using a fake ``entrypoint.sh`` on ``PATH``."""

from __future__ import annotations

import json
import os
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy" / "seaweedfs" / "entrypoint.sh"

FAKE_SEAWEED_ENTRYPOINT = """\
#!/bin/sh
set -eu
printf '%s\\n' "$@" > "$FAKE_ARGS_OUT"
"""


def _run_entrypoint(
    tmp_path: Path,
    env: dict[str, str],
    extra_args: tuple[str, ...] = (),
) -> tuple[subprocess.CompletedProcess[str], Path, Path]:
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_entry = fake_bin / "entrypoint.sh"
    fake_entry.write_text(FAKE_SEAWEED_ENTRYPOINT, encoding="utf-8")
    fake_entry.chmod(0o755)

    config_dir = tmp_path / "seaweed-conf"
    args_out = tmp_path / "args.txt"
    run_env = {
        "PATH": f"{fake_bin}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "SEAWEEDFS_ENTRYPOINT": str(fake_entry),
        "SEAWEEDFS_CONFIG_DIR": str(config_dir),
        "FAKE_ARGS_OUT": str(args_out),
        **env,
    }
    proc = subprocess.run(
        ["/bin/sh", str(SCRIPT), *extra_args],
        env=run_env,
        capture_output=True,
        text=True,
        check=False,
    )
    return proc, config_dir / "s3.json", args_out


def test_without_extra_pairs_generates_single_admin_identity_with_0600_mode(
    tmp_path: Path,
) -> None:
    proc, s3_json, args_out = _run_entrypoint(
        tmp_path,
        {
            "STREAMHOUSE_S3_ACCESS_KEY": "adminKey123",
            "STREAMHOUSE_S3_SECRET_KEY": "adminSecret456",
        },
        extra_args=("-dir=/data",),
    )

    assert proc.returncode == 0, proc.stderr
    assert stat.S_IMODE(s3_json.stat().st_mode) == 0o600
    payload = json.loads(s3_json.read_text(encoding="utf-8"))
    assert payload == {
        "identities": [
            {
                "name": "streamhouse",
                "credentials": [{"accessKey": "adminKey123", "secretKey": "adminSecret456"}],
                "actions": ["Admin", "Read", "List", "Tagging", "Write"],
            }
        ]
    }
    assert args_out.read_text(encoding="utf-8").splitlines() == [
        "server",
        "-s3",
        "-s3.port=8333",
        f"-s3.config={s3_json}",
        "-ip=127.0.0.1",
        "-ip.bind=127.0.0.1",
        "-s3.ip.bind=0.0.0.0",
        "-s3.port.iceberg=0",
        "-s3.port.lance=0",
        "-dir=/data",
    ]


def test_with_all_five_pairs_generates_six_identities_with_exact_bucket_actions(
    tmp_path: Path,
) -> None:
    proc, s3_json, _ = _run_entrypoint(
        tmp_path,
        {
            "STREAMHOUSE_S3_ACCESS_KEY": "adminKey123",
            "STREAMHOUSE_S3_SECRET_KEY": "adminSecret456",
            "STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY": "lakeKey1",
            "STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY": "lakeSec1",
            "STREAMHOUSE_S3_API_ACCESS_KEY": "apiKey1",
            "STREAMHOUSE_S3_API_SECRET_KEY": "apiSec1",
            "STREAMHOUSE_S3_SIGNER_ACCESS_KEY": "sigKey1",
            "STREAMHOUSE_S3_SIGNER_SECRET_KEY": "sigSec1",
            "STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY": "dashKey1",
            "STREAMHOUSE_S3_DASHBOARD_SECRET_KEY": "dashSec1",
            "STREAMHOUSE_S3_TASKS_ACCESS_KEY": "taskKey1",
            "STREAMHOUSE_S3_TASKS_SECRET_KEY": "taskSec1",
        },
    )

    assert proc.returncode == 0, proc.stderr
    assert stat.S_IMODE(s3_json.stat().st_mode) == 0o600
    identities = {
        item["name"]: item for item in json.loads(s3_json.read_text(encoding="utf-8"))["identities"]
    }
    assert list(identities) == [
        "streamhouse",
        "lakehouse",
        "api",
        "signer",
        "dashboard",
        "tasks",
    ]
    assert identities["lakehouse"]["actions"] == [
        "Read:lakehouse",
        "Write:lakehouse",
        "List:lakehouse",
    ]
    assert identities["api"]["actions"] == [
        "Read:lakehouse",
        "List:lakehouse",
        "Read:quality",
        "List:quality",
        "Read:exports",
        "Write:exports",
        "List:exports",
    ]
    assert identities["signer"]["actions"] == ["Read:exports"]
    assert identities["dashboard"]["actions"] == [
        "Read:lakehouse",
        "List:lakehouse",
        "Read:quality",
        "List:quality",
    ]
    assert identities["tasks"]["actions"] == [
        "Read:lakehouse",
        "Write:lakehouse",
        "List:lakehouse",
        "Read:quality",
        "Write:quality",
        "List:quality",
        "Read:exports",
        "Write:exports",
        "List:exports",
    ]


@pytest.mark.parametrize(
    ("present_var", "missing_var"),
    [
        ("STREAMHOUSE_S3_API_ACCESS_KEY", "STREAMHOUSE_S3_API_SECRET_KEY"),
        ("STREAMHOUSE_S3_SIGNER_SECRET_KEY", "STREAMHOUSE_S3_SIGNER_ACCESS_KEY"),
        ("STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY", "STREAMHOUSE_S3_DASHBOARD_SECRET_KEY"),
        ("STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY", "STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY"),
        ("STREAMHOUSE_S3_TASKS_ACCESS_KEY", "STREAMHOUSE_S3_TASKS_SECRET_KEY"),
    ],
)
def test_half_pair_exits_with_one_and_names_the_missing_variable(
    tmp_path: Path,
    present_var: str,
    missing_var: str,
) -> None:
    proc, s3_json, _ = _run_entrypoint(
        tmp_path,
        {
            "STREAMHOUSE_S3_ACCESS_KEY": "adminKey123",
            "STREAMHOUSE_S3_SECRET_KEY": "adminSecret456",
            present_var: "onlyHalfDefined123",
        },
    )

    assert proc.returncode == 1
    assert missing_var in proc.stderr
    assert not s3_json.exists()


@pytest.mark.parametrize(
    ("bad_env", "expected_var"),
    [
        (
            {
                "STREAMHOUSE_S3_ACCESS_KEY": "bad-admin-key!",
                "STREAMHOUSE_S3_SECRET_KEY": "adminSecret456",
            },
            "STREAMHOUSE_S3_ACCESS_KEY",
        ),
        (
            {
                "STREAMHOUSE_S3_ACCESS_KEY": "adminKey123",
                "STREAMHOUSE_S3_SECRET_KEY": "adminSecret456",
                "STREAMHOUSE_S3_SIGNER_ACCESS_KEY": "signerKey123",
                "STREAMHOUSE_S3_SIGNER_SECRET_KEY": 'signer"quote',
            },
            "STREAMHOUSE_S3_SIGNER_SECRET_KEY",
        ),
    ],
)
def test_non_alphanumeric_key_exits_with_one(
    tmp_path: Path,
    bad_env: dict[str, str],
    expected_var: str,
) -> None:
    proc, s3_json, _ = _run_entrypoint(tmp_path, bad_env)

    assert proc.returncode == 1
    assert expected_var in proc.stderr
    assert not s3_json.exists()
