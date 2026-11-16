from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "local-release.sh"
FAKES_BIN = ROOT / "tests" / "unit" / "fakes" / "bin"

DIGEST_APP = "sha256:" + ("a" * 64)
DIGEST_SPARK = "sha256:" + ("b" * 64)
DIGEST_AIRFLOW = "sha256:" + ("c" * 64)

FAKE_DOCKER = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

log = Path(os.environ["FAKE_LOG"])
with log.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"tool": "docker", "argv": sys.argv[1:]}) + "\\n")

cfg = json.loads(Path(os.environ["FAKE_SCRIPT"]).read_text(encoding="utf-8"))
argv = sys.argv[1:]

if argv[:1] in (["tag"], ["push"]):
    raise SystemExit(0)

if argv[:2] == ["image", "inspect"]:
    ref = argv[-1]
    repo_digests = cfg["repo_digests"][ref]
    sys.stdout.write(json.dumps(repo_digests) + "\\n")
    raise SystemExit(0)

raise SystemExit(1)
"""


def test_local_release_pushes_tags_and_packs_digests(tmp_path: Path) -> None:
    assert SCRIPT.is_file(), "scripts/local-release.sh does not exist yet"

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker_bin = bin_dir / "docker"
    docker_bin.write_text(FAKE_DOCKER, encoding="utf-8")
    docker_bin.chmod(docker_bin.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    shutil.copy2(FAKES_BIN / "git", bin_dir / "git")

    cfg_path = tmp_path / "cfg.json"
    cfg_path.write_text(
        json.dumps(
            {
                "repo_digests": {
                    "127.0.0.1:15000/streamhouse-app:v0.0.2": [
                        f"127.0.0.1:15000/streamhouse-app@{DIGEST_APP}"
                    ],
                    "127.0.0.1:15000/streamhouse-spark:v0.0.2": [
                        f"127.0.0.1:15000/streamhouse-spark@{DIGEST_SPARK}"
                    ],
                    "127.0.0.1:15000/streamhouse-airflow:v0.0.2": [
                        f"127.0.0.1:15000/streamhouse-airflow@{DIGEST_AIRFLOW}"
                    ],
                }
            }
        ),
        encoding="utf-8",
    )
    log_path = tmp_path / "fake.jsonl"
    out_dir = tmp_path / "out"

    env = {
        "PATH": f"{bin_dir}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "FAKE_SCRIPT": str(cfg_path),
        "FAKE_LOG": str(log_path),
    }
    res = subprocess.run(
        [
            "/bin/bash",
            str(SCRIPT),
            "v0.0.2",
            "streamhouse-e2e-app:v0.0.2",
            "streamhouse-e2e-spark:v0.0.2",
            "streamhouse-e2e-airflow:v0.0.2",
            "127.0.0.1:15000",
            str(out_dir),
        ],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert res.returncode == 0, res.stderr
    calls = [
        json.loads(line)["argv"]
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if json.loads(line)["tool"] == "docker"
    ]
    pushed = [c[1] for c in calls if c[:1] == ["push"]]
    assert pushed == [
        "127.0.0.1:15000/streamhouse-app:v0.0.2",
        "127.0.0.1:15000/streamhouse-spark:v0.0.2",
        "127.0.0.1:15000/streamhouse-airflow:v0.0.2",
    ]

    expected_env = (
        "STREAMHOUSE_RELEASE_TAG=v0.0.2\n"
        f"STREAMHOUSE_APP_DIGEST={DIGEST_APP}\n"
        f"STREAMHOUSE_SPARK_DIGEST={DIGEST_SPARK}\n"
        f"STREAMHOUSE_AIRFLOW_DIGEST={DIGEST_AIRFLOW}\n"
    )
    images_env_path = out_dir / "images-v0.0.2.env"
    assert images_env_path.read_text(encoding="utf-8") == expected_env

    tar_path = out_dir / "v0.0.2.tar"
    assert tar_path.is_file()
    with tarfile.open(tar_path, "r") as tf:
        extracted = tf.extractfile("deploy/images.env")
        assert extracted is not None
        assert extracted.read().decode("utf-8") == expected_env
