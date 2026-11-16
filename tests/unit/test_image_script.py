from __future__ import annotations

import json
import os
import re
import shutil
import stat
import subprocess
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "image.sh"

BUILDKIT_IMAGE = (
    "moby/buildkit:v0.34.2@sha256:c5f8862f52499773af85bc07695b2379ef08e8002352b0df2c4864c91d78dabe"
)
SBOM_GENERATOR = (
    "docker/buildkit-syft-scanner:1.12.1"
    "@sha256:873a7458c3c8ac8e32c7b796c10e1600b07b963d2aa000a72a2d97aaaa2d6315"
)

FAKE_GIT_SHA = "a" * 40
FAKE_GIT_EPOCH = "1763251200"

DIGEST_PUSHED = "sha256:" + ("1" * 64)
DIGEST_MANIFEST = "sha256:" + ("2" * 64)
DIGEST_ATTEST = "sha256:" + ("3" * 64)
DIGEST_CONFIG = "sha256:" + ("4" * 64)
DIGEST_SPARK = "sha256:" + ("5" * 64)
DIGEST_AIRFLOW = "sha256:" + ("6" * 64)

FAKE_GIT = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

log = os.environ.get("FAKE_LOG", "")
if log:
    with Path(log).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"tool": "git", "argv": sys.argv[1:]}) + "\\n")

cfg = json.loads(Path(os.environ["FAKE_SCRIPT"]).read_text(encoding="utf-8"))
argv = sys.argv[1:]
if argv == ["rev-parse", "HEAD"]:
    sys.stdout.write(cfg.get("git_sha", "") + "\\n")
    raise SystemExit(0)
if argv == ["log", "-1", "--format=%ct", "HEAD"]:
    sys.stdout.write(cfg.get("git_epoch", "") + "\\n")
    raise SystemExit(0)
raise SystemExit(1)
"""

FAKE_DOCKER = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

log = os.environ.get("FAKE_LOG", "")
if log:
    with Path(log).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"tool": "docker", "argv": sys.argv[1:]}) + "\\n")

cfg = json.loads(Path(os.environ["FAKE_SCRIPT"]).read_text(encoding="utf-8"))
argv = sys.argv[1:]

if argv[:2] == ["buildx", "inspect"]:
    raise SystemExit(0 if cfg.get("builder_exists", True) else 1)

if argv[:2] == ["buildx", "create"]:
    raise SystemExit(0)

if argv[:2] == ["buildx", "build"]:
    if "--metadata-file" in argv:
        idx = argv.index("--metadata-file")
        meta_path = Path(argv[idx + 1])
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        meta_path.write_text(
            json.dumps({"containerimage.digest": cfg["pushed_digest"]}),
            encoding="utf-8",
        )
    raise SystemExit(int(cfg.get("build_rc", 0)))

if argv[:2] == ["image", "inspect"]:
    scanned = cfg.get("scanned_id", "")
    if not scanned:
        raise SystemExit(1)
    sys.stdout.write(scanned + "\\n")
    raise SystemExit(0)

if argv[:3] == ["buildx", "imagetools", "inspect"]:
    rest = argv[3:]
    target = rest[-1]
    if "--raw" in rest:
        raw_map = cfg.get("raw_by_ref", {})
        if target not in raw_map:
            sys.stderr.write(f"missing raw ref {target}\\n")
            raise SystemExit(1)
        sys.stdout.write(json.dumps(raw_map[target]))
        raise SystemExit(0)
    if "--format" in rest:
        digests = cfg.get("tag_digests", {})
        if target not in digests:
            sys.stderr.write(f"manifest unknown: {target}\\n")
            raise SystemExit(1)
        sys.stdout.write(json.dumps(digests[target]) + "\\n")
        raise SystemExit(0)

raise SystemExit(1)
"""


def _write_exec(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _setup_workspace(tmp_path: Path, config: dict[str, Any]) -> tuple[Path, Path, dict[str, str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(parents=True)
    _write_exec(bin_dir / "git", FAKE_GIT)
    _write_exec(bin_dir / "docker", FAKE_DOCKER)

    repo_dir = tmp_path / "repo"
    (repo_dir / "scripts").mkdir(parents=True)
    (repo_dir / "Dockerfile").symlink_to(ROOT / "Dockerfile")
    (repo_dir / "docker").symlink_to(ROOT / "docker")
    (repo_dir / "scripts" / "release.py").symlink_to(ROOT / "scripts" / "release.py")
    if SCRIPT.exists():
        shutil.copy2(SCRIPT, repo_dir / "scripts" / "image.sh")

    cfg = {
        "git_sha": FAKE_GIT_SHA,
        "git_epoch": FAKE_GIT_EPOCH,
        "builder_exists": True,
        "pushed_digest": DIGEST_PUSHED,
        "scanned_id": DIGEST_CONFIG,
        "tag_digests": {
            "ghcr.io/jaisato/streamhouse-app:v0.1.0": DIGEST_PUSHED,
            "ghcr.io/jaisato/streamhouse-spark:v0.1.0": DIGEST_SPARK,
            "ghcr.io/jaisato/streamhouse-airflow:v0.1.0": DIGEST_AIRFLOW,
        },
        "raw_by_ref": {
            f"ghcr.io/jaisato/streamhouse-app@{DIGEST_PUSHED}": {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.index.v1+json",
                "manifests": [
                    {
                        "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "digest": DIGEST_MANIFEST,
                        "size": 1234,
                        "platform": {"os": "linux", "architecture": "amd64"},
                    },
                    {
                        "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "digest": DIGEST_ATTEST,
                        "size": 567,
                        "platform": {"os": "unknown", "architecture": "unknown"},
                        "annotations": {"vnd.docker.reference.type": "attestation-manifest"},
                    },
                ],
            },
            f"ghcr.io/jaisato/streamhouse-app@{DIGEST_MANIFEST}": {
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "config": {
                    "mediaType": "application/vnd.oci.image.config.v1+json",
                    "digest": DIGEST_CONFIG,
                    "size": 789,
                },
                "layers": [],
            },
        },
    }
    cfg.update(config)

    cfg_path = tmp_path / "fake.json"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
    log_path = tmp_path / "fake.log"

    clean_env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("STREAMHOUSE_")
    }
    clean_env["PATH"] = f"{bin_dir}:{os.environ.get('PATH', '')}"
    clean_env["FAKE_SCRIPT"] = str(cfg_path)
    clean_env["FAKE_LOG"] = str(log_path)
    return repo_dir, log_path, clean_env


def _run_image(
    repo_dir: Path,
    env: dict[str, str],
    *args: str,
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    script_path = repo_dir / "scripts" / "image.sh"
    assert script_path.is_file(), "scripts/image.sh does not exist yet"
    merged_env = dict(env)
    if extra_env:
        merged_env.update(extra_env)
    return subprocess.run(
        [str(script_path), *args],
        cwd=repo_dir,
        env=merged_env,
        capture_output=True,
        text=True,
        check=False,
    )


def _read_calls(log_path: Path, tool: str | None = None) -> list[list[str]]:
    if not log_path.is_file():
        return []
    rows = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line]
    return [row["argv"] for row in rows if tool is None or row["tool"] == tool]


def _parse_versions_env() -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in (ROOT / "docker" / "versions.env").read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            key, val = line.split("=", 1)
            values[key] = val
    return values


def _extract_build_args(argv: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for idx, token in enumerate(argv[:-1]):
        if token == "--build-arg":
            key, val = argv[idx + 1].split("=", 1)
            out[key] = val
    return out


def test_build_loads_the_spark_image_with_the_versions_of_versions_env(tmp_path: Path) -> None:
    repo_dir, log_path, env = _setup_workspace(tmp_path, {})

    proc = _run_image(repo_dir, env, "build", "spark", "scan")

    assert proc.returncode == 0, proc.stderr
    docker_calls = _read_calls(log_path, "docker")
    build_call = next(c for c in docker_calls if c[:2] == ["buildx", "build"])
    joined = " ".join(build_call)
    assert (
        "buildx build --builder streamhouse-release --platform linux/amd64 "
        "--file docker/spark/Dockerfile --provenance=false --sbom=false --load "
        "--tag streamhouse-spark:scan"
    ) in joined
    assert joined.endswith(" .")

    args = _extract_build_args(build_call)
    assert args["SPARK_IMAGE_TAG"] == "4.1.4-scala2.13-java21-ubuntu"
    assert args["UV_VERSION"] == "0.13.7"
    assert args["VERSION"] == "dev"
    assert args["REVISION"] == FAKE_GIT_SHA
    assert args["SOURCE_DATE_EPOCH"] == FAKE_GIT_EPOCH


@pytest.mark.parametrize(
    ("image", "dockerfile_rel"),
    [
        ("app", "Dockerfile"),
        ("spark", "docker/spark/Dockerfile"),
        ("airflow", "docker/airflow/Dockerfile"),
    ],
)
def test_build_args_cover_every_arg_of_each_dockerfile_found_in_versions_env(
    tmp_path: Path, image: str, dockerfile_rel: str
) -> None:
    versions_env = _parse_versions_env()
    dockerfile_text = (ROOT / dockerfile_rel).read_text(encoding="utf-8")
    dockerfile_args = {
        match.group(1)
        for match in re.finditer(r"^\s*ARG\s+([A-Z0-9_]+)(?:=.*)?$", dockerfile_text, re.M)
    }
    expected_from_versions = dockerfile_args & set(versions_env)
    assert expected_from_versions

    repo_dir, log_path, env = _setup_workspace(tmp_path, {})
    proc = _run_image(repo_dir, env, "build", image, "scan")
    assert proc.returncode == 0, proc.stderr

    build_call = next(c for c in _read_calls(log_path, "docker") if c[:2] == ["buildx", "build"])
    passed_args = _extract_build_args(build_call)
    metadata_keys = {"VERSION", "REVISION", "SOURCE_DATE_EPOCH"}

    assert set(passed_args) - metadata_keys == expected_from_versions
    for key in expected_from_versions:
        assert passed_args[key] == versions_env[key]


@pytest.mark.parametrize(
    ("image", "make_target"),
    [
        ("app", "docker-build"),
        ("spark", "docker-build-spark"),
        ("airflow", "docker-build-airflow"),
    ],
)
def test_the_makefile_passes_the_same_build_args(
    tmp_path: Path, image: str, make_target: str
) -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    recipe_match = re.search(rf"^{make_target}:.*\n((?:\t.*\n)+)", makefile, re.M)
    assert recipe_match is not None
    make_keys = set(re.findall(r'--build-arg "([A-Z0-9_]+)=', recipe_match.group(1)))

    repo_dir, log_path, env = _setup_workspace(tmp_path, {})
    proc = _run_image(repo_dir, env, "build", image, "scan")
    assert proc.returncode == 0, proc.stderr

    build_call = next(c for c in _read_calls(log_path, "docker") if c[:2] == ["buildx", "build"])
    script_keys = set(_extract_build_args(build_call)) - {"SOURCE_DATE_EPOCH"}
    assert script_keys == make_keys


def test_publish_attaches_provenance_and_sbom_and_records_the_digest(tmp_path: Path) -> None:
    repo_dir, log_path, env = _setup_workspace(tmp_path, {})

    proc = _run_image(repo_dir, env, "publish", "app", "v0.1.0", "ghcr.io/jaisato")

    assert proc.returncode == 0, proc.stderr
    build_call = next(c for c in _read_calls(log_path, "docker") if c[:2] == ["buildx", "build"])
    joined = " ".join(build_call)
    assert "--attest type=provenance,mode=max" in joined
    assert f"--attest type=sbom,generator={SBOM_GENERATOR}" in joined
    assert "--push" in build_call
    assert "--metadata-file dist/app.metadata.json" in joined
    assert "--tag ghcr.io/jaisato/streamhouse-app:v0.1.0" in joined

    args = _extract_build_args(build_call)
    assert args["VERSION"] == "0.1.0"
    assert (repo_dir / "dist" / "app.digest").read_text(encoding="utf-8").strip() == DIGEST_PUSHED

    # Docker 29+ containerd image store reports the linux/amd64 manifest digest as {{.Id}}.
    repo_ctrd, _, env_ctrd = _setup_workspace(
        tmp_path / "containerd", {"scanned_id": DIGEST_MANIFEST}
    )
    proc_ctrd = _run_image(repo_ctrd, env_ctrd, "publish", "app", "v0.1.0", "ghcr.io/jaisato")
    assert proc_ctrd.returncode == 0, proc_ctrd.stderr
    assert (
        repo_ctrd / "dist" / "app.digest"
    ).read_text(encoding="utf-8").strip() == DIGEST_PUSHED


def test_publish_fails_when_the_published_config_is_not_the_scanned_one(tmp_path: Path) -> None:
    wrong_scanned = "sha256:" + ("9" * 64)
    repo_dir, _, env = _setup_workspace(tmp_path, {"scanned_id": wrong_scanned})

    proc = _run_image(repo_dir, env, "publish", "app", "v0.1.0", "ghcr.io/jaisato")

    assert proc.returncode == 1
    assert "lo publicado no es lo escaneado" in proc.stderr.lower()
    assert not (repo_dir / "dist" / "app.digest").exists()


def test_publish_fails_when_the_tag_does_not_point_at_the_pushed_digest(tmp_path: Path) -> None:
    other_digest = "sha256:" + ("8" * 64)
    repo_dir, _, env = _setup_workspace(
        tmp_path,
        {"tag_digests": {"ghcr.io/jaisato/streamhouse-app:v0.1.0": other_digest}},
    )

    proc = _run_image(repo_dir, env, "publish", "app", "v0.1.0", "ghcr.io/jaisato")

    assert proc.returncode == 1
    assert "la etiqueta" in proc.stderr.lower()
    assert "no apunta al digest empujado" in proc.stderr.lower()
    assert not (repo_dir / "dist" / "app.digest").exists()


def test_the_builder_is_created_once_with_the_pinned_buildkit(tmp_path: Path) -> None:
    repo_missing, log_missing, env_missing = _setup_workspace(
        tmp_path / "missing", {"builder_exists": False}
    )
    proc_missing = _run_image(
        repo_missing,
        env_missing,
        "build",
        "app",
        "scan",
        extra_env={
            "STREAMHOUSE_BUILDER_NETWORK": "host",
            "STREAMHOUSE_BUILDKITD_CONFIG": "/tmp/buildkitd.toml",
        },
    )
    assert proc_missing.returncode == 0, proc_missing.stderr
    calls_missing = _read_calls(log_missing, "docker")
    create_calls = [c for c in calls_missing if c[:2] == ["buildx", "create"]]
    assert len(create_calls) == 1
    assert create_calls[0] == [
        "buildx",
        "create",
        "--name",
        "streamhouse-release",
        "--driver",
        "docker-container",
        "--driver-opt",
        f"image={BUILDKIT_IMAGE}",
        "--driver-opt",
        "network=host",
        "--buildkitd-config",
        "/tmp/buildkitd.toml",
        "--bootstrap",
    ]

    repo_present, log_present, env_present = _setup_workspace(
        tmp_path / "present", {"builder_exists": True}
    )
    proc_present = _run_image(repo_present, env_present, "build", "app", "scan")
    assert proc_present.returncode == 0, proc_present.stderr
    calls_present = _read_calls(log_present, "docker")
    assert [c for c in calls_present if c[:2] == ["buildx", "create"]] == []


def test_the_registry_cache_is_used_only_when_asked(tmp_path: Path) -> None:
    repo_no_cache, log_no_cache, env_no_cache = _setup_workspace(tmp_path / "nocache", {})
    proc_no = _run_image(repo_no_cache, env_no_cache, "build", "app", "scan")
    assert proc_no.returncode == 0, proc_no.stderr
    build_no = next(c for c in _read_calls(log_no_cache, "docker") if c[:2] == ["buildx", "build"])
    assert [tok for tok in build_no if tok.startswith("--cache-")] == []

    repo_cache, log_cache, env_cache = _setup_workspace(tmp_path / "withcache", {})
    proc_yes = _run_image(
        repo_cache,
        env_cache,
        "build",
        "app",
        "scan",
        extra_env={"STREAMHOUSE_IMAGE_CACHE": "ghcr.io/jaisato"},
    )
    assert proc_yes.returncode == 0, proc_yes.stderr
    build_yes = next(c for c in _read_calls(log_cache, "docker") if c[:2] == ["buildx", "build"])
    joined = " ".join(build_yes)
    assert "--cache-from type=registry,ref=ghcr.io/jaisato/streamhouse-app:buildcache" in joined
    assert (
        "--cache-to type=registry,ref=ghcr.io/jaisato/streamhouse-app:buildcache,"
        "mode=max,image-manifest=true,oci-mediatypes=true,ignore-error=true"
    ) in joined


def test_the_release_never_uses_the_actions_cache() -> None:
    assert SCRIPT.is_file(), "scripts/image.sh does not exist yet"
    text = SCRIPT.read_text(encoding="utf-8")
    assert "type=gha" not in text
    assert "actions/cache" not in text

    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    digests_match = re.search(r"^image-digests:.*\n((?:\t.*\n)+)", makefile, re.M)
    assert digests_match is not None
    digests_recipe = digests_match.group(1)
    assert "moby/buildkit:v0.34.2" in digests_recipe
    assert "docker/buildkit-syft-scanner:1.12.1" in digests_recipe
    assert "registry:3.1.2" in digests_recipe


def test_resolve_prints_the_three_digests_or_fails(tmp_path: Path) -> None:
    repo_ok, _, env_ok = _setup_workspace(tmp_path / "ok", {})
    proc_ok = _run_image(repo_ok, env_ok, "resolve", "v0.1.0", "ghcr.io/jaisato")
    assert proc_ok.returncode == 0, proc_ok.stderr
    assert proc_ok.stdout.splitlines() == [
        f"app={DIGEST_PUSHED}",
        f"spark={DIGEST_SPARK}",
        f"airflow={DIGEST_AIRFLOW}",
    ]

    repo_missing, _, env_missing = _setup_workspace(
        tmp_path / "missing",
        {
            "tag_digests": {
                "ghcr.io/jaisato/streamhouse-app:v0.1.0": DIGEST_PUSHED,
                "ghcr.io/jaisato/streamhouse-airflow:v0.1.0": DIGEST_AIRFLOW,
            }
        },
    )
    proc_missing = _run_image(repo_missing, env_missing, "resolve", "v0.1.0", "ghcr.io/jaisato")
    assert proc_missing.returncode == 1
    assert "spark" in proc_missing.stderr


@pytest.mark.parametrize(
    "bad_args",
    [
        ("build", "unknown", "scan"),
        ("build", "app", ""),
        ("build", "app", "bad;tag"),
        ("publish", "unknown", "v0.1.0", "ghcr.io/jaisato"),
        ("publish", "app", "v0.1", "ghcr.io/jaisato"),
        ("publish", "app", "0.1.0", "ghcr.io/jaisato"),
        ("publish", "app", "v0.1.0-rc1", "ghcr.io/jaisato"),
        ("resolve", "v0.1", "ghcr.io/jaisato"),
        ("resolve", "main", "ghcr.io/jaisato"),
        ("unknown", "app", "scan"),
    ],
)
def test_an_unknown_image_or_a_bad_tag_is_refused(
    tmp_path: Path, bad_args: tuple[str, ...]
) -> None:
    repo_dir, log_path, env = _setup_workspace(tmp_path, {})

    proc = _run_image(repo_dir, env, *bad_args)

    assert proc.returncode == 2
    assert _read_calls(log_path, "docker") == []
