"""Unit tests for ``scripts/release.py`` (pure stdlib CLI)."""

from __future__ import annotations

import hashlib
import io
import json
import os
import stat
import subprocess
import tarfile
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType

import pytest

from tests.unit.script_modules import script

APP_DIGEST = "sha256:" + ("1" * 64)
SPARK_DIGEST = "sha256:" + ("2" * 64)
AIRFLOW_DIGEST = "sha256:" + ("3" * 64)


@pytest.fixture(scope="module")
def rel() -> Iterator[ModuleType]:
    with script("release") as module:
        yield module


def _write_coherent_tree(
    root: Path,
    *,
    pyproject_ver: str = "0.1.0",
    lock_ver: str = "0.1.0",
    openapi_ver: str = "0.1.0",
    changelog: str | None = None,
) -> None:
    (root / "docs").mkdir(parents=True, exist_ok=True)
    (root / "pyproject.toml").write_text(
        f'[project]\nname = "streamhouse"\nversion = "{pyproject_ver}"\n',
        encoding="utf-8",
    )
    (root / "uv.lock").write_text(
        'version = 1\nrequires-python = ">=3.12, <3.13"\n\n'
        '[[package]]\nname = "other-pkg"\nversion = "1.2.3"\n\n'
        '[[package]]\nname = "streamhouse"\n'
        f'version = "{lock_ver}"\n'
        'source = { virtual = "." }\n',
        encoding="utf-8",
    )
    (root / "docs" / "openapi.json").write_text(
        json.dumps(
            {"openapi": "3.1.0", "info": {"title": "streamhouse", "version": openapi_ver}},
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    default_changelog = (
        "# Changelog\n\n"
        "## [Unreleased]\n\n"
        "## [0.1.0] - 2026-11-20\n\n"
        "### Añadido\n\n"
        "- Primera versión lista para publicar.\n"
    )
    (root / "CHANGELOG.md").write_text(
        default_changelog if changelog is None else changelog,
        encoding="utf-8",
    )


def _run_cli(
    rel: ModuleType,
    argv: list[str],
    *,
    stdin_text: str = "",
) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    inp = io.StringIO(stdin_text)
    code = rel.main(argv, stdin=inp, stdout=out, stderr=err)
    return code, out.getvalue(), err.getvalue()


def test_parse_tag_accepts_only_plain_versions(rel: ModuleType) -> None:
    assert rel.parse_tag("v0.1.0") == (0, 1, 0)
    assert rel.parse_tag("v12.34.56") == (12, 34, 56)

    for invalid in ("v0.1", "0.1.0", "v01.2.3", "v0.1.0-rc1", "v0.1.0\n", ""):
        with pytest.raises(ValueError, match=r"etiqueta|versión"):
            rel.parse_tag(invalid)


def test_mode_publish_redeploy_rehearsal_and_rejections(rel: ModuleType, tmp_path: Path) -> None:
    _write_coherent_tree(tmp_path, pyproject_ver="0.1.0")

    code, out, err = _run_cli(
        rel,
        [
            "mode",
            "--event",
            "push",
            "--ref-type",
            "tag",
            "--ref-name",
            "v0.1.0",
            "--rehearsal",
            "false",
            "--root",
            str(tmp_path),
        ],
    )
    assert code == 0, err
    assert out.splitlines() == ["mode=publish", "tag=v0.1.0", "version=0.1.0"]

    code, _, _ = _run_cli(
        rel,
        [
            "mode",
            "--event",
            "push",
            "--ref-type",
            "branch",
            "--ref-name",
            "main",
            "--rehearsal",
            "false",
            "--root",
            str(tmp_path),
        ],
    )
    assert code == 1

    code, out, err = _run_cli(
        rel,
        [
            "mode",
            "--event",
            "workflow_dispatch",
            "--ref-type",
            "tag",
            "--ref-name",
            "v0.1.0",
            "--rehearsal",
            "false",
            "--root",
            str(tmp_path),
        ],
    )
    assert code == 0, err
    assert out.splitlines() == ["mode=redeploy", "tag=v0.1.0", "version=0.1.0"]

    code, _, err = _run_cli(
        rel,
        [
            "mode",
            "--event",
            "workflow_dispatch",
            "--ref-type",
            "branch",
            "--ref-name",
            "main",
            "--rehearsal",
            "false",
            "--root",
            str(tmp_path),
        ],
    )
    assert code == 1
    assert "gh workflow run release.yml --ref" in err

    code, out, err = _run_cli(
        rel,
        [
            "mode",
            "--event",
            "workflow_dispatch",
            "--ref-type",
            "branch",
            "--ref-name",
            "main",
            "--rehearsal",
            "true",
            "--root",
            str(tmp_path),
        ],
    )
    assert code == 0, err
    assert out.splitlines() == ["mode=rehearsal", "tag=v0.1.0", "version=0.1.0"]

    code, out, err = _run_cli(
        rel,
        [
            "mode",
            "--event",
            "workflow_dispatch",
            "--ref-type",
            "tag",
            "--ref-name",
            "v0.2.0",
            "--rehearsal",
            "true",
            "--root",
            str(tmp_path),
        ],
    )
    assert code == 0, err
    assert out.splitlines() == ["mode=rehearsal", "tag=v0.2.0", "version=0.2.0"]

    for bad_case in (
        ("pull_request", "branch", "feat/x", "false"),
        ("push", "tag", "v0.1.0-rc1", "false"),
    ):
        ev, rtype, rname, reh = bad_case
        code, _, _ = _run_cli(
            rel,
            [
                "mode",
                "--event",
                ev,
                "--ref-type",
                rtype,
                "--ref-name",
                rname,
                "--rehearsal",
                reh,
                "--root",
                str(tmp_path),
            ],
        )
        assert code == 1


def test_check_accepts_coherent_tree_and_reports_all_mismatches(
    rel: ModuleType, tmp_path: Path
) -> None:
    good = tmp_path / "good"
    _write_coherent_tree(good)
    code, _, err = _run_cli(rel, ["check", "--tag", "v0.1.0", "--root", str(good)])
    assert code == 0, err

    cases: list[tuple[str, dict[str, str], str]] = [
        ("pyproject", {"pyproject_ver": "0.1.1"}, "pyproject.toml"),
        ("lock", {"lock_ver": "0.0.9"}, "uv.lock"),
        ("openapi", {"openapi_ver": "0.0.9"}, "openapi.json"),
        (
            "no_section",
            {"changelog": "# Changelog\n\n## [Unreleased]\n\n- Algo.\n"},
            "0.1.0",
        ),
        (
            "blank_section",
            {
                "changelog": (
                    "# Changelog\n\n## [Unreleased]\n\n## [0.1.0] - 2026-11-20\n\n   \n\n"
                    "## [0.0.1] - 2026-11-01\n\n- Inicial.\n"
                )
            },
            "vacía",
        ),
        (
            "bad_date",
            {
                "changelog": (
                    "# Changelog\n\n## [Unreleased]\n\n## [0.1.0] - 2026-13-01\n\n- Cambio.\n"
                )
            },
            "2026-13-01",
        ),
        (
            "no_unreleased",
            {"changelog": "# Changelog\n\n## [0.1.0] - 2026-11-20\n\n- Cambio.\n"},
            "[Unreleased]",
        ),
    ]
    for name, kw, needle in cases:
        case_dir = tmp_path / name
        _write_coherent_tree(case_dir, **kw)
        code, _, err = _run_cli(rel, ["check", "--tag", "v0.1.0", "--root", str(case_dir)])
        assert code == 1, name
        assert needle in err, (name, err)

    all_bad = tmp_path / "all_bad"
    _write_coherent_tree(
        all_bad,
        pyproject_ver="0.1.1",
        lock_ver="0.0.9",
        openapi_ver="0.0.8",
        changelog="# Changelog\n\n## [0.1.0] - 2026-13-01\n\n   \n",
    )
    code, _, err = _run_cli(rel, ["check", "--tag", "v0.1.0", "--root", str(all_bad)])
    assert code == 1
    for needle in ("pyproject.toml", "uv.lock", "openapi.json", "[Unreleased]", "2026-13-01"):
        assert needle in err


def test_notes_prints_exactly_the_section_and_optional_images(
    rel: ModuleType, tmp_path: Path
) -> None:
    changelog = (
        "# Changelog\n\n"
        "## [Unreleased]\n\n"
        "- Pendiente.\n\n"
        "## [0.1.0] - 2026-11-20\n\n"
        "### Añadido\n\n"
        "- Línea uno.\n"
        "- Línea dos.\n\n"
        "## [0.0.1] - 2026-11-01\n\n"
        "- Vieja.\n"
    )
    _write_coherent_tree(tmp_path, changelog=changelog)

    code, out, err = _run_cli(rel, ["notes", "--tag", "v0.1.0", "--root", str(tmp_path)])
    assert code == 0, err
    assert out == "### Añadido\n\n- Línea uno.\n- Línea dos.\n"

    images_file = tmp_path / "images.env"
    code_ie, _, err_ie = _run_cli(
        rel,
        [
            "images-env",
            "--tag",
            "v0.1.0",
            "--app",
            APP_DIGEST,
            "--spark",
            SPARK_DIGEST,
            "--airflow",
            AIRFLOW_DIGEST,
            "--out",
            str(images_file),
        ],
    )
    assert code_ie == 0, err_ie

    code, out, err = _run_cli(
        rel,
        ["notes", "--tag", "v0.1.0", "--images", str(images_file), "--root", str(tmp_path)],
    )
    assert code == 0, err
    assert out.startswith("### Añadido\n\n- Línea uno.\n- Línea dos.\n\n## Imágenes\n")
    assert f"ghcr.io/jaisato/streamhouse-app:v0.1.0@{APP_DIGEST}" in out
    assert f"ghcr.io/jaisato/streamhouse-spark:v0.1.0@{SPARK_DIGEST}" in out
    assert f"ghcr.io/jaisato/streamhouse-airflow:v0.1.0@{AIRFLOW_DIGEST}" in out
    assert "{{json .SBOM}}" in out
    assert "{{json .Provenance}}" in out


def test_changelog_release_moves_unreleased_under_the_new_version(rel: ModuleType) -> None:
    source = (
        "# Changelog\n\n"
        "Texto introductorio.\n\n"
        "## [Unreleased]\n\n"
        "### Añadido\n\n"
        "- Cambio A.\n\n"
        "## [0.0.9] - 2026-11-01\n\n"
        "- Anterior.\n"
    )
    expected = (
        "# Changelog\n\n"
        "Texto introductorio.\n\n"
        "## [Unreleased]\n\n"
        "## [0.1.0] - 2026-11-20\n\n"
        "### Añadido\n\n"
        "- Cambio A.\n\n"
        "## [0.0.9] - 2026-11-01\n\n"
        "- Anterior.\n"
    )
    assert rel.changelog_release(source, "0.1.0", "2026-11-20") == expected

    with pytest.raises(ValueError, match=r"vacío|Unreleased"):
        rel.changelog_release("# Changelog\n\n## [Unreleased]\n\n   \n", "0.1.0", "2026-11-20")

    with pytest.raises(ValueError, match="ya existe"):
        rel.changelog_release(expected, "0.1.0", "2026-11-21")

    already_higher = (
        "# Changelog\n\n## [Unreleased]\n\n- Nuevo.\n\n## [0.2.0] - 2026-11-10\n\n- Dos.\n"
    )
    with pytest.raises(ValueError, match="mayor"):
        rel.changelog_release(already_higher, "0.1.5", "2026-11-20")


def test_prepare_bumps_with_uv_and_regenerates_the_document(
    rel: ModuleType, tmp_path: Path
) -> None:
    changelog = "# Changelog\n\n## [Unreleased]\n\n### Añadido\n\n- Nueva ruta.\n"
    _write_coherent_tree(tmp_path, changelog=changelog)
    recorded: list[list[str]] = []

    def fake_run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        recorded.append(cmd)
        if cmd == ["git", "status", "--porcelain"]:
            return subprocess.CompletedProcess(cmd, 0, "", "")
        if cmd == ["uv", "version", "0.2.0"]:
            (tmp_path / "pyproject.toml").write_text(
                '[project]\nname = "streamhouse"\nversion = "0.2.0"\n', encoding="utf-8"
            )
            lock_txt = (tmp_path / "uv.lock").read_text(encoding="utf-8")
            (tmp_path / "uv.lock").write_text(
                lock_txt.replace('version = "0.1.0"', 'version = "0.2.0"', 1),
                encoding="utf-8",
            )
            return subprocess.CompletedProcess(cmd, 0, "", "")
        if cmd == ["uv", "run", "streamhouse", "api", "openapi", "--out", "docs/openapi.json"]:
            (tmp_path / "docs" / "openapi.json").write_text(
                json.dumps(
                    {"openapi": "3.1.0", "info": {"title": "streamhouse", "version": "0.2.0"}},
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )
            return subprocess.CompletedProcess(cmd, 0, "", "")
        raise AssertionError(f"unexpected command: {cmd}")

    code = rel.prepare_release(
        version="0.2.0",
        date_str="2026-11-20",
        dry_run=False,
        root=tmp_path,
        run=fake_run,
        stdout=io.StringIO(),
        stderr=io.StringIO(),
    )
    assert code == 0
    assert recorded == [
        ["git", "status", "--porcelain"],
        ["uv", "version", "0.2.0"],
        ["uv", "run", "streamhouse", "api", "openapi", "--out", "docs/openapi.json"],
    ]
    assert "## [0.2.0] - 2026-11-20" in (tmp_path / "CHANGELOG.md").read_text(encoding="utf-8")


def test_prepare_restores_everything_when_the_lock_changes_more_than_the_version(
    rel: ModuleType, tmp_path: Path
) -> None:
    changelog = "# Changelog\n\n## [Unreleased]\n\n### Añadido\n\n- Cambio.\n"
    _write_coherent_tree(tmp_path, changelog=changelog)
    orig_pyproject = (tmp_path / "pyproject.toml").read_text(encoding="utf-8")
    orig_lock = (tmp_path / "uv.lock").read_text(encoding="utf-8")
    orig_openapi = (tmp_path / "docs" / "openapi.json").read_text(encoding="utf-8")
    orig_changelog = (tmp_path / "CHANGELOG.md").read_text(encoding="utf-8")

    def bad_lock_run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        if cmd == ["git", "status", "--porcelain"]:
            return subprocess.CompletedProcess(cmd, 0, "", "")
        if cmd == ["uv", "version", "0.2.0"]:
            (tmp_path / "pyproject.toml").write_text(
                '[project]\nname = "streamhouse"\nversion = "0.2.0"\n', encoding="utf-8"
            )
            mutated = orig_lock.replace('version = "1.2.3"', 'version = "1.2.2"').replace(
                'version = "0.1.0"', 'version = "0.2.0"'
            )
            (tmp_path / "uv.lock").write_text(mutated, encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, "", "")
        if cmd == ["uv", "run", "streamhouse", "api", "openapi", "--out", "docs/openapi.json"]:
            (tmp_path / "docs" / "openapi.json").write_text(
                orig_openapi.replace('"0.1.0"', '"0.2.0"'), encoding="utf-8"
            )
            return subprocess.CompletedProcess(cmd, 0, "", "")
        raise AssertionError(cmd)

    err = io.StringIO()
    code = rel.prepare_release(
        version="0.2.0",
        date_str="2026-11-20",
        dry_run=False,
        root=tmp_path,
        run=bad_lock_run,
        stdout=io.StringIO(),
        stderr=err,
    )
    assert code == 1
    assert "uv.lock" in err.getvalue()
    assert (tmp_path / "pyproject.toml").read_text(encoding="utf-8") == orig_pyproject
    assert (tmp_path / "uv.lock").read_text(encoding="utf-8") == orig_lock
    assert (tmp_path / "docs" / "openapi.json").read_text(encoding="utf-8") == orig_openapi
    assert (tmp_path / "CHANGELOG.md").read_text(encoding="utf-8") == orig_changelog


def test_prepare_refuses_a_dirty_tree(rel: ModuleType, tmp_path: Path) -> None:
    _write_coherent_tree(tmp_path, changelog="# Changelog\n\n## [Unreleased]\n\n- X.\n")
    recorded: list[list[str]] = []

    def dirty_run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        recorded.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, " M README.md\n", "")

    code = rel.prepare_release(
        version="0.1.0",
        date_str="2026-11-20",
        dry_run=False,
        root=tmp_path,
        run=dirty_run,
        stdout=io.StringIO(),
        stderr=io.StringIO(),
    )
    assert code == 1
    assert recorded == [["git", "status", "--porcelain"]]


def test_prepare_same_version_only_moves_the_changelog_and_never_commits_tags_or_pushes(
    rel: ModuleType, tmp_path: Path
) -> None:
    _write_coherent_tree(tmp_path, changelog="# Changelog\n\n## [Unreleased]\n\n- X.\n")
    recorded: list[list[str]] = []

    def clean_run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        recorded.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    out = io.StringIO()
    code = rel.prepare_release(
        version="0.1.0",
        date_str="2026-11-20",
        dry_run=False,
        root=tmp_path,
        run=clean_run,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert code == 0
    assert recorded == [["git", "status", "--porcelain"]]
    for cmd in recorded:
        assert cmd[:2] not in (["git", "commit"], ["git", "tag"], ["git", "push"])
        assert cmd[:1] != ["uv"]
    assert "docs: prepara v0.1.0" in out.getvalue()
    assert "## [0.1.0] - 2026-11-20" in (tmp_path / "CHANGELOG.md").read_text(encoding="utf-8")


def test_prepare_dry_run_writes_nothing(rel: ModuleType, tmp_path: Path) -> None:
    orig = "# Changelog\n\n## [Unreleased]\n\n- X.\n"
    _write_coherent_tree(tmp_path, changelog=orig)
    recorded: list[list[str]] = []

    def clean_run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        recorded.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    code = rel.prepare_release(
        version="0.2.0",
        date_str="2026-11-20",
        dry_run=True,
        root=tmp_path,
        run=clean_run,
        stdout=io.StringIO(),
        stderr=io.StringIO(),
    )
    assert code == 0
    assert recorded == [["git", "status", "--porcelain"]]
    assert (tmp_path / "CHANGELOG.md").read_text(encoding="utf-8") == orig


def test_images_env_writes_four_lines_with_mode_0644_and_rejects_bad_inputs(
    rel: ModuleType, tmp_path: Path
) -> None:
    out_file = tmp_path / "images.env"
    code, _, err = _run_cli(
        rel,
        [
            "images-env",
            "--tag",
            "v0.1.0",
            "--app",
            APP_DIGEST,
            "--spark",
            SPARK_DIGEST,
            "--airflow",
            AIRFLOW_DIGEST,
            "--out",
            str(out_file),
        ],
    )
    assert code == 0, err
    assert out_file.read_text(encoding="utf-8") == (
        f"STREAMHOUSE_RELEASE_TAG=v0.1.0\n"
        f"STREAMHOUSE_APP_DIGEST={APP_DIGEST}\n"
        f"STREAMHOUSE_SPARK_DIGEST={SPARK_DIGEST}\n"
        f"STREAMHOUSE_AIRFLOW_DIGEST={AIRFLOW_DIGEST}\n"
    )
    assert stat.S_IMODE(out_file.stat().st_mode) == 0o644

    for bad_tag, bad_digest in (
        ("v0.1.0", "sha256:abc"),
        ("v0.1.0", "sha256:" + ("A" * 64)),
        ("v0.1.0", ""),
        ("v0.1", APP_DIGEST),
    ):
        bad_out = tmp_path / "bad.env"
        code, _, _ = _run_cli(
            rel,
            [
                "images-env",
                "--tag",
                bad_tag,
                "--app",
                bad_digest,
                "--spark",
                SPARK_DIGEST,
                "--airflow",
                AIRFLOW_DIGEST,
                "--out",
                str(bad_out),
            ],
        )
        assert code == 2
        assert not bad_out.exists()


def _init_git_repo(repo: Path) -> None:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.test",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.test",
    }
    subprocess.run(["git", "init", "-q"], cwd=repo, env=env, check=True)
    (repo / "deploy" / "scripts").mkdir(parents=True)
    (repo / "scripts").mkdir(parents=True)
    (repo / "src").mkdir(parents=True)

    (repo / "compose.yaml").write_text("services: {}\n", encoding="utf-8")
    (repo / "compose.prod.yaml").write_text("services: {}\n", encoding="utf-8")
    (repo / "deploy" / "env.production.example").write_text("K=V\n", encoding="utf-8")
    deploy_sh = repo / "deploy" / "scripts" / "deploy.sh"
    deploy_sh.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    deploy_sh.chmod(0o755)
    wait_sh = repo / "scripts" / "wait-for-stack.sh"
    wait_sh.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    wait_sh.chmod(0o755)
    (repo / "scripts" / "other.sh").write_text("#!/usr/bin/env bash\n", encoding="utf-8")
    (repo / "src" / "ignored.py").write_text("x = 1\n", encoding="utf-8")

    subprocess.run(["git", "add", "."], cwd=repo, env=env, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, env=env, check=True)


def test_package_builds_deterministic_tar_and_guards_untracked_images_env_and_symlinks(
    rel: ModuleType, tmp_path: Path
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_git_repo(repo)
    (repo / "deploy" / "untracked.txt").write_text("do not pack\n", encoding="utf-8")

    images_file = tmp_path / "images.env"
    _run_cli(
        rel,
        [
            "images-env",
            "--tag",
            "v0.1.0",
            "--app",
            APP_DIGEST,
            "--spark",
            SPARK_DIGEST,
            "--airflow",
            AIRFLOW_DIGEST,
            "--out",
            str(images_file),
        ],
    )

    tar_a = tmp_path / "a.tar"
    tar_b = tmp_path / "b.tar"
    for out_tar in (tar_a, tar_b):
        code, _, err = _run_cli(
            rel,
            [
                "package",
                "--ref",
                "HEAD",
                "--tag",
                "v0.1.0",
                "--images",
                str(images_file),
                "--out",
                str(out_tar),
                "--root",
                str(repo),
            ],
        )
        assert code == 0, err

    assert hashlib.sha256(tar_a.read_bytes()).hexdigest() == (
        hashlib.sha256(tar_b.read_bytes()).hexdigest()
    )

    with tarfile.open(tar_a, mode="r") as tf:
        members = tf.getmembers()
        names = [m.name for m in members]
        assert names == [
            "compose.prod.yaml",
            "compose.yaml",
            "deploy/env.production.example",
            "deploy/images.env",
            "deploy/scripts/deploy.sh",
            "scripts/wait-for-stack.sh",
        ]
        for m in members:
            assert m.type == tarfile.REGTYPE
            assert m.uid == 0
            assert m.gid == 0
            assert m.uname == ""
            assert m.gname == ""
            expected_mode = 0o755 if m.name.endswith(".sh") else 0o644
            assert m.mode == expected_mode

    # --worktree reads uncommitted modifications to tracked files
    (repo / "compose.prod.yaml").write_text("services: {caddy: {}}\n", encoding="utf-8")
    wt_tar = tmp_path / "wt.tar"
    code, _, err = _run_cli(
        rel,
        [
            "package",
            "--worktree",
            "--tag",
            "v0.1.0",
            "--images",
            str(images_file),
            "--out",
            str(wt_tar),
            "--root",
            str(repo),
        ],
    )
    assert code == 0, err
    with tarfile.open(wt_tar, mode="r") as tf:
        extracted = tf.extractfile("compose.prod.yaml")
        assert extracted is not None
        assert extracted.read() == b"services: {caddy: {}}\n"
        assert tf.getmember("compose.prod.yaml").mtime == 0

    # Tracked deploy/images.env is rejected
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.test",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.test",
    }
    (repo / "deploy" / "images.env").write_text("bad\n", encoding="utf-8")
    subprocess.run(["git", "add", "-f", "deploy/images.env"], cwd=repo, env=env, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "bad images"], cwd=repo, env=env, check=True)
    code, _, _ = _run_cli(
        rel,
        [
            "package",
            "--ref",
            "HEAD",
            "--tag",
            "v0.1.0",
            "--images",
            str(images_file),
            "--out",
            str(tmp_path / "fail1.tar"),
            "--root",
            str(repo),
        ],
    )
    assert code == 1

    # Tracked symlink is rejected
    subprocess.run(["git", "rm", "-q", "deploy/images.env"], cwd=repo, env=env, check=True)
    (repo / "deploy" / "bad-link").symlink_to("../compose.yaml")
    subprocess.run(["git", "add", "deploy/bad-link"], cwd=repo, env=env, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "bad link"], cwd=repo, env=env, check=True)
    code, _, _ = _run_cli(
        rel,
        [
            "package",
            "--ref",
            "HEAD",
            "--tag",
            "v0.1.0",
            "--images",
            str(images_file),
            "--out",
            str(tmp_path / "fail2.tar"),
            "--root",
            str(repo),
        ],
    )
    assert code == 1


def test_package_accepts_an_annotated_tag(rel: ModuleType, tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_git_repo(repo)
    # The tag object carries a date of its own, years after the commit: the package has to use the
    # date of the commit, as it does for ``--ref HEAD``.
    tag_date = 1_893_456_000  # 2030-01-01T00:00:00Z
    env = {
        **os.environ,
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.test",
        "GIT_COMMITTER_DATE": f"{tag_date} +0000",
    }
    subprocess.run(
        ["git", "tag", "-a", "v1.2.3", "-m", "streamhouse v1.2.3"], cwd=repo, env=env, check=True
    )
    commit_date = int(
        subprocess.run(
            ["git", "log", "-1", "--format=%ct", "HEAD"],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    assert commit_date != tag_date

    images_file = tmp_path / "images.env"
    code, _, err = _run_cli(
        rel,
        [
            "images-env",
            "--tag",
            "v1.2.3",
            "--app",
            APP_DIGEST,
            "--spark",
            SPARK_DIGEST,
            "--airflow",
            AIRFLOW_DIGEST,
            "--out",
            str(images_file),
        ],
    )
    assert code == 0, err

    packed: dict[str, bytes] = {}
    for ref in ("v1.2.3", "HEAD"):
        out_tar = tmp_path / f"{ref}.tar"
        code, _, err = _run_cli(
            rel,
            [
                "package",
                "--ref",
                ref,
                "--tag",
                "v1.2.3",
                "--images",
                str(images_file),
                "--out",
                str(out_tar),
                "--root",
                str(repo),
            ],
        )
        assert code == 0, err
        packed[ref] = out_tar.read_bytes()

    assert packed["v1.2.3"] == packed["HEAD"]
    with tarfile.open(fileobj=io.BytesIO(packed["v1.2.3"]), mode="r") as tf:
        assert {member.mtime for member in tf.getmembers()} == {commit_date}


@pytest.mark.parametrize(
    ("ref", "message"),
    [
        ("v9.9.9", "Referencia git no válida (v9.9.9)"),
        # Refused before git sees it, so it can never be read as an option.
        ("-x", "Referencia git no válida: '-x'"),
    ],
)
def test_package_rejects_a_missing_ref_and_one_that_looks_like_an_option(
    rel: ModuleType, tmp_path: Path, ref: str, message: str
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_git_repo(repo)
    images_file = tmp_path / "images.env"
    code, _, err = _run_cli(
        rel,
        [
            "images-env",
            "--tag",
            "v1.2.3",
            "--app",
            APP_DIGEST,
            "--spark",
            SPARK_DIGEST,
            "--airflow",
            AIRFLOW_DIGEST,
            "--out",
            str(images_file),
        ],
    )
    assert code == 0, err

    out_tar = tmp_path / "out.tar"
    code, _, err = _run_cli(
        rel,
        [
            "package",
            f"--ref={ref}",
            "--tag",
            "v1.2.3",
            "--images",
            str(images_file),
            "--out",
            str(out_tar),
            "--root",
            str(repo),
        ],
    )

    assert code == 1
    assert message in err
    assert not out_tar.exists()


def test_pick_manifest_and_config_digest(rel: ModuleType) -> None:
    amd64_digest = "sha256:" + ("a" * 64)
    att_digest = "sha256:" + ("b" * 64)
    cfg_digest = "sha256:" + ("c" * 64)

    oci_index = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": amd64_digest,
                "size": 1234,
                "platform": {"architecture": "amd64", "os": "linux"},
            },
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": att_digest,
                "size": 567,
                "platform": {"architecture": "unknown", "os": "unknown"},
                "annotations": {"vnd.docker.reference.type": "attestation-manifest"},
            },
        ],
    }

    code, out, err = _run_cli(rel, ["pick-manifest"], stdin_text=json.dumps(oci_index))
    assert code == 0, err
    assert out == f"{amd64_digest}\n"

    code, _, _ = _run_cli(
        rel, ["pick-manifest", "--platform", "linux/arm64"], stdin_text=json.dumps(oci_index)
    )
    assert code == 1

    single_manifest = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json", "digest": cfg_digest},
        "layers": [],
    }
    code, _, _ = _run_cli(rel, ["pick-manifest"], stdin_text=json.dumps(single_manifest))
    assert code == 1

    code, out, err = _run_cli(rel, ["config-digest"], stdin_text=json.dumps(single_manifest))
    assert code == 0, err
    assert out == f"{cfg_digest}\n"

    code, _, _ = _run_cli(rel, ["config-digest"], stdin_text=json.dumps(oci_index))
    assert code == 1
