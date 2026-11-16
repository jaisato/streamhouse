"""Unit tests for ``deploy/ssh/ssh-gate.sh`` against fake release trees and tar archives."""

from __future__ import annotations

import io
import os
import subprocess
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
GATE = ROOT / "deploy" / "ssh" / "ssh-gate.sh"

FAKE_LOGGER = """\
#!/bin/sh
printf 'LOGGER %s\\n' "$*" >> "$FAKE_LOGGER_OUT"
"""

FAKE_SCRIPT_TEMPLATE = """\
#!/bin/sh
printf '{label} %s\\n' "$*" >> "$FAKE_CALLS_OUT"
"""


def _make_tar(entries: dict[str, bytes | tuple[str, str]]) -> bytes:
    """Build an uncompressed tar stream from ``{name: bytes | (kind, target)}``."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as archive:
        for name, spec in entries.items():
            info = tarfile.TarInfo(name=name)
            if isinstance(spec, bytes):
                info.size = len(spec)
                info.mode = 0o644
                archive.addfile(info, io.BytesIO(spec))
            else:
                kind, target = spec
                if kind == "symlink":
                    info.type = tarfile.SYMTYPE
                    info.linkname = target
                elif kind == "hardlink":
                    info.type = tarfile.LNKTYPE
                    info.linkname = target
                elif kind == "fifo":
                    info.type = tarfile.FIFOTYPE
                elif kind == "dir":
                    info.type = tarfile.DIRTYPE
                    info.mode = 0o755
                else:
                    raise ValueError(kind)
                archive.addfile(info)
    return buf.getvalue()


def _valid_release_tar(marker: bytes = b"v1\n", *, include_images: bool = True) -> bytes:
    entries: dict[str, bytes | tuple[str, str]] = {
        "compose.yaml": b"services: {}\n" + marker,
        "compose.prod.yaml": b"services: {}\n",
        "deploy/": ("dir", ""),
        "deploy/caddy/Caddyfile": b"{}\n",
        "deploy/scripts/deploy.sh": b"#!/bin/sh\nexit 0\n",
        "scripts/wait-for-stack.sh": b"#!/bin/sh\nexit 0\n",
    }
    if include_images:
        entries["deploy/images.env"] = (
            b"STREAMHOUSE_RELEASE_TAG=v1.2.3\n"
            + b"STREAMHOUSE_APP_DIGEST=sha256:"
            + (b"1" * 64)
            + b"\n"
            + b"STREAMHOUSE_SPARK_DIGEST=sha256:"
            + (b"2" * 64)
            + b"\n"
            + b"STREAMHOUSE_AIRFLOW_DIGEST=sha256:"
            + (b"3" * 64)
            + b"\n"
        )
    return _make_tar(entries)


def _setup_fake_root(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    logger_bin = fake_bin / "logger"
    logger_bin.write_text(FAKE_LOGGER, encoding="utf-8")
    logger_bin.chmod(0o755)

    deploy_root = tmp_path / "opt-streamhouse"
    (deploy_root / "releases").mkdir(parents=True)

    calls_out = tmp_path / "calls.txt"
    logger_out = tmp_path / "logger.txt"
    return fake_bin, deploy_root, calls_out, logger_out


def _install_fake_release(deploy_root: Path, tag: str, *, make_current: bool = False) -> Path:
    rel_dir = deploy_root / "releases" / tag
    scripts_dir = rel_dir / "deploy" / "scripts"
    scripts_dir.mkdir(parents=True, exist_ok=True)
    for script_name, label in (("deploy.sh", f"DEPLOY@{tag}"), ("status.sh", f"STATUS@{tag}")):
        target = scripts_dir / script_name
        target.write_text(FAKE_SCRIPT_TEMPLATE.format(label=label), encoding="utf-8")
        target.chmod(0o755)
    if make_current:
        current = deploy_root / "current"
        if current.is_symlink() or current.exists():
            current.unlink()
        current.symlink_to(rel_dir)
    return rel_dir


def _run_gate(
    fake_bin: Path,
    deploy_root: Path,
    calls_out: Path,
    logger_out: Path,
    *,
    ssh_original_command: str | None = None,
    args: tuple[str, ...] = (),
    stdin: bytes = b"",
) -> subprocess.CompletedProcess[bytes]:
    env = {
        "PATH": f"{fake_bin}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "STREAMHOUSE_DEPLOY_ROOT": str(deploy_root),
        "FAKE_CALLS_OUT": str(calls_out),
        "FAKE_LOGGER_OUT": str(logger_out),
    }
    if ssh_original_command is not None:
        env["SSH_ORIGINAL_COMMAND"] = ssh_original_command
    return subprocess.run(
        ["/bin/bash", str(GATE), *args],
        input=stdin,
        env=env,
        capture_output=True,
        check=False,
    )


def test_accepts_the_four_allowed_commands(tmp_path: Path) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)
    _install_fake_release(deploy_root, "v1.0.0", make_current=True)

    sync_res = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command="sync v1.2.3",
        stdin=_valid_release_tar(),
    )
    assert sync_res.returncode == 0, sync_res.stderr.decode()
    synced = sorted(
        p.relative_to(deploy_root / "releases" / "v1.2.3").as_posix()
        for p in (deploy_root / "releases" / "v1.2.3").rglob("*")
        if p.is_file()
    )
    assert synced == [
        "compose.prod.yaml",
        "compose.yaml",
        "deploy/caddy/Caddyfile",
        "deploy/images.env",
        "deploy/scripts/deploy.sh",
        "scripts/wait-for-stack.sh",
    ]

    _install_fake_release(deploy_root, "v1.2.3")
    for cmd in ("deploy v1.2.3", "rollback", "status"):
        res = _run_gate(
            fake_bin,
            deploy_root,
            calls_out,
            logger_out,
            ssh_original_command=cmd,
        )
        assert res.returncode == 0, res.stderr.decode()

    assert calls_out.read_text(encoding="utf-8").splitlines() == [
        "DEPLOY@v1.2.3 v1.2.3",
        "DEPLOY@v1.0.0 rollback",
        "STATUS@v1.0.0 ",
    ]


@pytest.mark.parametrize(
    "bad_command",
    [
        "deploy latest",
        "deploy v1.2.3; rm -rf /",
        "deploy v1.2",
        "sync",
        "bash",
        "",
        "status extra",
    ],
)
def test_rejects_invalid_commands_with_exit_2_and_redacted_log(
    tmp_path: Path,
    bad_command: str,
) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)

    res = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command=bad_command,
    )

    assert res.returncode == 2
    assert not calls_out.exists()
    logged = logger_out.read_text(encoding="utf-8")
    assert "streamhouse-gate" in logged
    assert "rm -rf" not in logged


@pytest.mark.parametrize(
    ("case_id", "entries"),
    [
        ("dotdot", {"../x": b"bad"}),
        ("absolute", {"/etc/passwd": b"bad"}),
        ("symlink", {"deploy/link": ("symlink", "/etc/passwd")}),
        ("hardlink", {"deploy/hlink": ("hardlink", "compose.yaml")}),
        ("fifo", {"deploy/pipe": ("fifo", "")}),
        ("src_tree", {"src/streamhouse/cli.py": b"bad"}),
        ("other_script", {"scripts/chaos.py": b"bad"}),
    ],
)
def test_sync_rejects_unsafe_or_disallowed_tar_entries(
    tmp_path: Path,
    case_id: str,
    entries: dict[str, bytes | tuple[str, str]],
) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)

    res = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command="sync v1.2.3",
        stdin=_make_tar(entries),
    )

    assert res.returncode == 2, case_id
    assert list((deploy_root / "releases").iterdir()) == []


def test_the_gate_takes_its_order_from_arguments_without_a_forced_command(
    tmp_path: Path,
) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)
    _install_fake_release(deploy_root, "v1.0.0", make_current=True)

    direct = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command=None,
        args=("status",),
    )
    assert direct.returncode == 0, direct.stderr.decode()

    forced = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command="status",
        args=("rollback",),
    )
    assert forced.returncode == 0, forced.stderr.decode()

    assert calls_out.read_text(encoding="utf-8").splitlines() == [
        "STATUS@v1.0.0 ",
        "STATUS@v1.0.0 ",
    ]


def test_sync_of_an_identical_release_changes_nothing(tmp_path: Path) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)
    archive = _valid_release_tar(b"same\n")

    first = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        args=("sync", "v1.2.3"),
        stdin=archive,
    )
    assert first.returncode == 0
    compose_file = deploy_root / "releases" / "v1.2.3" / "compose.yaml"
    inode_before = compose_file.stat().st_ino
    (deploy_root / "current").symlink_to(deploy_root / "releases" / "v1.2.3")

    second = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        args=("sync", "v1.2.3"),
        stdin=archive,
    )
    assert second.returncode == 0
    assert "ya estaba" in second.stdout.decode("utf-8")
    assert compose_file.stat().st_ino == inode_before


def test_sync_replaces_a_release_that_is_not_in_use(tmp_path: Path) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)
    _install_fake_release(deploy_root, "v1.0.0", make_current=True)

    first = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        args=("sync", "v1.2.3"),
        stdin=_valid_release_tar(b"old\n"),
    )
    assert first.returncode == 0

    second = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        args=("sync", "v1.2.3"),
        stdin=_valid_release_tar(b"new\n"),
    )
    assert second.returncode == 0, second.stderr.decode()
    compose_file = deploy_root / "releases" / "v1.2.3" / "compose.yaml"
    assert compose_file.read_bytes().endswith(b"new\n")
    assert not (deploy_root / "releases" / "v1.2.3" / "v1.2.3").exists()


def test_sync_never_rewrites_the_release_in_use(tmp_path: Path) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)

    first = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        args=("sync", "v1.2.3"),
        stdin=_valid_release_tar(b"active\n"),
    )
    assert first.returncode == 0
    (deploy_root / "current").symlink_to(deploy_root / "releases" / "v1.2.3")

    second = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        args=("sync", "v1.2.3"),
        stdin=_valid_release_tar(b"tampered\n"),
    )
    assert second.returncode == 2
    compose_file = deploy_root / "releases" / "v1.2.3" / "compose.yaml"
    assert compose_file.read_bytes().endswith(b"active\n")


def test_sync_makes_directories_world_readable_regardless_of_umask(tmp_path: Path) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)
    archive = _make_tar(
        {
            "compose.yaml": b"services: {}\n",
            "compose.prod.yaml": b"services: {}\n",
            "deploy/": ("dir", ""),
            "deploy/caddy/Caddyfile": b"{}\n",
            "deploy/images.env": b"STREAMHOUSE_RELEASE_TAG=v1.2.3\n",
            "deploy/postgres/init/02-app-role.sh": b"#!/bin/sh\nexit 0\n",
            "deploy/scripts/deploy.sh": b"#!/bin/sh\nexit 0\n",
            "scripts/wait-for-stack.sh": b"#!/bin/sh\nexit 0\n",
        }
    )
    env = {
        "PATH": f"{fake_bin}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "STREAMHOUSE_DEPLOY_ROOT": str(deploy_root),
        "FAKE_CALLS_OUT": str(calls_out),
        "FAKE_LOGGER_OUT": str(logger_out),
        "SSH_ORIGINAL_COMMAND": "sync v1.2.3",
    }
    res = subprocess.run(
        ["/bin/sh", "-c", 'umask 077; exec /bin/bash "$1"', "sh", str(GATE)],
        input=archive,
        env=env,
        capture_output=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr.decode("utf-8")

    rel_root = deploy_root / "releases" / "v1.2.3"
    expected_dirs = [
        rel_root,
        rel_root / "deploy",
        rel_root / "deploy" / "caddy",
        rel_root / "deploy" / "postgres",
        rel_root / "deploy" / "postgres" / "init",
        rel_root / "deploy" / "scripts",
        rel_root / "scripts",
    ]
    for directory in expected_dirs:
        assert directory.is_dir(), f"missing {directory}"
        assert (directory.stat().st_mode & 0o777) == 0o755, (
            f"{directory} has mode {oct(directory.stat().st_mode & 0o777)}"
        )


def test_forced_command_accepts_the_absolute_gate_path_sent_by_the_wrappers(tmp_path: Path) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)

    sync_res = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command="/usr/local/lib/streamhouse/ssh-gate sync v1.2.3",
        stdin=_valid_release_tar(),
    )
    assert sync_res.returncode == 0, sync_res.stderr.decode("utf-8")
    assert (deploy_root / "releases" / "v1.2.3" / "compose.yaml").is_file()

    _install_fake_release(deploy_root, "v1.2.3", make_current=True)

    for subcmd, expected_call in (
        ("deploy v1.2.3", "DEPLOY@v1.2.3 v1.2.3"),
        ("rollback", "DEPLOY@v1.2.3 rollback"),
        ("status", "STATUS@v1.2.3 "),
    ):
        calls_out.write_text("", encoding="utf-8")
        res = _run_gate(
            fake_bin,
            deploy_root,
            calls_out,
            logger_out,
            ssh_original_command=f"/usr/local/lib/streamhouse/ssh-gate {subcmd}",
        )
        assert res.returncode == 0, res.stderr.decode("utf-8")
        assert calls_out.read_text(encoding="utf-8") == f"{expected_call}\n"

    bare = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command="/usr/local/lib/streamhouse/ssh-gate",
    )
    assert bare.returncode == 2

    other = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command="/usr/local/lib/streamhouse/ssh-gate-other status",
    )
    assert other.returncode == 2


def test_sync_requires_the_digests_of_the_release(tmp_path: Path) -> None:
    fake_bin, deploy_root, calls_out, logger_out = _setup_fake_root(tmp_path)

    res = _run_gate(
        fake_bin,
        deploy_root,
        calls_out,
        logger_out,
        ssh_original_command="sync v1.2.3",
        stdin=_valid_release_tar(include_images=False),
    )

    assert res.returncode == 2
    assert list((deploy_root / "releases").iterdir()) == []
