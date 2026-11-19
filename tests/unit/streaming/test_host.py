"""What the driver reads of its host: its disk use as ``df`` gives it, and the last backup's age.

The disk is read through an injected ``statvfs`` and the age through an injected clock, so no test
depends on the disk of the machine that runs it.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from streamhouse.streaming.host import BACKUP_MARKER, DiskUsage, backup_age_s, disk_usage


def _statvfs(*, frsize: int, blocks: int, bfree: int, bavail: int) -> os.statvfs_result:
    # bsize, frsize, blocks, bfree, bavail, files, ffree, favail, flag, namemax
    return os.statvfs_result((frsize, frsize, blocks, bfree, bavail, 0, 0, 0, 0, 255))


def test_disk_usage_follows_df(tmp_path: Path) -> None:
    seen: list[str] = []

    def statvfs(path: str) -> os.statvfs_result:
        seen.append(path)
        return _statvfs(frsize=4096, blocks=1000, bfree=200, bavail=150)

    usage = disk_usage(tmp_path, statvfs=statvfs)

    assert seen == [str(tmp_path)]
    assert usage is not None
    assert usage.total_bytes == 4_096_000
    assert usage.available_bytes == 614_400
    # What `df` prints: the blocks reserved for root count neither as used nor as available.
    assert usage.used_percent == pytest.approx(84.2105, abs=1e-3)


def test_disk_usage_is_none_when_the_filesystem_cannot_be_read(tmp_path: Path) -> None:
    def unreadable(_path: str) -> os.statvfs_result:
        raise PermissionError("denied")

    assert disk_usage(tmp_path, statvfs=unreadable) is None
    empty = _statvfs(frsize=4096, blocks=0, bfree=0, bavail=0)
    assert disk_usage(tmp_path, statvfs=lambda _path: empty) is None


def test_disk_usage_reads_the_real_filesystem_by_default(tmp_path: Path) -> None:
    usage = disk_usage(tmp_path)

    assert isinstance(usage, DiskUsage)
    assert usage.total_bytes >= usage.available_bytes >= 0
    assert 0.0 <= usage.used_percent <= 100.0


def test_backup_age_counts_from_the_marker(tmp_path: Path) -> None:
    marker = tmp_path / BACKUP_MARKER
    marker.write_text("{}", encoding="utf-8")
    os.utime(marker, (5000, 5000))
    os.utime(tmp_path, (1000, 1000))

    assert backup_age_s(tmp_path, now=lambda: 5600.0) == 600.0
    assert backup_age_s(tmp_path, now=lambda: 4000.0) == 0.0  # a clock behind the marker


def test_backup_age_counts_from_the_directory_until_the_first_backup(tmp_path: Path) -> None:
    # Before the first backup, the age counts from the directory's modification time (mtime): its
    # creation only while nothing is added to it, removed or renamed in it. Any such change makes
    # it younger, so only a completed backup may write there.
    os.utime(tmp_path, (1000, 1000))

    assert BACKUP_MARKER == "backup.json"
    assert backup_age_s(tmp_path, now=lambda: 4600.0) == 3600.0


def test_backup_age_is_none_without_the_directory(tmp_path: Path) -> None:
    assert backup_age_s(tmp_path / "missing", now=lambda: 4600.0) is None


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a directory without permissions")
def test_a_marker_that_cannot_be_read_raises_instead_of_ageing_from_the_directory(
    tmp_path: Path,
) -> None:
    # A state directory the driver's user cannot search: the marker may well be there, so the age
    # of the directory would be a false one. The error goes up, and /health reads it as unknown.
    state = tmp_path / "state"
    state.mkdir()
    (state / BACKUP_MARKER).write_text("{}", encoding="utf-8")
    state.chmod(0)
    try:
        with pytest.raises(PermissionError):
            backup_age_s(state, now=lambda: 4600.0)
    finally:
        state.chmod(0o755)


def test_backup_age_reads_the_wall_clock_by_default(tmp_path: Path) -> None:
    age = backup_age_s(tmp_path)

    assert age is not None
    assert 0.0 <= age < 3600.0


def test_the_host_readings_load_no_third_party_package() -> None:
    third_party = ("pydantic", "pydantic_settings", "structlog", "pyspark")
    code = (
        "import sys\n"
        "import streamhouse.streaming.host\n"
        f"loaded = sorted(set({third_party!r}) & {{m.split('.')[0] for m in sys.modules}})\n"
        "assert not loaded, loaded\n"
    )

    result = subprocess.run(
        [sys.executable, "-I", "-c", code], check=False, capture_output=True, text=True
    )

    assert result.returncode == 0, result.stderr
