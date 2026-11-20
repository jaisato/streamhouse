"""What the driver reports of its host in ``/health``: its disk and the age of the last backup.

Standard library only, and only metadata: :func:`disk_usage` asks the file system for its block
counts and :func:`backup_age_s` reads modification times, never the content of a file. The
control plane (:mod:`streamhouse.streaming.control`) calls them on every ``GET /health``.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

#: The file the nightly backup leaves in the state directory each time it completes.
BACKUP_MARKER = "backup.json"


@dataclass(frozen=True)
class DiskUsage:
    """The use of a file system as ``df`` prints it."""

    total_bytes: int
    available_bytes: int
    used_percent: float


def disk_usage(
    path: Path, *, statvfs: Callable[[str], os.statvfs_result] = os.statvfs
) -> DiskUsage | None:
    """The use of the file system that holds ``path``; ``None`` if it cannot be read.

    ``used_percent`` follows ``df``: the blocks reserved for root count neither as used nor as
    available, so it is the share of what an unprivileged process can fill, the same figure the
    deploy and backup scripts compare with their limit.
    """
    try:
        stats = statvfs(str(path))
    except OSError:
        return None
    used = stats.f_blocks - stats.f_bfree
    usable = used + stats.f_bavail
    if usable == 0:
        return None
    return DiskUsage(
        total_bytes=stats.f_blocks * stats.f_frsize,
        available_bytes=stats.f_bavail * stats.f_frsize,
        used_percent=100 * used / usable,
    )


def backup_age_s(state_dir: Path, *, now: Callable[[], float] = time.time) -> float | None:
    """Seconds since the last completed backup; ``None`` without ``state_dir``.

    The age counts from the modification time of :data:`BACKUP_MARKER` in ``state_dir`` or, until
    the first backup writes it, from that of ``state_dir`` itself. That ``mtime`` is the
    directory's creation only while nothing is added to it, removed or renamed in it: any such
    change makes a host that never completed a backup look younger, so only a completed backup
    may write there. Never negative, even with a clock behind the marker. Only a missing file
    moves on to the next candidate: a marker whose state cannot be read (``PermissionError``)
    raises, since the directory's age would then be a false one.
    """
    for path in (state_dir / BACKUP_MARKER, state_dir):
        try:
            modified = path.stat().st_mtime
        except FileNotFoundError:
            continue
        return max(0.0, now() - modified)
    return None
