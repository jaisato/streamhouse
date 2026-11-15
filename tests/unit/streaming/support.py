"""Shared Delta transaction log helpers for streaming unit tests."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any


def last_commit(uri: str) -> list[dict[str, Any]]:
    """The actions of the newest commit of the Delta table at ``uri``, one per line of its file."""
    log = sorted((Path(uri) / "_delta_log").glob("*.json"))[-1]
    return [json.loads(line) for line in log.read_text().splitlines()]


def files_added(uri: str) -> dict[str | None, int]:
    """How many files the newest commit at ``uri`` added to each value of its partition column."""
    added: Counter[str | None] = Counter()
    for action in last_commit(uri):
        if "add" in action:
            (value,) = action["add"]["partitionValues"].values()  # the table's one column
            added[value] += 1
    return dict(added)
