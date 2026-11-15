"""Load the scripts of ``scripts/`` as modules: they are not part of the package.

A script imports ``_stack`` from its own directory (``python scripts/x.py`` puts ``scripts/`` on
``sys.path``); here ``_stack`` is loaded by path first, under that name, so the import finds it.
Dataclasses need each module in ``sys.modules`` while it loads.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


def _load(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@contextmanager
def script(name: str) -> Iterator[ModuleType]:
    """``scripts/<name>.py`` as a module, with ``_stack`` (and ``perf`` for ``_perf_day``)
    loaded for it."""
    names = ["_stack"]
    try:
        stack = _load("_stack", SCRIPTS / "_stack.py")
        if name == "_stack":
            yield stack
        elif name in ("perf", "_perf_day"):
            names += ["perf", "_perf_day"]
            perf = _load("perf", SCRIPTS / "perf.py")
            day = _load("_perf_day", SCRIPTS / "_perf_day.py")
            yield perf if name == "perf" else day
        else:
            names.append(f"{name}_script")
            yield _load(names[-1], SCRIPTS / f"{name}.py")
    finally:
        for loaded in names:
            sys.modules.pop(loaded, None)


# The fakes the scripts' tests share.


class FakeClock:
    """Starts on 2026-11-08 10:00 UTC and only moves when slept."""

    def __init__(self) -> None:
        self.t = 0.0
        self.start = datetime(2026, 11, 8, 10, 0, tzinfo=UTC)

    def monotonic(self) -> float:
        return self.t

    def now(self) -> datetime:
        return self.start + timedelta(seconds=self.t)

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        self.t += max(seconds, 0.001)


class FakeProducer:
    def __init__(self, code: int | None = 0) -> None:
        self.code = code

    def poll(self) -> int | None:
        return self.code

    def wait(self, timeout_s: float) -> int | None:
        return self.code

    totals: dict[str, Any] | None = {"produced": 10, "delivered": 10, "failed": 0}  # noqa: RUF012

    def output(self) -> str:
        progress = '{"produced": 4, "delivered": 3, "event": "producer_progress"}\n'
        if self.code is None or self.totals is None:
            return progress
        return f'{progress}{json.dumps(self.totals)}\n{{"event": "bye"}}\n'
