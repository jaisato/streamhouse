"""The SIGTERM handler of the one-off commands, and that each of those commands installs it.

In a task container ``streamhouse`` is PID 1, which ignores a signal it has no handler for:
``docker stop`` (Airflow killing the task) would wait out its grace period. The Docker provider
does not expose ``init``, so the commands turn SIGTERM into ``KeyboardInterrupt`` themselves.
"""

from __future__ import annotations

import os
import secrets
import signal
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.gold import dbt_runner
from streamhouse.lakehouse import duck
from streamhouse.signals import sigterm_interrupts


def _terminated_inside_the_block() -> None:
    with sigterm_interrupts():
        os.kill(os.getpid(), signal.SIGTERM)
        for _ in range(100):  # the handler runs between bytecodes, well before this ends
            time.sleep(0.01)


def _fails_inside_the_block() -> None:
    with sigterm_interrupts():
        assert signal.getsignal(signal.SIGTERM) is signal.default_int_handler
        raise ZeroDivisionError


def test_a_sigterm_raises_keyboard_interrupt_and_the_old_handler_comes_back() -> None:
    received: list[int] = []
    previous = signal.signal(signal.SIGTERM, lambda signum, _frame: received.append(signum))
    try:
        with pytest.raises(KeyboardInterrupt):
            _terminated_inside_the_block()
        restored = signal.getsignal(signal.SIGTERM)
        assert restored is not signal.default_int_handler
        assert callable(restored)
        restored(signal.SIGTERM, None)
        assert received == [signal.SIGTERM]
    finally:
        signal.signal(signal.SIGTERM, previous)


def test_the_old_handler_comes_back_when_the_block_fails() -> None:
    previous = signal.getsignal(signal.SIGTERM)

    with pytest.raises(ZeroDivisionError):
        _fails_inside_the_block()

    assert signal.getsignal(signal.SIGTERM) is previous


# --- each one-off command installs it -------------------------------------------------------


@pytest.fixture
def environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for name in [name for name in os.environ if name.startswith("STREAMHOUSE_")]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    (tmp_path / "target" / "gold").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    return tmp_path


class _Handlers:
    """Records SIGTERM's handler at the moment the command reaches its work."""

    def __init__(self) -> None:
        self.seen: list[Any] = []

    def spy(self, *_args: Any, **_kwargs: Any) -> None:
        self.seen.append(signal.getsignal(signal.SIGTERM))
        raise RuntimeError("stop here")


class _SpyRunner:
    """A ``dbtRunner`` that records the handler and fails."""

    handlers: _Handlers

    def invoke(self, _args: list[str]) -> Any:
        self.handlers.spy()


COMMANDS: dict[str, list[str]] = {
    "gold-build": ["gold", "build", "--target", "ci"],
    "lakehouse-show": ["lakehouse", "show"],
    "lakehouse-reconcile": ["lakehouse", "reconcile", "--run-id", "run-1"],
    "quality-validate": ["quality", "validate", "--date", "2026-11-02", "--source", "ci"],
    "quality-art10-report": ["quality", "art10-report", "--date", "2026-11-03", "--source", "ci"],
}


@pytest.mark.parametrize("command", sorted(COMMANDS))
def test_each_one_off_command_runs_with_sigterm_interrupting_it(
    command: str, environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = signal.getsignal(signal.SIGTERM)
    handlers = _Handlers()
    runner_class: Callable[[], _SpyRunner] = type("Runner", (_SpyRunner,), {"handlers": handlers})
    monkeypatch.setattr(dbt_runner, "dbtRunner", runner_class)
    monkeypatch.setattr(duck, "connect", handlers.spy)

    CliRunner().invoke(app, COMMANDS[command])

    assert handlers.seen == [signal.default_int_handler]
    assert signal.getsignal(signal.SIGTERM) is before
