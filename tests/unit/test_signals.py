"""The SIGTERM handler of the one-off commands, and that each of those commands installs it.

In a task container ``streamhouse`` is PID 1, which ignores a signal it has no handler for:
``docker stop`` (Airflow killing the task) would wait out its grace period. The Docker provider
does not expose ``init``, so the commands turn SIGTERM into ``KeyboardInterrupt`` themselves.
"""

from __future__ import annotations

import os
import secrets
import signal
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.gold import dbt_runner
from streamhouse.lakehouse import duck
from streamhouse.signals import sigterm_interrupts


@pytest.fixture
def default_sigterm() -> Iterator[None]:
    """SIGTERM with its default disposition: the state of PID 1 in a task container."""
    previous = signal.signal(signal.SIGTERM, signal.SIG_DFL)
    yield
    signal.signal(signal.SIGTERM, previous)


def _terminated_inside_the_block() -> None:
    with sigterm_interrupts():
        # Without the helper the SIGTERM below would kill pytest: check before sending it.
        assert signal.getsignal(signal.SIGTERM) is signal.default_int_handler
        os.kill(os.getpid(), signal.SIGTERM)
        for _ in range(100):  # the handler runs between bytecodes, well before this ends
            time.sleep(0.01)


def _fails_inside_the_block() -> None:
    with sigterm_interrupts():
        assert signal.getsignal(signal.SIGTERM) is signal.default_int_handler
        raise ZeroDivisionError


def test_a_sigterm_raises_keyboard_interrupt_and_the_default_comes_back(
    default_sigterm: None,
) -> None:
    with pytest.raises(KeyboardInterrupt):
        _terminated_inside_the_block()
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL


def test_the_default_comes_back_when_the_block_fails(default_sigterm: None) -> None:
    with pytest.raises(ZeroDivisionError):
        _fails_inside_the_block()

    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL


def test_a_handler_someone_installed_is_left_alone() -> None:
    # A command called from a process with its own handling (a service, a test runner) must not
    # replace it: only the default disposition, the one PID 1 ignores, is the problem.
    received: list[int] = []
    handler = lambda signum, _frame: received.append(signum)  # noqa: E731
    previous = signal.signal(signal.SIGTERM, handler)
    try:
        with sigterm_interrupts():
            assert signal.getsignal(signal.SIGTERM) is handler
            os.kill(os.getpid(), signal.SIGTERM)
            for _ in range(100):
                if received:
                    break
                time.sleep(0.01)
        assert signal.getsignal(signal.SIGTERM) is handler
    finally:
        signal.signal(signal.SIGTERM, previous)
    assert received == [signal.SIGTERM]


def test_outside_the_main_thread_it_does_nothing(default_sigterm: None) -> None:
    # signal.signal raises ValueError off the main thread: CliRunner in a test thread, for one.
    seen: list[Any] = []

    def in_a_thread() -> None:
        with sigterm_interrupts():
            seen.append(signal.getsignal(signal.SIGTERM))

    thread = threading.Thread(target=in_a_thread)
    thread.start()
    thread.join()

    assert seen == [signal.SIG_DFL]
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL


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
    command: str, environment: Path, monkeypatch: pytest.MonkeyPatch, default_sigterm: None
) -> None:
    before = signal.getsignal(signal.SIGTERM)
    handlers = _Handlers()
    runner_class: Callable[[], _SpyRunner] = type("Runner", (_SpyRunner,), {"handlers": handlers})
    monkeypatch.setattr(dbt_runner, "dbtRunner", runner_class)
    monkeypatch.setattr(duck, "connect", handlers.spy)

    CliRunner().invoke(app, COMMANDS[command])

    assert handlers.seen == [signal.default_int_handler]
    assert signal.getsignal(signal.SIGTERM) is before


def test_validate_is_interruptible_while_it_imports_great_expectations(
    environment: Path, monkeypatch: pytest.MonkeyPatch, default_sigterm: None
) -> None:
    # Importing Great Expectations takes seconds: a stop during it must not wait out the grace.
    from streamhouse.quality import cli as quality_cli

    seen: list[Any] = []
    monkeypatch.setattr(
        quality_cli,
        "_quiet_great_expectations",
        lambda: seen.append(signal.getsignal(signal.SIGTERM)),
    )

    CliRunner().invoke(app, COMMANDS["quality-validate"])

    assert seen
    assert all(handler is signal.default_int_handler for handler in seen)
