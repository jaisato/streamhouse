"""SIGTERM for the one-off commands that run as PID 1 of a task container."""

from __future__ import annotations

import signal
import threading
from collections.abc import Iterator
from contextlib import contextmanager


@contextmanager
def sigterm_interrupts() -> Iterator[None]:
    """A SIGTERM raises ``KeyboardInterrupt`` for the block, as Ctrl+C does; then the old handler.

    In a task container ``streamhouse`` is PID 1, and PID 1 ignores a signal it does not handle:
    ``docker stop`` (Airflow killing the task) would wait out its grace period while the command
    kept working. The Docker provider does not expose ``init``, so the command asks for the
    interrupt itself. Long-running services (the producer, the streaming driver) have their own
    handling and do not use this.

    Only the default disposition is replaced: a handler somebody else installed keeps working.
    Outside the main thread, where Python does not allow changing it, nothing happens.
    """
    if (
        threading.current_thread() is not threading.main_thread()
        or signal.getsignal(signal.SIGTERM) is not signal.SIG_DFL
    ):
        yield
        return
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
