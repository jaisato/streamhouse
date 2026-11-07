"""``streamhouse streaming run``: the Spark driver in the foreground, stopped by SIGTERM or SIGINT.

The command only parses options, loads the settings and wires the signals; the work is in
:mod:`streamhouse.streaming.driver`. PySpark is imported inside the command, so importing the CLI
works without the ``streaming`` extra.
"""

from __future__ import annotations

import logging
import signal
import threading
from collections.abc import Callable
from types import FrameType
from typing import Annotated

import typer

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings, load_settings

streaming_app = typer.Typer(help="Run the Spark streaming job.", no_args_is_help=True)


def _stop_on_signals(stop: threading.Event) -> Callable[[], None]:
    """Make SIGTERM and SIGINT set ``stop``; return the function that restores the old handlers."""

    def handler(_number: int, _frame: FrameType | None) -> None:
        stop.set()

    previous = {
        number: signal.signal(number, handler) for number in (signal.SIGTERM, signal.SIGINT)
    }

    def restore() -> None:
        for number, old in previous.items():
            signal.signal(number, old)

    return restore


@streaming_app.command("run")
def run(
    queries: Annotated[
        str,
        typer.Option("--queries", help="Comma-separated queries to run, e.g. bronze,silver."),
    ] = "bronze",
) -> None:
    """Run the streaming queries in one Spark driver until SIGTERM or SIGINT.

    Exit code 0 after a requested stop, 1 if a query failed, the settings are incomplete, a query
    name is unknown or Spark or the object store stayed unreachable at start-up.
    """
    # A name given twice would start the same query twice; dict.fromkeys keeps the first order.
    names = list(dict.fromkeys(name.strip() for name in queries.split(",") if name.strip()))
    errors: list[str] = []
    streaming = load_settings(StreamingSettings, errors)
    kafka = load_settings(KafkaSettings, errors)
    s3 = load_settings(S3Settings, errors)
    if streaming is None or kafka is None or s3 is None:
        for line in errors:
            typer.echo(line, err=True)
        raise typer.Exit(code=1)

    # Imported here because PySpark and Delta are an optional extra.
    from streamhouse.streaming import driver
    from streamhouse.streaming.context import StreamingContext

    # py4j logs every call through the gateway at INFO, burying the driver's own lines.
    logging.getLogger("py4j").setLevel(logging.WARNING)
    stop = threading.Event()
    restore = _stop_on_signals(stop)

    def reinstall(_spark: object) -> None:
        # SparkContext replaces the SIGINT handler while it starts: put ours back. ``restore``
        # still returns the handlers the process had before the command.
        _stop_on_signals(stop)

    try:
        code = driver.run_streaming(
            StreamingContext(streaming, kafka, s3),
            names,
            stop,
            after_session=reinstall,
        )
    except (driver.StartupError, driver.UnknownQueryError) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from None
    finally:
        restore()
    raise typer.Exit(code=code)
