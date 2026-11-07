"""``streamhouse streaming run`` and ``streamhouse streaming control``.

``run`` is the Spark driver in the foreground, stopped by SIGTERM or SIGINT: the command only
parses options, loads the settings and wires the signals; the work is in
:mod:`streamhouse.streaming.driver`. PySpark is imported inside it, so importing the CLI works
without the ``streaming`` extra. ``control`` is one HTTP call to the running driver's control
plane (:mod:`streamhouse.streaming.control`) with the standard library only.
"""

from __future__ import annotations

import errno
import json
import logging
import signal
import threading
import urllib.error
import urllib.request
from collections.abc import Callable
from enum import StrEnum
from types import FrameType
from typing import Annotated, Any
from urllib.parse import urlencode

import typer

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings, load_settings

streaming_app = typer.Typer(help="Run the Spark streaming job.", no_args_is_help=True)

#: What binding the control plane's port raises when it is taken or not available on this host.
_PORT_ERRNOS = frozenset({errno.EADDRINUSE, errno.EADDRNOTAVAIL})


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
    name is unknown, Spark or the object store stayed unreachable at start-up or the control port
    is taken.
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
    except OSError as error:
        # The control plane binds its port once the queries start; another process may hold it.
        if error.errno not in _PORT_ERRNOS:
            raise
        typer.echo(
            f"the control plane cannot listen on control port {streaming.control_port} "
            f"({error.strerror or error}): free it or set STREAMHOUSE_STREAMING_CONTROL_PORT",
            err=True,
        )
        raise typer.Exit(code=1) from None
    finally:
        restore()
    raise typer.Exit(code=code)


class ControlAction(StrEnum):
    """What ``streamhouse streaming control`` asks the driver for."""

    optimize = "optimize"
    vacuum = "vacuum"
    retention = "retention"
    backfill = "backfill"
    health = "health"
    queries = "queries"


#: Method and path of each action on the control plane.
_ENDPOINTS: dict[ControlAction, tuple[str, str]] = {
    ControlAction.optimize: ("POST", "/maintenance/optimize"),
    ControlAction.vacuum: ("POST", "/maintenance/vacuum"),
    ControlAction.retention: ("POST", "/maintenance/retention"),
    ControlAction.backfill: ("POST", "/backfill"),
    ControlAction.health: ("GET", "/health"),
    ControlAction.queries: ("GET", "/queries"),
}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never follow a redirect: it would send the token to wherever the ``Location`` points."""

    def redirect_request(self, *_args: Any, **_kwargs: Any) -> None:
        return None


#: urllib's opener without redirects: a 3xx answer is an error like any other non-2xx.
_OPENER = urllib.request.build_opener(_NoRedirect)
#: Seconds to wait for an answer: reads are quick, an OPTIMIZE or a backfill can take minutes.
_READ_TIMEOUT_S = 30
_OPERATION_TIMEOUT_S = 3600


@streaming_app.command("control")
def control(
    action: Annotated[
        ControlAction,
        typer.Argument(
            help="optimize, vacuum, retention or backfill run maintenance; health, queries read.",
            show_default=False,
        ),
    ],
    hours: Annotated[
        int,
        typer.Option("--hours", min=1, help="backfill: how many hours of Bronze to look back on."),
    ] = 24,
    retain_hours: Annotated[
        int,
        typer.Option(
            "--retain-hours",
            min=168,
            help="vacuum: hours of history to keep (Delta refuses less than 168).",
        ),
    ] = 168,
    url: Annotated[
        str | None,
        typer.Option(
            "--url",
            help="Control plane URL; default http://127.0.0.1:<STREAMHOUSE_STREAMING_CONTROL_PORT>.",
            show_default=False,
        ),
    ] = None,
) -> None:
    """Call the control plane of the running streaming driver and print its JSON answer.

    The token is STREAMHOUSE_STREAMING_CONTROL_TOKEN. Exit code 0 on a 2xx answer, 1 otherwise
    (another operation running, an unhealthy query, a bad token, an unreachable driver).
    """
    errors: list[str] = []
    settings = load_settings(StreamingSettings, errors)
    if settings is None:
        for line in errors:
            typer.echo(line, err=True)
        raise typer.Exit(code=1)
    if url is None:
        if settings.control_port == 0:
            typer.echo(
                "the control plane is off (STREAMHOUSE_STREAMING_CONTROL_PORT=0): pass --url",
                err=True,
            )
            raise typer.Exit(code=1)
        url = f"http://127.0.0.1:{settings.control_port}"
    if not url.startswith(("http://", "https://")):
        typer.echo(f"--url must be an http:// or https:// URL, not {url!r}", err=True)
        raise typer.Exit(code=1)
    method, path = _ENDPOINTS[action]
    params = {
        ControlAction.vacuum: {"retain_hours": retain_hours},
        ControlAction.backfill: {"hours": hours},
    }.get(action)
    target = url.rstrip("/") + path + (f"?{urlencode(params)}" if params else "")
    request = urllib.request.Request(  # noqa: S310 - the scheme is checked above
        target,
        method=method,
        headers={"Authorization": f"Bearer {settings.control_token.get_secret_value()}"},
    )
    timeout = _READ_TIMEOUT_S if method == "GET" else _OPERATION_TIMEOUT_S
    try:
        with _OPENER.open(request, timeout=timeout) as response:
            typer.echo(json.dumps(json.loads(response.read()), indent=2))
    except urllib.error.HTTPError as error:
        with error:
            _report_failure(error.code, error.read())
        raise typer.Exit(code=1) from None
    except (urllib.error.URLError, OSError) as error:
        reason = getattr(error, "reason", error)
        typer.echo(f"cannot reach the control plane at {url}: {reason}", err=True)
        raise typer.Exit(code=1) from None


def _report_failure(status: int, raw: bytes) -> None:
    """A non-2xx answer: its ``error`` to stderr, or the whole JSON body (an unhealthy driver)."""
    try:
        body: Any = json.loads(raw)
    except ValueError:
        typer.echo(f"the control plane answered {status} without JSON", err=True)
        return
    if isinstance(body, dict) and "error" in body:
        extra = {key: value for key, value in body.items() if key != "error"}
        detail = f" {json.dumps(extra)}" if extra else ""
        typer.echo(f"{status} {body['error']}{detail}", err=True)
    else:
        typer.echo(json.dumps(body, indent=2))
