"""Structured logging shared by every component: one event per line, JSON by default."""

from __future__ import annotations

import logging
import sys
from typing import TYPE_CHECKING, Any, TextIO

import structlog
from structlog.typing import EventDict, Processor

from streamhouse.config import LogLevel
from streamhouse.error_text import strip_url_credentials

if TYPE_CHECKING:
    _StreamHandler = logging.StreamHandler[TextIO]
else:
    _StreamHandler = logging.StreamHandler

_SHARED_PROCESSORS: list[Processor] = [
    structlog.contextvars.merge_contextvars,
    structlog.stdlib.add_logger_name,
    structlog.stdlib.add_log_level,
    structlog.processors.TimeStamper(fmt="iso", utc=True),
    structlog.processors.StackInfoRenderer(),
    structlog.processors.format_exc_info,
]

#: Loggers kept at WARNING whatever the level: Alembic logs one line per plugin at INFO the first
#: time it is imported, before any command of ``streamhouse api`` has done anything.
_QUIET_LOGGERS = ("alembic.runtime.plugins",)


class _CurrentStdoutHandler(_StreamHandler):
    """Stream handler that writes to whatever ``sys.stdout`` is when a record is emitted.

    Binding the stream at configure time would keep a reference to a replaced (and possibly
    closed) stdout, as happens with output capture in tests or in embedded runners.
    """

    def __init__(self) -> None:
        super().__init__(sys.stdout)

    def emit(self, record: logging.LogRecord) -> None:
        self.stream = sys.stdout
        super().emit(record)

    def flush(self) -> None:
        self.stream = sys.stdout
        super().flush()


def _impose_service(service: str) -> Processor:
    """Attach ``service`` to every log event, overriding any caller-supplied value."""

    def processor(_logger: Any, _method_name: str, event_dict: EventDict) -> EventDict:
        event_dict["service"] = service
        return event_dict

    return processor


def scrub_url_credentials(_logger: Any, _method_name: str, event_dict: EventDict) -> EventDict:
    """Remove ``user:password@`` from URLs in every string field, including formatted exceptions."""
    for key, value in list(event_dict.items()):
        if isinstance(value, str):
            event_dict[key] = strip_url_credentials(value)
    return event_dict


def configure_logging(
    level: LogLevel = "INFO", json_output: bool = True, service: str = "cli"
) -> None:
    """Route structlog, stdlib logging and Python warnings through a single stdout handler.

    Calling it again replaces the previous configuration; the CLI calls it once with the
    values from the settings.
    """
    shared_processors: list[Processor] = [
        *_SHARED_PROCESSORS,
        _impose_service(service),
        scrub_url_credentials,
    ]
    renderer: Processor = (
        structlog.processors.JSONRenderer()
        if json_output
        else structlog.dev.ConsoleRenderer(colors=False)
    )
    structlog.configure(
        processors=[*shared_processors, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[structlog.stdlib.ProcessorFormatter.remove_processors_meta, renderer],
    )
    handler = _CurrentStdoutHandler()
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    for name in _QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
    logging.captureWarnings(False)
    logging.captureWarnings(True)


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a structured logger bound to ``name``."""
    logger: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(name)
    return logger
