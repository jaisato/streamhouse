"""One line about an error in the API and the dashboard: :mod:`streamhouse.error_text`, and a cause.

The CLI, whose output the operator reads in their own terminal, keeps every place with
:func:`describe`. The server's logs (a page that could not be read, a readiness probe that failed)
take :func:`log_fields`, and what a holder may read of an error (a failed export) is
:func:`describe_without_locations`: neither says where it happened. The traceback of an internal
error (a 500), which the server logs, carries the whole text.

What this module adds is the one error of the API whose text is all place: a DuckDB connection
that could not be set up (:class:`~streamhouse.lakehouse.duck.DuckDBSetupError`) names the store.
Both lines without places give instead the type of DuckDB's error under it, its ``cause``.
"""

from __future__ import annotations

from streamhouse import error_text
from streamhouse.error_text import MAX_ERROR_TEXT, describe, without_locations
from streamhouse.lakehouse.duck import DuckDBSetupError

__all__ = [
    "MAX_ERROR_TEXT",
    "describe",
    "describe_without_locations",
    "log_fields",
    "without_locations",
]


def log_fields(error: BaseException, *known: str) -> dict[str, str]:
    """As :func:`streamhouse.error_text.log_fields`, but a connection not set up gives its cause.

    For a :class:`~streamhouse.lakehouse.duck.DuckDBSetupError`, ``cause`` (the type of DuckDB's
    error) instead of a message: its text names the store.
    """
    if isinstance(error, DuckDBSetupError):
        return {"error": type(error).__name__, "cause": error.duckdb_error}
    return error_text.log_fields(error, *known)


def describe_without_locations(
    error: BaseException | str, *known: str, limit: int = MAX_ERROR_TEXT
) -> str:
    """As :func:`streamhouse.error_text.describe_without_locations`, with the cause of a
    connection not set up (see :func:`log_fields`) as its text."""
    if isinstance(error, DuckDBSetupError):
        return f"{type(error).__name__}: {error.duckdb_error}"[:limit]
    return error_text.describe_without_locations(error, *known, limit=limit)
