"""The dashboard's DuckDB connection to the store, without Streamlit: the app and ``serve`` open it.

:func:`open_connection` sets it up as the API's connections for its queries are
(:func:`streamhouse.lakehouse.duck.store_connections`): the S3 secret, the time zone in UTC,
:data:`DUCKDB_THREADS` threads, ``duckdb_memory_limit`` of :class:`DashboardSettings` and the
API's short network timeouts, so a store that does not answer holds a page a few seconds, not
minutes. Setting it up asks the store nothing. The app keeps one per process
(:func:`streamhouse.dashboard.cache.connection`); ``streamhouse dashboard serve`` opens one and
closes it, to fail at start on settings DuckDB refuses. Nothing here loads Streamlit, whose
caches warn outside a server.
"""

from __future__ import annotations

import duckdb

from streamhouse.config import DashboardSettings, S3Settings
from streamhouse.lakehouse.duck import store_connections

#: DuckDB's threads, the API's default: the dashboard's queries are small and its memory short.
DUCKDB_THREADS = 2


def open_connection(settings: DashboardSettings, s3: S3Settings) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection to the store of ``s3``, within ``settings.duckdb_memory_limit``.

    A :class:`~streamhouse.lakehouse.duck.DuckDBSetupError` if an extension will not load or the
    S3 secret cannot be made, and DuckDB's own error if it refuses the memory limit.
    """
    return store_connections(
        s3, memory_limit=settings.duckdb_memory_limit, threads=DUCKDB_THREADS
    )()
