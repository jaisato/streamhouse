"""Where a holder's data are read from: the four Silver tables and the sessions aggregate.

Silver and the aggregates live in the bucket of the streaming job
(``STREAMHOUSE_STREAMING_BUCKET``), not in the lakehouse bucket of
:class:`~streamhouse.config.S3Settings`. The API reads no Gold table (ruling R26): a holder's
sessions come from ``aggregates/charging_sessions`` in both freshness modes. A URI never becomes
SQL text: :func:`relation_sql` gives the ``FROM`` item with a ``?`` for it. Before a table is
scanned, :func:`check_reachable` asks the store once whether it answers (ruling R43).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING

from streamhouse.api.portability.records import RECORD_SPECS, RecordType
from streamhouse.config import StreamingLocationSettings
from streamhouse.lakehouse.specs import CHARGING_SESSIONS

if TYPE_CHECKING:
    import duckdb


@dataclass(frozen=True)
class DataSources:
    """The URI of each record type's Silver table and of the sessions aggregate."""

    silver: Mapping[RecordType, str]
    sessions: str

    @classmethod
    def from_settings(cls, location: StreamingLocationSettings) -> DataSources:
        """The tables in the store: ``s3://<streaming bucket of location>/<table path>``."""
        return cls._under(f"s3://{location.bucket}")

    @classmethod
    def from_root(cls, root: Path) -> DataSources:
        """The tables under a local directory laid out like the bucket (the test fixtures)."""
        return cls._under(str(root))

    @classmethod
    def _under(cls, base: str) -> DataSources:
        silver = {kind: f"{base}/{spec.table.path}" for kind, spec in RECORD_SPECS.items()}
        return cls(MappingProxyType(silver), f"{base}/{CHARGING_SESSIONS.path}")


def relation_sql(uri: str) -> str:
    """The ``FROM`` item that reads ``uri``, whose one parameter (``?``) is the URI itself.

    ``read_parquet`` for a Parquet file or pattern (``.parquet``, ``*.parquet``; the benchmark's
    copy of Silver), ``delta_scan`` for a Delta table otherwise.
    """
    return "read_parquet(?)" if uri.endswith(".parquet") else "delta_scan(?)"


def check_reachable(con: duckdb.DuckDBPyConnection, uri: str) -> None:
    """Ask the store once, through httpfs, for the log of the Delta table at ``uri``.

    :class:`duckdb.Error` if the store does not answer within the connection's ``http_timeout``
    and ``http_retries``. ``delta_scan`` reads the log with delta-kernel, which keeps to its own
    retries (ten, about a minute against a store that does not answer) and ignores both DuckDB's
    settings and an interruption; httpfs keeps to them. So a store already down is told within
    seconds; one that goes down after this question, or that answers it but stops serving files,
    still costs delta-kernel's minute. Whether the table has a checkpoint, or exists at all, does
    not matter here: a table not written yet is ``delta_scan``'s error. The question is a listing
    (a path with a wildcard): a plain path is never sent to the store.
    """
    con.execute("SELECT count(*) FROM glob(?)", [f"{uri.rstrip('/')}/_delta_log/_last_checkpoint*"])
