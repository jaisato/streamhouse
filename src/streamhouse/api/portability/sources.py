"""Where a holder's data are read from: the four Silver tables and the sessions aggregate.

Silver and the aggregates live in the bucket of the streaming job
(``STREAMHOUSE_STREAMING_BUCKET``), not in the lakehouse bucket of
:class:`~streamhouse.config.S3Settings`. The API reads no Gold table (ruling R26): a holder's
sessions come from ``aggregates/charging_sessions`` in both freshness modes. A URI never becomes
SQL text: :func:`relation_sql` gives the ``FROM`` item with a ``?`` for it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from streamhouse.api.portability.records import RECORD_SPECS, RecordType
from streamhouse.config import S3Settings, StreamingLocationSettings
from streamhouse.lakehouse.specs import CHARGING_SESSIONS


@dataclass(frozen=True)
class DataSources:
    """The URI of each record type's Silver table and of the sessions aggregate."""

    silver: Mapping[RecordType, str]
    sessions: str

    @classmethod
    def from_settings(cls, s3: S3Settings, location: StreamingLocationSettings) -> DataSources:
        """The tables in the store: ``s3://<streaming bucket of location>/<table path>``.

        ``s3`` is the store the API reads them from (its DuckDB connection is made with it); its
        own buckets hold none of these tables, so no URI is built from them.
        """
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
