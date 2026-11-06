"""DuckDB access to the Delta tables: ``delta_scan`` over local paths or the S3 store."""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import urlsplit

import duckdb

from streamhouse.config import S3Settings

_LOG_FILE = re.compile(r"/(\d{20})\.(json|checkpoint\.parquet)$")
_PROTOCOL_JSON = (
    "SELECT protocol FROM read_json(?, format='newline_delimited', filename=true, columns={"
    "protocol: 'STRUCT(minReaderVersion INTEGER, minWriterVersion INTEGER, "
    "readerFeatures VARCHAR[], writerFeatures VARCHAR[])'}) "
    "WHERE protocol IS NOT NULL ORDER BY filename DESC LIMIT 1"
)
_PROTOCOL_CHECKPOINT = "SELECT protocol FROM read_parquet(?) WHERE protocol IS NOT NULL LIMIT 1"

SECRET_NAME = "streamhouse_s3"  # noqa: S105 - the name of the DuckDB secret, not a credential


def delta_uri(uri: str) -> str:
    """The URI DuckDB understands: ``s3a://`` (Spark) becomes ``s3://``; others are unchanged."""
    return "s3://" + uri.removeprefix("s3a://") if uri.startswith("s3a://") else uri


def _create_secret(con: duckdb.DuckDBPyConnection, s3: S3Settings) -> None:
    endpoint = urlsplit(s3.endpoint)
    # Prepared parameters: the credentials never become text that could reach a log.
    con.execute(
        f"CREATE OR REPLACE TEMPORARY SECRET {SECRET_NAME} "
        "(TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL ?, REGION ?)",
        [
            s3.access_key.get_secret_value(),
            s3.secret_key.get_secret_value(),
            endpoint.netloc,
            endpoint.scheme == "https",
            s3.region,
        ],
    )


def connect(s3: S3Settings | None = None) -> duckdb.DuckDBPyConnection:
    """An in-memory connection with ``delta`` loaded, and ``httpfs`` plus an S3 secret if ``s3``.

    The first ``INSTALL`` of an extension downloads it (later ones use DuckDB's cache). Errors
    name the endpoint only: the DuckDB message could echo the credentials.
    """
    con = duckdb.connect()
    try:
        con.execute("INSTALL delta")
        con.execute("LOAD delta")
        if s3 is not None:
            con.execute("INSTALL httpfs")
            con.execute("LOAD httpfs")
            _create_secret(con, s3)
    except duckdb.Error:
        con.close()
        where = urlsplit(s3.endpoint).netloc if s3 is not None else "local"
        raise RuntimeError(f"DuckDB could not be set up for {where}") from None
    return con


def count_rows(con: duckdb.DuckDBPyConnection, uri: str) -> int:
    """The number of rows of the Delta table at ``uri``."""
    rows = con.execute("SELECT count(*) FROM delta_scan(?)", [delta_uri(uri)]).fetchall()
    return int(rows[0][0])


@dataclass(frozen=True)
class DeltaLog:
    """What the transaction log says: the last version and, if it can be found, the protocol.

    ``features`` are the reader and writer features the log names explicitly (empty for the
    legacy protocol, which is what :func:`streamhouse.lakehouse.tables.assert_compatible` wants).
    """

    version: int
    min_reader: int | None
    min_writer: int | None
    features: tuple[str, ...]


def _protocol(
    con: duckdb.DuckDBPyConnection, json_files: list[str], checkpoint: str | None
) -> tuple[int, int, tuple[str, ...]] | None:
    """The protocol action of the newest commit that has one, else the one in the checkpoint.

    A commit file only carries a ``protocol`` action when the protocol changed, and the log
    cleanup deletes old commits, so after enough time only the checkpoint still has it.
    """
    queries: list[tuple[str, list[str]]] = []
    if json_files:
        queries.append((_PROTOCOL_JSON, json_files))
    if checkpoint is not None:
        queries.append((_PROTOCOL_CHECKPOINT, [checkpoint]))
    for sql, files in queries:
        row = con.execute(sql, [files]).fetchone()
        if row is not None:
            protocol = row[0]
            features = {*(protocol["readerFeatures"] or ()), *(protocol["writerFeatures"] or ())}
            return (
                protocol["minReaderVersion"],
                protocol["minWriterVersion"],
                tuple(sorted(features)),
            )
    return None


def read_log(con: duckdb.DuckDBPyConnection, uri: str) -> DeltaLog | None:
    """Read the last version and the protocol from ``_delta_log`` of ``uri``; ``None`` if no table.

    DuckDB's ``delta_scan`` exposes no protocol, so the log is read directly: the version is the
    highest number in the file names, the protocol comes from :func:`_protocol`.
    """
    pattern = delta_uri(uri).rstrip("/") + "/_delta_log/*"
    found = sorted(row[0] for row in con.execute("SELECT file FROM glob(?)", [pattern]).fetchall())
    matches = [(m, name) for name in found if (m := _LOG_FILE.search(name))]
    if not matches:
        return None
    version = max(int(m.group(1)) for m, _ in matches)
    commits = [name for m, name in matches if m.group(2) == "json"]
    checkpoints = [name for m, name in matches if m.group(2) != "json"]
    protocol = _protocol(con, commits, checkpoints[-1] if checkpoints else None)
    if protocol is None:
        return DeltaLog(version, None, None, ())
    return DeltaLog(version, *protocol)
