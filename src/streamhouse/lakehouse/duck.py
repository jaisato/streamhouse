"""DuckDB access to the Delta tables: ``delta_scan`` over local paths or the S3 store."""

from __future__ import annotations

from urllib.parse import urlsplit

import duckdb

from streamhouse.config import S3Settings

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
