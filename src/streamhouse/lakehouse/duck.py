"""DuckDB access to the Delta tables: ``delta_scan`` over local paths or the S3 store, and the
connections to the store that the API and the dashboard read it with (:func:`store_connections`).
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

import duckdb

from streamhouse.config import S3Settings
from streamhouse.logging import get_logger

_LOG_FILE = re.compile(r"/(\d{20})\.(json|checkpoint\.parquet)$")
_PROTOCOL_JSON = (
    "SELECT protocol FROM read_json(?, format='newline_delimited', filename=true, columns={"
    "protocol: 'STRUCT(minReaderVersion INTEGER, minWriterVersion INTEGER, "
    "readerFeatures VARCHAR[], writerFeatures VARCHAR[])'}) "
    "WHERE protocol IS NOT NULL ORDER BY filename DESC LIMIT 1"
)
_PROTOCOL_CHECKPOINT = "SELECT protocol FROM read_parquet(?) WHERE protocol IS NOT NULL LIMIT 1"

#: The phrases of a missing file in DuckDB's error, which a read takes for "does not exist": httpfs
#: (S3) answers with a 404, the local file system with "No files found". A bare "404" is not
#: enough: a request id or a byte count may contain one. The reads of the Delta logs here and
#: those of the quality results of the dashboard (:mod:`streamhouse.dashboard.quality`) use it.
NOT_FOUND = re.compile(r"HTTP 404|\(404\)|404 Not Found|No files found|NoSuchKey", re.IGNORECASE)
#: Most commits read after a checkpoint (a checkpoint is written every 10, so this is never near).
MAX_PROBES = 1_000
#: Most commit files the listing fallback reads, the newest ones: without a usable checkpoint a
#: table normally has fewer than 10 commits, but a long log must not turn into one huge read.
MAX_LISTED_COMMITS = 50
_log = get_logger(__name__)

#: Where :func:`connect` installs and loads the extensions from, when no directory is passed. The
#: application image sets it to the directory its build baked ``delta`` and ``httpfs`` into: the
#: container's file system is read-only and its user has no home for DuckDB's ``~/.duckdb``.
EXTENSION_DIRECTORY_ENV = "STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY"

SECRET_NAME = "streamhouse_s3"  # noqa: S105 - the name of the DuckDB secret, not a credential


class DuckDBSetupError(RuntimeError):
    """A connection could not be set up: an extension would not install or load, or the S3 secret
    could not be made.

    The text names the endpoint and the type of DuckDB's error; ``duckdb_error`` is that type
    alone, for whoever must say what failed without naming where (the API's log).
    """

    def __init__(self, where: str, duckdb_error: str) -> None:
        super().__init__(f"DuckDB could not be set up for {where}: {duckdb_error}")
        self.duckdb_error = duckdb_error


def delta_uri(uri: str) -> str:
    """The URI DuckDB understands: ``s3a://`` (Spark) becomes ``s3://``; others are unchanged."""
    return "s3://" + uri.removeprefix("s3a://") if uri.startswith("s3a://") else uri


def parquet_glob(directory: str) -> str:
    """The pattern for ``read_parquet`` over the ``.parquet`` files directly under ``directory``.

    Only for ``read_parquet``, which reports "No files found" when nothing matches. Never feed it
    to ``glob()`` to test existence: on S3 that answers for keys that are not there.
    """
    return delta_uri(directory).rstrip("/") + "/*.parquet"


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


def connect(
    s3: S3Settings | None = None, *, extension_directory: str | None = None
) -> duckdb.DuckDBPyConnection:
    """An in-memory connection with ``delta`` loaded, and ``httpfs`` plus an S3 secret if ``s3``.

    The first ``INSTALL`` of an extension downloads it (later ones use DuckDB's cache). With an
    ``extension_directory`` (or, without one, a non-empty :data:`EXTENSION_DIRECTORY_ENV`) the
    connection first sets DuckDB's ``extension_directory`` to it, so ``INSTALL`` finds there what
    was installed before (no download) and ``LOAD`` reads from there; otherwise DuckDB keeps its
    default, ``~/.duckdb/extensions``. A failure is a :class:`DuckDBSetupError`, which names the
    endpoint and the type of the DuckDB error. The text of an ``INSTALL`` or ``LOAD`` error is
    logged at DEBUG; that of the secret's creation never is, as it could echo the credentials.
    """
    where = urlsplit(s3.endpoint).netloc if s3 is not None else "local"
    directory = extension_directory or os.environ.get(EXTENSION_DIRECTORY_ENV) or None
    con = duckdb.connect()
    try:
        if directory is not None:
            con.execute("SET extension_directory = ?", [directory])
        con.execute("INSTALL delta")
        con.execute("LOAD delta")
        if s3 is not None:
            con.execute("INSTALL httpfs")
            con.execute("LOAD httpfs")
    except duckdb.Error as error:
        con.close()
        _log.debug("duckdb_setup_failed", where=where, error=str(error))
        raise DuckDBSetupError(where, type(error).__name__) from None
    if s3 is not None:
        try:
            _create_secret(con, s3)
        except duckdb.Error as error:
            con.close()
            raise DuckDBSetupError(where, type(error).__name__) from None
    return con


#: Seconds an operation of httpfs waits for the store (to connect, send or receive) before it
#: fails, and the retries it gets. Resolving the store's name is not within them: with the
#: resolver of compose (one try of 1 s), a page found its store gone in 2 to 4 s, measured.
HTTP_TIMEOUT_S = 3
HTTP_RETRIES = 1


def store_connections(
    s3: S3Settings, *, memory_limit: str, threads: int
) -> Callable[[], duckdb.DuckDBPyConnection]:
    """DuckDB connections to the store of ``s3``, in UTC and within ``memory_limit`` and
    ``threads``.

    They keep their connections to the store open from one file to the next
    (``httpfs_connection_caching``): a query reads every file of its table that it
    cannot prune, a few hundred in a day of Silver before its compaction, and without it opened a
    connection for each one (690 per query on 688 files, 841 on 836, measured), which ran the
    container out of ports within a minute of steady reads; with it, 3 to 7 (7 on 836 and on
    1 020 files). It only reuses connections: no table's
    state is cached, so a new commit is in the next query. An operation of httpfs that the store
    does not answer within :data:`HTTP_TIMEOUT_S` fails after :data:`HTTP_RETRIES` retry
    (DuckDB's defaults, 30 s and 3, held a slot for up to two minutes).

    They also start the background thread of the jemalloc built into DuckDB
    (``allocator_background_threads``), which gives back to the system the memory DuckDB lets go:
    without it, what a large export or page had used stayed taken by the process. The thread is
    the process's, and each new instance of DuckDB sets it to its own value as it opens (off
    unless set), so every process that opens its instances here turns it on with each of them:
    in the service ``api``, the queries' and the export worker's, which opens with the first
    export; in the dashboard, its one connection, which opens with the first page that reads the
    store. Closing an instance turns it off for the whole process, another still open
    (measured): ``api`` closes no pool while the other serves (ADR-0013), and the dashboard keeps
    its one open while it serves (its menu does not offer to empty Streamlit's cache, after which
    the next query would open another instance and the old one could close after it).
    """

    def open_connection() -> duckdb.DuckDBPyConnection:
        con = connect(s3)
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET memory_limit = ?", [memory_limit])
        con.execute("SET threads = ?", [threads])
        con.execute("SET temp_directory = ''")
        # GLOBAL: a plain SET is the connection's own, and the pool's cursors would not see it.
        con.execute("SET GLOBAL httpfs_connection_caching = true")
        con.execute("SET GLOBAL http_timeout = ?", [HTTP_TIMEOUT_S])
        con.execute("SET GLOBAL http_retries = ?", [HTTP_RETRIES])
        con.execute("SET GLOBAL allocator_background_threads = true")
        return con

    return open_connection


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


def _read_text(con: duckdb.DuckDBPyConnection, path: str) -> str | None:
    """The content of the exact file ``path``, or ``None`` if it does not exist.

    Existence is established by reading: ``glob`` of an exact key answers "found" on S3 whether
    or not the object exists. A 404 (S3) or a missing file (local) means "does not exist"; any
    other error (credentials, network) propagates.
    """
    try:
        rows = con.execute("SELECT content FROM read_text(?)", [path]).fetchall()
    except duckdb.IOException as error:
        if NOT_FOUND.search(str(error)):
            return None
        raise
    return str(rows[0][0]) if rows else None


def _protocol_action(text: str) -> tuple[int, int, tuple[str, ...]] | None:
    """The ``protocol`` action of a commit file, if it has one."""
    for line in text.splitlines():
        action = json.loads(line).get("protocol") if line.strip() else None
        if action is not None:
            features = {
                *(action.get("readerFeatures") or ()),
                *(action.get("writerFeatures") or ()),
            }
            return action["minReaderVersion"], action["minWriterVersion"], tuple(sorted(features))
    return None


def _from_checkpoint(con: duckdb.DuckDBPyConnection, log_dir: str) -> DeltaLog | None:
    """Read the log from its last checkpoint without touching the commits before it.

    ``_last_checkpoint`` names the version ``v`` of the newest checkpoint; its parquet holds the
    protocol. Only the commits after ``v`` can hold a newer protocol action and say what the last
    version is: they are read one by one (``v+1``, ``v+2``...) by exact name, and the probing
    stops at the first one that does not exist and, whatever happens, after
    :data:`MAX_PROBES` versions (the result then is the last version read, with a WARNING). This
    assumes the single-part checkpoint of ``delta.checkpointPolicy=classic`` (the table
    properties pin it): a multi-part checkpoint (``parts`` in ``_last_checkpoint``) is not matched.
    Returns ``None`` when there is no usable checkpoint (a young table, under 10 commits).
    """
    last = _read_text(con, f"{log_dir}/_last_checkpoint")
    if last is None:
        return None
    try:
        info = json.loads(last)
    except ValueError:  # empty or half-written: Delta replaces it, but never mind, list instead
        return None
    if info.get("parts") is not None or "version" not in info:
        return None
    version = int(info["version"])
    checkpoint = f"{log_dir}/{version:020d}.checkpoint.parquet"
    try:
        con.execute("SELECT 1 FROM read_parquet(?) LIMIT 1", [checkpoint]).fetchall()
    except duckdb.IOException as error:
        if NOT_FOUND.search(str(error)):
            return None
        raise
    protocol = None
    for _ in range(MAX_PROBES):
        text = _read_text(con, f"{log_dir}/{version + 1:020d}.json")
        if text is None:
            break
        version += 1
        protocol = _protocol_action(text) or protocol
    else:
        _log.warning("delta_log_probe_capped", table=log_dir, limit=MAX_PROBES, version=version)
    protocol = protocol or _protocol(con, [], checkpoint)
    return DeltaLog(version, *protocol) if protocol else DeltaLog(version, None, None, ())


def read_log(con: duckdb.DuckDBPyConnection, uri: str) -> DeltaLog | None:
    """Read the last version and the protocol from ``_delta_log`` of ``uri``; ``None`` if no table.

    DuckDB's ``delta_scan`` exposes no protocol, so the log is read directly. A table with a
    checkpoint is read from it (:func:`_from_checkpoint`), which costs a few requests whatever the
    log's length. Otherwise the whole directory is listed: the version is the highest number in the
    file names and the protocol comes from :func:`_protocol` over the newest
    :data:`MAX_LISTED_COMMITS` commits (such a log normally has under 10).
    """
    log_dir = delta_uri(uri).rstrip("/") + "/_delta_log"
    from_checkpoint = _from_checkpoint(con, log_dir)
    if from_checkpoint is not None:
        return from_checkpoint
    found = sorted(
        row[0] for row in con.execute("SELECT file FROM glob(?)", [log_dir + "/*"]).fetchall()
    )
    matches = [(m, name) for name in found if (m := _LOG_FILE.search(name))]
    if not matches:
        return None
    version = max(int(m.group(1)) for m, _ in matches)
    commits = [name for m, name in matches if m.group(2) == "json"][-MAX_LISTED_COMMITS:]
    checkpoints = [name for m, name in matches if m.group(2) != "json"]
    protocol = _protocol(con, commits, checkpoints[-1] if checkpoints else None)
    if protocol is None:
        return DeltaLog(version, None, None, ())
    return DeltaLog(version, *protocol)
