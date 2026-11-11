"""DuckDB reads the Delta tables Spark writes; the S3 secret is built without touching the net."""

from __future__ import annotations

import json
import secrets
import shutil
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb
import pytest
from pydantic import SecretStr
from pyspark.sql import SparkSession
from structlog.testing import capture_logs

from streamhouse.config import S3Settings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.tables import BRONZE_EVENTS, ensure_table


def test_delta_uri_maps_s3a_to_s3_and_leaves_other_schemes() -> None:
    assert duck.delta_uri("s3a://lakehouse/bronze/events") == "s3://lakehouse/bronze/events"
    assert duck.delta_uri("s3://lakehouse/x") == "s3://lakehouse/x"
    assert duck.delta_uri("/tmp/table") == "/tmp/table"  # noqa: S108


def test_parquet_glob_matches_the_parquet_files_of_a_directory() -> None:
    assert duck.parquet_glob("s3a://lakehouse/manifests/run-1/") == (
        "s3://lakehouse/manifests/run-1/*.parquet"
    )
    assert duck.parquet_glob("/tmp/m/run") == "/tmp/m/run/*.parquet"  # noqa: S108


def test_count_rows_follows_the_table_from_empty_to_three_rows(
    spark: SparkSession, tmp_path: Path
) -> None:
    uri = str(tmp_path / "bronze")
    ensure_table(spark, uri, BRONZE_EVENTS)
    con = duck.connect()
    try:
        assert duck.count_rows(con, uri) == 0

        now = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
        rows = [
            ("charging.events", 0, offset, now, 0, None, b"{}", None, now, now.date())
            for offset in range(3)
        ]
        spark.createDataFrame(rows, schema=BRONZE_EVENTS.schema_ddl).write.format("delta").mode(
            "append"
        ).save(uri)

        assert duck.count_rows(con, uri) == 3
    finally:
        con.close()


def test_connect_with_s3_creates_the_secret_and_never_shows_its_value() -> None:
    access = secrets.token_hex(10)
    secret = secrets.token_hex(20)
    settings = S3Settings(
        endpoint="https://store.example.test:8443",
        access_key=SecretStr(access),
        secret_key=SecretStr(secret),
        region="eu-west-1",
    )
    con = duck.connect(settings)
    try:
        row = con.execute(
            "SELECT name, type, persistent, secret_string FROM duckdb_secrets()"
        ).fetchone()
    finally:
        con.close()

    assert row is not None
    name, kind, persistent, rendered = row
    assert (name, kind, persistent) == ("streamhouse_s3", "s3", False)
    # DuckDB shows the key id (an identifier) but redacts the secret key.
    assert secret not in rendered
    assert "secret=redacted" in rendered
    assert "store.example.test:8443" in rendered
    assert "eu-west-1" in rendered
    assert "url_style=path" in rendered
    assert "use_ssl=true" in rendered


def test_connect_without_s3_has_no_secret() -> None:
    con = duck.connect()
    try:
        assert con.execute("SELECT count(*) FROM duckdb_secrets()").fetchone() == (0,)
    finally:
        con.close()


def test_a_duckdb_failure_names_the_endpoint_and_no_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    access = secrets.token_hex(10)
    secret = secrets.token_hex(20)
    settings = S3Settings(
        endpoint="http://store.example.test:9000",
        access_key=SecretStr(access),
        secret_key=SecretStr(secret),
    )

    def failing(_con: duckdb.DuckDBPyConnection, _settings: S3Settings) -> None:
        raise duckdb.InvalidInputException(f"boom {access} {secret}")

    monkeypatch.setattr(duck, "_create_secret", failing)

    with (
        capture_logs() as logs,
        pytest.raises(duck.DuckDBSetupError, match=r"store\.example\.test:9000") as error,
    ):
        duck.connect(settings)

    assert "InvalidInputException" in str(error.value)  # the kind of failure, never its text
    assert error.value.duckdb_error == "InvalidInputException"
    assert access not in str(error.value)
    assert secret not in str(error.value)
    assert error.value.__cause__ is None
    assert all(access not in repr(entry) and secret not in repr(entry) for entry in logs)


class BrokenConnection:
    """A DuckDB connection whose first statement fails, like an extension that cannot download."""

    def __init__(self, error: duckdb.Error) -> None:
        self._error = error
        self.closed = False

    def execute(self, _sql: str, _params: object = None) -> None:
        raise self._error

    def close(self) -> None:
        self.closed = True


def test_an_extension_that_cannot_load_names_the_error_type_and_logs_its_text_at_debug(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broken = BrokenConnection(duckdb.IOException("Failed to download extension delta: no network"))
    monkeypatch.setattr(duck.duckdb, "connect", lambda: broken)

    with capture_logs() as logs, pytest.raises(duck.DuckDBSetupError) as error:
        duck.connect()

    assert str(error.value) == "DuckDB could not be set up for local: IOException"
    assert isinstance(error.value, RuntimeError)  # what callers caught before keeps catching it
    assert error.value.duckdb_error == "IOException"
    assert broken.closed
    [entry] = [entry for entry in logs if entry["event"] == "duckdb_setup_failed"]
    assert entry["log_level"] == "debug"
    assert "no network" in entry["error"]


# --- read_log ------------------------------------------------------------------------------------


def test_read_log_gives_the_version_and_the_legacy_protocol_of_a_spark_table(
    spark: SparkSession, tmp_path: Path
) -> None:
    uri = str(tmp_path / "bronze")
    ensure_table(spark, uri, BRONZE_EVENTS)
    now = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
    spark.createDataFrame(
        [("charging.events", 0, 1, now, 0, None, b"{}", None, now, now.date())],
        schema=BRONZE_EVENTS.schema_ddl,
    ).write.format("delta").mode("append").save(uri)
    con = duck.connect()
    try:
        log = duck.read_log(con, uri)
    finally:
        con.close()

    assert log == duck.DeltaLog(version=1, min_reader=1, min_writer=2, features=())


def test_read_log_is_none_where_there_is_no_table(tmp_path: Path) -> None:
    con = duck.connect()
    try:
        assert duck.read_log(con, str(tmp_path / "nothing")) is None
        (tmp_path / "empty" / "_delta_log").mkdir(parents=True)
        assert duck.read_log(con, str(tmp_path / "empty")) is None
    finally:
        con.close()


def test_read_log_falls_back_to_the_checkpoint_when_the_commits_with_the_protocol_are_gone(
    tmp_path: Path,
) -> None:
    log_dir = tmp_path / "t" / "_delta_log"
    log_dir.mkdir(parents=True)
    con = duck.connect()
    try:
        con.execute(
            "COPY (SELECT {minReaderVersion: 3, minWriterVersion: 7, "
            "readerFeatures: ['deletionVectors'], "
            "writerFeatures: ['deletionVectors', 'appendOnly']} AS protocol) "
            f"TO '{log_dir / '00000000000000000010.checkpoint.parquet'}' (FORMAT parquet)"
        )
        only_checkpoint = duck.read_log(con, str(tmp_path / "t"))  # every commit already cleaned
        # A later commit without a protocol action: only the checkpoint knows it.
        (log_dir / "00000000000000000011.json").write_text('{"commitInfo": {}}\n', encoding="utf-8")

        log = duck.read_log(con, str(tmp_path / "t"))
    finally:
        con.close()

    assert only_checkpoint == duck.DeltaLog(
        version=10, min_reader=3, min_writer=7, features=("appendOnly", "deletionVectors")
    )

    assert log == duck.DeltaLog(
        version=11, min_reader=3, min_writer=7, features=("appendOnly", "deletionVectors")
    )


def test_read_log_reports_no_protocol_when_the_log_has_none(tmp_path: Path) -> None:
    log_dir = tmp_path / "t" / "_delta_log"
    log_dir.mkdir(parents=True)
    (log_dir / "00000000000000000000.json").write_text('{"commitInfo": {}}\n', encoding="utf-8")
    con = duck.connect()
    try:
        log = duck.read_log(con, str(tmp_path / "t"))
    finally:
        con.close()

    assert log == duck.DeltaLog(version=0, min_reader=None, min_writer=None, features=())


class RecordingConnection:
    """Wraps a connection and records every file name given to a query."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con
        self.paths: list[str] = []

    def execute(self, sql: str, params: list[object] | None = None) -> duckdb.DuckDBPyConnection:
        for param in params or []:
            self.paths.extend(param if isinstance(param, list) else [param])  # type: ignore[arg-type]
        return self._con.execute(sql, params)


def test_read_log_reads_only_the_checkpoint_and_the_commits_after_it(
    spark: SparkSession, tmp_path: Path
) -> None:
    uri = str(tmp_path / "bronze")
    ensure_table(spark, uri, BRONZE_EVENTS)
    now = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
    for offset in range(13):  # commits 1 to 13: Delta checkpoints at 10 by default
        spark.createDataFrame(
            [("charging.events", 0, offset, now, 0, None, b"{}", None, now, now.date())],
            schema=BRONZE_EVENTS.schema_ddl,
        ).write.format("delta").mode("append").save(uri)
    log_dir = tmp_path / "bronze" / "_delta_log"
    assert (log_dir / "00000000000000000010.checkpoint.parquet").exists()
    con = duck.connect()
    recording = RecordingConnection(con)
    try:
        log = duck.read_log(cast(Any, recording), uri)
    finally:
        con.close()

    assert log == duck.DeltaLog(version=13, min_reader=1, min_writer=2, features=())
    read = {Path(path).name for path in recording.paths if "_delta_log" in path}
    commits_read = {name for name in read if name.endswith(".json") and name[0].isdigit()}
    assert commits_read == {f"{version:020d}.json" for version in (11, 12, 13, 14)}  # 14: probe
    assert "00000000000000000010.checkpoint.parquet" in read
    assert "_last_checkpoint" in read
    assert "00000000000000000000.json" not in read  # nothing before the checkpoint


def test_read_log_falls_back_to_the_listing_when_the_last_checkpoint_is_unusable(
    tmp_path: Path,
) -> None:
    con = duck.connect()
    try:
        for name, last in (
            ("multipart", '{"version": 10, "size": 3, "parts": 2}\n'),
            ("missing_parquet", '{"version": 10, "size": 3}\n'),
            ("empty", ""),
        ):
            log_dir = tmp_path / name / "_delta_log"
            log_dir.mkdir(parents=True)
            (log_dir / "_last_checkpoint").write_text(last, encoding="utf-8")
            (log_dir / "00000000000000000002.json").write_text(
                '{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}\n', encoding="utf-8"
            )

            log = duck.read_log(con, str(tmp_path / name))

            assert log == duck.DeltaLog(version=2, min_reader=1, min_writer=2, features=()), name
    finally:
        con.close()


def test_read_log_stops_probing_after_the_cap_and_warns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log_dir = tmp_path / "t" / "_delta_log"
    log_dir.mkdir(parents=True)
    (log_dir / "_last_checkpoint").write_text('{"version": 10, "size": 3}\n', encoding="utf-8")
    for version in range(11, 21):
        (log_dir / f"{version:020d}.json").write_text('{"commitInfo": {}}\n', encoding="utf-8")
    monkeypatch.setattr(duck, "MAX_PROBES", 3)
    con = duck.connect()
    try:
        con.execute(
            "COPY (SELECT {minReaderVersion: 1, minWriterVersion: 2, "
            "readerFeatures: NULL::VARCHAR[], writerFeatures: NULL::VARCHAR[]} AS protocol) "
            f"TO '{log_dir / '00000000000000000010.checkpoint.parquet'}' (FORMAT parquet)"
        )
        with capture_logs() as logs:
            log = duck.read_log(con, str(tmp_path / "t"))
    finally:
        con.close()

    assert log == duck.DeltaLog(version=13, min_reader=1, min_writer=2, features=())
    assert [(entry["event"], entry["limit"]) for entry in logs] == [("delta_log_probe_capped", 3)]


class FailingConnection:
    """A connection whose ``execute`` answers from a table of canned results or errors."""

    def __init__(self, answers: dict[str, object]) -> None:
        self._answers = answers

    def execute(self, sql: str, params: list[object] | None = None) -> Any:
        for fragment, answer in self._answers.items():
            if fragment in sql:
                if isinstance(answer, Exception):
                    raise answer
                return SimpleNamespace(fetchall=lambda rows=answer: rows)
        raise AssertionError(sql)


@pytest.mark.parametrize(
    "message",
    [
        "HTTP GET error reading 's3://b/k' (HTTP 404)",
        "Unable to connect (404)",
        "Request failed: 404 Not Found",
        'IO Error: No files found that match the pattern "/tmp/x"',
        "S3 error: NoSuchKey",
    ],
)
def test_the_messages_of_a_missing_file_mean_it_does_not_exist(message: str) -> None:
    con = FailingConnection({"read_text": duckdb.IOException(message)})

    assert duck._read_text(cast(Any, con), "s3://b/k") is None


def test_a_404_inside_another_error_is_not_a_missing_file() -> None:
    # A request id or a byte count can contain "404"; only the phrases of a missing file count.
    con = FailingConnection(
        {"read_text": duckdb.HTTPException("HTTP 500 Internal Server Error (request 7F404AB)")}
    )

    with pytest.raises(duckdb.HTTPException, match="500"):
        duck._read_text(cast(Any, con), "s3://b/k")


def test_the_listing_fallback_reads_only_the_newest_commits(tmp_path: Path) -> None:
    # No usable checkpoint (here: none at all) and a long log: only the newest names are read.
    log_dir = tmp_path / "t" / "_delta_log"
    log_dir.mkdir(parents=True)
    for version in range(duck.MAX_LISTED_COMMITS + 10):
        action = (
            {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}
            if version == duck.MAX_LISTED_COMMITS + 5
            else {"commitInfo": {}}
        )
        (log_dir / f"{version:020d}.json").write_text(json.dumps(action) + "\n", encoding="utf-8")
    con = duck.connect()
    recording = RecordingConnection(con)
    try:
        log = duck.read_log(cast(Any, recording), str(tmp_path / "t"))
    finally:
        con.close()

    newest = duck.MAX_LISTED_COMMITS + 9
    assert log == duck.DeltaLog(version=newest, min_reader=1, min_writer=2, features=())
    read = {Path(path).name for path in recording.paths if path.endswith(".json")}
    assert read == {f"{version:020d}.json" for version in range(10, newest + 1)}


def test_a_404_over_http_means_the_file_does_not_exist_and_other_errors_propagate() -> None:
    not_found = FailingConnection(
        {
            "read_text": duckdb.HTTPException(
                "HTTP GET error reading 's3://b/k' (HTTP 404 Not Found)"
            )
        }
    )
    forbidden = FailingConnection(
        {
            "read_text": duckdb.HTTPException(
                "HTTP GET error reading 's3://b/k' (HTTP 403 Forbidden)"
            )
        }
    )

    assert duck._read_text(cast(Any, not_found), "s3://b/k") is None
    with pytest.raises(duckdb.HTTPException, match="403"):
        duck._read_text(cast(Any, forbidden), "s3://b/k")


def test_an_unreadable_checkpoint_that_is_not_a_missing_file_propagates() -> None:
    con = FailingConnection(
        {
            "read_text": [('{"version": 10}',)],
            "read_parquet": duckdb.HTTPException("HTTP GET error (HTTP 500 Internal Server Error)"),
        }
    )

    with pytest.raises(duckdb.HTTPException, match="500"):
        duck.read_log(cast(Any, con), "s3://lakehouse/bronze")


def test_read_log_takes_the_protocol_from_the_newest_commit_after_the_checkpoint(
    tmp_path: Path,
) -> None:
    log_dir = tmp_path / "t" / "_delta_log"
    log_dir.mkdir(parents=True)
    (log_dir / "_last_checkpoint").write_text('{"version": 10}\n', encoding="utf-8")
    upgrade = {
        "protocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"],
            "writerFeatures": ["deletionVectors"],
        }
    }
    (log_dir / "00000000000000000011.json").write_text(
        '{"commitInfo": {}}\n\n' + json.dumps(upgrade) + "\n", encoding="utf-8"
    )
    con = duck.connect()
    try:
        con.execute(
            "COPY (SELECT {minReaderVersion: 1, minWriterVersion: 2, "
            "readerFeatures: NULL::VARCHAR[], writerFeatures: NULL::VARCHAR[]} AS protocol) "
            f"TO '{log_dir / '00000000000000000010.checkpoint.parquet'}' (FORMAT parquet)"
        )
        log = duck.read_log(con, str(tmp_path / "t"))
    finally:
        con.close()

    assert log == duck.DeltaLog(
        version=11, min_reader=3, min_writer=7, features=("deletionVectors",)
    )


# --- extension directory -------------------------------------------------------------------------


class SpyConnection:
    """A DuckDB connection that records its statements and their parameters, and runs nothing."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, object]] = []
        self.closed = False

    def execute(self, sql: str, params: object = None) -> SpyConnection:
        self.statements.append((sql, params))
        return self

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> SpyConnection:
    connection = SpyConnection()
    monkeypatch.setattr(duck.duckdb, "connect", lambda: connection)
    monkeypatch.delenv(duck.EXTENSION_DIRECTORY_ENV, raising=False)
    return connection


def test_an_extension_directory_is_set_before_any_install_or_load(spy: SpyConnection) -> None:
    duck.connect(extension_directory="/app/duckdb-extensions")

    statements = [sql for sql, _ in spy.statements]
    assert statements[0] == "SET extension_directory = ?"
    assert spy.statements[0][1] == ["/app/duckdb-extensions"]
    assert statements[1:] == ["INSTALL delta", "LOAD delta"]


def test_the_extension_directory_comes_from_the_environment_when_not_given(
    spy: SpyConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(duck.EXTENSION_DIRECTORY_ENV, "/baked/extensions")

    duck.connect(_s3_settings())

    assert spy.statements[0] == ("SET extension_directory = ?", ["/baked/extensions"])
    installs = [sql for sql, _ in spy.statements if sql.startswith(("INSTALL", "LOAD"))]
    assert installs == ["INSTALL delta", "LOAD delta", "INSTALL httpfs", "LOAD httpfs"]


def test_the_argument_wins_over_the_environment(
    spy: SpyConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(duck.EXTENSION_DIRECTORY_ENV, "/from/env")

    duck.connect(extension_directory="/from/argument")

    assert spy.statements[0] == ("SET extension_directory = ?", ["/from/argument"])


@pytest.mark.parametrize("value", [None, ""])
def test_without_a_directory_duckdb_keeps_its_default(
    spy: SpyConnection, monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is not None:
        monkeypatch.setenv(duck.EXTENSION_DIRECTORY_ENV, value)

    duck.connect()

    assert [sql for sql, _ in spy.statements] == ["INSTALL delta", "LOAD delta"]


def test_a_real_connection_installs_into_and_loads_from_the_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The delta extension DuckDB already downloaded, copied into the directory: no network
    # needed. Only this DuckDB's build of it, not the whole cache (~100 MB per version).
    monkeypatch.delenv(duck.EXTENSION_DIRECTORY_ENV, raising=False)
    cache = duck.connect()
    try:
        [(loaded_from,)] = cache.execute(
            "SELECT install_path FROM duckdb_extensions() WHERE extension_name = 'delta'"
        ).fetchall()
        [(platform,)] = cache.execute("PRAGMA platform").fetchall()
    finally:
        cache.close()
    source = Path(loaded_from).parent
    assert source.parts[-2:] == (f"v{duckdb.__version__}", platform)
    target = tmp_path / "extensions"
    build = target / f"v{duckdb.__version__}" / platform
    build.mkdir(parents=True)
    for extension in source.glob("delta*"):
        shutil.copy2(extension, build / extension.name)

    con = duck.connect(extension_directory=str(target))
    try:
        [(directory,)] = con.execute("SELECT current_setting('extension_directory')").fetchall()
        loaded = con.execute(
            "SELECT extension_name, install_path FROM duckdb_extensions() WHERE loaded "
            "AND extension_name = 'delta'"
        ).fetchall()
    finally:
        con.close()

    assert directory == str(target)
    assert [name for name, _ in loaded] == ["delta"]
    assert all(path.startswith(str(target)) for _, path in loaded)


def _s3_settings() -> S3Settings:
    return S3Settings(
        endpoint="http://store.example.test:9000",
        access_key=SecretStr(secrets.token_hex(10)),
        secret_key=SecretStr(secrets.token_hex(20)),
    )
