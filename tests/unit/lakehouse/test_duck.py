"""DuckDB reads the Delta tables Spark writes; the S3 secret is built without touching the net."""

from __future__ import annotations

import secrets
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import duckdb
import pytest
from pydantic import SecretStr
from pyspark.sql import SparkSession

from streamhouse.config import S3Settings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.tables import BRONZE_EVENTS, ensure_table


def test_delta_uri_maps_s3a_to_s3_and_leaves_other_schemes() -> None:
    assert duck.delta_uri("s3a://lakehouse/bronze/events") == "s3://lakehouse/bronze/events"
    assert duck.delta_uri("s3://lakehouse/x") == "s3://lakehouse/x"
    assert duck.delta_uri("/tmp/table") == "/tmp/table"  # noqa: S108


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
        raise duckdb.Error(f"boom {access} {secret}")

    monkeypatch.setattr(duck, "_create_secret", failing)

    with pytest.raises(RuntimeError, match=r"store\.example\.test:9000") as error:
        duck.connect(settings)

    assert access not in str(error.value)
    assert secret not in str(error.value)
    assert error.value.__cause__ is None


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
