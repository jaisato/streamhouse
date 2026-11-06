"""DuckDB reads the Delta tables Spark writes; the S3 secret is built without touching the net."""

from __future__ import annotations

import secrets
from datetime import UTC, datetime
from pathlib import Path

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
