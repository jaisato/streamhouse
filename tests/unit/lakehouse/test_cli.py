"""``streamhouse lakehouse show`` over local Delta tables: one that exists, one that does not."""

from __future__ import annotations

import json
import secrets
from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.lakehouse import duck, specs
from streamhouse.lakehouse.tables import BRONZE_EVENTS, TableSpec, ensure_table

runner = CliRunner()

MISSING = TableSpec("silver_missing", "silver/missing", "id INT", (), {})


@pytest.fixture(scope="module")
def tables_on_disk(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
    """Where the tables live: ``bronze_events`` holds 3 rows, ``silver_missing`` does not exist."""
    root = tmp_path_factory.mktemp("lakehouse")
    bronze = str(root / "bronze")
    ensure_table(spark, bronze, BRONZE_EVENTS)
    now = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
    rows = [
        ("charging.events", 0, offset, now, 0, None, b"{}", None, now, now.date())
        for offset in range(3)
    ]
    spark.createDataFrame(rows, schema=BRONZE_EVENTS.schema_ddl).write.format("delta").mode(
        "append"
    ).save(bronze)
    return {BRONZE_EVENTS.name: bronze, MISSING.name: str(root / "missing")}


@pytest.fixture
def lakehouse(tables_on_disk: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """The environment of the command, pointed at the local tables."""
    monkeypatch.setattr(specs, "KNOWN_TABLES", (BRONZE_EVENTS, MISSING))
    monkeypatch.setattr(specs, "table_uri", lambda _settings, spec: tables_on_disk[spec.name])
    real_connect = duck.connect
    monkeypatch.setattr(duck, "connect", lambda _s3=None: real_connect(None))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    return tables_on_disk


def test_show_prints_an_aligned_row_per_table_and_warns_about_the_missing_one(
    lakehouse: dict[str, str],
) -> None:
    result = CliRunner().invoke(app, ["lakehouse", "show"])

    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert lines[0].split() == ["name", "rows", "version", "protocol", "uri"]
    assert lines[1].split() == ["bronze_events", "3", "1", "1/2", lakehouse["bronze_events"]]
    assert lines[2].split() == ["silver_missing", "null", "-", "-", lakehouse["silver_missing"]]
    assert lines[0].index("rows") == lines[1].index("3") == lines[2].index("null")  # aligned
    assert f"warning: silver_missing does not exist yet at {lakehouse['silver_missing']}" in (
        result.stderr
    )


def test_show_runs_without_the_control_token(
    lakehouse: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN")

    result = CliRunner().invoke(app, ["lakehouse", "show", "--json"])

    assert result.exit_code == 0, result.output
    assert len(json.loads(result.stdout)["tables"]) == 2


def test_show_json_has_exactly_the_documented_shape(lakehouse: dict[str, str]) -> None:
    result = CliRunner().invoke(app, ["lakehouse", "show", "--json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "tables": [
            {
                "name": "bronze_events",
                "uri": lakehouse["bronze_events"],
                "rows": 3,
                "protocol": {"min_reader": 1, "min_writer": 2, "features": []},
                "version": 1,
            },
            {
                "name": "silver_missing",
                "uri": lakehouse["silver_missing"],
                "rows": None,
                "protocol": None,
                "version": None,
            },
        ]
    }


def test_show_lists_a_table_whose_log_has_no_protocol_with_a_null_protocol(
    lakehouse: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(duck, "read_log", lambda _con, _uri: duck.DeltaLog(4, None, None, ()))
    monkeypatch.setattr(duck, "count_rows", lambda _con, _uri: 9)

    result = CliRunner().invoke(app, ["lakehouse", "show", "--json"])

    first = json.loads(result.stdout)["tables"][0]
    assert (first["rows"], first["version"], first["protocol"]) == (9, 4, None)


def test_show_without_settings_names_the_missing_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in (
        "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
    ):
        monkeypatch.delenv(name, raising=False)

    result = CliRunner().invoke(app, ["lakehouse", "show"])

    assert result.exit_code == 1
    # Only the bucket of the streaming settings is read: the driver's token is not needed.
    assert "STREAMHOUSE_STREAMING_CONTROL_TOKEN" not in result.stderr
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.stderr


def test_show_reports_a_store_that_cannot_be_reached_without_a_traceback(
    lakehouse: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_s3: object = None) -> object:
        raise RuntimeError("DuckDB could not be set up for s3.example:9000")

    monkeypatch.setattr(duck, "connect", broken)

    result = CliRunner().invoke(app, ["lakehouse", "show"])

    assert result.exit_code == 1
    assert "lakehouse show failed: DuckDB could not be set up for s3.example:9000" in result.stderr
    assert "Traceback" not in result.output
