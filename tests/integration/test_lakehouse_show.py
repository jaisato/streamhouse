"""Reading a Delta log over S3: existence by reading, not by globbing; bounded probing.

Regression of a defect that unit tests on the local filesystem cannot see: DuckDB's ``glob`` of an
exact S3 key answers "found" whether or not the object exists, so ``lakehouse show`` failed with a
404 on a young table and probed commits forever on a table with a checkpoint.
"""

from __future__ import annotations

import json
import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, cast

import duckdb
import pytest
from pydantic import SecretStr
from pyspark.sql import SparkSession
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import S3Settings, StreamingSettings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import BRONZE_EVENTS, KNOWN_TABLES, table_uri
from streamhouse.lakehouse.tables import ensure_table
from tests.integration.containers import SeaweedFSContainer

pytestmark = pytest.mark.integration

#: A read of the log takes a few requests; a regression that probes forever is cut after this.
BOUND_S = 60


def bounded[T](action: Callable[[], T]) -> T:
    """Run ``action`` in a thread and fail the test if it takes longer than :data:`BOUND_S`."""
    outcome: list[T] = []
    failure: list[BaseException] = []

    def work() -> None:
        try:
            outcome.append(action())
        except BaseException as error:
            failure.append(error)

    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    thread.join(BOUND_S)
    if thread.is_alive():
        pytest.fail(f"still running after {BOUND_S} s: the log probing does not end")
    if failure:
        raise failure[0]
    return outcome[0]


class RecordingConnection:
    """Wraps a connection and records every file name given to a query."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con
        self.paths: list[str] = []

    def execute(self, sql: str, params: list[object] | None = None) -> duckdb.DuckDBPyConnection:
        for param in params or []:
            self.paths.extend(param if isinstance(param, list) else [param])  # type: ignore[arg-type]
        return self._con.execute(sql, params)


def _append(spark: SparkSession, uri: str, offset: int) -> None:
    now = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
    spark.createDataFrame(
        [("charging.events", 0, offset, now, 0, None, b"{}", None, now, now.date())],
        schema=BRONZE_EVENTS.schema_ddl,
    ).write.format("delta").mode("append").save(uri)


def test_the_log_is_read_over_s3_before_and_after_a_checkpoint_and_shown_by_the_cli(
    spark_s3: SparkSession,
    seaweedfs_container: SeaweedFSContainer,
    s3_settings: S3Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bucket = f"show-{uuid.uuid4().hex[:8]}"
    seaweedfs_container.create_buckets([bucket])
    settings = StreamingSettings(
        bucket=bucket, control_token=SecretStr(uuid.uuid4().hex), _env_file=None
    )
    uri = table_uri(settings, BRONZE_EVENTS)
    ensure_table(spark_s3, uri, BRONZE_EVENTS)  # commit 0
    _append(spark_s3, uri, 0)
    _append(spark_s3, uri, 1)  # commits 1 and 2: no checkpoint yet

    con = duck.connect(s3_settings)
    try:
        young = bounded(lambda: duck.read_log(con, uri))
        assert young == duck.DeltaLog(version=2, min_reader=1, min_writer=2, features=())
        assert duck.count_rows(con, uri) == 2

        for offset in range(2, 14):  # commits 3 to 14: the checkpoint is written at 10
            _append(spark_s3, uri, offset)
        recording = RecordingConnection(con)
        log = bounded(lambda: duck.read_log(cast(Any, recording), uri))
        assert log == duck.DeltaLog(version=14, min_reader=1, min_writer=2, features=())
        names = {path.rsplit("/", 1)[-1] for path in recording.paths if "_delta_log" in path}
        commits = {name for name in names if name.endswith(".json") and name[0].isdigit()}
        # Commits 11 to 14 exist; 15 is the first probe that finds nothing.
        assert commits == {f"{version:020d}.json" for version in (11, 12, 13, 14, 15)}
        assert "00000000000000000010.checkpoint.parquet" in names
        assert duck.count_rows(con, uri) == 14
    finally:
        con.close()

    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", uuid.uuid4().hex)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_BUCKET", bucket)
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", s3_settings.endpoint)
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", s3_settings.access_key.get_secret_value())
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", s3_settings.secret_key.get_secret_value())
    monkeypatch.setenv("STREAMHOUSE_S3_REGION", s3_settings.region)

    result = bounded(lambda: CliRunner().invoke(app, ["lakehouse", "show", "--json"]))

    assert result.exit_code == 0, result.output
    # Only Bronze exists in this bucket; the Silver tables are listed as not created yet.
    absent = [
        {
            "name": spec.name,
            "uri": table_uri(settings, spec),
            "rows": None,
            "protocol": None,
            "version": None,
        }
        for spec in KNOWN_TABLES
        if spec is not BRONZE_EVENTS
    ]
    assert json.loads(result.stdout) == {
        "tables": [
            {
                "name": "bronze_events",
                "uri": uri,
                "rows": 14,
                "protocol": {"min_reader": 1, "min_writer": 2, "features": []},
                "version": 14,
            },
            *absent,
        ]
    }
