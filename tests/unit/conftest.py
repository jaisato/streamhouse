"""One Spark session and one Gold build for the whole run.

Starting the JVM costs seconds and the Ivy download minutes; ``dbt build`` takes seconds too.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from pydantic import SecretStr
from pyspark.sql import SparkSession
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import S3Settings, StreamingSettings
from streamhouse.streaming.session import build_spark_session
from streamhouse.streaming.versions import SPARK_PACKAGES
from tests.conftest import isolated_settings

# Runtime-generated, so no credential-shaped literal lives in the repository.
FAKE_ACCESS_KEY = secrets.token_hex(10)
FAKE_SECRET_KEY = secrets.token_hex(20)
FAKE_TOKEN = secrets.token_hex(10)


@pytest.fixture(scope="session")
def s3_settings() -> S3Settings:
    return isolated_settings(
        S3Settings,
        endpoint="http://127.0.0.1:1",  # nothing listens: the session tests never reach S3
        access_key=SecretStr(FAKE_ACCESS_KEY),
        secret_key=SecretStr(FAKE_SECRET_KEY),
    )


@pytest.fixture(scope="session")
def streaming_settings() -> StreamingSettings:
    return isolated_settings(StreamingSettings, control_token=SecretStr(FAKE_TOKEN))


@pytest.fixture(scope="session")
def spark(
    s3_settings: S3Settings,
    streaming_settings: StreamingSettings,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[SparkSession]:
    """The configured session; its jars come from Ivy (``~/.ivy2``, downloaded on the first run)."""
    work = tmp_path_factory.mktemp("spark")
    previous_ip = os.environ.get("SPARK_LOCAL_IP")
    # Loopback: a hostname that resolves to 127.0.1.1 (the Debian default) makes Spark warn.
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    settings = streaming_settings.model_copy(update={"master": "local[2]"})
    session = build_spark_session(
        settings,
        s3_settings,
        "streamhouse-tests",
        packages=SPARK_PACKAGES,
        warehouse=work / "warehouse",
    )
    # Delta rebuilds a table's state with a shuffle of 50 partitions on every commit and read: on
    # the tiny tables of the tests that is most of the time (five times faster with 2).
    session.conf.set("spark.databricks.delta.snapshotPartitions", "2")
    yield session
    session.stop()
    if previous_ip is None:
        os.environ.pop("SPARK_LOCAL_IP", None)
    else:
        os.environ["SPARK_LOCAL_IP"] = previous_ip


@dataclass(frozen=True)
class Gold:
    root: Path
    exit_code: int
    output: str


@pytest.fixture(scope="session")
def gold(tmp_path_factory: pytest.TempPathFactory) -> Gold:
    """One real ``gold build --target ci`` for the session: marts in ``<tmp>/target/gold``.

    Built in its own directory, as in ``tests/unit/gold/test_marts.py``, and shared by the tests
    that read Gold (the quality checks and the dashboard).
    """
    root = tmp_path_factory.mktemp("gold")
    with pytest.MonkeyPatch.context() as patch:
        for name in list(os.environ):
            if name.startswith("STREAMHOUSE_"):
                patch.delenv(name)
        patch.chdir(root)
        patch.setenv("DBT_TARGET_PATH", str(root / "dbt-target"))
        patch.setenv("DBT_LOG_PATH", str(root / "dbt-logs"))
        result = CliRunner().invoke(app, ["gold", "build", "--target", "ci"])
    return Gold(root / "target" / "gold", result.exit_code, result.output)
