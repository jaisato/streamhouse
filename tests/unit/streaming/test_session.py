"""The session carries the configuration the lakehouse depends on (one shared JVM)."""

from __future__ import annotations

import logging
from pathlib import Path

import pyspark
import pytest
from pydantic import SecretStr
from pyspark.sql import SparkSession

from streamhouse.config import S3Settings, StreamingSettings
from streamhouse.streaming.session import (
    DELTA_COMPATIBILITY_DEFAULTS,
    ROCKSDB_PROVIDER,
    build_spark_session,
    spark_conf,
)
from streamhouse.streaming.versions import SPARK_PACKAGES, SPARK_VERSION

from ..conftest import FAKE_ACCESS_KEY, FAKE_SECRET_KEY, FAKE_TOKEN


def test_the_session_runs_the_pinned_spark(spark: SparkSession) -> None:
    assert spark.version == SPARK_VERSION == pyspark.__version__


def test_the_session_works_in_utc(spark: SparkSession) -> None:
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"


def test_delta_writes_and_reads_a_local_table(spark: SparkSession, tmp_path: Path) -> None:
    path = str(tmp_path / "table")

    spark.range(3).write.format("delta").save(path)

    assert sorted(row.id for row in spark.read.format("delta").load(path).collect()) == [0, 1, 2]


def test_new_delta_tables_record_the_compatibility_properties(
    spark: SparkSession, tmp_path: Path
) -> None:
    path = str(tmp_path / "table")
    spark.range(1).write.format("delta").save(path)

    detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()

    assert detail is not None
    # Deletion vectors, column mapping and v2 checkpoints all raise the reader protocol version.
    assert detail.minReaderVersion == 1
    assert detail.properties == {
        "delta.enableDeletionVectors": "false",
        "delta.columnMapping.mode": "none",
        "delta.checkpointPolicy": "classic",
        "delta.enableInCommitTimestamps": "false",
    }


@pytest.mark.parametrize(("key", "expected"), sorted(DELTA_COMPATIBILITY_DEFAULTS.items()))
def test_the_four_delta_compatibility_defaults_are_set(
    spark: SparkSession, key: str, expected: str
) -> None:
    assert spark.conf.get(key) == expected


def test_there_are_exactly_four_delta_compatibility_defaults() -> None:
    prefix = "spark.databricks.delta.properties.defaults."

    assert {key.removeprefix(prefix) for key in DELTA_COMPATIBILITY_DEFAULTS} == {
        "enableDeletionVectors",
        "columnMapping.mode",
        "checkpointPolicy",
        "enableInCommitTimestamps",
    }


def test_s3a_points_at_the_store_with_path_style_access(
    spark: SparkSession, s3_settings: S3Settings
) -> None:
    conf = spark.sparkContext.getConf()

    assert conf.get("spark.hadoop.fs.s3a.endpoint") == s3_settings.endpoint
    assert conf.get("spark.hadoop.fs.s3a.endpoint.region") == s3_settings.region
    assert conf.get("spark.hadoop.fs.s3a.path.style.access") == "true"
    assert conf.get("spark.hadoop.fs.s3a.connection.ssl.enabled") == "false"
    assert conf.get("spark.hadoop.fs.s3a.aws.credentials.provider") == (
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )


def test_the_s3_keys_are_set_at_runtime_not_in_the_spark_conf(spark: SparkSession) -> None:
    assert spark.conf.get("fs.s3a.access.key") == FAKE_ACCESS_KEY
    assert spark.conf.get("fs.s3a.secret.key") == FAKE_SECRET_KEY
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()  # type: ignore[union-attr]
    assert hadoop.get("fs.s3a.access.key") == FAKE_ACCESS_KEY
    assert hadoop.get("fs.s3a.secret.key") == FAKE_SECRET_KEY


def test_the_s3_keys_do_not_reach_the_jvm_launcher(spark: SparkSession) -> None:
    # The JVM's own command line, as the process list shows it: the launcher replaces itself with
    # the JVM, so the gateway's pid is the java process that received every builder property.
    pid = spark.sparkContext._gateway.proc.pid  # type: ignore[union-attr]
    cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
    conf = repr(spark.sparkContext.getConf().getAll())

    assert "spark.hadoop.fs.s3a.endpoint=" in cmdline  # the builder properties are there ...
    for text in (cmdline, conf):  # ... and the keys are not
        assert FAKE_ACCESS_KEY not in text
        assert FAKE_SECRET_KEY not in text


def test_the_pure_conf_has_no_credential_keys(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    text = repr(spark_conf(streaming_settings, s3_settings))

    assert "access.key" not in text
    assert "secret.key" not in text
    assert FAKE_ACCESS_KEY not in text
    assert FAKE_SECRET_KEY not in text


def test_the_streaming_defaults_are_set(
    spark: SparkSession, streaming_settings: StreamingSettings
) -> None:
    conf = spark.sparkContext.getConf()

    assert spark.conf.get("spark.sql.shuffle.partitions") == str(
        streaming_settings.shuffle_partitions
    )
    assert conf.get("spark.driver.memory") == streaming_settings.driver_memory
    assert conf.get("spark.scheduler.mode") == "FAIR"
    assert spark.conf.get("spark.sql.streaming.stateStore.providerClass") == ROCKSDB_PROVIDER
    assert (
        spark.conf.get("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled")
        == "true"
    )
    assert spark.conf.get("spark.sql.extensions") == "io.delta.sql.DeltaSparkSessionExtension"


def test_the_ui_is_off_and_the_packages_are_the_pinned_ones(spark: SparkSession) -> None:
    conf = spark.sparkContext.getConf()

    assert conf.get("spark.ui.enabled") == "false"
    assert conf.get("spark.ui.showConsoleProgress") == "false"
    assert conf.get("spark.jars.packages") == ",".join(SPARK_PACKAGES)
    assert conf.get("spark.jars.ivy") == str(Path.home() / ".ivy2")


def test_building_again_returns_the_running_session(
    spark: SparkSession, s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    assert build_spark_session(streaming_settings, s3_settings, "otra") is spark


# --- spark_conf: the pure part, no JVM ---------------------------------------------------------


def test_without_packages_no_jar_resolution_is_configured(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    conf = spark_conf(streaming_settings, s3_settings)

    assert "spark.jars.packages" not in conf
    assert "spark.jars.ivy" not in conf
    assert "spark.sql.warehouse.dir" not in conf


def test_packages_are_joined_and_resolved_through_the_default_ivy_directory(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    conf = spark_conf(streaming_settings, s3_settings, packages=("a:b:1", "c:d:2"))

    assert conf["spark.jars.packages"] == "a:b:1,c:d:2"
    assert conf["spark.jars.ivy"] == str(Path.home() / ".ivy2")


def test_the_ui_flag_turns_the_web_ui_and_the_progress_bar_back_on(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    conf = spark_conf(streaming_settings, s3_settings, ui=True)

    assert "spark.ui.enabled" not in conf
    assert "spark.ui.showConsoleProgress" not in conf


def test_the_warehouse_directory_is_configurable(
    s3_settings: S3Settings, streaming_settings: StreamingSettings, tmp_path: Path
) -> None:
    conf = spark_conf(streaming_settings, s3_settings, warehouse=tmp_path)

    assert conf["spark.sql.warehouse.dir"] == str(tmp_path)


def test_tls_follows_the_endpoint_scheme(streaming_settings: StreamingSettings) -> None:
    s3 = S3Settings(
        endpoint="https://s3.example.com",
        access_key=SecretStr("a"),
        secret_key=SecretStr("b"),
    )

    assert (
        spark_conf(streaming_settings, s3)["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"
    )


def test_the_settings_never_show_the_secrets(
    s3_settings: S3Settings,
    streaming_settings: StreamingSettings,
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.DEBUG):
        spark_conf(streaming_settings, s3_settings)

    shown = [repr(streaming_settings), repr(s3_settings), caplog.text]
    for secret in (FAKE_ACCESS_KEY, FAKE_SECRET_KEY, FAKE_TOKEN):
        assert all(secret not in text for text in shown)


# --- Cluster mode: the driver in its own container, the executors on a standalone worker -------

CLUSTER_KEYS = (
    "spark.executor.memory",
    "spark.executor.cores",
    "spark.cores.max",
    "spark.executor.logs.rolling.strategy",
    "spark.executor.logs.rolling.maxSize",
    "spark.executor.logs.rolling.maxRetainedFiles",
)


def test_a_local_master_gets_neither_executor_sizes_nor_a_driver_address(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    conf = spark_conf(streaming_settings, s3_settings)

    for key in (*CLUSTER_KEYS, "spark.driver.host", "spark.driver.bindAddress"):
        assert key not in conf


def test_a_standalone_master_sizes_the_executors_and_advertises_the_driver_host(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    settings = streaming_settings.model_copy(
        update={
            "master": "spark://spark-master:7077",
            "driver_host": "streaming",
            "executor_memory": "3g",
            "executor_cores": 1,
            "cores_max": 4,
        }
    )

    conf = spark_conf(settings, s3_settings)

    assert conf["spark.executor.memory"] == "3g"
    assert conf["spark.executor.cores"] == "1"
    assert conf["spark.cores.max"] == "4"
    # The executors connect back to the driver by its compose name; it listens on every interface.
    assert conf["spark.driver.host"] == "streaming"
    assert conf["spark.driver.bindAddress"] == "0.0.0.0"  # noqa: S104


def test_the_python_workers_get_no_address_space_cap(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    # spark.executor.pyspark.memory becomes RLIMIT_AS (value / cores) in every Python worker, and
    # pyarrow, pandas and pydantic_core need ~805 MB of address space to import: 512m broke every
    # Silver task. Read ADR-0006 (Consecuencias) before setting it again.
    settings = streaming_settings.model_copy(update={"master": "spark://spark-master:7077"})

    assert "spark.executor.pyspark.memory" not in spark_conf(settings, s3_settings)
    assert "executor_pyspark_memory" not in StreamingSettings.model_fields


def test_the_driver_address_is_independent_of_the_master(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    local = spark_conf(streaming_settings.model_copy(update={"driver_host": "h"}), s3_settings)
    cluster = spark_conf(
        streaming_settings.model_copy(update={"master": "spark://m:7077"}), s3_settings
    )

    assert local["spark.driver.host"] == "h"
    assert all(key not in local for key in CLUSTER_KEYS)
    assert "spark.driver.host" not in cluster
    assert cluster["spark.cores.max"] == "2"


@pytest.mark.parametrize("trigger_seconds", [1, 5])
def test_idle_progress_events_keep_pace_with_the_trigger(
    streaming_settings: StreamingSettings, s3_settings: S3Settings, trigger_seconds: int
) -> None:
    settings = streaming_settings.model_copy(update={"trigger_seconds": trigger_seconds})

    conf = spark_conf(settings, s3_settings)

    assert conf["spark.sql.streaming.noDataProgressEventInterval"] == str(trigger_seconds * 1000)


@pytest.mark.parametrize("partitions", [4, 8])
def test_delta_rebuilds_its_snapshots_with_the_session_s_shuffle_size(
    streaming_settings: StreamingSettings, s3_settings: S3Settings, partitions: int
) -> None:
    # Delta's default is 50 partitions per snapshot rebuild, on every commit and read.
    settings = streaming_settings.model_copy(update={"shuffle_partitions": partitions})

    conf = spark_conf(settings, s3_settings)

    assert conf["spark.databricks.delta.snapshotPartitions"] == str(partitions)


def test_the_executor_logs_roll_at_20_mib_keeping_five(
    s3_settings: S3Settings, streaming_settings: StreamingSettings
) -> None:
    local = spark_conf(streaming_settings, s3_settings)
    cluster = spark_conf(
        streaming_settings.model_copy(update={"master": "spark://spark-master:7077"}),
        s3_settings,
    )

    for key in (
        "spark.executor.logs.rolling.strategy",
        "spark.executor.logs.rolling.maxSize",
        "spark.executor.logs.rolling.maxRetainedFiles",
    ):
        assert key not in local
    assert cluster["spark.executor.logs.rolling.strategy"] == "size"
    assert cluster["spark.executor.logs.rolling.maxSize"] == "20971520"
    assert cluster["spark.executor.logs.rolling.maxRetainedFiles"] == "5"
