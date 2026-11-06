"""Table specs, the idempotent creation and the protocol guard (real Delta, local paths)."""

from __future__ import annotations

from pathlib import Path
from types import MappingProxyType

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from streamhouse.config import StreamingSettings
from streamhouse.lakehouse.tables import (
    BRONZE_DDL,
    BRONZE_EVENTS,
    COMPAT_PROPERTIES,
    LEGACY_FEATURES,
    ProtocolError,
    ProtocolInfo,
    TableSpec,
    assert_compatible,
    ensure_table,
    read_protocol,
    table_uri,
)


def _versions(spark: SparkSession, uri: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY delta.`{uri}`").count()


def test_the_compatibility_properties_are_exactly_the_four_that_keep_duckdb_reading() -> None:
    assert isinstance(COMPAT_PROPERTIES, MappingProxyType)
    assert dict(COMPAT_PROPERTIES) == {
        "delta.enableDeletionVectors": "false",
        "delta.columnMapping.mode": "none",
        "delta.checkpointPolicy": "classic",
        "delta.enableInCommitTimestamps": "false",
    }


def test_bronze_events_is_the_specified_table() -> None:
    assert BRONZE_EVENTS.name == "bronze_events"
    assert BRONZE_EVENTS.path == "bronze/events"
    assert BRONZE_EVENTS.schema_ddl == BRONZE_DDL
    assert BRONZE_EVENTS.partition_by == ("ingest_date", "topic")
    assert BRONZE_EVENTS.properties == COMPAT_PROPERTIES
    assert BRONZE_EVENTS.z_order == ()
    # Retention deletes whole partitions, so appendOnly would forbid it.
    assert "delta.appendOnly" not in BRONZE_EVENTS.properties


def test_a_table_spec_is_frozen() -> None:
    with pytest.raises(AttributeError):
        BRONZE_EVENTS.name = "other"  # type: ignore[misc]


def test_table_uri_is_the_s3a_location_in_the_configured_bucket(
    streaming_settings: StreamingSettings,
) -> None:
    settings = streaming_settings.model_copy(update={"bucket": "warehouse"})

    assert table_uri(settings, BRONZE_EVENTS) == "s3a://warehouse/bronze/events"


def test_ensure_table_creates_the_table_once(spark: SparkSession, tmp_path: Path) -> None:
    uri = str(tmp_path / "bronze")

    assert ensure_table(spark, uri, BRONZE_EVENTS) is True
    assert _versions(spark, uri) == 1
    assert ensure_table(spark, uri, BRONZE_EVENTS) is False
    assert _versions(spark, uri) == 1


def test_the_created_table_has_the_schema_and_partitions_of_the_spec(
    spark: SparkSession, tmp_path: Path
) -> None:
    uri = str(tmp_path / "bronze")
    ensure_table(spark, uri, BRONZE_EVENTS)

    table = spark.read.format("delta").load(uri)
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{uri}`").first()

    assert detail is not None
    assert table.schema == StructType.fromDDL(BRONZE_DDL)
    assert detail.partitionColumns == ["ingest_date", "topic"]
    assert detail.properties == dict(COMPAT_PROPERTIES)
    assert table.count() == 0


def test_a_fresh_bronze_table_is_protocol_1_2_with_only_the_legacy_features(
    spark: SparkSession, tmp_path: Path
) -> None:
    uri = str(tmp_path / "bronze")
    ensure_table(spark, uri, BRONZE_EVENTS)

    protocol = read_protocol(spark, uri)

    assert protocol == ProtocolInfo(1, 2, ("appendOnly", "invariants"))
    assert set(protocol.features) == set(LEGACY_FEATURES)
    assert assert_compatible(spark, uri) == protocol


@pytest.mark.parametrize(
    ("key", "value"),
    [("delta.enableDeletionVectors", "true"), ("delta.columnMapping.mode", "name")],
)
def test_assert_compatible_names_the_property_that_breaks_duckdb(
    spark: SparkSession, tmp_path: Path, key: str, value: str
) -> None:
    uri = str(tmp_path / "bad")
    spec = TableSpec(
        "bad", "bad", "id BIGINT", (), MappingProxyType({**COMPAT_PROPERTIES, key: value})
    )
    ensure_table(spark, uri, spec)

    with pytest.raises(ProtocolError, match=key) as error:
        assert_compatible(spark, uri)

    assert uri in str(error.value)
    assert isinstance(error.value, ValueError)


def test_assert_compatible_reports_a_missing_property(spark: SparkSession, tmp_path: Path) -> None:
    uri = str(tmp_path / "plain")
    default = "spark.databricks.delta.properties.defaults.enableInCommitTimestamps"
    saved = spark.conf.get(default)
    # The session default would fill the property in, so drop it while the table is created.
    spark.conf.unset(default)
    try:
        spark.sql(f"CREATE TABLE delta.`{uri}` (id BIGINT) USING delta")
    finally:
        spark.conf.set(default, saved)

    with pytest.raises(ProtocolError, match=r"delta\.enableInCommitTimestamps"):
        assert_compatible(spark, uri)


def test_assert_compatible_rejects_a_newer_protocol_and_unknown_features(
    spark: SparkSession, tmp_path: Path
) -> None:
    uri = str(tmp_path / "bad")
    spec = TableSpec(
        "bad",
        "bad",
        "id BIGINT",
        (),
        MappingProxyType({**COMPAT_PROPERTIES, "delta.enableDeletionVectors": "true"}),
    )
    ensure_table(spark, uri, spec)

    with pytest.raises(ProtocolError) as error:
        assert_compatible(spark, uri)

    message = str(error.value)
    assert "minReaderVersion" in message
    assert "minWriterVersion" in message
    assert "deletionVectors" in message


def test_read_protocol_tolerates_a_missing_features_column(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    uri = str(tmp_path / "bronze")
    ensure_table(spark, uri, BRONZE_EVENTS)
    real_sql = spark.sql

    def sql_without_features(query: str) -> object:
        return real_sql(query).drop("tableFeatures")

    monkeypatch.setattr(spark, "sql", sql_without_features)

    assert read_protocol(spark, uri) == ProtocolInfo(1, 2, ())
