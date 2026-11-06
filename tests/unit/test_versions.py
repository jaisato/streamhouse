"""The versions of the streaming stack have one source; the files that repeat them must agree."""

from pathlib import Path

import pyspark

from streamhouse.streaming import versions

ROOT = Path(__file__).resolve().parents[2]
KEYS = {
    "SPARK_VERSION",
    "SPARK_IMAGE_TAG",
    "DELTA_VERSION",
    "HADOOP_VERSION",
    "AWS_SDK_BUNDLE_VERSION",
    "KAFKA_CLIENTS_VERSION",
    "UV_VERSION",
    "SPARK_PACKAGES",
}


def _parse(path: Path) -> dict[str, str]:
    pairs = (
        line.split("=", 1)
        for line in path.read_text().splitlines()
        if line.strip() and not line.startswith("#")
    )
    return {key: value for key, value in pairs}


def test_versions_env_has_the_eight_keys() -> None:
    assert set(versions.versions_env()) == KEYS


def test_docker_versions_env_matches_the_python_constants() -> None:
    assert _parse(ROOT / "docker" / "versions.env") == versions.versions_env()


def test_the_installed_pyspark_is_the_pinned_one() -> None:
    assert pyspark.__version__ == versions.SPARK_VERSION


def test_the_pyproject_pins_the_same_spark_and_delta() -> None:
    text = (ROOT / "pyproject.toml").read_text()

    assert f'"pyspark=={versions.SPARK_VERSION}"' in text
    assert f'"delta-spark=={versions.DELTA_VERSION}"' in text


def test_the_pyproject_pins_duckdb_to_the_major_whose_delta_reader_was_checked() -> None:
    # The protocol guard targets what DuckDB 1.5's `delta` extension reads.
    assert '"duckdb>=1.5.6,<2"' in (ROOT / "pyproject.toml").read_text()


def test_spark_packages_carry_the_pinned_versions() -> None:
    expected = (
        f"org.apache.spark:spark-sql-kafka-0-10_2.13:{versions.SPARK_VERSION}",
        f"org.apache.hadoop:hadoop-aws:{versions.HADOOP_VERSION}",
        f"software.amazon.awssdk:bundle:{versions.AWS_SDK_BUNDLE_VERSION}",
        f"io.delta:delta-spark_4.1_2.13:{versions.DELTA_VERSION}",
        f"io.delta:delta-storage:{versions.DELTA_VERSION}",
    )
    assert expected == versions.SPARK_PACKAGES


def test_versions_env_carries_the_packages_comma_joined() -> None:
    # The Spark image resolves them with `spark-submit --packages "$SPARK_PACKAGES"`.
    assert versions.versions_env()["SPARK_PACKAGES"] == ",".join(versions.SPARK_PACKAGES)
