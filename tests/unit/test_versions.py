"""The versions of the stack have one source per area; the files that repeat them must agree.

``streaming/versions.py`` (Spark, Delta, uv) and ``orchestration/versions.py`` (Airflow) both feed
``docker/versions.env``; the streaming module stays apart because its hash keys the CI's Ivy cache.
"""

import re
import tomllib
from pathlib import Path

import pyspark

from streamhouse.orchestration import versions as orchestration_versions
from streamhouse.streaming import versions

ROOT = Path(__file__).resolve().parents[2]
SHA256_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
KEYS = {
    "SPARK_VERSION",
    "SPARK_IMAGE_TAG",
    "SPARK_IMAGE_DIGEST",
    "DELTA_VERSION",
    "HADOOP_VERSION",
    "AWS_SDK_BUNDLE_VERSION",
    "KAFKA_CLIENTS_VERSION",
    "UV_VERSION",
    "UV_IMAGE_DIGEST",
    "PYTHON_IMAGE_DIGEST",
    "SPARK_PACKAGES",
}
ORCHESTRATION_KEYS = {
    "AIRFLOW_VERSION",
    "AIRFLOW_IMAGE_TAG",
    "AIRFLOW_IMAGE_DIGEST",
    "AIRFLOW_CONSTRAINTS_SHA256",
    "AIRFLOW_PROVIDERS_DOCKER_VERSION",
    "AIRFLOW_PROVIDERS_POSTGRES_VERSION",
    "DOCKER_SOCKET_PROXY_TAG",
    "DOCKER_SOCKET_PROXY_DIGEST",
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


def test_orchestration_versions_env_has_the_five_airflow_keys() -> None:
    assert set(orchestration_versions.versions_env()) == ORCHESTRATION_KEYS


def test_the_two_modules_share_no_key() -> None:
    assert not KEYS & ORCHESTRATION_KEYS


def test_docker_versions_env_matches_the_python_constants() -> None:
    expected = {**versions.versions_env(), **orchestration_versions.versions_env()}

    assert _parse(ROOT / "docker" / "versions.env") == expected


def test_the_airflow_values() -> None:
    env = orchestration_versions.versions_env()

    assert env["AIRFLOW_VERSION"] == "3.3.2"
    assert env["AIRFLOW_IMAGE_TAG"] == "slim-3.3.2-python3.12"
    # The one in Airflow's constraints-3.3.2/constraints-3.12.txt.
    assert env["AIRFLOW_PROVIDERS_DOCKER_VERSION"] == "4.6.1"
    assert env["AIRFLOW_PROVIDERS_POSTGRES_VERSION"] == "7.0.2"
    assert env["DOCKER_SOCKET_PROXY_TAG"] == "v0.5.0"
    assert SHA256_DIGEST.fullmatch(env["AIRFLOW_IMAGE_DIGEST"])
    assert SHA256_DIGEST.fullmatch(env["DOCKER_SOCKET_PROXY_DIGEST"])
    assert HEX64.fullmatch(env["AIRFLOW_CONSTRAINTS_SHA256"])


def test_every_digest_key_is_a_64_hex_sha256() -> None:
    merged = {**versions.versions_env(), **orchestration_versions.versions_env()}
    digest_keys = (
        "PYTHON_IMAGE_DIGEST",
        "UV_IMAGE_DIGEST",
        "SPARK_IMAGE_DIGEST",
        "AIRFLOW_IMAGE_DIGEST",
        "DOCKER_SOCKET_PROXY_DIGEST",
    )

    for key in digest_keys:
        assert SHA256_DIGEST.fullmatch(merged[key]), key
    assert HEX64.fullmatch(merged["AIRFLOW_CONSTRAINTS_SHA256"])


def test_the_airflow_group_pins_the_orchestration_versions() -> None:
    groups = tomllib.loads((ROOT / "pyproject.toml").read_text())["dependency-groups"]

    assert groups["airflow"] == [
        f"apache-airflow=={orchestration_versions.AIRFLOW_VERSION}",
        f"apache-airflow-providers-docker=={orchestration_versions.AIRFLOW_PROVIDERS_DOCKER_VERSION}",
    ]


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
