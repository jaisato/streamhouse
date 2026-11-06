"""Single source of the versions of the streaming stack.

``docker/versions.env`` repeats these values for the Spark Dockerfile, the Makefile and CI (which
cannot import Python); ``tests/unit/test_versions.py`` fails when the two drift. ``pyproject.toml``
pins PySpark and delta-spark to the same numbers, and that test checks it too.
"""

from __future__ import annotations

SPARK_VERSION = "4.1.4"
SPARK_IMAGE_TAG = "4.1.4-scala2.13-java21-ubuntu"
DELTA_VERSION = "4.4.1"
HADOOP_VERSION = "3.4.2"
AWS_SDK_BUNDLE_VERSION = "2.29.52"
KAFKA_CLIENTS_VERSION = "3.9.1"
UV_VERSION = "0.13.7"

#: Maven coordinates of the jars Spark needs besides its own: Kafka source, S3A and Delta.
SPARK_PACKAGES: tuple[str, ...] = (
    f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}",
    f"org.apache.hadoop:hadoop-aws:{HADOOP_VERSION}",
    f"software.amazon.awssdk:bundle:{AWS_SDK_BUNDLE_VERSION}",
    f"io.delta:delta-spark_4.1_2.13:{DELTA_VERSION}",
    f"io.delta:delta-storage:{DELTA_VERSION}",
)


def versions_env() -> dict[str, str]:
    """Return the versions under the names ``docker/versions.env`` uses."""
    return {
        "SPARK_VERSION": SPARK_VERSION,
        "SPARK_IMAGE_TAG": SPARK_IMAGE_TAG,
        "DELTA_VERSION": DELTA_VERSION,
        "HADOOP_VERSION": HADOOP_VERSION,
        "AWS_SDK_BUNDLE_VERSION": AWS_SDK_BUNDLE_VERSION,
        "KAFKA_CLIENTS_VERSION": KAFKA_CLIENTS_VERSION,
        "UV_VERSION": UV_VERSION,
        "SPARK_PACKAGES": ",".join(SPARK_PACKAGES),
    }
