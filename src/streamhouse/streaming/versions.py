"""Single source of the versions of the streaming stack and shared base images.

``docker/versions.env`` repeats these values for the Dockerfiles, the Makefile and CI (which
cannot import Python); ``tests/unit/test_versions.py`` fails when the two drift. ``pyproject.toml``
pins PySpark and delta-spark to the same numbers, and that test checks it too.
"""

from __future__ import annotations

SPARK_VERSION = "4.1.4"
SPARK_IMAGE_TAG = "4.1.4-scala2.13-java21-ubuntu"
SPARK_IMAGE_DIGEST = "sha256:d7a09d9408dbae2a85f312d0768eacfe9f66727f56102c031f843e881bc44be5"
DELTA_VERSION = "4.4.1"
HADOOP_VERSION = "3.4.2"
AWS_SDK_BUNDLE_VERSION = "2.29.52"
KAFKA_CLIENTS_VERSION = "3.9.1"
UV_VERSION = "0.13.7"
UV_IMAGE_DIGEST = "sha256:96f40d3904aad8d0bd010539001d36c8e2188b981e1334471a90c4a1d93bb490"
PYTHON_IMAGE_DIGEST = "sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df"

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
        "SPARK_IMAGE_DIGEST": SPARK_IMAGE_DIGEST,
        "DELTA_VERSION": DELTA_VERSION,
        "HADOOP_VERSION": HADOOP_VERSION,
        "AWS_SDK_BUNDLE_VERSION": AWS_SDK_BUNDLE_VERSION,
        "KAFKA_CLIENTS_VERSION": KAFKA_CLIENTS_VERSION,
        "UV_VERSION": UV_VERSION,
        "UV_IMAGE_DIGEST": UV_IMAGE_DIGEST,
        "PYTHON_IMAGE_DIGEST": PYTHON_IMAGE_DIGEST,
        "SPARK_PACKAGES": ",".join(SPARK_PACKAGES),
    }
