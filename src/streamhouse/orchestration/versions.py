"""Single source of the versions of the orchestration stack (Airflow and the Docker API proxy).

``docker/versions.env`` repeats these values for the Airflow Dockerfile, the Makefile and CI;
``tests/unit/test_versions.py`` fails when they drift, and also checks that the ``airflow``
dependency group of ``pyproject.toml`` pins the same Airflow and Docker provider. They live apart
from :mod:`streamhouse.streaming.versions` because that file's hash keys the CI's Ivy cache.
"""

from __future__ import annotations

AIRFLOW_VERSION = "3.3.2"
AIRFLOW_IMAGE_TAG = "slim-3.3.2-python3.12"
AIRFLOW_IMAGE_DIGEST = "sha256:a54e7bd6c4d7a17e55cd14b0ead257877b8f8111680d2692cbdba2ff32bd3ff3"
AIRFLOW_CONSTRAINTS_SHA256 = "821effd0f491975682f2774fca3427d7bc2f59ca6de68dcb413ad2c8f890e58c"
AIRFLOW_PROVIDERS_DOCKER_VERSION = "4.6.1"
#: The version Airflow's official constraints list for 3.3.2 and Python 3.12
#: (https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt).
AIRFLOW_PROVIDERS_POSTGRES_VERSION = "7.0.2"
DOCKER_SOCKET_PROXY_TAG = "v0.5.0"
DOCKER_SOCKET_PROXY_DIGEST = (
    "sha256:1f5038b54f06c3e18422902cf00ba21803d1c97805aae032e5e6673d532d3459"
)


def versions_env() -> dict[str, str]:
    """Return the versions under the names ``docker/versions.env`` uses."""
    return {
        "AIRFLOW_VERSION": AIRFLOW_VERSION,
        "AIRFLOW_IMAGE_TAG": AIRFLOW_IMAGE_TAG,
        "AIRFLOW_IMAGE_DIGEST": AIRFLOW_IMAGE_DIGEST,
        "AIRFLOW_CONSTRAINTS_SHA256": AIRFLOW_CONSTRAINTS_SHA256,
        "AIRFLOW_PROVIDERS_DOCKER_VERSION": AIRFLOW_PROVIDERS_DOCKER_VERSION,
        "AIRFLOW_PROVIDERS_POSTGRES_VERSION": AIRFLOW_PROVIDERS_POSTGRES_VERSION,
        "DOCKER_SOCKET_PROXY_TAG": DOCKER_SOCKET_PROXY_TAG,
        "DOCKER_SOCKET_PROXY_DIGEST": DOCKER_SOCKET_PROXY_DIGEST,
    }
