"""Single source of the versions of the orchestration stack (Airflow and the Docker API proxy).

``docker/versions.env`` repeats these values for the Airflow Dockerfile, the Makefile and CI;
``tests/unit/test_versions.py`` fails when they drift, and also checks that the ``airflow``
dependency group of ``pyproject.toml`` pins the same Airflow and Docker provider. They live apart
from :mod:`streamhouse.streaming.versions` because that file's hash keys the CI's Ivy cache.
"""

from __future__ import annotations

AIRFLOW_VERSION = "3.4.1"
AIRFLOW_IMAGE_TAG = "slim-3.4.1-python3.12"
AIRFLOW_IMAGE_DIGEST = "sha256:905da62be50f8121ff4ee61efd567bf196ac575dd86f5fce487fdb53ef06f4f8"
AIRFLOW_CONSTRAINTS_SHA256 = "dbd0a9fe315eab527fe1bca014421bb03e046dc4e8b007e45ed067565f1a3c8e"
AIRFLOW_PROVIDERS_DOCKER_VERSION = "4.6.1"
#: The version Airflow's official constraints list for 3.4.1 and Python 3.12
#: (https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt).
AIRFLOW_PROVIDERS_POSTGRES_VERSION = "7.1.2"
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
