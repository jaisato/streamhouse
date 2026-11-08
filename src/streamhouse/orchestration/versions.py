"""Single source of the versions of the orchestration stack (Airflow and the Docker API proxy).

``docker/versions.env`` repeats these values for the Airflow Dockerfile, the Makefile and CI;
``tests/unit/test_versions.py`` fails when they drift, and also checks that the ``airflow``
dependency group of ``pyproject.toml`` pins the same Airflow and Docker provider. They live apart
from :mod:`streamhouse.streaming.versions` because that file's hash keys the CI's Ivy cache.
"""

from __future__ import annotations

AIRFLOW_VERSION = "3.3.2"
AIRFLOW_IMAGE_TAG = "slim-3.3.2-python3.12"
AIRFLOW_PROVIDERS_DOCKER_VERSION = "4.6.1"
DOCKER_SOCKET_PROXY_TAG = "v0.5.0"


def versions_env() -> dict[str, str]:
    """Return the versions under the names ``docker/versions.env`` uses."""
    return {
        "AIRFLOW_VERSION": AIRFLOW_VERSION,
        "AIRFLOW_IMAGE_TAG": AIRFLOW_IMAGE_TAG,
        "AIRFLOW_PROVIDERS_DOCKER_VERSION": AIRFLOW_PROVIDERS_DOCKER_VERSION,
        "DOCKER_SOCKET_PROXY_TAG": DOCKER_SOCKET_PROXY_TAG,
    }
