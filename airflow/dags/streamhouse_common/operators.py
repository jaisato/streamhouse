"""``StreamhouseDockerOperator``: the only way a streamhouse DAG starts a container.

It runs a one-off ``streamhouse`` command in the application image with every risky knob fixed:
no host mounts, no privileges, an unprivileged user, a memory cap, one task container at a time
(pool ``docker_tasks``), and never an image pull. A DAG passes only ``task_id``, ``command`` and
ordinary ``BaseOperator`` arguments (``retries``, ``execution_timeout``…).

The image, the Docker daemon and the network are read from the scheduler's environment in
``execute()``, never while parsing, because the DAG processor does not have that environment:

- ``STREAMHOUSE_APP_IMAGE``: the application image (e.g. ``streamhouse-app:local``);
- ``STREAMHOUSE_DOCKER_URL``: the Docker API, i.e. the socket proxy (``tcp://…:2375``);
- ``STREAMHOUSE_DOCKER_NETWORK``: the compose network of the stack.

The object store settings (``schedules.FORWARDED_ENV``) travel in ``private_environment``, filled
in ``execute()`` too: unlike ``environment`` it is neither rendered, nor stored in the metadata
database, nor shown in the UI.
"""

from __future__ import annotations

import os
from typing import Any

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk.exceptions import AirflowException

from streamhouse.orchestration.schedules import (
    DOCKER_CLIENT_TIMEOUT_S,
    DOCKER_TASKS_POOL,
    FORWARDED_ENV,
    TASK_MEMORY_LIMIT,
    TASK_USER,
)

__all__ = ["AirflowException", "StreamhouseDockerOperator"]

IMAGE_ENV = "STREAMHOUSE_APP_IMAGE"
DOCKER_URL_ENV = "STREAMHOUSE_DOCKER_URL"
NETWORK_ENV = "STREAMHOUSE_DOCKER_NETWORK"

#: The application image runs as user 10001, which has no home directory; DuckDB needs one.
TASK_HOME = "/tmp"  # noqa: S108 - a container's own /tmp, not the host's

#: Arguments a DAG cannot pass: the operator fixes them, or resolves them at run time.
FIXED_ARGUMENTS = frozenset(
    {
        "image",
        "docker_url",
        "network_mode",
        "user",
        "mem_limit",
        "mounts",
        "privileged",
        "cap_add",
        "private_environment",
        "pool",
        "labels",
        "force_pull",
        "auto_remove",
        "mount_tmp_dir",
        "timeout",
    }
)

#: Placeholder of the image until ``execute()`` reads it from ``STREAMHOUSE_APP_IMAGE``.
UNRESOLVED_IMAGE = f"${IMAGE_ENV}"


class StreamhouseDockerOperator(DockerOperator):
    """Run ``streamhouse <command>`` in the application image, with the safe values fixed."""

    def __init__(self, *, task_id: str, command: list[str], **kwargs: Any) -> None:
        fixed = sorted(FIXED_ARGUMENTS & kwargs.keys())
        if fixed:
            raise TypeError(f"StreamhouseDockerOperator fija estos argumentos: {', '.join(fixed)}")
        environment = kwargs.pop("environment", None) or {}
        forwarded = sorted(set(FORWARDED_ENV) & environment.keys())
        if forwarded:
            raise ValueError(
                "estas variables viajan solo en private_environment (environment se muestra en "
                f"la UI): {', '.join(forwarded)}"
            )
        super().__init__(
            task_id=task_id,
            command=command,
            image=UNRESOLVED_IMAGE,
            environment={"HOME": TASK_HOME, **environment},
            user=TASK_USER,
            mem_limit=TASK_MEMORY_LIMIT,
            mounts=[],
            privileged=False,
            cap_add=None,
            pool=DOCKER_TASKS_POOL,
            labels={"org.streamhouse.task": task_id},
            force_pull=False,
            auto_remove="force",
            mount_tmp_dir=False,
            timeout=DOCKER_CLIENT_TIMEOUT_S,
            **kwargs,
        )

    def execute(self, context: Any) -> Any:
        """Resolve the image, daemon and network, forward the S3 settings and run the container."""
        missing = [
            name for name in (IMAGE_ENV, DOCKER_URL_ENV, NETWORK_ENV) if not os.environ.get(name)
        ]
        if missing:
            raise AirflowException(
                f"faltan variables de entorno del scheduler: {', '.join(missing)}"
            )
        self.image = os.environ[IMAGE_ENV]
        self.docker_url = os.environ[DOCKER_URL_ENV]
        self.network_mode = os.environ[NETWORK_ENV]
        self._private_environment = {
            name: os.environ[name] for name in FORWARDED_ENV if name in os.environ
        }
        # DockerOperator would pull a missing image; this one only runs what was built locally.
        if not self.cli.images(name=self.image):
            raise AirflowException(
                f"la imagen {self.image} no existe en el daemon; constrúyela (make docker-build)"
            )
        return super().execute(context)
