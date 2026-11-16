"""``StreamhouseDockerOperator``: the only way a streamhouse DAG starts a container.

It runs a one-off ``streamhouse`` command in the application image with every risky knob fixed:
no host mounts, no privileges, an unprivileged user, a memory cap, one task container at a time
(pool ``docker_tasks``), and never an image pull. ``command`` holds the arguments of the image's
``streamhouse`` entrypoint: a list, or a templated string that docker-py splits with ``shlex``
(no shell is involved). Arguments are an allowlist: ``task_id``,
``command``, the ``BaseOperator`` ones (``retries``, ``execution_timeout``, ``outlets``…) and
``environment``, ``container_name``, ``working_dir``, ``skip_on_exit_code``, ``xcom_all`` and
``do_xcom_push``; any other ``DockerOperator`` knob (``entrypoint``, ``port_bindings``,
``env_file``…) raises ``TypeError``. No XCom is pushed unless the task passes
``do_xcom_push=True`` (then the last log line is the XCom).

The image, the Docker daemon and the network are read from the scheduler's environment in
``execute()``, never while parsing, because the DAG processor does not have that environment:

- ``STREAMHOUSE_APP_IMAGE``: the application image (e.g. ``streamhouse-app:local``);
- ``STREAMHOUSE_DOCKER_URL``: the Docker API, i.e. the socket proxy (``tcp://…:2375``);
- ``STREAMHOUSE_DOCKER_NETWORK``: the compose network of the stack.

The settings the scheduler forwards (``schedules.FORWARDED_ENV``: the object store's, the log
level, the streaming bucket, the prefix of the reference tables and the API database's) travel
in ``private_environment``, filled in ``execute()`` too: unlike ``environment`` it is neither
rendered, nor stored in the metadata database, nor shown in the UI.
"""

from __future__ import annotations

import functools
import inspect
import os
import re
from typing import Any

from airflow.providers.docker.operators.docker import APIError, DockerOperator
from airflow.sdk import BaseOperator
from airflow.sdk.exceptions import AirflowException

from streamhouse.orchestration.schedules import (
    DOCKER_CLIENT_TIMEOUT_S,
    DOCKER_TASKS_POOL,
    FORWARDED_ENV,
    TASK_MEMORY_LIMIT,
    TASK_USER,
)

__all__ = ["HARDENED_HOST_CONFIG", "AirflowException", "StreamhouseDockerOperator"]

IMAGE_ENV = "STREAMHOUSE_APP_IMAGE"
DOCKER_URL_ENV = "STREAMHOUSE_DOCKER_URL"
NETWORK_ENV = "STREAMHOUSE_DOCKER_NETWORK"

#: HostConfig options the Docker provider 4.6.1 does not forward on its own.
HARDENED_HOST_CONFIG: dict[str, Any] = {
    "cap_drop": ["ALL"],
    "security_opt": ["no-new-privileges:true"],
    "memswap_limit": TASK_MEMORY_LIMIT,
    "pids_limit": 512,
}

#: The application image runs as user 10001, which has no home directory; DuckDB needs one.
TASK_HOME = "/tmp"  # noqa: S108 - a container's own /tmp, not the host's

#: Arguments the operator fixes itself (``pool`` is also a ``BaseOperator`` argument).
FIXED_BY_OPERATOR = frozenset({"task_id", "command", "pool"})

#: The ``DockerOperator`` arguments a DAG may pass, besides the ``BaseOperator`` ones.
DOCKER_ARGUMENTS = frozenset(
    {"environment", "container_name", "working_dir", "skip_on_exit_code", "xcom_all"}
)

#: Every keyword argument a DAG may pass besides ``task_id`` and ``command``.
ALLOWED_ARGUMENTS = (
    frozenset(inspect.signature(BaseOperator.__init__).parameters)
    - {"self", "kwargs"}
    - FIXED_BY_OPERATOR
) | DOCKER_ARGUMENTS

#: Names that look like a secret: they never go into the rendered ``environment``.
SECRET_LIKE = re.compile(r"SECRET|TOKEN|PASSWORD|KEY|PEPPER", re.IGNORECASE)

#: Placeholder of the image until ``execute()`` reads it from ``STREAMHOUSE_APP_IMAGE``.
UNRESOLVED_IMAGE = f"${IMAGE_ENV}"


class StreamhouseDockerOperator(DockerOperator):
    """Run ``streamhouse <command>`` in the application image, with the safe values fixed."""

    def __init__(self, *, task_id: str, command: list[str] | str, **kwargs: Any) -> None:
        rejected = sorted(kwargs.keys() - ALLOWED_ARGUMENTS)
        if rejected:
            raise TypeError(
                f"StreamhouseDockerOperator no admite estos argumentos: {', '.join(rejected)}"
            )
        environment = kwargs.pop("environment", None) or {}
        secret = sorted(
            name for name in environment if name in FORWARDED_ENV or SECRET_LIKE.search(name)
        )
        if secret:
            raise ValueError(
                "environment se renderiza y se muestra en la UI; estas variables no pueden ir en "
                "él (los ajustes que reenvía el scheduler viajan solos en private_environment): "
                f"{', '.join(secret)}"
            )
        kwargs.setdefault("do_xcom_push", False)
        super().__init__(
            task_id=task_id,
            command=command,
            image=UNRESOLVED_IMAGE,
            environment={
                "HOME": TASK_HOME,
                **environment,
                "STREAMHOUSE_SERVICE": "airflow-task",
            },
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
        """Resolve the image, daemon and network, forward the settings and run the container."""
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
        client = self.cli
        found = client.images(name=self.image)
        if not found and "@" in self.image:
            # Docker 29's containerd image store only matches tags in `GET /images/json?filters=…`,
            # returning `[]` for `repo@sha256:…` even when the digest is present locally.
            try:
                found = [client.inspect_image(self.image)]
            except APIError as exc:
                is_missing = type(exc).__name__ in ("ImageNotFound", "NotFound")
                if not is_missing and exc.status_code != 404:
                    raise
                found = []
        if not found:
            raise AirflowException(
                f"la imagen {self.image} no existe en el daemon; constrúyela (make docker-build)"
            )
        original_images = client.images
        original_create_host_config = client.create_host_config

        @functools.wraps(original_images)
        def resolved_images(*args: Any, **kwargs: Any) -> Any:
            if kwargs.get("name") == self.image or (args and args[0] == self.image):
                return found
            return original_images(*args, **kwargs)

        @functools.wraps(original_create_host_config)
        def hardened_create_host_config(*args: Any, **kwargs: Any) -> Any:
            overlap = sorted(set(kwargs) & set(HARDENED_HOST_CONFIG))
            if overlap:
                raise AirflowException(
                    "el provider de Docker ya define opciones reservadas por el operador: "
                    f"{', '.join(overlap)}"
                )
            return original_create_host_config(*args, **kwargs, **HARDENED_HOST_CONFIG)

        client.images = resolved_images  # type: ignore[method-assign]
        client.create_host_config = hardened_create_host_config  # type: ignore[method-assign]
        try:
            return super().execute(context)
        finally:
            client.images = original_images  # type: ignore[method-assign]
            client.create_host_config = original_create_host_config  # type: ignore[method-assign]
