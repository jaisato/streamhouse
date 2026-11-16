"""``StreamhouseDockerOperator``: how a DAG starts a container, with every risky knob fixed.

The Docker API is faked: ``execute`` runs the real ``DockerOperator`` code against an object that
records what it would have sent to the daemon.
"""

from __future__ import annotations

import re
import secrets
from types import ModuleType
from typing import Any

import pytest

from streamhouse.orchestration.schedules import (
    DOCKER_CLIENT_TIMEOUT_S,
    DOCKER_TASKS_POOL,
    FORWARDED_ENV,
    TASK_MEMORY_LIMIT,
    TASK_USER,
)

APP_IMAGE = "streamhouse-app:local"
DOCKER_URL = "tcp://docker-socket-proxy:2375"
NETWORK = "streamhouse"
SECRET = "s3-secret-value"
# user 10001 has no home directory; DuckDB needs one.
HOME = "/tmp"  # noqa: S108


class FakeDockerAPI:
    """Records the calls ``DockerOperator`` makes; the container exits with ``status_code``."""

    def __init__(
        self,
        *,
        images: list[dict[str, str]] | None = None,
        inspected: dict[str, Any] | None = None,
        status_code: int = 0,
    ) -> None:
        self._images = [{"Id": "sha256:app"}] if images is None else images
        self._inspected = inspected
        self._status_code = status_code
        self.container: dict[str, Any] = {}
        self.host_config: dict[str, Any] = {}
        self.pulled: list[str] = []
        self.inspected_names: list[str] = []
        self.removed: list[tuple[str, bool]] = []

    def images(self, name: str | None = None, **_: Any) -> list[dict[str, str]]:
        return self._images

    def inspect_image(self, image: str) -> dict[str, Any]:
        import docker.errors

        self.inspected_names.append(image)
        if self._inspected is None:
            raise docker.errors.ImageNotFound(f"no such image: {image}")
        return self._inspected

    def pull(self, image: str, **_: Any) -> list[dict[str, str]]:
        self.pulled.append(image)
        return []

    def create_host_config(self, **kwargs: Any) -> dict[str, Any]:
        self.host_config = kwargs
        return kwargs

    def create_container(self, **kwargs: Any) -> dict[str, str]:
        self.container = kwargs
        return {"Id": "c0ffee"}

    def attach(self, **_: Any) -> list[bytes]:
        return [b"streamhouse 0.1.0\n"]

    def start(self, container_id: str) -> None:
        pass

    def wait(self, container_id: str) -> dict[str, int]:
        return {"StatusCode": self._status_code}

    def remove_container(self, container_id: str, force: bool = False) -> None:
        self.removed.append((container_id, force))


@pytest.fixture
def docker_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_APP_IMAGE", APP_IMAGE)
    monkeypatch.setenv("STREAMHOUSE_DOCKER_URL", DOCKER_URL)
    monkeypatch.setenv("STREAMHOUSE_DOCKER_NETWORK", NETWORK)
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "http://objectstore:8333")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", SECRET)
    # Present in the scheduler's environment but not forwarded: must never reach the container.
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", "control-token")
    monkeypatch.setenv("AIRFLOW__CORE__FERNET_KEY", "fernet-key")


@pytest.fixture
def fake_api(operators: ModuleType, monkeypatch: pytest.MonkeyPatch) -> FakeDockerAPI:
    api = FakeDockerAPI()
    monkeypatch.setattr(operators.StreamhouseDockerOperator, "cli", property(lambda self: api))
    return api


def _operator(operators: ModuleType, **kwargs: Any) -> Any:
    return operators.StreamhouseDockerOperator(
        task_id="app_image_version", command=["--version"], **kwargs
    )


# --- Construction ------------------------------------------------------------------------------


#: Every DockerOperator argument a DAG may not pass: the fixed ones and the risky knobs.
REJECTED = (
    # fixed by the operator or resolved in execute()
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
    # risky: escape the CLI, reach the host, log in to registries, render values in the UI
    "entrypoint",
    "ipc_mode",
    "port_bindings",
    "extra_hosts",
    "device_requests",
    "ulimits",
    "shm_size",
    "docker_conn_id",
    "env_file",
    "retrieve_output",
    "retrieve_output_path",
    "host_tmp_dir",
    "tmp_dir",
    "tls_ca_cert",
    "tls_client_cert",
    "tls_client_key",
    "tls_hostname",
    "tls_ssl_version",
    "tls_verify",
    "api_version",
    "cpus",
    "dns",
    "dns_search",
    "hostname",
    "tty",
    "log_opts_max_size",
    "log_opts_max_file",
    # not an argument of anything
    "not_an_argument",
)


@pytest.mark.parametrize("argument", REJECTED)
def test_only_the_allowed_arguments_are_accepted(operators: ModuleType, argument: str) -> None:
    with pytest.raises(TypeError, match=argument):
        _operator(operators, **{argument: object()})


def test_the_rejected_list_covers_every_docker_argument_outside_the_allowlist(
    operators: ModuleType,
) -> None:
    import inspect

    from airflow.providers.docker.operators.docker import DockerOperator

    docker_only = set(inspect.signature(DockerOperator.__init__).parameters) - {"self", "kwargs"}
    allowed = operators.ALLOWED_ARGUMENTS | {"task_id", "command"}

    assert docker_only - allowed <= set(REJECTED)
    assert not allowed & set(REJECTED)
    assert {"retries", "execution_timeout", "outlets", "do_xcom_push"} <= allowed


def test_default_args_cannot_change_the_fixed_values(operators: ModuleType) -> None:
    from airflow.sdk import DAG

    with DAG(
        "default_args_probe",
        schedule=None,
        default_args={"pool": "default_pool", "retries": 3, "image": "alpine", "user": "root"},
    ):
        op = _operator(operators)

    assert op.pool == DOCKER_TASKS_POOL
    assert op.retries == 3
    assert op.user == TASK_USER
    assert op.image == operators.UNRESOLVED_IMAGE


def test_the_operator_fixes_the_safe_values(operators: ModuleType) -> None:
    op = _operator(operators)

    assert op.user == TASK_USER
    assert op.mem_limit == TASK_MEMORY_LIMIT
    assert op.timeout == DOCKER_CLIENT_TIMEOUT_S
    assert op.pool == DOCKER_TASKS_POOL
    assert op.auto_remove == "force"
    assert op.mount_tmp_dir is False
    assert op.force_pull is False
    assert op.privileged is False
    assert op.mounts == []
    assert op.cap_add is None
    assert op.labels == {"org.streamhouse.task": "app_image_version"}
    assert op.command == ["--version"]
    assert op.do_xcom_push is False


def test_a_task_opts_in_to_push_the_last_log_line(operators: ModuleType) -> None:
    assert _operator(operators, do_xcom_push=True).do_xcom_push is True


def test_the_environment_sets_home_and_keeps_the_callers_keys(operators: ModuleType) -> None:
    assert _operator(operators).environment == {
        "HOME": HOME,
        "STREAMHOUSE_SERVICE": "airflow-task",
    }
    assert _operator(operators, environment={"STREAMHOUSE_LOG_FORMAT": "json"}).environment == {
        "HOME": HOME,
        "STREAMHOUSE_SERVICE": "airflow-task",
        "STREAMHOUSE_LOG_FORMAT": "json",
    }
    assert _operator(
        operators, environment={"HOME": "/work", "STREAMHOUSE_SERVICE": "other"}
    ).environment == {
        "HOME": "/work",
        "STREAMHOUSE_SERVICE": "airflow-task",
    }


@pytest.mark.parametrize("name", FORWARDED_ENV)
def test_the_rendered_environment_refuses_the_forwarded_variables(
    operators: ModuleType, name: str
) -> None:
    # They travel in private_environment only: `environment` is rendered and shown in the UI.
    with pytest.raises(ValueError, match=name):
        _operator(operators, environment={name: "x"})


def test_the_image_and_the_daemon_are_not_resolved_while_parsing(
    operators: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    # DAG files are parsed without the scheduler's environment: construction must not need it.
    for name in ("STREAMHOUSE_APP_IMAGE", "STREAMHOUSE_DOCKER_URL", "STREAMHOUSE_DOCKER_NETWORK"):
        monkeypatch.delenv(name, raising=False)

    op = _operator(operators)

    assert op.network_mode is None
    assert op._private_environment == {}


@pytest.mark.parametrize(
    "name", ["AWS_SECRET_ACCESS_KEY", "api_token", "DB_PASSWORD", "STREAMHOUSE_PRODUCER_KEY"]
)
def test_the_rendered_environment_refuses_names_that_look_secret(
    operators: ModuleType, name: str
) -> None:
    with pytest.raises(ValueError, match=name):
        _operator(operators, environment={name: "x"})


def _secret_variables() -> set[str]:
    """``<PREFIX><FIELD>`` of every ``SecretStr`` setting in ``streamhouse.config``.

    The optional ones (``SecretStr | None``) too.
    """
    import inspect
    import typing

    from pydantic import SecretStr
    from pydantic_settings import BaseSettings

    from streamhouse import config

    names: set[str] = set()
    for _, model in inspect.getmembers(config, inspect.isclass):
        if not issubclass(model, BaseSettings) or model.__module__ != config.__name__:
            continue
        prefix = str(model.model_config.get("env_prefix") or "")
        for field, info in model.model_fields.items():
            if info.annotation is SecretStr or SecretStr in typing.get_args(info.annotation):
                names.add(f"{prefix}{field}".upper())
    return names


def test_every_secret_of_the_settings_looks_secret_to_the_operator(operators: ModuleType) -> None:
    """Drift: a new ``SecretStr`` setting must never reach a rendered ``environment``."""
    secrets_ = _secret_variables()

    assert "STREAMHOUSE_PRODUCER_PEPPER" in secrets_
    assert "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN" in secrets_  # SecretStr | None
    assert {name for name in secrets_ if not operators.SECRET_LIKE.search(name)} == set()


# --- execute -----------------------------------------------------------------------------------


@pytest.mark.usefixtures("docker_env")
def test_execute_runs_the_app_image_on_the_stack_network(
    operators: ModuleType, fake_api: FakeDockerAPI
) -> None:
    op = _operator(operators)

    result = op.execute({})

    assert result is None  # no XCom unless the task opts in
    assert op.docker_url == DOCKER_URL
    assert fake_api.container["image"] == APP_IMAGE
    assert fake_api.container["user"] == TASK_USER
    assert fake_api.container["command"] == ["--version"]
    assert fake_api.container["labels"] == {"org.streamhouse.task": "app_image_version"}
    assert fake_api.host_config["network_mode"] == NETWORK
    assert fake_api.host_config["mem_limit"] == TASK_MEMORY_LIMIT
    assert fake_api.host_config["mounts"] == []
    assert fake_api.host_config["privileged"] is False
    assert fake_api.host_config["cap_add"] is None
    assert fake_api.pulled == []
    assert fake_api.removed == [("c0ffee", True)]


@pytest.mark.usefixtures("docker_env")
def test_execute_forwards_only_the_object_store_settings_privately(
    operators: ModuleType, fake_api: FakeDockerAPI
) -> None:
    op = _operator(operators)

    op.execute({})

    sent = fake_api.container["environment"]
    assert sent["STREAMHOUSE_S3_SECRET_KEY"] == SECRET
    assert sent["HOME"] == HOME
    assert sent["STREAMHOUSE_SERVICE"] == "airflow-task"
    assert op._private_environment == {
        "STREAMHOUSE_S3_ENDPOINT": "http://objectstore:8333",
        "STREAMHOUSE_S3_SECRET_KEY": SECRET,
    }
    assert set(sent) - {"HOME", "STREAMHOUSE_SERVICE"} <= set(FORWARDED_ENV)
    assert "STREAMHOUSE_STREAMING_CONTROL_TOKEN" not in sent
    assert "AIRFLOW__CORE__FERNET_KEY" not in sent
    # The rendered field (stored in the metadata database and shown in the UI) has no secret.
    assert SECRET not in str(op.environment)
    assert set(op.environment) == {"HOME", "STREAMHOUSE_SERVICE"}


@pytest.mark.usefixtures("docker_env")
def test_the_database_password_travels_privately_and_never_in_the_rendered_environment(
    operators: ModuleType, fake_api: FakeDockerAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Built at run time: no secret is written in the tests.
    password = secrets.token_hex(16)
    monkeypatch.setenv("STREAMHOUSE_DB_HOST", "postgres")
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", password)
    op = _operator(operators)

    op.execute({})

    assert op._private_environment["STREAMHOUSE_DB_PASSWORD"] == password
    assert op._private_environment["STREAMHOUSE_DB_HOST"] == "postgres"
    assert fake_api.container["environment"]["STREAMHOUSE_DB_PASSWORD"] == password
    assert password not in str(op.environment)
    assert set(op.environment) == {"HOME", "STREAMHOUSE_SERVICE"}
    with pytest.raises(ValueError, match="STREAMHOUSE_DB_PASSWORD"):
        _operator(operators, environment={"STREAMHOUSE_DB_PASSWORD": password})


@pytest.mark.usefixtures("docker_env")
def test_an_opted_in_task_returns_the_last_log_line(
    operators: ModuleType, fake_api: FakeDockerAPI
) -> None:
    assert _operator(operators, do_xcom_push=True).execute({}) == "streamhouse 0.1.0"


@pytest.mark.usefixtures("docker_env")
def test_the_docker_client_talks_to_the_proxy_with_the_task_timeout(
    operators: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    import airflow.providers.docker.operators.docker as docker_module

    api = FakeDockerAPI()
    hooks: list[dict[str, Any]] = []

    class FakeHook:
        def __init__(self, **kwargs: Any) -> None:
            hooks.append(kwargs)
            self.api_client = api

        @staticmethod
        def construct_tls_config(**_: Any) -> bool:
            return False

    monkeypatch.setattr(docker_module, "DockerHook", FakeHook)

    _operator(operators).execute({})

    assert len(hooks) == 1
    assert hooks[0]["base_url"] == DOCKER_URL
    assert hooks[0]["timeout"] == DOCKER_CLIENT_TIMEOUT_S
    assert hooks[0]["docker_conn_id"] is None
    assert api.container["image"] == APP_IMAGE


@pytest.mark.usefixtures("docker_env")
def test_execute_never_pulls_a_missing_image(
    operators: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeDockerAPI(images=[])
    monkeypatch.setattr(operators.StreamhouseDockerOperator, "cli", property(lambda self: api))

    with pytest.raises(operators.AirflowException, match=APP_IMAGE):
        _operator(operators).execute({})

    assert api.pulled == []
    assert api.container == {}


@pytest.mark.usefixtures("docker_env")
def test_execute_resolves_a_digest_image_via_inspect_when_list_filter_is_empty(
    operators: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    digest_ref = f"ghcr.io/jaisato/streamhouse-app@sha256:{'a' * 64}"
    monkeypatch.setenv("STREAMHOUSE_APP_IMAGE", digest_ref)
    api = FakeDockerAPI(images=[], inspected={"Id": f"sha256:{'a' * 64}"})
    monkeypatch.setattr(operators.StreamhouseDockerOperator, "cli", property(lambda self: api))

    _operator(operators).execute({})

    assert api.inspected_names == [digest_ref]
    assert api.pulled == []
    assert api.container["image"] == digest_ref


@pytest.mark.usefixtures("docker_env")
def test_execute_rejects_a_missing_digest_image_without_pulling(
    operators: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    digest_ref = f"ghcr.io/jaisato/streamhouse-app@sha256:{'b' * 64}"
    monkeypatch.setenv("STREAMHOUSE_APP_IMAGE", digest_ref)
    api = FakeDockerAPI(images=[], inspected=None)
    monkeypatch.setattr(operators.StreamhouseDockerOperator, "cli", property(lambda self: api))

    with pytest.raises(operators.AirflowException, match=re.escape(digest_ref)):
        _operator(operators).execute({})

    assert api.inspected_names == [digest_ref]
    assert api.pulled == []
    assert api.container == {}


@pytest.mark.parametrize(
    "missing", ["STREAMHOUSE_APP_IMAGE", "STREAMHOUSE_DOCKER_URL", "STREAMHOUSE_DOCKER_NETWORK"]
)
@pytest.mark.usefixtures("docker_env")
def test_execute_names_the_missing_variable(
    operators: ModuleType,
    fake_api: FakeDockerAPI,
    monkeypatch: pytest.MonkeyPatch,
    missing: str,
) -> None:
    monkeypatch.delenv(missing)

    with pytest.raises(operators.AirflowException, match=missing):
        _operator(operators).execute({})

    assert fake_api.container == {}


@pytest.mark.usefixtures("docker_env")
def test_a_failed_container_fails_the_task_and_is_removed(
    operators: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = FakeDockerAPI(status_code=2)
    monkeypatch.setattr(operators.StreamhouseDockerOperator, "cli", property(lambda self: api))

    with pytest.raises(operators.AirflowException):
        _operator(operators).execute({})

    assert api.removed == [("c0ffee", True)]


@pytest.mark.usefixtures("docker_env")
def test_the_task_container_drops_every_capability_and_never_swaps(
    operators: ModuleType, fake_api: FakeDockerAPI
) -> None:
    import inspect

    import docker.types

    _operator(operators).execute({})

    assert fake_api.host_config["mem_limit"] == TASK_MEMORY_LIMIT
    assert fake_api.host_config["memswap_limit"] == TASK_MEMORY_LIMIT
    assert fake_api.host_config["cap_drop"] == ["ALL"]
    assert fake_api.host_config["security_opt"] == ["no-new-privileges:true"]
    assert fake_api.host_config["pids_limit"] == 512
    # Every hardened option is a real HostConfig parameter in docker-py.
    accepted = set(inspect.signature(docker.types.HostConfig.__init__).parameters)
    assert set(operators.HARDENED_HOST_CONFIG) <= accepted


@pytest.mark.usefixtures("docker_env")
def test_the_wrapper_refuses_a_provider_that_already_sets_them(
    operators: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    import airflow.providers.docker.operators.docker as docker_module

    api = FakeDockerAPI()
    monkeypatch.setattr(operators.StreamhouseDockerOperator, "cli", property(lambda self: api))

    def fake_run(self: Any) -> None:
        self.cli.create_host_config(mem_limit=self.mem_limit, cap_drop=["NET_RAW"])

    monkeypatch.setattr(docker_module.DockerOperator, "_run_image", fake_run)

    with pytest.raises(operators.AirflowException, match="cap_drop"):
        _operator(operators).execute({})


# --- Assets ------------------------------------------------------------------------------------


def test_the_assets_name_the_lakehouse_layers(assets: ModuleType) -> None:
    from airflow.sdk import Asset

    assert Asset(name="silver", uri="s3://lakehouse/silver") == assets.SILVER
    assert Asset(name="gold", uri="s3://lakehouse/gold") == assets.GOLD
