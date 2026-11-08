"""``StreamhouseDockerOperator``: how a DAG starts a container, with every risky knob fixed.

The Docker API is faked: ``execute`` runs the real ``DockerOperator`` code against an object that
records what it would have sent to the daemon.
"""

from __future__ import annotations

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

    def __init__(self, *, images: list[dict[str, str]] | None = None, status_code: int = 0) -> None:
        self._images = [{"Id": "sha256:app"}] if images is None else images
        self._status_code = status_code
        self.container: dict[str, Any] = {}
        self.host_config: dict[str, Any] = {}
        self.pulled: list[str] = []
        self.removed: list[tuple[str, bool]] = []

    def images(self, name: str) -> list[dict[str, str]]:
        return self._images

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


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        ("image", "alpine:latest"),
        ("docker_url", "unix://var/run/docker.sock"),
        ("network_mode", "host"),
        ("user", "root"),
        ("mem_limit", "64g"),
        ("mounts", [{"source": "/", "target": "/host", "type": "bind"}]),
        ("privileged", True),
        ("cap_add", ["SYS_ADMIN"]),
        ("private_environment", {"AWS_SECRET_ACCESS_KEY": "x"}),
    ],
)
def test_the_fixed_arguments_cannot_be_overridden(
    operators: ModuleType, argument: str, value: object
) -> None:
    with pytest.raises(TypeError, match=argument):
        _operator(operators, **{argument: value})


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


def test_the_environment_sets_home_and_keeps_the_callers_keys(operators: ModuleType) -> None:
    assert _operator(operators).environment == {"HOME": HOME}
    assert _operator(operators, environment={"STREAMHOUSE_LOG_FORMAT": "json"}).environment == {
        "HOME": HOME,
        "STREAMHOUSE_LOG_FORMAT": "json",
    }
    assert _operator(operators, environment={"HOME": "/work"}).environment == {"HOME": "/work"}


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


# --- execute -----------------------------------------------------------------------------------


@pytest.mark.usefixtures("docker_env")
def test_execute_runs_the_app_image_on_the_stack_network(
    operators: ModuleType, fake_api: FakeDockerAPI
) -> None:
    op = _operator(operators)

    result = op.execute({})

    assert result == "streamhouse 0.1.0"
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
    assert op._private_environment == {
        "STREAMHOUSE_S3_ENDPOINT": "http://objectstore:8333",
        "STREAMHOUSE_S3_SECRET_KEY": SECRET,
    }
    assert set(sent) - {"HOME"} <= set(FORWARDED_ENV)
    assert "STREAMHOUSE_STREAMING_CONTROL_TOKEN" not in sent
    assert "AIRFLOW__CORE__FERNET_KEY" not in sent
    # The rendered field (stored in the metadata database and shown in the UI) has no secret.
    assert SECRET not in str(op.environment)
    assert set(op.environment) == {"HOME"}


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


# --- Assets ------------------------------------------------------------------------------------


def test_the_assets_name_the_lakehouse_layers(assets: ModuleType) -> None:
    from airflow.sdk import Asset

    assert Asset(name="silver", uri="s3://lakehouse/silver") == assets.SILVER
    assert Asset(name="gold", uri="s3://lakehouse/gold") == assets.GOLD
