"""What each control-plane task of the DAGs does when it runs, against a fake ``ControlClient``.

The callables are taken from the parsed DAGs (``python_callable``, the function under ``@task``)
and called as the task runner would: with no argument and the client built from the environment
at run time by :meth:`ControlClient.from_env`.
"""

from __future__ import annotations

from typing import Any

import pytest

from streamhouse.orchestration.alerts import AlertsRaised
from streamhouse.orchestration.control_client import (
    CONTROL_TOKEN_ENV,
    ControlClient,
    ControlPlaneBusy,
    ControlPlaneError,
    ControlResponse,
)
from streamhouse.orchestration.schedules import OPERATION_HTTP_TIMEOUTS

HEALTHY = {"status": "ok", "queries": {"silver": {"healthy": True}}}
UNHEALTHY = {"status": "unhealthy", "queries": {"silver": {"healthy": False}}}


class FakeClient:
    """Records each call; ``health_status`` sets the answer of ``/health``, ``error`` any raise."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.health_status = 200
        self.health_body: dict[str, Any] | None = None
        self.error: Exception | None = None
        self.built = 0

    def _answer(self, name: str, **kwargs: Any) -> ControlResponse:
        self.calls.append((name, kwargs))
        if self.error is not None:
            raise self.error
        return ControlResponse(200, {"operation": name})

    def optimize(self, **kwargs: Any) -> ControlResponse:
        return self._answer("optimize", **kwargs)

    def compact(self, **kwargs: Any) -> ControlResponse:
        return self._answer("compact", **kwargs)

    def vacuum(self, **kwargs: Any) -> ControlResponse:
        return self._answer("vacuum", **kwargs)

    def retention(self, **kwargs: Any) -> ControlResponse:
        return self._answer("retention", **kwargs)

    def backfill(self, **kwargs: Any) -> ControlResponse:
        return self._answer("backfill", **kwargs)

    def health(self, **kwargs: Any) -> ControlResponse:
        self.calls.append(("health", kwargs))
        if self.error is not None:
            raise self.error
        if self.health_body is not None:
            return ControlResponse(self.health_status, self.health_body)
        body = HEALTHY if self.health_status == 200 else UNHEALTHY
        return ControlResponse(self.health_status, body)


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> FakeClient:
    """A fake client that ``ControlClient.from_env`` returns; ``built`` counts the calls."""
    fake = FakeClient()

    def from_env(cls: type[ControlClient], *args: Any, **kwargs: Any) -> FakeClient:
        fake.built += 1
        return fake

    monkeypatch.setattr(ControlClient, "from_env", classmethod(from_env))
    return fake


def _callable(dagbag: Any, dag_id: str, task_id: str) -> Any:
    return dagbag.dags[dag_id].get_task(task_id).python_callable


OPERATIONS = [
    ("streaming_backfill", "backfill_late_events", "backfill", {"hours": 2}),
    ("lakehouse_compaction_hourly", "compact_recent_partitions", "compact", {}),
    ("lakehouse_maintenance_daily", "apply_retention", "retention", {}),
    ("lakehouse_maintenance_daily", "optimize_tables", "optimize", {}),
    ("lakehouse_vacuum_weekly", "vacuum_tables", "vacuum", {"retain_hours": 168}),
]
SENSORS = [
    ("streaming_backfill", "wait_for_driver"),
    ("lakehouse_compaction_hourly", "wait_for_driver"),
    ("lakehouse_maintenance_daily", "wait_for_driver"),
    ("lakehouse_vacuum_weekly", "wait_for_driver"),
]


@pytest.mark.parametrize(("dag_id", "task_id", "op", "params"), OPERATIONS)
def test_each_operation_task_calls_its_operation_with_its_http_timeout(
    dagbag: Any, client: FakeClient, dag_id: str, task_id: str, op: str, params: dict[str, int]
) -> None:
    result = _callable(dagbag, dag_id, task_id)()

    assert result == {"operation": op}
    assert client.calls == [(op, {**params, "timeout_s": OPERATION_HTTP_TIMEOUTS[op]})]
    assert client.built == 1


@pytest.mark.parametrize(("dag_id", "task_id", "op", "params"), OPERATIONS)
def test_a_busy_control_plane_fails_the_attempt(
    dagbag: Any, client: FakeClient, dag_id: str, task_id: str, op: str, params: dict[str, int]
) -> None:
    client.error = ControlPlaneBusy("busy", body={"error": "busy", "running": "optimize"})

    with pytest.raises(ControlPlaneBusy):
        _callable(dagbag, dag_id, task_id)()


@pytest.mark.parametrize(("dag_id", "task_id", "op", "params"), OPERATIONS)
def test_the_client_is_built_from_the_environment_when_the_task_runs(
    dagbag: Any, dag_id: str, task_id: str, op: str, params: dict[str, int]
) -> None:
    # The DAGs parsed without the token; only running a task needs it.
    with pytest.raises(ValueError, match=CONTROL_TOKEN_ENV):
        _callable(dagbag, dag_id, task_id)()


@pytest.mark.parametrize(("dag_id", "task_id"), SENSORS)
def test_the_sensor_waits_while_the_driver_answers_503(
    dagbag: Any, client: FakeClient, dag_id: str, task_id: str
) -> None:
    client.health_status = 503

    assert _callable(dagbag, dag_id, task_id)() is False


@pytest.mark.parametrize(("dag_id", "task_id"), SENSORS)
def test_the_sensor_waits_while_the_driver_does_not_answer(
    dagbag: Any, client: FakeClient, dag_id: str, task_id: str
) -> None:
    client.error = ControlPlaneError("refused", status=None)

    assert _callable(dagbag, dag_id, task_id)() is False


@pytest.mark.parametrize(("dag_id", "task_id"), SENSORS)
def test_the_sensor_passes_once_the_driver_is_healthy(
    dagbag: Any, client: FakeClient, dag_id: str, task_id: str
) -> None:
    assert _callable(dagbag, dag_id, task_id)() is True
    assert [name for name, _ in client.calls] == ["health"]


@pytest.mark.parametrize(("dag_id", "task_id"), SENSORS)
def test_the_sensor_fails_on_a_wrong_token(
    dagbag: Any, client: FakeClient, dag_id: str, task_id: str
) -> None:
    client.error = ControlPlaneError("unauthorized", status=401, body={"error": "unauthorized"})

    with pytest.raises(ControlPlaneError) as raised:
        _callable(dagbag, dag_id, task_id)()
    assert raised.value.status == 401


def test_check_health_returns_the_health_body(dagbag: Any, client: FakeClient) -> None:
    assert _callable(dagbag, "streaming_health", "check_health")() == HEALTHY


def test_the_health_check_fails_naming_the_unhealthy_queries(
    dagbag: Any, client: FakeClient
) -> None:
    client.health_status = 503

    with pytest.raises(AlertsRaised, match="silver"):
        _callable(dagbag, "streaming_health", "check_health")()


def test_check_health_fails_on_lag_alone(dagbag: Any, client: FakeClient) -> None:
    client.health_status = 200
    client.health_body = {
        "status": "ok",
        "queries": {
            "bronze": {
                "healthy": True,
                "offsets_behind_by_topic": {"ev.telemetry.meter_values": 150_000},
            },
            "silver": {"healthy": True},
        },
    }

    with pytest.raises(AlertsRaised, match="kafka_lag_high"):
        _callable(dagbag, "streaming_health", "check_health")()


def test_notify_without_a_webhook_makes_no_request(dagbag: Any, client: FakeClient) -> None:
    client.health_status = 503

    emitted = _callable(dagbag, "streaming_health", "notify_if_unhealthy")()

    assert [item["rule"] for item in emitted] == ["query_unhealthy"]
    assert [name for name, _ in client.calls] == ["health"]


def test_notify_sends_nothing_when_the_condition_is_gone(
    dagbag: Any, client: FakeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_ALERTS_WEBHOOK_URL", "https://hooks.example.test/alerts")
    monkeypatch.setenv("STREAMHOUSE_ALERTS_WEBHOOK_SECRET", "s" * 40)

    emitted = _callable(dagbag, "streaming_health", "notify_if_unhealthy")()

    assert emitted == []
