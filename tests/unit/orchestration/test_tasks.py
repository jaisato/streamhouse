"""``tasks``: what each Airflow task does with the control plane, without Airflow."""

from __future__ import annotations

import logging

import pytest

from streamhouse.orchestration import schedules, tasks
from streamhouse.orchestration.control_client import (
    ControlClient,
    ControlPlaneBusy,
    ControlPlaneError,
)
from tests.unit.orchestration.stub_server import TOKEN, Stub


def client_for(stub: Stub) -> ControlClient:
    return ControlClient(stub.url, TOKEN)


@pytest.mark.parametrize(
    ("op", "params", "path"),
    [
        ("optimize", {}, "/maintenance/optimize"),
        ("compact", {}, "/maintenance/compact"),
        ("vacuum", {"retain_hours": 168}, "/maintenance/vacuum?retain_hours=168"),
        ("retention", {}, "/maintenance/retention"),
        ("backfill", {"hours": 2}, "/backfill?hours=2"),
    ],
)
def test_run_operation_posts_to_its_endpoint_and_returns_the_body(
    stub: Stub, op: tasks.Operation, params: dict[str, int], path: str
) -> None:
    assert tasks.run_operation(client_for(stub), op, **params) == stub.body
    assert stub.requests == [{"method": "POST", "path": path, "authorization": f"Bearer {TOKEN}"}]


class Recorder:
    """A client whose every method records its name and keyword arguments and answers 200."""

    def __init__(self) -> None:
        self.seen: dict[str, object] = {}

    def __getattr__(self, name: str) -> object:
        def call(**kwargs: object) -> object:
            self.seen["method"], self.seen["kwargs"] = name, kwargs
            return type("R", (), {"status": 200, "body": {"ok": True}})()

        return call


@pytest.mark.parametrize("op", ["optimize", "compact", "vacuum", "retention", "backfill"])
def test_run_operation_passes_the_http_timeout_of_the_operation(op: tasks.Operation) -> None:
    client = Recorder()

    assert tasks.run_operation(client, op) == {"ok": True}  # type: ignore[arg-type]
    assert client.seen == {
        "method": op,
        "kwargs": {"timeout_s": schedules.OPERATION_HTTP_TIMEOUTS[op]},
    }


def test_run_operation_waits_twenty_five_minutes_for_a_compaction() -> None:
    client = Recorder()

    tasks.run_operation(client, "compact")  # type: ignore[arg-type]

    assert client.seen == {"method": "compact", "kwargs": {"timeout_s": 1500.0}}


def test_run_operation_lets_busy_through(stub: Stub) -> None:
    stub.status, stub.body = 409, {"error": "busy", "running": "optimize"}

    with pytest.raises(ControlPlaneBusy):
        tasks.run_operation(client_for(stub), "backfill", hours=2)


def test_run_operation_lets_other_errors_through(stub: Stub) -> None:
    stub.status, stub.body = 500, {"error": "boom"}

    with pytest.raises(ControlPlaneError):
        tasks.run_operation(client_for(stub), "optimize")


def test_run_operation_refuses_an_unknown_operation(stub: Stub) -> None:
    with pytest.raises(ValueError, match="reindex"):
        tasks.run_operation(client_for(stub), "reindex")  # type: ignore[arg-type]
    assert stub.requests == []


def test_run_operation_refuses_a_parameter_the_operation_does_not_take(stub: Stub) -> None:
    with pytest.raises(TypeError):
        tasks.run_operation(client_for(stub), "optimize", hours=2)
    assert stub.requests == []


def test_driver_ready_is_true_on_200(stub: Stub) -> None:
    stub.body = {"status": "ok", "queries": {}, "maintenance": {}}

    assert tasks.driver_ready(client_for(stub)) is True


def test_driver_ready_is_false_on_503(stub: Stub) -> None:
    stub.status, stub.body = 503, {"status": "unhealthy", "queries": {}, "maintenance": {}}

    assert tasks.driver_ready(client_for(stub)) is False


@pytest.mark.parametrize(
    "reply",
    [b"garbage\r\n\r\n", b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{}"],
    ids=["bad status line", "incomplete read"],
)
def test_driver_ready_is_false_when_the_driver_breaks_off_its_answer(
    stub: Stub, reply: bytes
) -> None:
    """A driver restarting mid-response is «not yet», like one that does not answer."""
    stub.raw_reply = reply

    assert tasks.driver_ready(client_for(stub)) is False


def test_driver_ready_is_false_with_a_warning_when_the_driver_is_unreachable(
    closed_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger="streamhouse.orchestration.tasks"):
        assert tasks.driver_ready(ControlClient(closed_url, TOKEN)) is False

    assert closed_url in caplog.text
    assert TOKEN not in caplog.text


def test_driver_ready_raises_on_a_bad_token(stub: Stub) -> None:
    # A wrong token never heals by waiting: the sensor fails instead of polling for 15 minutes.
    stub.status, stub.body = 401, {"error": "unauthorized"}

    with pytest.raises(ControlPlaneError) as caught:
        tasks.driver_ready(client_for(stub))

    assert caught.value.status == 401


def test_require_healthy_returns_the_health_body(stub: Stub) -> None:
    stub.body = {"status": "ok", "queries": {"bronze": {"healthy": True}}, "maintenance": {}}

    assert tasks.require_healthy(client_for(stub)) == stub.body


def test_require_healthy_names_the_unhealthy_queries_and_their_status(stub: Stub) -> None:
    stub.status, stub.body = (
        503,
        {
            "status": "unhealthy",
            "queries": {
                "bronze": {"healthy": True, "status": None},
                "silver": {
                    "healthy": False,
                    "status": {
                        "is_trigger_active": False,
                        "is_data_available": False,
                        "message": "Waiting for data to arrive",
                    },
                },
                "aggregates": {"healthy": False, "status": None},
            },
            "maintenance": {},
        },
    )

    with pytest.raises(ControlPlaneError) as caught:
        tasks.require_healthy(client_for(stub))

    message = str(caught.value)
    assert caught.value.status == 503
    assert caught.value.body == stub.body
    assert "silver" in message
    assert "Waiting for data to arrive" in message
    assert "aggregates" in message
    assert "bronze" not in message


@pytest.mark.parametrize(
    "body",
    [
        {"status": "unhealthy", "queries": {}, "maintenance": {}},
        {"status": "unhealthy"},
        {"status": "unhealthy", "queries": ["not", "a", "mapping"]},
        {"status": "unhealthy", "queries": {"silver": "odd"}},
    ],
)
def test_require_healthy_raises_on_any_503(stub: Stub, body: dict[str, object]) -> None:
    stub.status, stub.body = 503, body

    with pytest.raises(ControlPlaneError, match="unhealthy"):
        tasks.require_healthy(client_for(stub))


def test_require_healthy_lets_a_network_error_through(closed_url: str) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        tasks.require_healthy(ControlClient(closed_url, TOKEN))

    assert caught.value.status is None
