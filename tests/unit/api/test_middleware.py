"""Each request: an X-Request-ID it keeps or is given, in its logs, and one log line, no secrets."""

import json
import logging
import secrets
from collections.abc import Callable, Iterator
from typing import Any
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from streamhouse.api.app import create_app
from streamhouse.api.context import ApiContext
from streamhouse.logging import configure_logging, get_logger
from tests.unit.api.support import bearer, holder_key, operator_key


@pytest.fixture
def output(capsys: pytest.CaptureFixture[str]) -> Iterator[Callable[[], str]]:
    """Every log line written from now on, as JSON lines on stdout as the service writes them.

    The test client logs its own request lines, query string and all, at INFO: that is the log
    of the client, which never runs in the API's process, so it is kept out.
    """
    configure_logging(level="INFO", json_output=True)
    client_log = logging.getLogger("httpx2")
    level = client_log.level
    client_log.setLevel(logging.WARNING)
    try:
        yield lambda: capsys.readouterr().out
    finally:
        client_log.setLevel(level)


def request_lines(out: str) -> list[dict[str, Any]]:
    lines = [json.loads(line) for line in out.splitlines() if line.strip()]
    return [line for line in lines if line["event"] == "api_request"]


# --- X-Request-ID -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "request_id",
    ["abcdefgh", "A1b2-C3d4-e5F6", "x" * 64, "0190c8e2-7a4b-7cde-8f00-123456789abc"],
)
def test_a_request_id_of_the_client_comes_back(client: TestClient, request_id: str) -> None:
    response = client.get("/health", headers={"X-Request-ID": request_id})

    assert response.headers["x-request-id"] == request_id


@pytest.mark.parametrize(
    "request_id",
    ["abc;def-1234", "short", "x" * 65, "with space 1", "under_score_1", "new\tline-123"],
)
def test_a_request_id_that_does_not_fit_is_replaced_by_a_uuid7(
    client: TestClient, request_id: str
) -> None:
    response = client.get("/health", headers={"X-Request-ID": request_id})

    given = response.headers["x-request-id"]
    assert given != request_id
    assert UUID(given).version == 7


def test_a_request_without_one_gets_a_new_uuid7_each_time(client: TestClient) -> None:
    first, second = (client.get("/health").headers["x-request-id"] for _ in range(2))

    assert UUID(first).version == UUID(second).version == 7
    assert first != second


def test_an_error_carries_the_request_id_too(client: TestClient) -> None:
    response = client.get("/me", headers={"X-Request-ID": "trace-0001"})

    assert response.status_code == 401
    assert response.headers["x-request-id"] == "trace-0001"


def test_the_logs_of_a_route_carry_its_request_id(
    ctx: ApiContext, output: Callable[[], str]
) -> None:
    app = create_app(ctx)

    @app.get("/work")
    def work() -> dict[str, str]:
        get_logger("streamhouse.test").info("working")
        return {}

    with TestClient(app) as client:
        response = client.get("/work", headers={"X-Request-ID": "trace-0002"})

    lines = [json.loads(line) for line in output().splitlines()]
    [working] = [line for line in lines if line["event"] == "working"]
    assert working["request_id"] == response.headers["x-request-id"] == "trace-0002"


# --- the request log --------------------------------------------------------------------------


def test_each_request_logs_one_line_with_its_route_status_duration_and_key(
    client: TestClient, ctx: ApiContext, output: Callable[[], str]
) -> None:
    key = operator_key(ctx)

    response = client.get("/admin/audit", params={"limit": 5}, headers=bearer(key))

    [line] = request_lines(output())
    assert {name: line[name] for name in ("method", "path", "status", "request_id", "key_id")} == {
        "method": "GET",
        "path": "/admin/audit",
        "status": 200,
        "request_id": response.headers["x-request-id"],
        "key_id": key.key_id,
    }
    assert isinstance(line["duration_ms"], float)
    assert line["duration_ms"] >= 0
    assert (line["level"], line["logger"]) == ("info", "streamhouse.api.middleware")


def test_a_request_without_a_key_logs_no_key_id(
    client: TestClient, output: Callable[[], str]
) -> None:
    client.get("/me")

    [line] = request_lines(output())
    assert (line["status"], line["key_id"]) == (401, None)


def test_the_log_names_the_template_of_the_route_not_the_path(
    ctx: ApiContext, output: Callable[[], str]
) -> None:
    app = create_app(ctx)

    @app.get("/things/{thing_id}")
    def thing(thing_id: str) -> dict[str, str]:
        return {}

    with TestClient(app) as client:
        client.get("/things/thing-7f3a")

    out = output()
    assert [line["path"] for line in request_lines(out)] == ["/things/{thing_id}"]
    assert "thing-7f3a" not in out


def test_any_route_is_logged_by_its_template_and_an_unknown_path_not_at_all(
    client: TestClient, output: Callable[[], str]
) -> None:
    """A path no route matches is the client's text: it may hold anything, even a key."""
    leaked = f"/shk_{secrets.token_hex(8)}_{secrets.token_urlsafe(32)}"

    client.get("/docs")
    client.get("/openapi.json")
    client.delete("/health")
    client.get(leaked)

    out = output()
    assert [(line["path"], line["status"]) for line in request_lines(out)] == [
        ("/docs", 200),
        ("/openapi.json", 200),
        ("/health", 405),
        (None, 404),
    ]
    assert leaked not in out


def test_neither_the_key_nor_the_query_string_reach_the_logs(
    client: TestClient, ctx: ApiContext, output: Callable[[], str]
) -> None:
    key = holder_key(ctx)
    other = holder_key(ctx)
    ctx.keys.revoke(other.key_id)
    cursor = secrets.token_urlsafe(24)

    allowed = client.get("/me", params={"cursor": cursor}, headers=bearer(key))
    refused = client.get("/me", params={"cursor": cursor}, headers=bearer(other))

    out = output()
    assert (allowed.status_code, refused.status_code) == (200, 401)
    for secret in (str(key), key.secret, str(other), other.secret, cursor, "cursor"):
        assert secret not in out
    assert [line["key_id"] for line in request_lines(out)] == [key.key_id, None]


def test_the_middleware_runs_without_a_metrics_recorder(output: Callable[[], str]) -> None:
    from fastapi import FastAPI

    from streamhouse.api.middleware import RequestContextMiddleware

    bare = FastAPI()
    bare.add_middleware(RequestContextMiddleware)

    @bare.get("/ping")
    def ping() -> dict[str, bool]:
        return {"ok": True}

    with TestClient(bare) as bare_client:
        response = bare_client.get("/ping", headers={"X-Request-ID": "bare-req-0001"})

    assert response.status_code == 200
    [line] = request_lines(output())
    assert (line["path"], line["status"], line["request_id"]) == ("/ping", 200, "bare-req-0001")
