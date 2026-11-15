"""``streamhouse streaming control``: one HTTP call to the driver's control plane.

A stub server on an ephemeral port records what the command sends and answers what each test
sets; the token comes from the settings and must never reach the output.
"""

from __future__ import annotations

import json
import secrets
import subprocess
import sys
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
import typer
from typer.main import get_command
from typer.testing import CliRunner

from streamhouse.cli import app

runner = CliRunner()
TOKEN = secrets.token_hex(16)  # runtime-generated: no credential-shaped literal in the repository


@dataclass
class Stub:
    """What the stub received, and what it answers next."""

    url: str
    requests: list[dict[str, Any]] = field(default_factory=list)
    status: int = 200
    body: Any = field(default_factory=lambda: {"op": "optimize", "result": {}, "duration_ms": 5})
    headers: dict[str, str] = field(default_factory=dict)


@pytest.fixture
def stub() -> Iterator[Stub]:
    state = Stub(url="")

    class Handler(BaseHTTPRequestHandler):
        def _answer(self) -> None:
            state.requests.append(
                {
                    "method": self.command,
                    "path": self.path,
                    "authorization": self.headers.get("Authorization"),
                }
            )
            if isinstance(state.body, bytes):
                payload = state.body
                content_type = "application/json"
            elif isinstance(state.body, str):
                payload = state.body.encode("utf-8")
                content_type = "text/plain; version=0.0.4; charset=utf-8"
            else:
                payload = json.dumps(state.body).encode()
                content_type = "application/json"
            self.send_response(state.status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            for key, value in state.headers.items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(payload)

        do_GET = _answer
        do_POST = _answer

        def log_message(self, format: str, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    state.url = f"http://127.0.0.1:{server.server_address[1]}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield state
    server.shutdown()
    server.server_close()


@pytest.fixture
def token_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", TOKEN)


def control(*args: str) -> Any:
    return runner.invoke(app, ["streaming", "control", *args])


@pytest.mark.parametrize(
    ("args", "method", "path"),
    [
        (["optimize"], "POST", "/maintenance/optimize"),
        (["compact"], "POST", "/maintenance/compact"),
        (["vacuum"], "POST", "/maintenance/vacuum?retain_hours=168"),
        (["vacuum", "--retain-hours", "240"], "POST", "/maintenance/vacuum?retain_hours=240"),
        (["retention"], "POST", "/maintenance/retention"),
        (["backfill"], "POST", "/backfill?hours=24"),
        (["backfill", "--hours", "3"], "POST", "/backfill?hours=3"),
        (["health"], "GET", "/health"),
        (["queries"], "GET", "/queries"),
    ],
)
def test_each_action_calls_its_endpoint_with_the_token_and_prints_the_json(
    token_env: None, stub: Stub, args: list[str], method: str, path: str
) -> None:
    result = control(*args, "--url", stub.url)

    assert result.exit_code == 0, result.output
    assert stub.requests == [{"method": method, "path": path, "authorization": f"Bearer {TOKEN}"}]
    assert json.loads(result.stdout) == stub.body
    assert TOKEN not in result.output


def test_the_default_url_is_the_local_port_of_the_settings(
    token_env: None, stub: Stub, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_PORT", stub.url.rsplit(":", 1)[1])

    result = control("health")

    assert result.exit_code == 0, result.output
    assert stub.requests[0]["path"] == "/health"


def test_a_disabled_control_plane_needs_an_explicit_url(
    token_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_PORT", "0")

    result = control("health")

    assert result.exit_code == 1
    assert "--url" in result.output


def test_a_busy_answer_exits_one_with_the_error_and_the_running_operation(
    token_env: None, stub: Stub
) -> None:
    stub.status, stub.body = 409, {"error": "busy", "running": "optimize"}

    result = control("backfill", "--url", stub.url)

    assert result.exit_code == 1
    assert "busy" in result.stderr
    assert "optimize" in result.stderr
    assert TOKEN not in result.output


def test_an_unauthorized_answer_exits_one_without_the_token(token_env: None, stub: Stub) -> None:
    stub.status, stub.body = 401, {"error": "unauthorized"}

    result = control("optimize", "--url", stub.url)

    assert result.exit_code == 1
    assert "unauthorized" in result.stderr
    assert TOKEN not in result.output


def test_an_unhealthy_driver_prints_its_health_and_exits_one(token_env: None, stub: Stub) -> None:
    stub.status, stub.body = 503, {"status": "unhealthy", "queries": {}, "maintenance": {}}

    result = control("health", "--url", stub.url)

    assert result.exit_code == 1
    assert json.loads(result.stdout) == stub.body


def test_an_error_body_that_is_not_json_still_exits_one(token_env: None, stub: Stub) -> None:
    stub.status, stub.body = 500, b"<html>"

    result = control("optimize", "--url", stub.url)

    assert result.exit_code == 1
    assert "500" in result.stderr


def test_an_unreachable_driver_exits_one_naming_the_url_but_not_the_token(
    token_env: None, stub: Stub
) -> None:
    url = stub.url
    # A port nobody listens on: the stub's, once closed.
    result = control("health", "--url", url.rsplit(":", 1)[0] + ":1")

    assert result.exit_code == 1
    assert "127.0.0.1:1" in result.stderr
    assert TOKEN not in result.output


@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://127.0.0.1/", "127.0.0.1:8090"])
def test_only_http_urls_are_accepted(token_env: None, url: str) -> None:
    result = control("health", "--url", url)

    assert result.exit_code == 1
    assert "http" in result.stderr


def test_a_missing_token_names_the_variable_and_calls_nothing(
    monkeypatch: pytest.MonkeyPatch, stub: Stub
) -> None:
    monkeypatch.delenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", raising=False)

    result = control("health", "--url", stub.url)

    assert result.exit_code == 1
    assert "STREAMHOUSE_STREAMING_CONTROL_TOKEN" in result.output
    assert stub.requests == []


@pytest.mark.parametrize("variable", ["CONTROL_TOKEN", "CONTROL_READ_TOKEN"])
@pytest.mark.parametrize("command", [["control", "health"], ["run"]])
def test_a_malformed_token_is_a_settings_error_not_one_of_the_client_or_the_driver(
    monkeypatch: pytest.MonkeyPatch, stub: Stub, command: list[str], variable: str
) -> None:
    bad = f" {TOKEN}\n"
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", TOKEN)
    monkeypatch.setenv(f"STREAMHOUSE_STREAMING_{variable}", bad)
    args = [*command, "--url", stub.url] if command[0] == "control" else command

    result = runner.invoke(app, ["streaming", *args])

    assert result.exit_code == 1
    assert f"Valor no válido en STREAMHOUSE_STREAMING_{variable}" in result.output
    assert "--url:" not in result.output
    assert TOKEN not in result.output
    assert stub.requests == []


@pytest.mark.parametrize("args", [["backfill", "--hours", "0"], ["vacuum", "--retain-hours", "1"]])
def test_out_of_range_options_are_usage_errors(token_env: None, args: list[str]) -> None:
    assert control(*args).exit_code == 2


def test_every_option_and_the_action_have_help() -> None:
    command = get_command(app)
    assert isinstance(command, typer.core.TyperGroup)
    streaming = command.commands["streaming"]
    assert isinstance(streaming, typer.core.TyperGroup)
    params = {param.name: param for param in streaming.commands["control"].params}

    assert set(params) == {"action", "hours", "retain_hours", "url"}
    for name in ("hours", "retain_hours", "url"):
        assert getattr(params[name], "help", None), name
    assert set(getattr(params["action"].type, "choices", ())) == {
        "optimize",
        "compact",
        "vacuum",
        "retention",
        "backfill",
        "health",
        "queries",
        "metrics",
    }
    assert getattr(params["action"], "help", None) == (
        "optimize, compact, vacuum, retention or backfill run maintenance; "
        "health, queries, metrics read."
    )


def test_metrics_prints_the_text_without_the_token(token_env: None, stub: Stub) -> None:
    sample = (
        "# HELP streamhouse_query_up Up.\n"
        "# TYPE streamhouse_query_up gauge\n"
        'streamhouse_query_up{query="bronze"} 1\n'
    )
    stub.body = sample

    result = control("metrics", "--url", stub.url)

    assert result.exit_code == 0, result.output
    assert stub.requests == [
        {"method": "GET", "path": "/metrics", "authorization": f"Bearer {TOKEN}"}
    ]
    assert result.stdout == sample
    assert TOKEN not in result.output


def test_the_control_command_imports_neither_pyspark_nor_delta() -> None:
    code = (
        "import sys\n"
        "from typer.testing import CliRunner\n"
        "from streamhouse.cli import app\n"
        "result = CliRunner().invoke(app, ['streaming', 'control', '--help'])\n"
        "assert result.exit_code == 0, result.output\n"
        "loaded = {'pyspark', 'delta'} & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def test_a_redirect_is_not_followed_so_the_token_goes_nowhere_else(
    token_env: None, stub: Stub
) -> None:
    stub.status, stub.body = 302, {"error": "moved"}
    stub.headers = {"Location": f"{stub.url}/elsewhere"}

    result = control("health", "--url", stub.url)

    assert result.exit_code == 1
    assert [r["path"] for r in stub.requests] == ["/health"]
    assert "302" in result.stderr


def test_an_error_body_without_an_error_field_is_printed_whole(token_env: None, stub: Stub) -> None:
    stub.status, stub.body = 500, {"detail": "unexpected"}

    result = control("optimize", "--url", stub.url)

    assert result.exit_code == 1
    assert json.loads(result.stdout) == stub.body
