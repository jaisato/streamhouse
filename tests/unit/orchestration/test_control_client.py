"""``ControlClient``: the stdlib HTTP client of the driver's control plane."""

from __future__ import annotations

import secrets
import urllib.error
import urllib.request

import pytest

from streamhouse.orchestration import control_client
from streamhouse.orchestration.control_client import (
    CONTROL_READ_TOKEN_ENV,
    CONTROL_TOKEN_ENV,
    CONTROL_URL_ENV,
    DEFAULT_CONTROL_URL,
    ControlClient,
    ControlPlaneBusy,
    ControlPlaneError,
    ControlResponse,
)
from tests.unit.orchestration.stub_server import TOKEN, Stub


def client_for(stub: Stub, **kwargs: float) -> ControlClient:
    return ControlClient(stub.url, TOKEN, **kwargs)


@pytest.mark.parametrize(
    ("call", "method", "path"),
    [
        (lambda c: c.health(), "GET", "/health"),
        (lambda c: c.queries(), "GET", "/queries"),
        (lambda c: c.optimize(), "POST", "/maintenance/optimize"),
        (lambda c: c.compact(), "POST", "/maintenance/compact"),
        (lambda c: c.vacuum(), "POST", "/maintenance/vacuum?retain_hours=168"),
        (lambda c: c.vacuum(retain_hours=240), "POST", "/maintenance/vacuum?retain_hours=240"),
        (lambda c: c.retention(), "POST", "/maintenance/retention"),
        (lambda c: c.backfill(2), "POST", "/backfill?hours=2"),
    ],
)
def test_each_call_sends_the_bearer_token_to_its_endpoint(
    stub: Stub, call: object, method: str, path: str
) -> None:
    response = call(client_for(stub))  # type: ignore[operator]

    assert stub.requests == [{"method": method, "path": path, "authorization": f"Bearer {TOKEN}"}]
    assert response == ControlResponse(status=200, body=stub.body)


def test_the_response_is_frozen(stub: Stub) -> None:
    response = client_for(stub).optimize()

    with pytest.raises(AttributeError):
        response.status = 500  # type: ignore[misc]


def test_optional_fields_of_the_body_pass_through_untouched(stub: Stub) -> None:
    stub.body = {
        "op": "backfill",
        "result": {"rows": 3},
        "duration_ms": 9,
        "silver_watermark_ms": None,
        "queries": {"bronze": {"max_offsets_behind_latest": None, "status": None}},
    }

    assert client_for(stub).backfill(1).body == stub.body


def test_a_trailing_slash_in_the_base_url_is_ignored(stub: Stub) -> None:
    ControlClient(stub.url + "/", TOKEN).health()

    assert stub.requests[0]["path"] == "/health"


def test_a_busy_answer_raises_busy_with_the_running_operation(stub: Stub) -> None:
    stub.status, stub.body = 409, {"error": "busy", "running": "optimize"}

    with pytest.raises(ControlPlaneBusy) as caught:
        client_for(stub).backfill(2)

    assert caught.value.status == 409
    assert caught.value.running == "optimize"
    assert caught.value.body == stub.body
    assert isinstance(caught.value, ControlPlaneError)
    assert "optimize" in str(caught.value)


def test_a_busy_answer_without_running_still_raises_busy(stub: Stub) -> None:
    stub.status, stub.body = 409, {"error": "busy"}

    with pytest.raises(ControlPlaneBusy) as caught:
        client_for(stub).optimize()

    assert caught.value.running is None


@pytest.mark.parametrize(
    ("status", "body"),
    [(401, {"error": "unauthorized"}), (500, {"error": "RuntimeError: boom"}), (400, {"x": 1})],
)
def test_other_error_answers_raise_with_the_status_and_the_body(
    stub: Stub, status: int, body: dict[str, object]
) -> None:
    stub.status, stub.body = status, body

    with pytest.raises(ControlPlaneError) as caught:
        client_for(stub).optimize()

    assert not isinstance(caught.value, ControlPlaneBusy)
    assert caught.value.status == status
    assert caught.value.body == body
    assert str(status) in str(caught.value)
    assert TOKEN not in str(caught.value)


#: Brackets nested far past the interpreter's recursion limit: ``json.loads`` raises RecursionError.
TOO_DEEP = b"[" * 100_000 + b"]" * 100_000


@pytest.mark.parametrize("raw", [b"<html>", TOO_DEEP], ids=["html", "too_deep"])
def test_an_error_body_that_is_not_json_raises_without_a_body(stub: Stub, raw: bytes) -> None:
    stub.status, stub.body = 500, raw

    with pytest.raises(ControlPlaneError) as caught:
        client_for(stub).optimize()

    assert caught.value.status == 500
    assert caught.value.body is None
    assert "500" in str(caught.value)


@pytest.mark.parametrize("raw", [b"<html>", b"[1, 2]", TOO_DEEP], ids=["html", "list", "too_deep"])
def test_a_success_that_is_not_a_json_object_raises(stub: Stub, raw: bytes) -> None:
    stub.body = raw

    with pytest.raises(ControlPlaneError) as caught:
        client_for(stub).queries()

    assert caught.value.status == 200
    assert caught.value.body is None


def test_an_unhealthy_driver_is_an_answer_not_an_error(stub: Stub) -> None:
    stub.status, stub.body = 503, {"status": "unhealthy", "queries": {}, "maintenance": {}}

    assert client_for(stub).health() == ControlResponse(status=503, body=stub.body)


def test_a_503_outside_health_is_an_error(stub: Stub) -> None:
    stub.status, stub.body = 503, {"status": "unhealthy"}

    with pytest.raises(ControlPlaneError) as caught:
        client_for(stub).queries()

    assert caught.value.status == 503


def test_a_redirect_is_not_followed_so_the_token_goes_nowhere_else(stub: Stub) -> None:
    stub.status, stub.body = 302, {"error": "moved"}
    stub.headers = {"Location": f"{stub.url}/elsewhere"}

    with pytest.raises(ControlPlaneError) as caught:
        client_for(stub).health()

    assert caught.value.status == 302
    assert [r["path"] for r in stub.requests] == ["/health"]


def test_a_read_timeout_raises_without_a_status(stub: Stub) -> None:
    stub.delay_s = 1.0

    with pytest.raises(ControlPlaneError) as caught:
        client_for(stub, read_timeout_s=0.1).health()

    assert caught.value.status is None
    assert caught.value.body is None
    assert TOKEN not in str(caught.value)


@pytest.mark.parametrize(
    "call", [lambda c: c.optimize(), lambda c: c.compact()], ids=["optimize", "compact"]
)
def test_operations_use_the_operation_timeout(stub: Stub, call: object) -> None:
    stub.delay_s = 1.0
    client = client_for(stub, read_timeout_s=30.0, operation_timeout_s=0.1)

    with pytest.raises(ControlPlaneError) as caught:
        call(client)  # type: ignore[operator]

    assert caught.value.status is None


def test_a_per_call_timeout_overrides_the_default(stub: Stub) -> None:
    stub.delay_s = 1.0

    with pytest.raises(ControlPlaneError):
        client_for(stub).backfill(2, timeout_s=0.1)


#: A driver restarting mid-answer: a garbled status line, or a body cut short of its length.
BROKEN_REPLIES = {
    "bad status line": b"garbage\r\n\r\n",
    "incomplete read": b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{}",
}


@pytest.mark.parametrize("reply", BROKEN_REPLIES.values(), ids=BROKEN_REPLIES.keys())
def test_a_broken_reply_raises_without_a_status(stub: Stub, reply: bytes) -> None:
    stub.raw_reply = reply

    with pytest.raises(ControlPlaneError) as caught:
        client_for(stub).health()

    assert caught.value.status is None
    assert stub.url in str(caught.value)
    assert TOKEN not in str(caught.value)


def test_an_unreachable_driver_raises_naming_the_url_but_not_the_token(closed_url: str) -> None:
    with pytest.raises(ControlPlaneError) as caught:
        ControlClient(closed_url, TOKEN).health()

    assert caught.value.status is None
    assert closed_url in str(caught.value)
    assert TOKEN not in str(caught.value)


def test_errors_never_carry_the_credentials_of_the_url(monkeypatch: pytest.MonkeyPatch) -> None:
    def refused(_request: urllib.request.Request, _timeout_s: float) -> tuple[int, bytes]:
        raise urllib.error.URLError(ConnectionRefusedError(111, "Connection refused"))

    # A double for the connection: urllib leaves the credentials in the host it resolves, and the
    # resolver refuses "u:p@127.0.0.1" (a gaierror), so a real call would never be refused.
    monkeypatch.setattr(control_client, "send", refused)
    client = ControlClient("http://u:p@127.0.0.1:9", "t")

    with pytest.raises(ControlPlaneError) as caught:
        client.health()

    message = str(caught.value)
    assert "127.0.0.1:9" in message
    assert "u:p@" not in message
    assert message.endswith(": ConnectionRefusedError: [Errno 111] Connection refused")
    assert "127.0.0.1:9" in repr(client)
    assert "u:p@" not in repr(client)


@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://127.0.0.1/", "127.0.0.1:8090", ""])
def test_only_http_urls_are_accepted_and_the_url_is_not_repeated(url: str) -> None:
    with pytest.raises(ValueError, match="http") as excinfo:
        ControlClient(url, TOKEN)

    assert not url or url not in str(excinfo.value)


def test_a_url_that_is_not_ascii_is_refused_without_repeating_it() -> None:
    with pytest.raises(ValueError, match="ASCII") as excinfo:
        ControlClient("http://stréaming:8090", "t")

    assert "stréaming" not in str(excinfo.value)


@pytest.mark.parametrize("token", ["", "   "])
def test_a_blank_token_is_refused(token: str) -> None:
    with pytest.raises(ValueError, match="token"):
        ControlClient("http://127.0.0.1:8090", token)


#: Secrets ``http.client`` would refuse in a header with an error that quotes them (a line break,
#: which could also inject a header), or could not encode; and spaces around one, from a file.
UNSAFE_SUFFIXES = {
    "newline": "\n",
    "carriage-return": "\r",
    "injected-header": "\nX-Evil: 1",
    "tab": "\t",
    "space": " ",
    "not-ascii": "é",
    "not-latin-1": "€",
}


@pytest.mark.parametrize("suffix", UNSAFE_SUFFIXES.values(), ids=UNSAFE_SUFFIXES.keys())
def test_a_token_that_cannot_go_in_a_header_as_it_is_is_refused_without_echoing_it(
    suffix: str,
) -> None:
    with pytest.raises(ValueError, match="token") as excinfo:
        ControlClient("http://127.0.0.1:8090", TOKEN + suffix)

    assert TOKEN not in str(excinfo.value)


def test_from_env_refuses_a_token_with_a_line_break_too() -> None:
    environ = {CONTROL_READ_TOKEN_ENV: TOKEN + "\n", CONTROL_TOKEN_ENV: " " + TOKEN}

    for build in (ControlClient.read_only_from_env, ControlClient.from_env):
        with pytest.raises(ValueError, match="token") as excinfo:
            build(environ)
        assert TOKEN not in str(excinfo.value)


def test_the_token_is_not_in_the_repr() -> None:
    client = ControlClient("http://127.0.0.1:8090", TOKEN)

    assert TOKEN not in repr(client)
    assert TOKEN not in str(client)
    assert "http://127.0.0.1:8090" in repr(client)


def test_the_repr_leaves_out_the_credentials_of_the_url() -> None:
    password = secrets.token_hex(8)

    client = ControlClient(f"http://ops:{password}@streaming:8090/", TOKEN)

    assert password not in repr(client)
    assert "ops@" not in repr(client)
    assert "base_url='http://streaming:8090'" in repr(client)


def test_from_env_reads_the_url_and_the_token(stub: Stub) -> None:
    client = ControlClient.from_env({CONTROL_URL_ENV: stub.url, CONTROL_TOKEN_ENV: TOKEN})

    client.health()

    assert stub.requests[0]["authorization"] == f"Bearer {TOKEN}"


def test_from_env_defaults_to_the_streaming_service() -> None:
    client = ControlClient.from_env({CONTROL_TOKEN_ENV: TOKEN})

    assert DEFAULT_CONTROL_URL == "http://streaming:8090"
    assert client.base_url == DEFAULT_CONTROL_URL


@pytest.mark.parametrize("environ", [{}, {CONTROL_TOKEN_ENV: ""}])
def test_from_env_without_a_token_names_the_variable(environ: dict[str, str]) -> None:
    with pytest.raises(ValueError, match=CONTROL_TOKEN_ENV):
        ControlClient.from_env(environ)


def test_from_env_reads_the_process_environment_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(CONTROL_TOKEN_ENV, TOKEN)
    monkeypatch.setenv(CONTROL_URL_ENV, "http://127.0.0.1:9")

    assert ControlClient.from_env().base_url == "http://127.0.0.1:9"


def test_read_only_from_env_sends_the_read_only_token_to_the_same_url(stub: Stub) -> None:
    read_token = secrets.token_hex(16)
    client = ControlClient.read_only_from_env(
        {CONTROL_URL_ENV: stub.url, CONTROL_READ_TOKEN_ENV: read_token, CONTROL_TOKEN_ENV: TOKEN}
    )

    client.health()

    assert stub.requests[0]["authorization"] == f"Bearer {read_token}"
    assert read_token not in repr(client)


def test_read_only_from_env_defaults_to_the_streaming_service() -> None:
    client = ControlClient.read_only_from_env({CONTROL_READ_TOKEN_ENV: secrets.token_hex(16)})

    assert client.base_url == DEFAULT_CONTROL_URL


@pytest.mark.parametrize(
    "environ",
    [{}, {CONTROL_READ_TOKEN_ENV: ""}, {CONTROL_READ_TOKEN_ENV: "  "}, {CONTROL_TOKEN_ENV: TOKEN}],
)
def test_read_only_from_env_without_its_token_names_the_variable(
    environ: dict[str, str],
) -> None:
    # The full token is never a fallback: the read-only client only ever sends its own.
    with pytest.raises(ValueError, match=CONTROL_READ_TOKEN_ENV):
        ControlClient.read_only_from_env(environ)


def test_read_only_from_env_reads_the_process_environment_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, secrets.token_hex(16))
    monkeypatch.setenv(CONTROL_URL_ENV, "http://127.0.0.1:9")

    assert ControlClient.read_only_from_env().base_url == "http://127.0.0.1:9"


def test_the_variable_names() -> None:
    assert CONTROL_URL_ENV == "STREAMHOUSE_ORCHESTRATION_CONTROL_URL"
    assert CONTROL_TOKEN_ENV == "STREAMHOUSE_STREAMING_CONTROL_TOKEN"
    assert CONTROL_READ_TOKEN_ENV == "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN"


def test_metrics_returns_the_text_and_follows_no_redirect(stub: Stub) -> None:
    sample = (
        "# HELP streamhouse_query_up Up.\n"
        "# TYPE streamhouse_query_up gauge\n"
        'streamhouse_query_up{query="bronze"} 1\n'
    )
    stub.body = sample

    assert client_for(stub).metrics() == sample
    assert stub.requests == [
        {"method": "GET", "path": "/metrics", "authorization": f"Bearer {TOKEN}"}
    ]

    stub.requests.clear()
    stub.status, stub.body = 302, {"error": "moved"}
    stub.headers = {"Location": f"{stub.url}/elsewhere"}
    with pytest.raises(ControlPlaneError) as redirected:
        client_for(stub).metrics()
    assert redirected.value.status == 302
    assert [r["path"] for r in stub.requests] == ["/metrics"]

    stub.headers = {}
    stub.status, stub.body = 503, {"status": "unhealthy"}
    with pytest.raises(ControlPlaneError) as unavailable:
        client_for(stub).metrics()
    assert unavailable.value.status == 503

    stub.status, stub.body = 200, b"\xff\xfe"
    with pytest.raises(ControlPlaneError) as bad_utf8:
        client_for(stub).metrics()
    assert bad_utf8.value.status == 200


def test_metrics_uses_the_read_timeout(stub: Stub) -> None:
    stub.delay_s = 1.0
    client = client_for(stub, read_timeout_s=0.1, operation_timeout_s=30.0)

    with pytest.raises(ControlPlaneError) as caught:
        client.metrics()
    assert caught.value.status is None

    with pytest.raises(ControlPlaneError):
        client_for(stub, read_timeout_s=30.0).metrics(timeout_s=0.1)
