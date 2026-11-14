"""The portability demo's client of the API, against a local HTTP server, and its ``curl``."""

from __future__ import annotations

import secrets
import shlex

import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from streamhouse.dashboard.api_client import (
    MASKED_KEY,
    ApiUnreachable,
    DemoApiClient,
    masked_curl,
    read_metrics,
    ready_status,
)
from tests.unit.orchestration.stub_server import Stub

# Runtime-generated, in the shape of a key: no credential-shaped literal in the repository.
KEY = f"shk_{secrets.token_hex(6)}_{secrets.token_hex(16)}"


def client_for(stub: Stub, timeout_s: float = 5.0) -> DemoApiClient:
    return DemoApiClient(stub.url, SecretStr(KEY), timeout_s=timeout_s)


def test_a_call_sends_the_key_as_a_bearer_token_and_returns_the_status_and_the_json(
    stub: Stub,
) -> None:
    stub.body = {"items": [{"session_id": "s-1"}], "next_cursor": None}

    answer = client_for(stub).get_json(
        "/me/sessions", {"limit": "5", "since": "2026-11-01T00:00:00+00:00"}
    )

    assert answer == (200, stub.body)
    assert stub.requests == [
        {
            "method": "GET",
            "path": "/me/sessions?limit=5&since=2026-11-01T00%3A00%3A00%2B00%3A00",
            "authorization": f"Bearer {KEY}",
        }
    ]


def test_a_call_without_parameters_has_no_query_and_a_trailing_slash_is_ignored(
    stub: Stub,
) -> None:
    DemoApiClient(stub.url + "/", SecretStr(KEY)).get_json("/me")

    assert stub.requests[0]["path"] == "/me"


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (401, {"error": "invalid_key", "detail": "La clave no es válida."}),
        (404, {"error": "not_found"}),
        (429, {"error": "rate_limited"}),
        (500, {"error": "internal_error"}),
    ],
)
def test_an_error_answer_is_returned_as_it_came(
    stub: Stub, status: int, body: dict[str, str]
) -> None:
    stub.status, stub.body = status, body

    assert client_for(stub).get_json("/me") == (status, body)


def test_a_redirect_is_returned_and_not_followed_so_the_key_goes_nowhere_else(
    stub: Stub,
) -> None:
    stub.status, stub.body = 307, {"error": "moved"}
    stub.headers = {"Location": f"{stub.url}/elsewhere"}

    assert client_for(stub).get_json("/me") == (307, {"error": "moved"})
    assert [request["path"] for request in stub.requests] == ["/me"]


def test_a_body_that_is_not_json_comes_back_as_none(stub: Stub) -> None:
    stub.status, stub.body = 502, b"<html>Bad Gateway</html>"

    assert client_for(stub).get_json("/me") == (502, None)


def _assert_fixed_error(error: ApiUnreachable, *secret_parts: str) -> None:
    assert str(error) == "No se ha podido llamar a la API de portabilidad."
    for part in (KEY, *secret_parts):
        assert part not in f"{error}\n{error!r}"
    assert error.__cause__ is None
    assert error.__suppress_context__


def test_an_api_that_is_down_is_one_typed_error_with_a_fixed_text(closed_url: str) -> None:
    with capture_logs() as logs, pytest.raises(ApiUnreachable) as excinfo:
        DemoApiClient(closed_url, SecretStr(KEY)).get_json("/me/sessions", {"limit": "5"})

    _assert_fixed_error(excinfo.value, closed_url)
    assert excinfo.value.cause == "URLError"
    [warning] = logs
    assert warning["event"] == "dashboard_api_unreachable"
    assert (warning["path"], warning["error"]) == ("/me/sessions", "URLError")
    assert KEY not in repr(logs)


def test_the_credentials_of_the_url_are_not_in_the_error(closed_url: str) -> None:
    password = secrets.token_hex(8)
    url = closed_url.replace("http://", f"http://demo:{password}@")

    with capture_logs() as logs, pytest.raises(ApiUnreachable) as excinfo:
        DemoApiClient(url, SecretStr(KEY)).get_json("/me")

    _assert_fixed_error(excinfo.value, password)
    assert password not in repr(logs)


def test_a_timeout_is_the_same_error(stub: Stub) -> None:
    stub.delay_s = 1.0

    with pytest.raises(ApiUnreachable) as excinfo:
        client_for(stub, timeout_s=0.1).get_json("/me")

    _assert_fixed_error(excinfo.value)


def test_a_broken_reply_is_the_same_error(stub: Stub) -> None:
    stub.raw_reply = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{}"

    with pytest.raises(ApiUnreachable) as excinfo:
        client_for(stub).get_json("/me")

    _assert_fixed_error(excinfo.value)


@pytest.mark.parametrize("url", ["file:///etc/passwd", "api:8000", ""])
def test_only_http_urls_are_accepted_and_the_url_is_not_echoed(url: str) -> None:
    with pytest.raises(ValueError, match="http") as excinfo:
        DemoApiClient(url, SecretStr(KEY))

    assert not url or url not in str(excinfo.value)


def test_a_url_or_a_path_that_is_not_ascii_is_refused_without_repeating_it(stub: Stub) -> None:
    with pytest.raises(ValueError, match="ASCII") as excinfo:
        DemoApiClient("http://ápi:8000", SecretStr("k"))
    assert "ápi" not in str(excinfo.value)

    with pytest.raises(ValueError, match="ASCII") as excinfo:
        client_for(stub).get_json("/me/dató")
    assert "dató" not in str(excinfo.value)
    assert stub.requests == []


@pytest.mark.parametrize("key", ["", "   "])
def test_a_blank_key_is_refused(key: str) -> None:
    with pytest.raises(ValueError, match="key"):
        DemoApiClient("http://api:8000", SecretStr(key))


#: Keys ``http.client`` would refuse in a header with an error that quotes them (a line break,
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
def test_a_key_that_cannot_go_in_a_header_as_it_is_is_refused_without_echoing_it(
    stub: Stub, suffix: str
) -> None:
    with capture_logs() as logs, pytest.raises(ValueError, match="key") as excinfo:
        DemoApiClient(stub.url, SecretStr(KEY + suffix))

    assert KEY not in f"{excinfo.value}\n{excinfo.value!r}\n{logs!r}"
    assert stub.requests == []


def test_a_key_with_a_space_before_it_is_refused_too() -> None:
    with pytest.raises(ValueError, match="key"):
        DemoApiClient("http://api:8000", SecretStr(" " + KEY))


def test_a_path_must_start_with_a_slash(stub: Stub) -> None:
    with pytest.raises(ValueError, match="path"):
        client_for(stub).get_json("me")

    assert stub.requests == []


def test_the_key_is_not_in_the_repr() -> None:
    client = DemoApiClient("http://api:8000", SecretStr(KEY))

    assert KEY not in repr(client)
    assert KEY not in str(client)
    assert "http://api:8000" in repr(client)


# --- the equivalent curl ---------------------------------------------------------------------


def test_the_curl_has_the_url_with_its_parameters_and_a_masked_key() -> None:
    command = masked_curl("http://api:8000", "/me/sessions", {"limit": "5"})

    assert MASKED_KEY == "shk_…****"
    assert command == (
        "curl -H 'Authorization: Bearer shk_…****' 'http://api:8000/me/sessions?limit=5'"
    )


def test_the_curl_quotes_for_the_shell_and_drops_the_credentials_of_the_url() -> None:
    password = secrets.token_hex(8)

    command = masked_curl(
        f"http://demo:{password}@api:8000/", "/me/data", {"type": "MeterValues", "q": "o'ro & más"}
    )

    assert password not in command
    assert shlex.split(command) == [
        "curl",
        "-H",
        f"Authorization: Bearer {MASKED_KEY}",
        "http://api:8000/me/data?type=MeterValues&q=o%27ro+%26+m%C3%A1s",
    ]


def test_the_curl_without_parameters_has_no_query() -> None:
    assert shlex.split(masked_curl("http://api:8000", "/me", None))[-1] == "http://api:8000/me"


# --- X-Request-ID, ready_status and read_metrics --------------------------------------------


def test_every_demo_call_sends_a_fresh_32_hex_request_id_and_logs_it_on_failure(
    stub: Stub, closed_url: str
) -> None:
    client = client_for(stub)
    client.get_json("/me")
    client.get_json("/me/sessions")

    ids = [hdrs["x-request-id"] for hdrs in stub.request_headers]
    assert len(ids) == 2
    assert ids[0] != ids[1]
    for req_id in ids:
        assert len(req_id) == 32
        assert all(ch in "0123456789abcdef" for ch in req_id)

    with capture_logs() as logs, pytest.raises(ApiUnreachable):
        DemoApiClient(closed_url, SecretStr(KEY)).get_json("/me")
    [warning] = logs
    assert len(warning["request_id"]) == 32
    assert all(ch in "0123456789abcdef" for ch in warning["request_id"])


def test_ready_status_returns_the_status_or_none_when_the_api_is_down(
    stub: Stub, closed_url: str
) -> None:
    stub.status = 200
    assert ready_status(stub.url + "/") == 200

    stub.status = 503
    assert ready_status(stub.url) == 503

    with capture_logs() as logs:
        assert ready_status(closed_url) is None
    assert logs[0]["event"] == "dashboard_api_unreachable"
    assert logs[0]["path"] == "/ready"

    with pytest.raises(ValueError, match="http"):
        ready_status("ftp://api:8000")
    with pytest.raises(ValueError, match="ASCII"):
        ready_status("http://ápi:8000")


def test_read_metrics_sends_bearer_token_and_raises_fixed_error_when_unavailable(
    stub: Stub, closed_url: str
) -> None:
    metrics_tok = secrets.token_hex(16)
    stub.status = 200
    stub.body = "streamhouse_api_requests_total 7\n"

    text = read_metrics(stub.url + "/", SecretStr(metrics_tok))
    assert text == "streamhouse_api_requests_total 7\n"
    assert stub.requests == [
        {
            "method": "GET",
            "path": "/metrics",
            "authorization": f"Bearer {metrics_tok}",
        }
    ]

    stub.status = 401
    stub.body = {"error": "unauthorized"}
    with capture_logs() as rejected_logs, pytest.raises(ApiUnreachable) as rejected:
        read_metrics(stub.url, SecretStr(metrics_tok))
    _assert_fixed_error(rejected.value, metrics_tok, stub.url)
    assert metrics_tok not in repr(rejected_logs)

    stub.status = 200
    stub.body = b"\xff\xfe"
    with pytest.raises(ApiUnreachable):
        read_metrics(stub.url, SecretStr(metrics_tok))

    with pytest.raises(ApiUnreachable) as down:
        read_metrics(closed_url, SecretStr(metrics_tok))
    _assert_fixed_error(down.value, metrics_tok, closed_url)

    with pytest.raises(ValueError, match="http"):
        read_metrics("ftp://api:8000", SecretStr(metrics_tok))
    with pytest.raises(ValueError, match="ASCII"):
        read_metrics("http://ápi:8000", SecretStr(metrics_tok))
    with pytest.raises(ValueError, match="empty"):
        read_metrics(stub.url, SecretStr("  "))
    with pytest.raises(ValueError, match="printable ASCII") as unsafe_exc:
        read_metrics(stub.url, SecretStr(metrics_tok + "\n"))
    assert metrics_tok not in str(unsafe_exc.value)
