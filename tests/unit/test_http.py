"""``streamhouse.http``: one HTTP request that never follows a redirect, with the stdlib only."""

from __future__ import annotations

import http.client
import urllib.error
import urllib.request

import pytest

from streamhouse.http import header_safe, send, without_credentials
from tests.unit.orchestration import stub_server
from tests.unit.orchestration.stub_server import Stub

# The stub server of the control plane's client tests: it records each request.
stub = stub_server.stub
closed_url = stub_server.closed_url


def _get(url: str) -> urllib.request.Request:
    return urllib.request.Request(url, headers={"Authorization": "Bearer x"})  # noqa: S310


def test_an_answer_comes_back_as_its_status_and_raw_body(stub: Stub) -> None:
    stub.body = {"ok": True}

    assert send(_get(stub.url + "/a"), 5.0) == (200, b'{"ok": true}')


@pytest.mark.parametrize("status", [400, 401, 404, 409, 500, 503])
def test_an_error_status_is_an_answer_too(stub: Stub, status: int) -> None:
    stub.status, stub.body = status, {"error": "x"}

    assert send(_get(stub.url + "/a"), 5.0) == (status, b'{"error": "x"}')


@pytest.mark.parametrize("status", [300, 301, 302, 303, 307, 308])
def test_a_redirect_is_returned_and_never_followed(stub: Stub, status: int) -> None:
    stub.status, stub.body = status, {"error": "moved"}
    stub.headers = {"Location": f"{stub.url}/elsewhere"}

    assert send(_get(stub.url + "/a"), 5.0) == (status, b'{"error": "moved"}')
    assert [request["path"] for request in stub.requests] == ["/a"]


@pytest.mark.parametrize(
    ("value", "safe"),
    [
        ("shk_0a1b_0123456789abcdef", True),
        ("Bearer with inner spaces", True),
        ("", True),  # blank is the caller's to refuse: its own message says so
        ("x\n", False),
        ("x\r", False),
        ("x\nX-Evil: 1", False),
        ("x\t", False),
        (" x", False),
        ("x ", False),
        ("xé", False),
        ("x€", False),
        ("x\x00", False),
        ("x\x7f", False),
    ],
)
def test_a_header_value_is_safe_only_as_printable_ascii_without_spaces_around(
    value: str, safe: bool
) -> None:
    assert header_safe(value) is safe


@pytest.mark.parametrize(
    ("url", "shown"),
    [
        ("http://ops:s3cr3t@streaming:8090/x?y=1", "http://streaming:8090/x?y=1"),
        ("https://ops@api:8000", "https://api:8000"),
        ("http://a:b@c@api:8000", "http://api:8000"),  # the last @ ends the credentials
        ("http://api:8000/me", "http://api:8000/me"),
    ],
)
def test_a_url_is_shown_without_the_credentials_of_its_host(url: str, shown: str) -> None:
    assert without_credentials(url) == shown


def test_no_answer_raises_for_the_caller_to_wrap(closed_url: str) -> None:
    with pytest.raises(urllib.error.URLError):
        send(_get(closed_url + "/a"), 5.0)


def test_a_reply_that_breaks_off_raises_for_the_caller_to_wrap(stub: Stub) -> None:
    stub.raw_reply = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{}"

    with pytest.raises(http.client.HTTPException):
        send(_get(stub.url + "/a"), 5.0)
