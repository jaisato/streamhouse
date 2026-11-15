"""A stub control plane on an ephemeral port: records each request and answers what a test sets."""

from __future__ import annotations

import json
import secrets
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

TOKEN = secrets.token_hex(16)  # runtime-generated: no credential-shaped literal in the repository


@dataclass
class Stub:
    """What the stub received, and what it answers next."""

    url: str
    requests: list[dict[str, Any]] = field(default_factory=list)
    request_headers: list[dict[str, str]] = field(default_factory=list)
    status: int = 200
    body: Any = field(default_factory=lambda: {"op": "optimize", "result": {}, "duration_ms": 5})
    routes: dict[str, tuple[int, Any]] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)
    delay_s: float = 0.0
    # Bytes written as the whole answer, then the connection closes: a broken HTTP reply.
    raw_reply: bytes | None = None


@contextmanager
def running_stub() -> Iterator[Stub]:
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
            state.request_headers.append({k.lower(): v for k, v in self.headers.items()})
            if state.delay_s:
                time.sleep(state.delay_s)
            if state.raw_reply is not None:
                self.wfile.write(state.raw_reply)
                self.close_connection = True
                return
            status, body = state.routes.get(self.path, (state.status, state.body))
            if isinstance(body, bytes):
                payload = body
                default_type = "application/json"
            elif isinstance(body, str):
                payload = body.encode("utf-8")
                default_type = "text/plain; charset=utf-8"
            else:
                payload = json.dumps(body).encode()
                default_type = "application/json"
            try:
                self.send_response(status)
                if "Content-Type" not in state.headers:
                    self.send_header("Content-Type", default_type)
                self.send_header("Content-Length", str(len(payload)))
                for key, value in state.headers.items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(payload)
            except OSError:  # the client gave up first (the timeout test)
                pass

        do_GET = _answer
        do_POST = _answer

        def log_message(self, format: str, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    state.url = f"http://127.0.0.1:{server.server_address[1]}"
    # A short poll interval: shutdown() waits up to one interval, after every test.
    thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
    thread.start()
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def stub() -> Iterator[Stub]:
    with running_stub() as state:
        yield state


@pytest.fixture
def closed_url() -> str:
    """A URL nobody listens on: an ephemeral port bound and released."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), BaseHTTPRequestHandler)
    port = server.server_address[1]
    server.server_close()
    return f"http://127.0.0.1:{port}"
