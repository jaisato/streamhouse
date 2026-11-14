"""Test and verification HTTP receiver for signed ``WebhookNotifier`` deliveries (stdlib only).

Used as an in-process fixture by ``tests/unit/orchestration/test_alerts.py`` and as a standalone
CLI script inside an ephemeral application container during live stack verification::

    python tests/unit/orchestration/webhook_receiver.py --port 8099 \\
        --secret-file /run/webhook.secret

Each ``POST`` appends a :class:`Delivery` to :attr:`WebhookReceiver.deliveries` and, in CLI mode,
prints one JSON line ``{"signature_ok": bool, "rules": [...]}`` to stdout with immediate flush.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import signal
import sys
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import FrameType
from typing import Any


@dataclass(frozen=True)
class Delivery:
    """One recorded HTTP request received by :class:`WebhookReceiver`."""

    method: str
    path: str
    headers: dict[str, str]
    body: bytes
    signature_ok: bool
    rules: list[str]


def verify_signature(
    secret: str, timestamp: str | None, signature: str | None, body: bytes
) -> bool:
    """Return ``True`` when ``signature`` matches ``sha256=<HMAC(secret, ts + '.' + body)>``."""
    if not secret or not timestamp or not signature or not signature.startswith("sha256="):
        return False
    provided = signature.removeprefix("sha256=")
    signed_payload = timestamp.encode("utf-8") + b"." + body
    expected = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return hmac.compare_digest(provided, expected)


def _extract_rules(body: bytes) -> list[str]:
    try:
        parsed = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return []
    if not isinstance(parsed, dict):
        return []
    raw_alerts = parsed.get("alerts")
    if not isinstance(raw_alerts, list):
        return []
    return [
        str(item["rule"])
        for item in raw_alerts
        if isinstance(item, dict) and isinstance(item.get("rule"), str)
    ]


@dataclass
class WebhookReceiver:
    """In-memory state and HTTP server control for a signed webhook test receiver."""

    secret: str
    host: str = "127.0.0.1"
    port: int = 0
    status: int = 204
    response_headers: dict[str, str] = field(default_factory=dict)
    response_body: bytes = b""
    on_delivery: Callable[[Delivery], None] | None = None
    deliveries: list[Delivery] = field(default_factory=list)
    _server: ThreadingHTTPServer | None = field(default=None, init=False, repr=False)
    _thread: threading.Thread | None = field(default=None, init=False, repr=False)

    @property
    def url(self) -> str:
        """Base HTTP URL once the server is bound."""
        if self._server is None:
            raise RuntimeError("receiver has not been started")
        bound_host, bound_port = self._server.server_address[:2]
        host_text = bound_host.decode() if isinstance(bound_host, bytes) else str(bound_host)
        return f"http://{host_text}:{bound_port}/alerts"

    def build_server(self) -> ThreadingHTTPServer:
        """Bind the underlying ``ThreadingHTTPServer`` without starting a background thread."""
        state = self

        class Handler(BaseHTTPRequestHandler):
            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length) if length > 0 else b""
                lower_headers = {k.lower(): v for k, v in self.headers.items()}
                sig_ok = verify_signature(
                    state.secret,
                    lower_headers.get("x-streamhouse-timestamp"),
                    lower_headers.get("x-streamhouse-signature"),
                    raw,
                )
                delivery = Delivery(
                    method=self.command,
                    path=self.path,
                    headers=dict(self.headers.items()),
                    body=raw,
                    signature_ok=sig_ok,
                    rules=_extract_rules(raw),
                )
                state.deliveries.append(delivery)
                if state.on_delivery is not None:
                    state.on_delivery(delivery)
                try:
                    self.send_response(state.status)
                    self.send_header("Content-Length", str(len(state.response_body)))
                    for key, val in state.response_headers.items():
                        self.send_header(key, val)
                    self.end_headers()
                    if state.response_body:
                        self.wfile.write(state.response_body)
                except OSError:
                    pass

            do_POST = _handle
            do_GET = _handle

            def log_message(self, format: str, *args: Any) -> None:
                pass

        server = ThreadingHTTPServer((self.host, self.port), Handler)
        server.daemon_threads = True
        self._server = server
        return server

    def start(self) -> WebhookReceiver:
        """Bind and start serving in a daemon thread."""
        server = self.build_server()
        thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        self._thread = thread
        return self

    def stop(self) -> None:
        """Stop the background server and release its socket."""
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None


def main(argv: list[str] | None = None) -> int:
    """Run the receiver in the foreground and print one JSON line per delivery."""
    parser = argparse.ArgumentParser(description="StreamHouse signed webhook receiver.")
    parser.add_argument("--host", default="0.0.0.0")  # noqa: S104 - container verification listener
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--secret-file", type=Path, required=True)
    args = parser.parse_args(argv)

    secret = args.secret_file.read_text(encoding="utf-8").strip()

    def _emit(delivery: Delivery) -> None:
        print(
            json.dumps(
                {"signature_ok": delivery.signature_ok, "rules": delivery.rules},
                separators=(",", ":"),
            ),
            flush=True,
        )

    receiver = WebhookReceiver(secret=secret, host=args.host, port=args.port, on_delivery=_emit)
    server = receiver.build_server()

    def _shutdown(_signum: int, _frame: FrameType | None) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        server.serve_forever(0.1)
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
