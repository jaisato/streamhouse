from __future__ import annotations

import datetime as dt
import io
import json
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

DOMAIN = "streamhouse.example.test"
HOSTS = (
    DOMAIN,
    f"api.{DOMAIN}",
    f"airflow.{DOMAIN}",
    f"files.{DOMAIN}",
)

COMMON_HEADERS = {
    "strict-transport-security": "max-age=31536000",
    "x-content-type-options": "nosniff",
    "x-frame-options": "DENY",
}


def _import_mod() -> Any:
    import deploy_check  # type: ignore[import-not-found]

    return deploy_check


def _healthy_certs(
    mod: Any,
    *,
    days: int = 60,
    issuer: str = "Let's Encrypt",
) -> Any:
    now = dt.datetime(2026, 11, 16, 12, 0, 0, tzinfo=dt.UTC)
    expiry = now + dt.timedelta(days=days)

    def reader(host: str) -> Any:
        return mod.CertInfo(
            san_dns=(host,),
            not_after=expiry,
            issuer=issuer,
        )

    return reader, now


def _healthy_transport(
    *,
    api_version: str = "0.1.0",
    overrides: dict[tuple[str, str], tuple[int, dict[str, str], bytes]] | None = None,
    header_overrides: dict[str, dict[str, str]] | None = None,
    export_key: str = "shk_live_demo_secret_token",
) -> tuple[Any, list[tuple[str, str, dict[str, str], bytes | None]]]:
    calls: list[tuple[str, str, dict[str, str], bytes | None]] = []
    poll_count = 0
    export_id = "11111111-2222-3333-4444-555555555555"
    signed_url = (
        f"https://files.{DOMAIN}/exports/holder/sessions.csv"
        "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=deadbeef"
    )

    def transport(
        method: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        nonlocal poll_count
        hdrs = dict(headers or {})
        calls.append((method, url, hdrs, body))

        host = url.split("://", 1)[1].split("/", 1)[0]
        resp_headers = dict(COMMON_HEADERS)
        if header_overrides and host in header_overrides:
            resp_headers = dict(header_overrides[host])

        if overrides and (method, url) in overrides:
            return overrides[(method, url)]

        if (method, url) == ("GET", f"https://{DOMAIN}/_stcore/health"):
            return 200, resp_headers, b"ok"
        if (method, url) == ("GET", f"https://api.{DOMAIN}/health"):
            payload = json.dumps({"status": "ok", "version": api_version}).encode("utf-8")
            return 200, resp_headers, payload
        if (method, url) == ("GET", f"https://api.{DOMAIN}/ready"):
            return 404, resp_headers, b""
        if (method, url) in (
            ("GET", f"https://{DOMAIN}/metrics"),
            ("GET", f"https://api.{DOMAIN}/metrics"),
        ):
            return 404, resp_headers, b""
        if (method, url) == ("GET", f"https://airflow.{DOMAIN}/api/v2/monitor/health"):
            payload = json.dumps(
                {
                    "metadatabase": {"status": "healthy"},
                    "scheduler": {"status": "healthy"},
                }
            ).encode("utf-8")
            return 200, resp_headers, payload
        if (method, url) == (
            "POST",
            f"https://airflow.{DOMAIN}/api/v2/dags/streaming_health/dagRuns",
        ):
            return 405, resp_headers, b""
        if (method, url) == ("GET", f"https://{DOMAIN}/quality"):
            return 307, {**resp_headers, "location": "/quality/"}, b""
        if (method, url) == ("GET", f"https://files.{DOMAIN}/exports/deploy-check-probe"):
            return 403, resp_headers, b""
        if (method, url) == ("PUT", f"https://files.{DOMAIN}/exports/deploy-check-probe"):
            return 405, resp_headers, b""
        if (method, url) == ("GET", f"https://files.{DOMAIN}/lakehouse/deploy-check-probe"):
            return 404, resp_headers, b""

        if (method, url) == ("POST", f"https://api.{DOMAIN}/me/exports"):
            if hdrs.get("Authorization") != f"Bearer {export_key}":
                return 401, resp_headers, b'{"code":"unauthorized"}'
            return (
                202,
                resp_headers,
                json.dumps({"id": export_id, "status": "pending"}).encode("utf-8"),
            )
        if (method, url) == ("GET", f"https://api.{DOMAIN}/me/exports/{export_id}"):
            if hdrs.get("Authorization") != f"Bearer {export_key}":
                return 401, resp_headers, b'{"code":"unauthorized"}'
            poll_count += 1
            if poll_count == 1:
                return (
                    200,
                    resp_headers,
                    json.dumps({"id": export_id, "status": "pending", "files": None}).encode(
                        "utf-8"
                    ),
                )
            return (
                200,
                resp_headers,
                json.dumps(
                    {
                        "id": export_id,
                        "status": "succeeded",
                        "files": {"sessions": signed_url},
                    }
                ).encode("utf-8"),
            )
        if (method, url) == ("GET", signed_url):
            return 200, resp_headers, b"session_id,started_at\ns1,2026-11-16T00:00:00Z\n"

        return 404, resp_headers, b""

    return transport, calls


def test_a_healthy_deployment_passes_every_check(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    transport, _ = _healthy_transport()

    out = io.StringIO()
    err = io.StringIO()
    rc = mod.main(
        ["--domain", DOMAIN, "--expect-version", "0.1.0"],
        transport=transport,
        certs=certs,
        now=lambda: now,
        sleep=lambda _: None,
        stdout=out,
        stderr=err,
    )
    assert rc == 0, err.getvalue()
    lines = out.getvalue().strip().splitlines()
    assert len(lines) == 12
    assert all(line.startswith("OK ") for line in lines)

    monkeypatch.setenv("TEST_EXPORT_KEY", "shk_live_demo_secret_token")
    out_exp = io.StringIO()
    transport_exp, _ = _healthy_transport()
    rc_exp = mod.main(
        [
            "--domain",
            DOMAIN,
            "--expect-version",
            "0.1.0",
            "--export-key-env",
            "TEST_EXPORT_KEY",
        ],
        transport=transport_exp,
        certs=certs,
        now=lambda: now,
        sleep=lambda _: None,
        stdout=out_exp,
        stderr=err,
    )
    assert rc_exp == 0
    lines_exp = out_exp.getvalue().strip().splitlines()
    assert len(lines_exp) == 13
    assert all(line.startswith("OK ") for line in lines_exp)


def test_a_wrong_version_fails_api_health() -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    transport, _ = _healthy_transport(api_version="0.0.9")

    out = io.StringIO()
    rc = mod.main(
        ["--domain", DOMAIN, "--expect-version", "0.1.0"],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 1
    assert any(line.startswith("FALLA api-health") for line in out.getvalue().splitlines())


def test_a_published_ready_fails() -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    transport, _ = _healthy_transport(
        overrides={("GET", f"https://api.{DOMAIN}/ready"): (200, dict(COMMON_HEADERS), b"{}")}
    )

    out = io.StringIO()
    rc = mod.main(
        ["--domain", DOMAIN],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 1
    assert any(line.startswith("FALLA api-ready-hidden") for line in out.getvalue().splitlines())


def test_an_unsigned_download_must_be_refused() -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    transport, _ = _healthy_transport(
        overrides={
            ("GET", f"https://files.{DOMAIN}/exports/deploy-check-probe"): (
                200,
                dict(COMMON_HEADERS),
                b"leaked",
            )
        }
    )

    out = io.StringIO()
    rc = mod.main(
        ["--domain", DOMAIN],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 1
    assert any(line.startswith("FALLA files-unsigned") for line in out.getvalue().splitlines())


def test_missing_hsts_names_the_host() -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    bad_airflow_headers = {"x-content-type-options": "nosniff"}
    transport, _ = _healthy_transport(header_overrides={f"airflow.{DOMAIN}": bad_airflow_headers})

    out = io.StringIO()
    rc = mod.main(
        ["--domain", DOMAIN],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 1
    assert f"FALLA headers: airflow.{DOMAIN}" in out.getvalue()


def test_a_certificate_close_to_expiry_fails() -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod, days=10)
    transport, _ = _healthy_transport()

    out = io.StringIO()
    rc = mod.main(
        ["--domain", DOMAIN],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 1
    assert any(line.startswith("FALLA certificates") for line in out.getvalue().splitlines())


def test_the_internal_ca_is_accepted_only_with_ca(tmp_path: Path) -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod, days=30, issuer="Caddy Local Authority - ECC Intermediate")
    transport, _ = _healthy_transport()

    out_no_ca = io.StringIO()
    rc_no_ca = mod.main(
        ["--domain", DOMAIN],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out_no_ca,
        stderr=io.StringIO(),
    )
    assert rc_no_ca == 1
    assert any(line.startswith("FALLA certificates") for line in out_no_ca.getvalue().splitlines())

    ca_file = tmp_path / "caddy-root.crt"
    ca_file.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n")
    out_with_ca = io.StringIO()
    rc_with_ca = mod.main(
        ["--domain", DOMAIN, "--ca", str(ca_file)],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out_with_ca,
        stderr=io.StringIO(),
    )
    assert rc_with_ca == 0
    assert all(line.startswith("OK ") for line in out_with_ca.getvalue().strip().splitlines())


def test_only_runs_the_named_checks() -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    transport, _ = _healthy_transport()

    out = io.StringIO()
    rc = mod.main(
        ["--domain", DOMAIN, "--only", "api-health,dashboard-health"],
        transport=transport,
        certs=certs,
        now=lambda: now,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 0
    lines = out.getvalue().strip().splitlines()
    assert [line.split()[1].rstrip(":") for line in lines] == ["dashboard-health", "api-health"]


def test_retries_until_the_deadline() -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    attempts = 0
    slept: list[float] = []
    current_t = 0.0

    def fake_monotonic() -> float:
        return current_t

    def fake_sleep(seconds: float) -> None:
        nonlocal current_t
        slept.append(seconds)
        current_t += seconds

    def flaky_transport(
        method: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return 503, dict(COMMON_HEADERS), b"starting"
        return (
            200,
            dict(COMMON_HEADERS),
            json.dumps({"status": "ok", "version": "0.1.0"}).encode("utf-8"),
        )

    out = io.StringIO()
    rc = mod.main(
        [
            "--domain",
            DOMAIN,
            "--only",
            "api-health",
            "--expect-version",
            "0.1.0",
            "--retry-for",
            "60",
        ],
        transport=flaky_transport,
        certs=certs,
        now=lambda: now,
        monotonic=fake_monotonic,
        sleep=fake_sleep,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 0
    assert attempts == 3
    assert slept == [10.0, 10.0]


def test_the_export_is_requested_finished_and_downloaded(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    secret_key = "shk_holder_key_" + ("q" * 20)
    monkeypatch.setenv("STREAMHOUSE_TEST_KEY", secret_key)
    transport, calls = _healthy_transport(export_key=secret_key)

    out = io.StringIO()
    rc = mod.main(
        [
            "--domain",
            DOMAIN,
            "--only",
            "export-download",
            "--export-key-env",
            "STREAMHOUSE_TEST_KEY",
        ],
        transport=transport,
        certs=certs,
        now=lambda: now,
        sleep=lambda _: None,
        stdout=out,
        stderr=io.StringIO(),
    )
    assert rc == 0
    assert out.getvalue().strip().startswith("OK export-download")
    methods_and_urls = [(m, u) for m, u, _, _ in calls]
    assert methods_and_urls[0] == ("POST", f"https://api.{DOMAIN}/me/exports")
    assert methods_and_urls[-1][0] == "GET"
    assert methods_and_urls[-1][1].startswith(f"https://files.{DOMAIN}/exports/")


def test_the_export_key_is_never_printed(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _import_mod()
    certs, now = _healthy_certs(mod)
    secret_key = "shk_never_leak_" + ("w" * 24)
    monkeypatch.setenv("STREAMHOUSE_TEST_KEY", secret_key)
    transport, _ = _healthy_transport(export_key="different-key")

    out = io.StringIO()
    err = io.StringIO()
    rc = mod.main(
        [
            "--domain",
            DOMAIN,
            "--only",
            "export-download",
            "--export-key-env",
            "STREAMHOUSE_TEST_KEY",
        ],
        transport=transport,
        certs=certs,
        now=lambda: now,
        sleep=lambda _: None,
        stdout=out,
        stderr=err,
    )
    assert rc == 1
    assert secret_key not in out.getvalue()
    assert secret_key not in err.getvalue()


def test_connect_keeps_the_name_for_sni_and_host() -> None:
    mod = _import_mod()
    recorded: dict[str, Any] = {}

    class FakeHTTPResponse:
        status = 200

        def getheaders(self) -> list[tuple[str, str]]:
            return [("Content-Type", "application/json")]

        def read(self) -> bytes:
            return b'{"status":"ok"}'

    class FakeHTTPSConnection:
        def __init__(self, host: str, port: int, *, sni_host: str) -> None:
            recorded["tcp_addr"] = (host, port)
            recorded["sni_host"] = sni_host

        def request(
            self,
            method: str,
            url: str,
            body: bytes | None = None,
            headers: Mapping[str, str] = {},
        ) -> None:
            recorded["method"] = method
            recorded["path"] = url
            recorded["headers"] = dict(headers)

        def getresponse(self) -> FakeHTTPResponse:
            return FakeHTTPResponse()

        def close(self) -> None:
            pass

    http_transport = mod.HttpTransport(
        connect="127.0.0.1:18443",
        ca_file=None,
        timeout_s=5.0,
        connection_factory=lambda tcp_host, tcp_port, sni_host: FakeHTTPSConnection(
            tcp_host, tcp_port, sni_host=sni_host
        ),
    )
    status, _, body = http_transport("GET", f"https://api.{DOMAIN}/health?probe=1", {}, None)

    assert status == 200
    assert body == b'{"status":"ok"}'
    assert recorded["tcp_addr"] == ("127.0.0.1", 18443)
    assert recorded["sni_host"] == f"api.{DOMAIN}"
    assert recorded["path"] == "/health?probe=1"
    assert recorded["headers"]["Host"] == f"api.{DOMAIN}"
