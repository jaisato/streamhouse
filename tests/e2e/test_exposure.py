"""End-to-end verification of public exposure boundaries, headers, WebSockets, logs and egress."""

from __future__ import annotations

import json
import socket
import ssl
import time
from typing import Any

import httpx
import pytest
import websockets.exceptions
import websockets.sync.client

from tests.e2e.conftest import E2EStack

pytestmark = pytest.mark.e2e


def _assert_common_security_headers(
    headers: httpx.Headers, *, expected_referrer: str = "strict-origin-when-cross-origin"
) -> None:
    assert headers.get("strict-transport-security") == "max-age=31536000"
    assert headers.get("x-content-type-options") == "nosniff"
    assert headers.get("x-frame-options") == "DENY"
    assert headers.get("referrer-policy") == expected_referrer
    assert "camera=()" in headers.get("permissions-policy", "")
    assert headers.get("cross-origin-opener-policy") == "same-origin"
    assert "server" not in {k.lower() for k in headers}


def test_hidden_routes_on_api_and_root_return_404(e2e_stack: E2EStack) -> None:
    metrics_tok = e2e_stack.read_env("STREAMHOUSE_API_METRICS_TOKEN")
    bearer = {"Authorization": f"Bearer {metrics_tok}"}

    with e2e_stack.client("api") as api_client:
        assert api_client.get("/metrics", headers=bearer).status_code == 404
        assert api_client.get("/metrics/foo", headers=bearer).status_code == 404
        assert api_client.get("/ready").status_code == 404
        assert api_client.get("/ready/check").status_code == 404
        assert api_client.get("/health").status_code == 200

    with e2e_stack.client() as root_client:
        assert root_client.get("/metrics", headers=bearer).status_code == 404


def _token_body(account: str, secret_val: str) -> dict[str, str]:
    return dict(zip(("username", "password"), (account, secret_val), strict=True))


def test_airflow_public_exposure_is_read_only_and_hides_execution(e2e_stack: E2EStack) -> None:
    demo_pw = e2e_stack.read_env("AIRFLOW_DEMO_PASSWORD")
    admin_pw = e2e_stack.read_env("AIRFLOW_ADMIN_PASSWORD")

    with e2e_stack.client("airflow") as af_client:
        assert af_client.get("/execution/health").status_code == 404
        assert af_client.get("/execution/task-instances/x").status_code == 404

        demo_login = af_client.post(
            "/auth/token",
            json=_token_body("demo", demo_pw),
        )
        assert demo_login.status_code in (200, 201), demo_login.text
        demo_token = demo_login.json()["access_token"]

        dags_resp = af_client.get(
            "/api/v2/dags",
            headers={"Authorization": f"Bearer {demo_token}"},
        )
        assert dags_resp.status_code == 200
        assert int(dags_resp.json()["total_entries"]) >= 10

        admin_login = af_client.post(
            "/auth/token",
            json=_token_body("admin", admin_pw),
        )
        assert admin_login.status_code in (200, 201), admin_login.text
        admin_token = admin_login.json()["access_token"]

        trigger_resp = af_client.post(
            "/api/v2/dags/streaming_health/dagRuns",
            headers={"Authorization": f"Bearer {admin_token}"},
            json={"logical_date": None},
        )
        assert trigger_resp.status_code == 405


def test_files_domain_and_signer_identity_boundaries(e2e_stack: E2EStack) -> None:
    # Prepare one real export object and generate:
    #   (a) a valid signer URL,
    #   (b) a signer URL dated 15 min + 1 s in the past (TTL = 900s -> expired by 1s),
    #   (c) a signer URL targeting an object in the `lakehouse` bucket.
    prep_code = """
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import patch
import botocore.auth
import botocore.signers
from streamhouse.config import ApiSettings, S3Settings, load_settings
from streamhouse.storage.s3 import make_s3_client
from streamhouse.api.sharing.presign import Presigner

s3 = load_settings(S3Settings, [])
api = load_settings(ApiSettings, [])
api_s3_client = make_s3_client(s3)
probe_key = "e2e-probe/check.txt"
api_s3_client.put_object(Bucket=s3.exports_bucket, Key=probe_key, Body=b"streamhouse-e2e")

signing_pair = (
    api.signing_access_key.get_secret_value(),
    api.signing_secret_key.get_secret_value(),
)
presigner = Presigner(
    s3,
    api.public_s3_endpoint,
    ttl_s=900,
    signing=signing_pair,
)
valid_url = presigner.urls("s3://exports/e2e-probe/", ["check.txt"], expires_in=900)["check.txt"]

past_now = datetime.now(UTC) - timedelta(seconds=901)
class _PastDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return past_now if tz is not None else past_now.replace(tzinfo=None)
    @classmethod
    def utcnow(cls):
        return past_now.replace(tzinfo=None)

with (
    patch.object(botocore.signers.datetime, "datetime", _PastDatetime),
    patch.object(botocore.auth.datetime, "datetime", _PastDatetime),
):
    expired_url = presigner.urls(
        "s3://exports/e2e-probe/", ["check.txt"], expires_in=900
    )["check.txt"]

# Also sign a real lakehouse object with the signer credentials (both public host and internal S3).
lh_listing = api_s3_client.list_objects_v2(
    Bucket=s3.lakehouse_bucket, Prefix="reference/", MaxKeys=1
)
lh_key = lh_listing["Contents"][0]["Key"]
pub_signer_client = make_s3_client(
    s3.model_copy(
        update={
            "endpoint": api.public_s3_endpoint,
            "access_key": api.signing_access_key,
            "secret_key": api.signing_secret_key,
        }
    )
)
lakehouse_public_url = pub_signer_client.generate_presigned_url(
    "get_object",
    Params={"Bucket": s3.lakehouse_bucket, "Key": lh_key},
    ExpiresIn=900,
)
internal_signer_client = make_s3_client(
    s3.model_copy(
        update={
            "access_key": api.signing_access_key,
            "secret_key": api.signing_secret_key,
        }
    )
)
lakehouse_internal_url = internal_signer_client.generate_presigned_url(
    "get_object",
    Params={"Bucket": s3.lakehouse_bucket, "Key": lh_key},
    ExpiresIn=900,
)
import urllib.request, urllib.error
try:
    with urllib.request.urlopen(lakehouse_internal_url, timeout=10) as r:
        internal_status = r.status
except urllib.error.HTTPError as exc:
    internal_status = exc.code

print(json.dumps({
    "valid_url": valid_url,
    "expired_url": expired_url,
    "lakehouse_public_url": lakehouse_public_url,
    "internal_lakehouse_status": internal_status,
}))
"""
    res = e2e_stack.compose("exec", "-T", "api", "python", "-c", prep_code, timeout=60.0)
    urls: dict[str, Any] = json.loads(res.stdout.strip().splitlines()[-1])

    with e2e_stack.client("files") as files_client:
        assert files_client.get("/exports/e2e-probe/check.txt").status_code == 403
        assert files_client.put("/exports/e2e-probe/check.txt", content=b"x").status_code == 405
        assert files_client.delete("/exports/e2e-probe/check.txt").status_code == 405
        assert files_client.get("/lakehouse/reference/tariffs").status_code == 404
        assert files_client.get("/").status_code == 404

        ok_resp = files_client.signed_get(str(urls["valid_url"]))
        assert ok_resp.status_code == 200
        assert ok_resp.content == b"streamhouse-e2e"

        exp_resp = files_client.signed_get(str(urls["expired_url"]))
        assert exp_resp.status_code == 403

        # Caddy blocks non-exports buckets with 404, and SeaweedFS itself refuses signer on
        # lakehouse with 403 even inside the internal network.
        lh_resp = files_client.signed_get(str(urls["lakehouse_public_url"]))
        assert lh_resp.status_code in (403, 404)
        assert int(urls["internal_lakehouse_status"]) == 403

    # Caddy logs must never leak X-Amz-Signature (query string redacted to ?REDACTED).
    time.sleep(0.5)
    logs_res = e2e_stack.compose("logs", "--no-color", "caddy", timeout=30.0)
    assert "X-Amz-Signature" not in logs_res.stdout
    assert "?REDACTED" in logs_res.stdout


def test_security_headers_and_csp_on_all_four_hosts(e2e_stack: E2EStack) -> None:
    with e2e_stack.client() as root_client:
        r_root = root_client.get("/")
        assert r_root.status_code == 200
        _assert_common_security_headers(r_root.headers)
        root_csp = r_root.headers.get("content-security-policy", "")
        assert "default-src 'self'" in root_csp
        assert "'wasm-unsafe-eval'" in root_csp
        assert "'sha256-THxz9J9+wf7rhwR2YkXJoSZ13UCmYyC+3lNDv2+8ugA='" in root_csp
        assert "'unsafe-eval'" not in root_csp
        assert "blob:" not in root_csp
        assert f"wss://{e2e_stack.domain}" in root_csp
        assert "frame-ancestors 'none'" in root_csp

    with e2e_stack.client("api") as api_client:
        r_health = api_client.get("/health")
        assert r_health.status_code == 200
        _assert_common_security_headers(r_health.headers)
        assert r_health.headers.get("content-security-policy") == (
            "default-src 'none'; frame-ancestors 'none'"
        )

        r_docs = api_client.get("/docs")
        assert r_docs.status_code == 200
        _assert_common_security_headers(r_docs.headers)
        docs_csp = r_docs.headers.get("content-security-policy", "")
        assert "https://cdn.jsdelivr.net" in docs_csp
        assert "'sha256-" in docs_csp
        assert "swagger-ui-dist@5.34.1" in r_docs.text

    with e2e_stack.client("airflow") as af_client:
        r_af = af_client.get("/api/v2/monitor/health")
        assert r_af.status_code == 200
        _assert_common_security_headers(r_af.headers)
        assert "frame-ancestors 'none'" in r_af.headers.get("content-security-policy", "")

    with e2e_stack.client("files") as files_client:
        r_files = files_client.get("/exports/unsigned")
        assert r_files.status_code == 403
        _assert_common_security_headers(r_files.headers, expected_referrer="no-referrer")
        assert r_files.headers.get("content-security-policy") == (
            "default-src 'none'; frame-ancestors 'none'"
        )


def test_foreign_websocket_origin_is_rejected_with_403(e2e_stack: E2EStack) -> None:
    ssl_ctx = ssl.create_default_context(cafile=str(e2e_stack.ca_cert))
    ws_uri = f"wss://{e2e_stack.domain}:{e2e_stack.port}/_stcore/stream"
    sock = socket.create_connection(("127.0.0.1", e2e_stack.port), timeout=10.0)

    with (
        pytest.raises(websockets.exceptions.InvalidStatus) as exc_info,
        websockets.sync.client.connect(
            ws_uri,
            sock=sock,
            ssl=ssl_ctx,
            server_hostname=e2e_stack.domain,
            origin=websockets.Origin("https://evil.example"),
            open_timeout=10.0,
        ),
    ):
        pass
    assert exc_info.value.response.status_code == 403


def test_internal_containers_have_no_internet_egress(e2e_stack: E2EStack) -> None:
    probe = (
        "import socket, urllib.request\n"
        "ok = False\n"
        "try:\n"
        "    urllib.request.urlopen('https://example.com', timeout=4)\n"
        "    ok = True\n"
        "except Exception:\n"
        "    pass\n"
        "try:\n"
        "    s = socket.create_connection(('1.1.1.1', 443), timeout=3)\n"
        "    s.close()\n"
        "    ok = True\n"
        "except OSError:\n"
        "    pass\n"
        "assert not ok, 'unexpected external egress from internal network'\n"
        "print('isolated')\n"
    )
    res = e2e_stack.compose("exec", "-T", "api", "python", "-c", probe, timeout=20.0)
    assert res.stdout.strip().splitlines()[-1] == "isolated"


#: Master, volume server and filer (HTTP, then gRPC), then Iceberg and Lance of the S3 gateway.
OBJECTSTORE_INTERNAL_PORTS = (8888, 9333, 8080, 18888, 19333, 18080, 8181, 9101)

_OBJECTSTORE_PROBE = """
import json, socket, urllib.error, urllib.request
outcomes = {}
for port in PORTS:
    try:
        socket.create_connection(("objectstore", port), timeout=3).close()
        outcomes[port] = "open"
    except OSError as exc:
        outcomes[port] = type(exc).__name__
try:
    urllib.request.urlopen("http://objectstore:8333/", timeout=10)
    s3_status = 200
except urllib.error.HTTPError as exc:
    s3_status = exc.code
except OSError as exc:  # URLError, a refused connection or a timeout: keep it for the assertion
    s3_status = f"{type(exc).__name__}: {exc}"
print(json.dumps({"ports": outcomes, "s3_status": s3_status}))
"""


def test_only_the_s3_gateway_of_the_object_store_answers_other_containers(
    e2e_stack: E2EStack,
) -> None:
    # Master, volume server and filer answer without credentials, so they only listen on the
    # loopback of their container: from another one, nothing is there to accept the connection.
    probe = f"PORTS = {OBJECTSTORE_INTERNAL_PORTS!r}\n{_OBJECTSTORE_PROBE}"
    res = e2e_stack.compose("exec", "-T", "api", "python", "-c", probe, timeout=60.0)
    seen = json.loads(res.stdout.strip().splitlines()[-1])

    assert seen["ports"] == {
        str(port): "ConnectionRefusedError" for port in OBJECTSTORE_INTERNAL_PORTS
    }
    assert seen["s3_status"] == 403

    # The gRPC port of the gateway stays open, and refuses administration from outside it. An
    # empty gRPC message is five zero bytes: no compression, zero length.
    grpc_call = e2e_stack.compose(
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "--entrypoint",
        "curl",
        "objectstore-init",
        "-s",
        "-m",
        "5",
        "--http2-prior-knowledge",
        "-X",
        "POST",
        "-H",
        "content-type: application/grpc",
        "-H",
        "te: trailers",
        "--data-binary",
        "@-",
        "-D",
        "-",
        "-o",
        "/dev/null",
        "http://objectstore:18333/messaging_pb.SeaweedS3IamCache/ListPolicies",
        input_text="\x00" * 5,
        # Creating and removing a throwaway container can exceed a minute on a loaded machine;
        # the probe itself takes seconds.
        timeout=180.0,
    )
    assert "grpc-status: 16" in grpc_call.stdout
