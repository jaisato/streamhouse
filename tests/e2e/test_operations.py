"""End-to-end tests of operational abuse limits: in-flight slots, export quota and IP 401s."""

from __future__ import annotations

import json
import secrets
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from tests.e2e.conftest import E2EStack

pytestmark = pytest.mark.e2e


def test_key_holds_at_most_two_requests_in_flight(e2e_stack: E2EStack) -> None:
    """30 concurrent requests with 1 key: <= 2 enter and the rest receive 429 too_many_in_flight."""
    holder_subject = secrets.token_hex(32)
    key = e2e_stack.create_api_key(role="holder", subject=holder_subject, label="e2e-inflight")
    headers = {"Authorization": f"Bearer {key}"}

    # Ensure silver/meter_values is initialised on S3 before launching the burst, then let the
    # 120/min (burst 30) rate-limit bucket refill back to 30 tokens.
    ready_deadline = time.monotonic() + 60.0
    with e2e_stack.client("api", timeout=30.0) as warmup_client:
        while time.monotonic() < ready_deadline:
            probe = warmup_client.get(
                "/me/data?type=meter_values&freshness=live&limit=1", headers=headers
            )
            if probe.status_code == 200:
                break
            time.sleep(2.0)
        else:
            raise AssertionError("silver/meter_values did not become readable within 60s")
    time.sleep(1.0)

    n_workers = 30
    ready_barrier = threading.Barrier(n_workers)
    hold_barrier = threading.Event()

    def worker(_idx: int) -> tuple[int, str, str]:
        with e2e_stack.client("api", timeout=30.0) as client:
            # Warm TLS session on loopback so all 30 requests hit the API simultaneously.
            warm = client.get("/health")
            assert warm.status_code == 200
            ready_barrier.wait(timeout=15.0)
            with client.stream_get(
                "/me/data?type=meter_values&freshness=live&limit=1000",
                headers=headers,
            ) as resp:
                status = resp.status_code
                retry_after = resp.headers.get("retry-after", "")
                if status == 200:
                    # Keep the response stream open briefly while siblings arrive.
                    hold_barrier.wait(timeout=0.35)
                raw = resp.read()
                err_code = ""
                if status != 200 and raw:
                    err_code = str(json.loads(raw.decode("utf-8")).get("error", ""))
                return status, err_code, retry_after

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        futures = [pool.submit(worker, i) for i in range(n_workers)]
        results = [f.result(timeout=45.0) for f in futures]

    hold_barrier.set()
    ok_count = sum(1 for status, _, _ in results if status == 200)
    throttled = [(status, code, ra) for status, code, ra in results if status == 429]

    assert 1 <= ok_count <= 2, f"expected 1..2 200 responses, got {ok_count}: {results}"
    assert len(throttled) == n_workers - ok_count
    assert all(code == "too_many_in_flight" for _, code, _ in throttled), throttled
    assert all(ra == "1" for _, _, ra in throttled), throttled

    # Wait 0.6s for 1 rate-limit token (120/min) and confirm both in-flight slots were released.
    time.sleep(0.6)
    with e2e_stack.client("api") as check_client:
        after = check_client.get("/me/sessions?freshness=live", headers=headers)
        assert after.status_code == 200


def test_eleventh_export_in_a_day_returns_409_quota_exceeded(e2e_stack: E2EStack) -> None:
    """10 completed exports in 24h succeed; the 11th returns 409 export_quota_exceeded."""
    holder_subject = secrets.token_hex(32)
    key = e2e_stack.create_api_key(role="holder", subject=holder_subject, label="e2e-quota")
    headers = {"Authorization": f"Bearer {key}"}

    with e2e_stack.client("api", timeout=30.0) as api_client:
        for batch_start in range(0, 10, 2):
            ids: list[str] = []
            for _ in range(2):
                created = api_client.post(
                    "/me/exports",
                    headers=headers,
                    json={"format": "parquet", "types": ["sessions"]},
                )
                assert created.status_code == 202, f"export >= {batch_start} failed: {created.text}"
                ids.append(str(created.json()["id"]))

            deadline = time.monotonic() + 60.0
            pending = set(ids)
            time.sleep(2.0)
            while pending and time.monotonic() < deadline:
                for exp_id in list(pending):
                    poll = api_client.get(f"/me/exports/{exp_id}", headers=headers)
                    assert poll.status_code == 200
                    st = poll.json()["status"]
                    if st == "succeeded":
                        pending.remove(exp_id)
                    else:
                        assert st in ("pending", "running"), f"unexpected state {st}"
                if pending:
                    time.sleep(2.0)
            assert not pending, f"exports {pending} did not finish within 60s"

        eleventh = api_client.post(
            "/me/exports",
            headers=headers,
            json={"format": "parquet", "types": ["sessions"]},
        )
        assert eleventh.status_code == 409, eleventh.text
        body = eleventh.json()
        assert body["error"] == "export_quota_exceeded"
        assert int(eleventh.headers["retry-after"]) > 0


def _driver_health(stack: E2EStack) -> dict[str, Any]:
    """The body of the driver's ``/health``, read from the dashboard as ``_driver_state`` does."""
    read_token = stack.read_env("STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN")
    probe = (
        "import os, urllib.error, urllib.request\n"
        "hdr = {'Authorization': 'Bearer ' + os.environ['CTRL_READ_TOK']}\n"
        "req = urllib.request.Request('http://streaming:8090/health', headers=hdr)\n"
        "try:\n"
        "    with urllib.request.urlopen(req, timeout=5) as rh:\n"
        "        raw = rh.read()\n"
        "except urllib.error.HTTPError as err:\n"
        "    raw = err.read()\n"
        "print(raw.decode('utf-8'))\n"
    )
    res = stack.compose(
        "exec",
        "-T",
        "-e",
        f"CTRL_READ_TOK={read_token}",
        "dashboard",
        "python",
        "-c",
        probe,
        timeout=60.0,
    )
    body = json.loads(res.stdout.strip().splitlines()[-1])
    assert isinstance(body, dict), res.stdout
    return body


def test_driver_health_reports_the_host_disk_and_the_backup_age(e2e_stack: E2EStack) -> None:
    """``/health.host`` has the disk use and, with no backup yet, the state directory's age."""
    host = _driver_health(e2e_stack)["host"]

    assert 0 < host["disk"]["used_percent"] < 100
    # No nightly backup runs in the e2e stack: the age counts from when the deploy created the
    # state directory that production mounts read-only into the driver.
    assert 0 <= host["backup"]["last_success_age_s"] < 86_400


def test_z_eleven_bad_keys_throttle_client_ip_only(e2e_stack: E2EStack) -> None:
    """10 bad keys return 401; the 11th returns 429 for that IP (via Caddy) and no other IP."""
    holder_subject = secrets.token_hex(32)
    good_key = e2e_stack.create_api_key(role="holder", subject=holder_subject, label="e2e-ip")

    try:
        with e2e_stack.client("api") as api_client:
            for i in range(10):
                bad = f"shk_{i:016x}_{'a' * 48}"
                r = api_client.get("/me", headers={"Authorization": f"Bearer {bad}"})
                assert r.status_code == 401, f"attempt {i + 1}: expected 401, got {r.status_code}"

            bad_11 = f"shk_{10:016x}_{'b' * 48}"
            r11 = api_client.get("/me", headers={"Authorization": f"Bearer {bad_11}"})
            assert r11.status_code == 429
            assert r11.json()["error"] == "rate_limited"
            assert int(r11.headers["retry-after"]) >= 1

            # Even a valid key from the same throttled client IP receives 429 (no key oracle).
            r_good_same_ip = api_client.get("/me", headers={"Authorization": f"Bearer {good_key}"})
            assert r_good_same_ip.status_code == 429
            assert r_good_same_ip.json()["error"] == "rate_limited"

            # Meanwhile, another source IP (dashboard container on the internal network) gets 200.
            other_ip_res = e2e_stack.compose(
                "exec",
                "-T",
                "-e",
                f"GOOD_KEY_E2E={good_key}",
                "dashboard",
                "python",
                "-c",
                (
                    "import os, urllib.request\n"
                    "req = urllib.request.Request(\n"
                    "    'http://api:8000/me',\n"
                    "    headers={'Authorization': 'Bearer ' + os.environ['GOOD_KEY_E2E']},\n"
                    ")\n"
                    "with urllib.request.urlopen(req, timeout=5) as r:\n"
                    "    print(r.status)\n"
                ),
            )
            assert int(other_ip_res.stdout.strip().splitlines()[-1]) == 200
    finally:
        # Let 1 token refill in the 20/min IP bucket (3s) so subsequent callers are unaffected.
        time.sleep(3.2)
