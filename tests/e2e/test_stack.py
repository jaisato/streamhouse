"""End-to-end functional flow across ingestion, Airflow Docker tasks, Gold, quality and exports."""

from __future__ import annotations

import hashlib
import json
import time
from datetime import UTC, datetime, timedelta

import pytest

from tests.e2e.conftest import E2EStack

pytestmark = pytest.mark.e2e


_TRACKED_QUERIES = ("bronze", "silver", "charging_sessions")


def _driver_state(stack: E2EStack) -> dict[str, tuple[int, bool]] | None:
    """Return ``{query_name: (batch_id, is_busy)}`` when ``/health`` is 200, else ``None``."""
    read_token = stack.read_env("STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN")
    probe = (
        "import json, os, urllib.request\n"
        "hdr = {'Authorization': 'Bearer ' + os.environ['CTRL_READ_TOK']}\n"
        "with urllib.request.urlopen(\n"
        "    urllib.request.Request('http://streaming:8090/health', headers=hdr), timeout=5\n"
        ") as rh:\n"
        "    health = json.loads(rh.read().decode('utf-8'))\n"
        "with urllib.request.urlopen(\n"
        "    urllib.request.Request('http://streaming:8090/queries', headers=hdr), timeout=5\n"
        ") as rq:\n"
        "    queries = json.loads(rq.read().decode('utf-8'))\n"
        "print(json.dumps({'health': health, 'queries': queries}))\n"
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
        check=False,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return None
    payload = json.loads(res.stdout.strip().splitlines()[-1])
    health = payload.get("health")
    q_resp = payload.get("queries")
    if not isinstance(health, dict) or health.get("status") != "ok":
        return None
    q_map = q_resp.get("queries") if isinstance(q_resp, dict) else None
    if not isinstance(q_map, dict) or not q_map:
        return None
    out: dict[str, tuple[int, bool]] = {}
    for name, info in q_map.items():
        if not isinstance(info, dict) or info.get("healthy") is False:
            return None
        bid = info.get("batch_id")
        st = info.get("status")
        busy = bool(
            isinstance(st, dict) and (st.get("is_trigger_active") or st.get("is_data_available"))
        )
        out[str(name)] = (int(bid) if isinstance(bid, int) else -1, busy)
    return out


def _wait_driver_ready(stack: E2EStack, *, timeout_s: float = 120.0) -> dict[str, tuple[int, bool]]:
    """Wait until the streaming driver reports ``ok`` and return query states."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        current = _driver_state(stack)
        if current is not None and all(q in current for q in _TRACKED_QUERIES):
            return current
        time.sleep(3.0)
    raise AssertionError(f"streaming driver was not healthy within {timeout_s}s")


def _wait_ingest_settled(
    stack: E2EStack,
    *,
    before_emit: dict[str, tuple[int, bool]],
    post_emit: dict[str, tuple[int, bool]],
    timeout_s: float = 150.0,
) -> None:
    """Wait until emitted events are ingested in both steady and pre-burst-quiet windows."""
    deadline = time.monotonic() + timeout_s
    idle_streak = 0
    while time.monotonic() < deadline:
        current = _driver_state(stack)
        if current is not None and all(
            current.get(q, (-1, True))[0] >= before_emit[q][0] + 1 for q in _TRACKED_QUERIES
        ):
            if all(current[q][0] >= post_emit[q][0] + 2 for q in _TRACKED_QUERIES):
                return
            if all(not current[q][1] for q in _TRACKED_QUERIES):
                idle_streak += 1
                if idle_streak >= 3:
                    return
            else:
                idle_streak = 0
        else:
            idle_streak = 0
        time.sleep(3.0)
    raise AssertionError(f"streaming ingestion did not settle within {timeout_s}s")


def _pick_driver_with_sessions(stack: E2EStack) -> str:
    """Return a driver_pseudo_id present in aggregates/charging_sessions."""
    code = (
        "from streamhouse.config import S3Settings, load_settings\n"
        "from streamhouse.lakehouse.duck import connect\n"
        "s3 = load_settings(S3Settings, [])\n"
        "con = connect(s3)\n"
        "row = con.execute(\n"
        '    "SELECT driver_pseudo_id, count(*) AS n "\n'
        "    \"FROM delta_scan('s3://lakehouse/aggregates/charging_sessions') \"\n"
        '    "WHERE driver_pseudo_id IS NOT NULL "\n'
        '    "GROUP BY 1 ORDER BY n DESC, driver_pseudo_id ASC LIMIT 1"\n'
        ").fetchone()\n"
        "assert row is not None, 'no driver found in charging_sessions'\n"
        "print(row[0])\n"
    )
    res = stack.compose("exec", "-T", "api", "python", "-c", code, timeout=60.0)
    return res.stdout.strip().splitlines()[-1].strip()


def _gold_session_rows(stack: E2EStack) -> int:
    """Count rows in ``s3://lakehouse/gold/fact_charging_session.parquet``."""
    code = (
        "from streamhouse.config import S3Settings, load_settings\n"
        "from streamhouse.lakehouse.duck import connect\n"
        "s3 = load_settings(S3Settings, [])\n"
        "con = connect(s3)\n"
        "row = con.execute(\n"
        "    \"SELECT count(*) FROM read_parquet('s3://lakehouse/gold/fact_charging_session.parquet')\"\n"
        ").fetchone()\n"
        "print(int(row[0]))\n"
    )
    res = stack.compose("exec", "-T", "api", "python", "-c", code, timeout=60.0)
    return int(res.stdout.strip().splitlines()[-1].strip())


def test_full_production_stack_flow(e2e_stack: E2EStack) -> None:
    """Verify ingestion, reconciliation, Gold, GX + Art. 10, sweep, API, presigned S3 and UI."""
    run_id = f"e2e-{int(time.time())}"
    producer_id = "e2e-verifier"

    # 1. Emit >= 2,000 events under an isolated producer_id and run_id.
    before_emit = _wait_driver_ready(e2e_stack)
    prod_res = e2e_stack.compose(
        "run",
        "--rm",
        "-T",
        "--no-deps",
        "-e",
        f"STREAMHOUSE_PRODUCER_PRODUCER_ID={producer_id}",
        "producer",
        "produce",
        "--rate",
        "220",
        "--duration",
        "11",
        "--faults",
        "/app/config/faults-steady.yaml",
        "--no-reference",
        "--manifest",
        "s3://lakehouse/manifests",
        "--run-id",
        run_id,
        timeout=120.0,
    )
    summary_lines = [
        json.loads(line)
        for line in prod_res.stdout.splitlines()
        if line.strip().startswith("{") and '"delivered"' in line and '"event"' not in line
    ]
    assert summary_lines, f"producer printed no summary JSON: {prod_res.stdout}"
    delivered = int(summary_lines[-1]["delivered"])
    assert delivered >= 2_000, f"expected >= 2000 events, got {delivered}"

    # 2. Wait for Bronze/Silver/Sessions to ingest the emitted events, then run backfill.
    post_emit = _wait_driver_ready(e2e_stack)
    _wait_ingest_settled(e2e_stack, before_emit=before_emit, post_emit=post_emit)
    e2e_stack.trigger_and_wait_dag("streaming_backfill")

    # 3. Reconcile the exact producer run via the hardened StreamhouseDockerOperator DAG.
    rec_run = e2e_stack.trigger_and_wait_dag(
        "lakehouse_reconcile",
        conf={"run_id": run_id, "producer_id": producer_id},
    )
    rec_run_id = str(rec_run["dag_run_id"])
    xcom_status, xcom_body = e2e_stack.airflow_admin_api(
        "GET",
        f"/api/v2/dags/lakehouse_reconcile/dagRuns/{rec_run_id}"
        "/taskInstances/reconcile_run/xcomEntries/return_value",
    )
    assert xcom_status == 200, f"missing reconcile XCom: {xcom_status} {xcom_body}"
    raw_val = xcom_body.get("value")
    rec_payload = json.loads(raw_val) if isinstance(raw_val, str) else raw_val
    assert rec_payload["ok"] is True, f"reconciliation failed: {rec_payload}"
    assert rec_payload["missing"] == []
    assert rec_payload["duplicated"] == []

    # 4. Ensure silver_to_gold_dbt succeeds and fact_charging_session is non-empty.
    e2e_stack.trigger_and_wait_dag("silver_to_gold_dbt")
    assert _gold_session_rows(e2e_stack) > 0

    # 5. Run quality_gx and art10_bias_report on today's UTC partition (via tomorrow's logical
    # date in `airflow tasks test`, plus a DAG run of art10_bias_report) and portability_sweep.
    tomorrow = (datetime.now(UTC).date() + timedelta(days=1)).isoformat()
    today = datetime.now(UTC).date().isoformat()

    gx_res = e2e_stack.compose(
        "exec",
        "-T",
        "airflow-scheduler",
        "airflow",
        "tasks",
        "test",
        "quality_gx",
        "validate_layers",
        tomorrow,
        timeout=360.0,
    )
    assert gx_res.returncode == 0

    art10_test_res = e2e_stack.compose(
        "exec",
        "-T",
        "airflow-scheduler",
        "airflow",
        "tasks",
        "test",
        "art10_bias_report",
        "art10_report",
        tomorrow,
        timeout=300.0,
    )
    assert art10_test_res.returncode == 0
    e2e_stack.trigger_and_wait_dag("art10_bias_report")

    # 6. Trigger portability_sweep (all 5 DockerOperator tasks verified green!).
    e2e_stack.trigger_and_wait_dag("portability_sweep")

    # Verify zero leftover one-off task containers remain.
    ps_tasks = e2e_stack.compose(
        "exec",
        "-T",
        "airflow-scheduler",
        "python",
        "-c",
        (
            "import urllib.request, json\n"
            "with urllib.request.urlopen("
            "'http://docker-socket-proxy:2375/containers/json?all=1', timeout=5) as r:\n"
            "    items = json.loads(r.read().decode())\n"
            "tasks = [c for c in items if 'org.streamhouse.task' in (c.get('Labels') or {})]\n"
            "print(len(tasks))\n"
        ),
    )
    assert int(ps_tasks.stdout.strip().splitlines()[-1]) == 0

    # 7. Root domain: dashboard health + /quality/ redirect and Data Docs / Art. 10 serving.
    with e2e_stack.client() as root_client:
        st_health = root_client.get("/_stcore/health")
        assert st_health.status_code == 200

        qual_redir = root_client.get("/quality/")
        assert qual_redir.status_code == 307
        assert qual_redir.headers["location"].endswith("/quality/data_docs/index.html")

        qual_index = root_client.get("/quality/data_docs/index.html")
        assert qual_index.status_code == 200
        assert "text/html" in qual_index.headers.get("content-type", "")

        art10_md = root_client.get(f"/quality/art10/date={today}/report.md")
        assert art10_md.status_code == 200

    # 8. Holder API key -> /me/sessions 200 via api. and Parquet export downloaded via files.
    holder_id = _pick_driver_with_sessions(e2e_stack)
    holder_key = e2e_stack.create_api_key(role="holder", subject=holder_id, label="e2e-stack")
    auth_headers = {"Authorization": f"Bearer {holder_key}"}

    with e2e_stack.client("api") as api_client:
        sess_resp = api_client.get("/me/sessions?freshness=live", headers=auth_headers)
        assert sess_resp.status_code == 200
        sess_json = sess_resp.json()
        assert "data" in sess_json

        exp_req = api_client.post(
            "/me/exports",
            headers=auth_headers,
            json={"format": "parquet", "types": ["sessions"]},
        )
        assert exp_req.status_code == 202, exp_req.text
        export_id = exp_req.json()["id"]

        deadline = time.monotonic() + 90.0
        export_view = None
        while time.monotonic() < deadline:
            poll = api_client.get(f"/me/exports/{export_id}", headers=auth_headers)
            assert poll.status_code == 200
            body = poll.json()
            if body["status"] == "succeeded":
                export_view = body
                break
            assert body["status"] in ("pending", "running"), f"unexpected export state: {body}"
            time.sleep(1.5)

        assert export_view is not None, f"export {export_id} did not finish in 90s"
        signed_url = str(export_view["files"]["sessions"])
        expected_prefix = f"https://{e2e_stack.host_for('files')}/exports/"
        assert signed_url.startswith(expected_prefix), signed_url
        expected_sha256 = str(export_view["manifest"]["types"]["sessions"]["sha256"])

        dl = api_client.signed_get(signed_url)
        assert dl.status_code == 200, f"presigned download failed: {dl.status_code} {dl.text}"
        actual_sha256 = hashlib.sha256(dl.content).hexdigest()
        assert actual_sha256 == expected_sha256
