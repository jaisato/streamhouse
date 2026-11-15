"""Shared fixtures and helpers for the isolated local production e2e suite."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from tests.e2e.client import E2EClient

REPO_ROOT = Path(__file__).resolve().parents[2]

_AIRFLOW_INTERNAL_PY = """
import json, os, sys, urllib.error, urllib.request

req_spec = json.loads(sys.stdin.read())
base = "http://127.0.0.1:8080"
login_body = json.dumps({
    "username": "admin",
    "password": os.environ["AIRFLOW_ADMIN_PASS_E2E"],
}).encode("utf-8")
login_req = urllib.request.Request(
    f"{base}/auth/token",
    data=login_body,
    headers={"Content-Type": "application/json"},
    method="POST",
)
with urllib.request.urlopen(login_req, timeout=15) as resp:
    token = json.loads(resp.read().decode("utf-8"))["access_token"]

payload = req_spec.get("payload")
data = None if payload is None else json.dumps(payload).encode("utf-8")
headers = {"Authorization": f"Bearer {token}"}
if data is not None:
    headers["Content-Type"] = "application/json"

api_req = urllib.request.Request(
    f"{base}{req_spec['path']}",
    data=data,
    headers=headers,
    method=req_spec["method"],
)
try:
    with urllib.request.urlopen(api_req, timeout=30) as resp:
        raw = resp.read().decode("utf-8")
        print(json.dumps({"status": resp.status, "body": json.loads(raw) if raw else None}))
except urllib.error.HTTPError as exc:
    raw = exc.read().decode("utf-8", errors="replace")
    try:
        parsed = json.loads(raw)
    except Exception:
        parsed = raw
    print(json.dumps({"status": exc.code, "body": parsed}))
"""


@dataclass(frozen=True)
class E2EStack:
    """Handle to the deployed ``streamhouse-e2e`` stack created by ``make e2e``."""

    deploy_root: Path
    env_file: Path
    ca_cert: Path
    domain: str
    port: int
    project: str
    compose_extra: Path

    def host_for(self, subdomain: str = "") -> str:
        return f"{subdomain}.{self.domain}" if subdomain else self.domain

    def client(self, subdomain: str = "", *, timeout: float = 30.0) -> E2EClient:
        return E2EClient(
            self.host_for(subdomain),
            port=self.port,
            ca=self.ca_cert,
            timeout=timeout,
        )

    def read_env(self, key: str) -> str:
        for raw_line in self.env_file.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, _, val = line.partition("=")
            if k == key:
                if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
                    return val[1:-1]
                return val
        raise KeyError(f"{key} not found in {self.env_file}")

    def compose(
        self,
        *args: str,
        timeout: float = 300.0,
        check: bool = True,
        input_text: str | None = None,
        extra_env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        script = self.deploy_root / "current" / "deploy" / "scripts" / "compose.sh"
        env = {
            **os.environ,
            "STREAMHOUSE_DEPLOY_ROOT": str(self.deploy_root),
            "COMPOSE_PROJECT_NAME": self.project,
            "STREAMHOUSE_COMPOSE_EXTRA": str(self.compose_extra),
            "HTTP_PROXY": "",
            "HTTPS_PROXY": "",
            "http_proxy": "",
            "https_proxy": "",
        }
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            [str(script), *args],
            input=input_text,
            text=True,
            capture_output=True,
            timeout=timeout,
            check=check,
            env=env,
        )

    def create_api_key(
        self,
        *,
        role: str,
        subject: str | None = None,
        label: str = "e2e",
    ) -> str:
        cmd = ["exec", "-T", "api", "streamhouse", "api", "keys", "create", "--role", role]
        if subject is not None:
            cmd.extend(["--subject", subject])
        if label:
            cmd.extend(["--label", label])
        res = self.compose(*cmd, timeout=30.0)
        return res.stdout.strip().splitlines()[-1].strip()

    def airflow_admin_api(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, Any]:
        admin_pw = self.read_env("AIRFLOW_ADMIN_PASSWORD")
        spec = json.dumps({"method": method, "path": path, "payload": payload})
        res = self.compose(
            "exec",
            "-T",
            "-e",
            f"AIRFLOW_ADMIN_PASS_E2E={admin_pw}",
            "airflow-apiserver",
            "python",
            "-c",
            _AIRFLOW_INTERNAL_PY,
            input_text=spec,
            timeout=60.0,
        )
        out = json.loads(res.stdout.strip().splitlines()[-1])
        return int(out["status"]), out["body"]

    def wait_no_active_dag_runs(self, dag_id: str, *, timeout_s: float = 240.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            status, body = self.airflow_admin_api(
                "GET", f"/api/v2/dags/{dag_id}/dagRuns?limit=20&order_by=-run_after"
            )
            assert status == 200, f"unexpected Airflow status {status} listing {dag_id}"
            active = [
                r for r in body.get("dag_runs", []) if r.get("state") in ("queued", "running")
            ]
            if not active:
                return
            time.sleep(2.0)
        raise AssertionError(f"DAG {dag_id} still had active runs after {timeout_s}s")

    def trigger_and_wait_dag(
        self,
        dag_id: str,
        *,
        conf: dict[str, Any] | None = None,
        timeout_s: float = 360.0,
    ) -> dict[str, Any]:
        status, _ = self.airflow_admin_api("PATCH", f"/api/v2/dags/{dag_id}", {"is_paused": False})
        assert status == 200, f"failed to unpause {dag_id}: {status}"
        self.wait_no_active_dag_runs(dag_id, timeout_s=timeout_s)

        status, created = self.airflow_admin_api(
            "POST",
            f"/api/v2/dags/{dag_id}/dagRuns",
            {"logical_date": None, "conf": conf or {}},
        )
        assert status == 200, f"failed to trigger {dag_id}: {status} {created}"
        dag_run_id = str(created["dag_run_id"])

        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            poll_status, run_body = self.airflow_admin_api(
                "GET", f"/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}"
            )
            assert poll_status == 200
            state = run_body.get("state")
            if state == "success":
                return dict(run_body)
            if state == "failed":
                raise AssertionError(f"DAG {dag_id} ({dag_run_id}) failed: {run_body}")
            time.sleep(2.0)
        raise AssertionError(f"DAG {dag_id} ({dag_run_id}) timed out after {timeout_s}s")


@pytest.fixture(scope="session")
def e2e_stack() -> E2EStack:
    default_scratch = Path(tempfile.gettempdir()) / "streamhouse-e2e"
    scratch = Path(os.environ.get("E2E_SCRATCH", str(default_scratch)))
    deploy_root = Path(os.environ.get("E2E_DEPLOY_ROOT", str(scratch / "deploy-root")))
    env_file = Path(os.environ.get("E2E_ENV_FILE", str(deploy_root / ".env")))
    ca_cert = Path(os.environ.get("E2E_CA_CERT", str(scratch / "caddy-root.crt")))
    domain = os.environ.get("E2E_DOMAIN", "streamhouse.localhost")
    port = int(os.environ.get("E2E_PORT", "18443"))
    project = os.environ.get("COMPOSE_PROJECT_NAME", "streamhouse-e2e")
    compose_extra = Path(os.environ.get("E2E_COMPOSE_EXTRA", str(REPO_ROOT / "compose.e2e.yaml")))

    if not deploy_root.is_dir() or not env_file.is_file() or not ca_cert.is_file():
        pytest.skip(
            "stack e2e no disponible; ejecuta `make e2e` para levantarlo y pasar esta suite"
        )

    return E2EStack(
        deploy_root=deploy_root,
        env_file=env_file,
        ca_cert=ca_cert,
        domain=domain,
        port=port,
        project=project,
        compose_extra=compose_extra,
    )
