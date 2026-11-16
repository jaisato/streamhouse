"""Unit tests for ``deploy/caddy/entrypoint.sh`` webhook origin derivation."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ENTRYPOINT = ROOT / "deploy" / "caddy" / "entrypoint.sh"


def _run_entrypoint(tmp_path: Path, webhook_url: str | None) -> tuple[int, str, str]:
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir(exist_ok=True)
    caddy_bin = fake_bin / "caddy"
    caddy_bin.write_text(
        "#!/bin/sh\n"
        'printf "UPSTREAM=%s ARGS=%s\\n" "${STREAMHOUSE_ALERTS_WEBHOOK_UPSTREAM:-}" "$*"\n',
        encoding="utf-8",
    )
    caddy_bin.chmod(0o755)

    env = {"PATH": f"{fake_bin}{os.pathsep}/usr/bin{os.pathsep}/bin"}
    if webhook_url is not None:
        env["STREAMHOUSE_ALERTS_WEBHOOK_URL"] = webhook_url

    res = subprocess.run(
        ["/bin/sh", str(ENTRYPOINT), "run", "--config", "/etc/caddy/Caddyfile"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    return res.returncode, res.stdout, res.stderr


def test_empty_webhook_url_exports_empty_upstream_and_execs_caddy(tmp_path: Path) -> None:
    code, out, err = _run_entrypoint(tmp_path, None)
    assert code == 0, err
    assert out == "UPSTREAM= ARGS=run --config /etc/caddy/Caddyfile\n"


@pytest.mark.parametrize(
    ("webhook_url", "expected_upstream"),
    [
        ("https://hooks.example.test/services/T1/B2/secret?chan=ops", "https://hooks.example.test"),
        ("https://hooks.example.test:8443/alerts", "https://hooks.example.test:8443"),
        ("https://hooks.example.test", "https://hooks.example.test"),
        ("https://hooks.example.test?token=abc", "https://hooks.example.test"),
    ],
)
def test_https_webhook_url_extracts_only_scheme_and_authority(
    tmp_path: Path, webhook_url: str, expected_upstream: str
) -> None:
    code, out, err = _run_entrypoint(tmp_path, webhook_url)
    assert code == 0, err
    assert out == f"UPSTREAM={expected_upstream} ARGS=run --config /etc/caddy/Caddyfile\n"


@pytest.mark.parametrize(
    "bad_url",
    [
        "http://hooks.example.test/alerts",
        "ftp://hooks.example.test/alerts",
        "https:///missing-host",
        "https://user:pw@hooks.example.test/alerts",
        "https://hooks.example.test:bad path/alerts",
    ],
)
def test_invalid_webhook_url_exits_2_without_printing_secret_path(
    tmp_path: Path, bad_url: str
) -> None:
    code, out, err = _run_entrypoint(tmp_path, f"{bad_url}/top-secret-token")
    assert code == 2
    assert out == ""
    assert "STREAMHOUSE_ALERTS_WEBHOOK_URL" in err
    assert "top-secret-token" not in err
