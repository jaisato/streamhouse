"""Static checks of ``deploy/caddy/Caddyfile`` (runtime syntax checked by ``caddy validate``).

Verifies the four public sites, the ACME/internal TLS switch, common security headers, query-string
redaction in JSON access logs, absence of a global response write timeout, blocked internal paths
(``/metrics*``, ``/ready``, ``/execution/*``), read-only Airflow proxy rules, restricted ``files.``
bucket/method rules, foreign-Origin WebSocket rejection, ``/quality/*`` routing, and the dashboard
CSP.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CADDYFILE = ROOT / "deploy" / "caddy" / "Caddyfile"

SITE_NAMES = (
    "{$STREAMHOUSE_DOMAIN}",
    "api.{$STREAMHOUSE_DOMAIN}",
    "airflow.{$STREAMHOUSE_DOMAIN}",
    "files.{$STREAMHOUSE_DOMAIN}",
)


def _read_caddyfile() -> str:
    return CADDYFILE.read_text(encoding="utf-8")


def _extract_top_block(text: str, header: str) -> str:
    """Return the body inside ``<header> { ... }`` matching balanced braces."""
    pattern = re.compile(r"^\s*" + re.escape(header) + r"\s*\{", re.MULTILINE)
    match = pattern.search(text)
    assert match is not None, f"bloque no encontrado: {header}"
    depth = 1
    pos = match.end()
    start = pos
    while pos < len(text) and depth > 0:
        char = text[pos]
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
        pos += 1
    assert depth == 0, f"llaves sin cerrar en {header}"
    return text[start : pos - 1]


def test_global_block_sets_protocols_timeouts_and_no_write_timeout() -> None:
    text = _read_caddyfile()
    global_block = _extract_top_block(text, "")

    assert "email {$ACME_EMAIL}" in global_block
    assert "protocols h1 h2" in global_block
    assert "read_header 10s" in global_block
    assert "read_body 30s" in global_block
    assert "idle 2m" in global_block
    assert "max_header_size 16KB" in global_block
    # A response write timeout would cut large export downloads and dashboard WebSockets.
    assert not re.search(r"^\s*write\s+", global_block, re.MULTILINE)


def test_common_snippet_switches_tls_sets_headers_caps_body_and_redacts_query_strings() -> None:
    text = _read_caddyfile()
    tls_acme = _extract_top_block(text, "(tls_acme)")
    tls_internal = _extract_top_block(text, "(tls_internal)")
    common = _extract_top_block(text, "(common)")

    assert tls_acme.strip() == "" or tls_acme.strip().startswith("#")
    assert "tls internal" in tls_internal
    assert "import tls_{$STREAMHOUSE_TLS_MODE}" in common

    assert 'Strict-Transport-Security "max-age=31536000"' in common
    assert "preload" not in common
    assert 'X-Content-Type-Options "nosniff"' in common
    assert 'X-Frame-Options "DENY"' in common
    assert 'Referrer-Policy "strict-origin-when-cross-origin"' in common
    assert "Permissions-Policy" in common
    assert 'Cross-Origin-Opener-Policy "same-origin"' in common
    assert "-Server" in common
    assert "max_size 1MB" in common

    assert "output stdout" in common
    assert "format filter" in common
    assert "wrap json" in common
    assert r'request>uri regexp "\?.*$" "?REDACTED"' in common


def test_all_four_sites_exist_import_common_and_wrap_handlers_in_route() -> None:
    text = _read_caddyfile()

    for site in SITE_NAMES:
        body = _extract_top_block(text, site)
        assert "import common" in body, site
        assert re.search(r"^\s*route\s*\{", body, re.MULTILINE), f"{site} sin route {{}}"


def test_root_site_protects_websocket_origin_blocks_metrics_routes_quality_and_sets_csp() -> None:
    root_site = _extract_top_block(_read_caddyfile(), "{$STREAMHOUSE_DOMAIN}")

    assert re.search(r"respond\s+/metrics\*\s+404", root_site)
    assert "expression" in root_site
    assert "{path}" in root_site
    assert "{http.request.header.Origin}" in root_site
    assert "{http.request.hostport}" in root_site
    assert re.search(r"respond\s+@\w+\s+403", root_site)

    assert "/quality/*" in root_site
    assert "reverse_proxy api:8000" in root_site
    assert "reverse_proxy dashboard:8501" in root_site
    assert "'wasm-unsafe-eval'" in root_site
    assert "'sha256-THxz9J9+wf7rhwR2YkXJoSZ13UCmYyC+3lNDv2+8ugA='" in root_site
    assert "'unsafe-eval'" not in root_site
    assert "blob:" not in root_site
    assert "connect-src 'self' wss://{http.request.hostport}" in root_site
    assert "frame-ancestors 'none'" in root_site


def test_api_site_hides_metrics_and_ready_and_sets_fallback_csp() -> None:
    api_site = _extract_top_block(_read_caddyfile(), "api.{$STREAMHOUSE_DOMAIN}")

    assert re.search(r"respond\s+/metrics\*\s+404", api_site)
    assert re.search(r"respond\s+/ready\b.*\s+404", api_site)
    assert "?Content-Security-Policy \"default-src 'none'; frame-ancestors 'none'\"" in api_site
    assert "reverse_proxy api:8000" in api_site


def test_airflow_site_blocks_execution_api_and_all_writes_except_login() -> None:
    airflow_site = _extract_top_block(_read_caddyfile(), "airflow.{$STREAMHOUSE_DOMAIN}")

    assert "/execution/*" in airflow_site
    assert re.search(r"respond\s+(?:/execution\*|@\w+)\s+404", airflow_site)
    assert "not method GET HEAD" in airflow_site
    assert "method POST" in airflow_site
    assert "/auth/token" in airflow_site
    assert re.search(r"respond\s+@\w+\s+405", airflow_site)
    assert "?Content-Security-Policy \"frame-ancestors 'none'\"" in airflow_site
    assert "reverse_proxy airflow-apiserver:8080" in airflow_site


def test_files_site_allows_only_get_and_head_on_exports_bucket_without_referrer() -> None:
    files_site = _extract_top_block(_read_caddyfile(), "files.{$STREAMHOUSE_DOMAIN}")

    assert 'Referrer-Policy "no-referrer"' in files_site
    assert "not method GET HEAD" in files_site
    assert re.search(r"respond\s+@\w+\s+405", files_site)
    assert "/{$STREAMHOUSE_S3_EXPORTS_BUCKET:exports}/*" in files_site
    assert re.search(r"respond\s+@\w+\s+404", files_site)
    assert "reverse_proxy objectstore:8333" in files_site


def test_internal_webhook_relay_accepts_only_signed_posts_and_redacts_uri() -> None:
    relay_site = _extract_top_block(_read_caddyfile(), "http://:8099")

    assert "max_size 64KB" in relay_site
    assert "REDACTED" in relay_site
    assert "not method POST" in relay_site
    assert re.search(r"respond\s+@\w+\s+405", relay_site)
    assert "X-Streamhouse-Signature sha256=*" in relay_site
    assert re.search(r"respond\s+@\w+\s+403", relay_site)
    assert "STREAMHOUSE_ALERTS_WEBHOOK_UPSTREAM" in relay_site
    assert re.search(r"respond\s+@\w+\s+503", relay_site)
    assert "header_up Host {upstream_hostport}" in relay_site
