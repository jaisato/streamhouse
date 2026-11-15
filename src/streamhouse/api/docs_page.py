"""Pinned Swagger UI page for ``GET /docs`` with Subresource Integrity and its own CSP."""

from __future__ import annotations

import base64
import hashlib
import json

from fastapi.responses import HTMLResponse

SWAGGER_UI_VERSION = "5.34.1"
SWAGGER_JS_SRI = "sha384-XFYN47VzPiDY6qPtxYKg0nqUeW/upo20xf1j2SUE7gT/i35FJB4cuS/71Iegzk8Z"
SWAGGER_CSS_SRI = "sha384-4c3vsE5f+trhFyHrFrLM1fFGUn531NIaC7dcqEWIJdoRQJ5CkJbSuSCwXLpaS1KF"

_CDN_BASE = f"https://cdn.jsdelivr.net/npm/swagger-ui-dist@{SWAGGER_UI_VERSION}"


def docs_response(openapi_url: str) -> HTMLResponse:
    """Return the ``/docs`` HTML response pinning Swagger UI by version + SRI and setting CSP."""
    url_literal = json.dumps(openapi_url)
    inline_script = (
        f"SwaggerUIBundle({{url: {url_literal}, dom_id: '#swagger-ui',"
        " layout: 'BaseLayout', deepLinking: true}});"
    )
    script_sha256 = base64.b64encode(hashlib.sha256(inline_script.encode("utf-8")).digest()).decode(
        "ascii"
    )
    csp = (
        f"default-src 'none'; script-src https://cdn.jsdelivr.net 'sha256-{script_sha256}';"
        " style-src https://cdn.jsdelivr.net; img-src 'self' data:; connect-src 'self';"
        " frame-ancestors 'none'; base-uri 'none'"
    )
    html = (
        "<!DOCTYPE html>\n"
        '<html lang="es">\n'
        "<head>\n"
        '<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        "<title>streamhouse API — docs</title>\n"
        '<link rel="icon" href="data:,">\n'
        f'<link rel="stylesheet" href="{_CDN_BASE}/swagger-ui.css"'
        f' integrity="{SWAGGER_CSS_SRI}" crossorigin="anonymous">\n'
        "</head>\n"
        "<body>\n"
        '<div id="swagger-ui"></div>\n'
        f'<script src="{_CDN_BASE}/swagger-ui-bundle.js"'
        f' integrity="{SWAGGER_JS_SRI}" crossorigin="anonymous"></script>\n'
        f"<script>{inline_script}</script>\n"
        "</body>\n"
        "</html>\n"
    )
    return HTMLResponse(html, headers={"Content-Security-Policy": csp})
