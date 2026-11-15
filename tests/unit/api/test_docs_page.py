"""``/docs``: pinned Swagger UI with Subresource Integrity and its own Content-Security-Policy."""

from __future__ import annotations

import base64
import hashlib
import re

from fastapi.testclient import TestClient

from streamhouse.api.app import create_app
from streamhouse.api.context import ApiContext
from streamhouse.api.docs_page import SWAGGER_CSS_SRI, SWAGGER_JS_SRI, SWAGGER_UI_VERSION


def test_docs_pins_swagger_ui_with_sri_and_its_own_csp(client: TestClient, ctx: ApiContext) -> None:
    response = client.get("/docs")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    body = response.text
    assert SWAGGER_UI_VERSION == "5.34.1"
    assert (
        f"https://cdn.jsdelivr.net/npm/swagger-ui-dist@{SWAGGER_UI_VERSION}/swagger-ui.css" in body
    )
    assert (
        f"https://cdn.jsdelivr.net/npm/swagger-ui-dist@{SWAGGER_UI_VERSION}/swagger-ui-bundle.js"
        in body
    )
    assert f'integrity="{SWAGGER_CSS_SRI}"' in body
    assert f'integrity="{SWAGGER_JS_SRI}"' in body
    assert body.count('crossorigin="anonymous"') == 2
    assert 'href="data:,"' in body
    assert "fastapi.tiangolo.com" not in body

    inline_scripts = re.findall(r"<script>([\s\S]*?)</script>", body)
    assert len(inline_scripts) == 1
    digest = base64.b64encode(hashlib.sha256(inline_scripts[0].encode("utf-8")).digest()).decode(
        "ascii"
    )
    assert response.headers["content-security-policy"] == (
        f"default-src 'none'; script-src https://cdn.jsdelivr.net 'sha256-{digest}';"
        " style-src https://cdn.jsdelivr.net; img-src 'self' data:; connect-src 'self';"
        " frame-ancestors 'none'; base-uri 'none'"
    )


def test_docs_is_not_in_the_openapi_document(ctx: ApiContext) -> None:
    paths = create_app(ctx).openapi()["paths"]
    assert "/docs" not in paths
    assert "/docs/oauth2-redirect" not in paths
