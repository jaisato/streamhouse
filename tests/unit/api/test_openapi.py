"""``docs/openapi.json`` is the document the app renders, and it tells the API's errors as they are.

The drift test fails when a route changes without regenerating the document (``make openapi``).
The rest pin what the document says about errors: one response per status that a route can really
answer with, always in the API's own format (``ErrorResponse``), with the codes of that status and
the headers they come with, and never FastAPI's default validation error, which the API never
sends.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from streamhouse.api.app import create_app
from streamhouse.api.openapi import offline_app, render
from tests.unit.api.conftest import FakeClock
from tests.unit.api.support import api_context

ROOT = Path(__file__).resolve().parents[3]
DOCUMENT = ROOT / "docs" / "openapi.json"
ERROR_SCHEMA = "#/components/schemas/ErrorResponse"

#: The error codes of each operation, by status: exactly what its handlers and dependencies raise.
ERRORS: dict[tuple[str, str], dict[str, set[str]]] = {
    ("get", "/health"): {},
    ("head", "/health"): {},
    ("get", "/ready"): {"503": {"not_ready"}},
    ("get", "/me"): {
        "401": {"unauthorized"},
        "429": {"rate_limited"},
        "503": {"database_unavailable"},
    },
    ("get", "/admin/audit"): {
        "401": {"unauthorized"},
        "403": {"forbidden"},
        "422": {"invalid_request"},
        "429": {"rate_limited"},
        "503": {"database_unavailable", "audit_unavailable"},
    },
    ("post", "/admin/audit/verify"): {
        "401": {"unauthorized"},
        "403": {"forbidden"},
        "429": {"rate_limited"},
        "503": {"database_unavailable", "audit_unavailable", "busy"},
    },
}
#: The headers each error status comes with (global constraints: 401 tells the scheme, 429 and
#: 503 say when to come back).
HEADERS = {
    "401": {"WWW-Authenticate"},
    "403": set(),
    "422": set(),
    "429": {"Retry-After", "X-RateLimit-Remaining"},
    "503": {"Retry-After"},
}


@pytest.fixture
def rendered(clock: FakeClock) -> Iterator[str]:
    with api_context(clock) as ctx:
        yield render(create_app(ctx))


@pytest.fixture
def document(rendered: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads(rendered)
    return loaded


def _operations(document: dict[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    return {
        (method, path): operation
        for path, operations in document["paths"].items()
        for method, operation in operations.items()
    }


def _errors(operation: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {status: r for status, r in operation["responses"].items() if not status.startswith("2")}


def test_the_repository_document_is_the_one_the_app_renders(rendered: str) -> None:
    assert DOCUMENT.read_text(encoding="utf-8") == rendered, (
        "docs/openapi.json no coincide con la API: ejecuta `make openapi`"
    )


def test_the_app_of_the_cli_renders_the_same_document(rendered: str) -> None:
    # `streamhouse api openapi` builds the app without settings, secrets or a database.
    assert render(offline_app()) == rendered


def test_render_sorts_the_keys_indents_by_two_and_ends_with_a_newline(rendered: str) -> None:
    assert rendered == json.dumps(json.loads(rendered), sort_keys=True, indent=2) + "\n"
    assert not rendered.endswith("\n\n")


def test_render_leaves_out_where_the_api_is_served(clock: FakeClock) -> None:
    with api_context(clock) as ctx:
        app = create_app(ctx)
        app.servers = [{"url": "https://api.example.org"}]

        document = json.loads(render(app))

    assert "servers" not in document
    assert app.openapi()["servers"] == [{"url": "https://api.example.org"}]  # the app keeps them


def test_the_document_holds_no_api_key() -> None:
    assert "shk_" not in DOCUMENT.read_text(encoding="utf-8")


def test_keys_are_bearer_tokens(document: dict[str, Any]) -> None:
    schemes = document["components"]["securitySchemes"]

    assert schemes.keys() == {"HTTPBearer"}
    assert schemes["HTTPBearer"]["type"] == "http"
    assert schemes["HTTPBearer"]["scheme"] == "bearer"


def test_each_operation_documents_the_errors_it_can_answer_with(document: dict[str, Any]) -> None:
    documented = {
        key: {
            status: set(re.findall(r"^- `(\w+)`: ", response["description"], re.M))
            for status, response in _errors(operation).items()
        }
        for key, operation in _operations(document).items()
    }

    assert documented == ERRORS


def test_every_error_is_documented_in_the_format_the_api_answers_with(
    document: dict[str, Any],
) -> None:
    schema = document["components"]["schemas"]["ErrorResponse"]

    assert schema["type"] == "object"
    assert schema["properties"].keys() == {"error", "detail"}
    assert schema["properties"]["error"]["type"] == "string"
    assert set(schema["required"]) == {"error", "detail"}  # detail is there even when null
    for key, operation in _operations(document).items():
        for status, response in _errors(operation).items():
            assert response["content"] == {
                "application/json": {"schema": {"$ref": ERROR_SCHEMA}}
            }, (key, status)


def test_fastapi_s_default_validation_error_is_not_documented(rendered: str) -> None:
    # The API answers a bad parameter with 422 invalid_request in its own format.
    document = json.loads(rendered)

    assert {"HTTPValidationError", "ValidationError"}.isdisjoint(document["components"]["schemas"])
    assert "HTTPValidationError" not in rendered


def test_the_errors_document_the_headers_they_come_with(document: dict[str, Any]) -> None:
    for key, operation in _operations(document).items():
        for status, response in _errors(operation).items():
            assert set(response.get("headers", {})) == HEADERS[status], (key, status)
            for header in response.get("headers", {}).values():
                assert header["schema"]["type"] in {"string", "integer"}, (key, status)
