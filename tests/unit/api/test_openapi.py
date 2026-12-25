"""``docs/openapi.json`` is the document the app renders: the API's contract, as it is.

The drift test fails when a route changes without regenerating the document (``make openapi``).
The rest pin what the document promises: an ``operationId`` of its own for each operation,
descriptions written for the clients, precise types, the ``X-Request-ID`` of every response,
``/health`` as one operation that also answers ``HEAD``, the legal basis of every operation on a
holder's data and, for those that answer with it, their four formats and a cache that never keeps
them, and the errors as they are: one response per status that a route can really answer with,
always in the API's own format (``ErrorResponse``), with the codes of that status and the headers
they come with, and never FastAPI's default validation error, which the API never sends.
"""

from __future__ import annotations

import inspect
import json
import re
from pathlib import Path
from typing import Any, get_args

import pytest
from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.utils import generate_unique_id

from streamhouse.api import app as app_module
from streamhouse.api import middleware as middleware_module
from streamhouse.api.app import create_app
from streamhouse.api.audit import Outcome
from streamhouse.api.context import ApiContext
from streamhouse.api.keys import Role
from streamhouse.api.openapi import offline_app, render
from streamhouse.api.portability.formats import MEDIA_TYPES
from streamhouse.config import ApiSettings

ROOT = Path(__file__).resolve().parents[3]
DOCUMENT = ROOT / "docs" / "openapi.json"
ERROR_SCHEMA = "#/components/schemas/ErrorResponse"
REQUEST_ID = "X-Request-ID"

#: The operationId of each operation. Clients generated from the document name their methods
#: after them, so they are contract: set by hand, never derived from the name of a function.
OPERATION_IDS = {
    ("get", "/health"): "get_health",
    ("get", "/ready"): "get_ready",
    ("get", "/me"): "get_me",
    ("get", "/me/data"): "list_my_records",
    ("get", "/me/data/schema"): "get_record_schema",
    ("get", "/me/sessions"): "list_my_sessions",
    ("get", "/me/grants"): "list_my_grants",
    ("post", "/me/grants"): "create_grant",
    ("delete", "/me/grants/{grant_id}"): "revoke_grant",
    ("get", "/grants"): "list_received_grants",
    ("get", "/grants/{grant_id}/data"): "list_granted_records",
    ("get", "/grants/{grant_id}/sessions"): "list_granted_sessions",
    ("post", "/me/exports"): "request_export",
    ("get", "/me/exports"): "list_my_exports",
    ("get", "/me/exports/{export_id}"): "get_my_export",
    ("get", "/admin/audit"): "list_audit_entries",
    ("post", "/admin/audit/verify"): "verify_audit_chain",
}
#: The legal basis (``x-legal-basis``) of every operation that answers with personal data: an
#: identifier of a holder (``driver_pseudo_id``) or their data.
DATA_BASIS = ["Data Act Art. 4(1)", "GDPR Art. 15", "GDPR Art. 20(1)"]
#: Of a third party's access under a grant, and of a holder's grants (which name the holder).
GRANTED_BASIS = ["Data Act Art. 5(1)", "Data Act Art. 6(1)", "GDPR Art. 20(2)"]
GRANTING_BASIS = ["Data Act Art. 5(1)", "GDPR Art. 7(3)"]
#: Of a holder's exports, which name the holder: the copy they take away, to port it.
EXPORTS_BASIS = ["Data Act Art. 4(1)", "GDPR Art. 20(1)"]
WITH_PERSONAL_DATA = {
    ("get", "/me"): ["GDPR Art. 15(1)"],
    ("get", "/me/data"): DATA_BASIS,
    ("get", "/me/sessions"): DATA_BASIS,
    ("get", "/me/grants"): ["GDPR Art. 15(1)"],
    ("post", "/me/grants"): GRANTING_BASIS,
    ("get", "/grants"): ["Data Act Art. 5(1)"],
    ("get", "/grants/{grant_id}/data"): GRANTED_BASIS,
    ("get", "/grants/{grant_id}/sessions"): GRANTED_BASIS,
    ("post", "/me/exports"): EXPORTS_BASIS,
    ("get", "/me/exports"): EXPORTS_BASIS,
    ("get", "/me/exports/{export_id}"): EXPORTS_BASIS,
    ("get", "/admin/audit"): ["GDPR Art. 5(2)"],
}
#: The legal basis of the operations that answer with no personal data but state the basis of
#: what they give: the metadata a holder needs to read their data.
WITH_A_LEGAL_BASIS_ONLY = {
    ("get", "/me/data/schema"): [
        "Data Act Art. 4(1) (metadatos necesarios para interpretar los datos)"
    ],
    ("delete", "/me/grants/{grant_id}"): GRANTING_BASIS,  # 204: no body, so nothing to cache
}
#: The operations with neither. Every operation is in exactly one of the three classes: a new one
#: fails the tests until it is classified.
WITH_NEITHER = {("get", "/health"), ("get", "/ready"), ("post", "/admin/audit/verify")}
#: The operations that answer with a page of a holder's data: theirs, and a third party's under a
#: grant, which take the same parameters and the grant's id.
PAGES = {
    ("get", "/me/data"),
    ("get", "/me/sessions"),
    ("get", "/grants/{grant_id}/data"),
    ("get", "/grants/{grant_id}/sessions"),
}
GRANTED_PAGES = {
    ("get", "/grants/{grant_id}/data"): ("get", "/me/data"),
    ("get", "/grants/{grant_id}/sessions"): ("get", "/me/sessions"),
}
#: What a docstring would bring into a description: reST roles and literals, and the code's names.
FOREIGN_TEXT = (":meth:", ":class:", ":func:", ":data:", ":mod:", "``", "streamhouse.api.", "ctx.")
#: How every operationId of FastAPI's own ends: ``<function><path>_<method>``.
_AUTOMATIC_SUFFIX = re.compile(r"_(get|head|post|put|patch|delete|options|trace)$")

#: The error codes of a page of a holder's data, by status.
PAGE_ERRORS = {
    "400": {"invalid_cursor"},
    "401": {"unauthorized"},
    "403": {"forbidden"},
    "406": {"not_acceptable"},
    "422": {"invalid_request"},
    "429": {"rate_limited", "too_many_in_flight"},
    "503": {"database_unavailable", "audit_unavailable", "busy", "lakehouse_unavailable"},
}
#: Those of a page under a grant: the same, a grant that is not there and a type out of its scope.
GRANTED_PAGE_ERRORS = PAGE_ERRORS | {"403": {"forbidden", "out_of_scope"}, "404": {"not_found"}}
#: Those of a route of one role that reads or writes in Postgres alone.
ROLE_ERRORS = {
    "401": {"unauthorized"},
    "403": {"forbidden"},
    "429": {"rate_limited", "too_many_in_flight"},
    "503": {"database_unavailable", "audit_unavailable"},
}
#: The error codes of each operation, by status: exactly what its handlers and dependencies raise.
ERRORS: dict[tuple[str, str], dict[str, set[str]]] = {
    ("get", "/health"): {},
    ("get", "/ready"): {"503": {"not_ready"}},
    ("get", "/me"): {
        "401": {"unauthorized"},
        "429": {"rate_limited", "too_many_in_flight"},
        "503": {"database_unavailable"},
    },
    ("get", "/me/data"): PAGE_ERRORS,
    ("get", "/me/sessions"): PAGE_ERRORS,
    ("get", "/me/data/schema"): {
        "401": {"unauthorized"},
        "422": {"invalid_request"},
        "429": {"rate_limited", "too_many_in_flight"},
        "503": {"database_unavailable"},
    },
    ("get", "/me/grants"): ROLE_ERRORS,
    ("post", "/me/grants"): ROLE_ERRORS
    | {"409": {"grant_quota_exceeded"}, "422": {"invalid_request"}},
    ("delete", "/me/grants/{grant_id}"): ROLE_ERRORS
    | {"404": {"not_found"}, "422": {"invalid_request"}},
    ("get", "/grants"): ROLE_ERRORS,
    ("get", "/grants/{grant_id}/data"): GRANTED_PAGE_ERRORS,
    ("get", "/grants/{grant_id}/sessions"): GRANTED_PAGE_ERRORS,
    ("post", "/me/exports"): ROLE_ERRORS
    | {"409": {"too_many_exports", "export_quota_exceeded"}, "422": {"invalid_request"}},
    ("get", "/me/exports"): ROLE_ERRORS,
    ("get", "/me/exports/{export_id}"): ROLE_ERRORS
    | {"404": {"not_found"}, "410": {"export_expired"}, "422": {"invalid_request"}},
    ("get", "/admin/audit"): ROLE_ERRORS | {"422": {"invalid_request"}},
    ("post", "/admin/audit/verify"): {
        "401": {"unauthorized"},
        "403": {"forbidden"},
        "429": {"rate_limited", "too_many_in_flight"},
        "503": {"database_unavailable", "audit_unavailable", "busy"},
    },
}
#: The headers each error status comes with besides the request id of every response (global
#: constraints: 401 tells the scheme, 409, 429 and 503 say when to come back).
HEADERS = {
    "400": set(),
    "401": {"WWW-Authenticate"},
    "403": set(),
    "404": set(),
    "406": set(),
    "409": {"Retry-After"},
    "410": set(),
    "422": set(),
    "429": {"Retry-After", "X-RateLimit-Remaining"},
    "503": {"Retry-After"},
}


@pytest.fixture
def app(ctx: ApiContext) -> FastAPI:
    return create_app(ctx)


@pytest.fixture
def rendered(app: FastAPI) -> str:
    return render(app)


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


def _documented_routes(app: FastAPI) -> list[APIRoute]:
    return [
        rc.route
        for rc in iter_route_contexts(app.routes)
        if isinstance(rc.route, APIRoute) and rc.route.include_in_schema
    ]


def _resolved(document: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
    """``item``, or what its ``$ref`` points to in ``document``."""
    if "$ref" not in item:
        return item
    target: dict[str, Any] = document
    for part in item["$ref"].removeprefix("#/").split("/"):
        target = target[part]
    return target


def test_the_repository_document_is_the_one_the_app_renders(rendered: str) -> None:
    assert DOCUMENT.read_text(encoding="utf-8") == rendered, (
        "docs/openapi.json no coincide con la API: ejecuta `make openapi`"
    )


def test_the_app_of_the_cli_renders_the_same_document(rendered: str) -> None:
    # `streamhouse api openapi` builds the app without settings, secrets or a database.
    assert render(offline_app()) == rendered


def test_render_sorts_the_keys_indents_by_two_and_ends_with_a_newline(rendered: str) -> None:
    expected = json.dumps(json.loads(rendered), sort_keys=True, indent=2, ensure_ascii=False)
    assert rendered == expected + "\n"
    assert not rendered.endswith("\n\n")


def test_render_keeps_the_text_as_it_is_without_escaping_it(rendered: str) -> None:
    # The descriptions are in Spanish: the repository's copy reads as such, not as \u00f3.
    assert "petición" in rendered
    assert "\\u00" not in rendered


def test_the_document_is_made_with_every_argument_get_openapi_takes(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The app makes the document itself, to leave HEAD out, passing what FastAPI passes: an
    upgrade of FastAPI that adds an argument fails here rather than losing it in silence."""
    given: dict[str, Any] = {}

    def spy(**arguments: Any) -> dict[str, Any]:
        given.update(arguments)
        return get_openapi(**arguments)

    monkeypatch.setattr(app_module, "get_openapi", spy)
    app.openapi()

    takes = set(inspect.signature(get_openapi).parameters)
    missing = sorted(takes - given.keys())
    assert missing == [], f"_Api.openapi() does not pass {missing} to get_openapi: add them"
    assert given.keys() == takes


def test_render_leaves_out_where_the_api_is_served(app: FastAPI) -> None:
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


# --- operations -------------------------------------------------------------------------------


def test_every_operation_id_is_set_by_hand_unique_and_never_fastapi_s_own(
    app: FastAPI, document: dict[str, Any]
) -> None:
    """FastAPI makes its own (``me_me_get``) from the name of the function: renaming one would
    change the contract, and the clients generated from it."""
    routes = _documented_routes(app)
    ids = [operation.get("operationId") for operation in _operations(document).values()]

    assert routes
    assert [route.path for route in routes if not route.operation_id] == []
    assert all(isinstance(op_id, str) and re.fullmatch(r"[a-z]+(_[a-z]+)*", op_id) for op_id in ids)
    assert len(set(ids)) == len(ids)
    assert {generate_unique_id(route) for route in routes}.isdisjoint(ids)
    assert [op_id for op_id in ids if _AUTOMATIC_SUFFIX.search(str(op_id))] == []


def test_each_operation_id_names_what_the_operation_does(document: dict[str, Any]) -> None:
    operation_ids = {key: op["operationId"] for key, op in _operations(document).items()}

    assert operation_ids == OPERATION_IDS


def test_every_operation_is_in_one_class_of_personal_data_and_only_its_answers_go_uncached(
    document: dict[str, Any],
) -> None:
    """With personal data: its legal basis, ``x-personal-data`` and ``no-store`` on every
    successful answer (test_app.py checks the real answers). Without personal data but with a
    legal basis (the schema): the basis alone, so a cache may keep it. With neither: none."""
    operations = _operations(document)
    classes = (WITH_PERSONAL_DATA.keys(), WITH_A_LEGAL_BASIS_ONLY.keys(), WITH_NEITHER)

    assert operations.keys() == set().union(*classes), "classify it"
    assert sum(len(each) for each in classes) == len(operations), "in exactly one class"
    for key, operation in operations.items():
        successes = [r for status, r in operation["responses"].items() if status.startswith("2")]
        cache = [
            _resolved(document, response["headers"]["Cache-Control"])
            for response in successes
            if "Cache-Control" in response.get("headers", {})
        ]
        marks = (operation.get("x-legal-basis"), operation.get("x-personal-data"))
        if key in WITH_PERSONAL_DATA:
            assert marks == (WITH_PERSONAL_DATA[key], True), key
            assert len(cache) == len(successes) >= 1, key
            assert all("`no-store`" in header["description"] for header in cache), key
        elif key in WITH_A_LEGAL_BASIS_ONLY:
            assert (marks, cache) == ((WITH_A_LEGAL_BASIS_ONLY[key], None), []), key
        else:
            assert (marks, cache) == ((None, None), []), key


def test_a_page_of_data_comes_in_four_formats_with_the_headers_of_its_cut(
    document: dict[str, Any],
) -> None:
    for key in PAGES:
        answer = _operations(document)[key]["responses"]["200"]
        assert set(answer["content"]) == set(MEDIA_TYPES.values()), key
        cut = {"X-Next-Cursor", "X-As-Of", "X-Complete-Until", "X-Partial"}
        assert cut <= answer["headers"].keys(), key
        for name in cut:
            assert answer["headers"][name]["description"], (key, name)


def test_a_page_under_a_grant_takes_the_parameters_of_the_holder_s_page_and_the_grant_s_id(
    document: dict[str, Any],
) -> None:
    """The same parameters and formats as ``/me/*`` (test_a_page_of_data... checks the formats):
    a client walks a grant as the holder walks their own data, naming the grant in the path."""
    operations = _operations(document)
    for granted, own in GRANTED_PAGES.items():
        names = [(p["in"], p["name"]) for p in operations[granted]["parameters"]]
        assert names == [("path", "grant_id")] + [
            (p["in"], p["name"]) for p in operations[own]["parameters"]
        ], granted
        grant_id = operations[granted]["parameters"][0]
        assert (grant_id["required"], grant_id["schema"]["format"]) == (True, "uuid"), granted
        assert "data_since" in operations[granted]["description"], granted


def test_the_time_bounds_of_the_sessions_say_they_leave_out_a_session_without_a_start(
    document: dict[str, Any],
) -> None:
    """A bound is on the start: the sessions whose start has not arrived fall out."""
    parameters = {
        parameter["name"]: parameter
        for parameter in _operations(document)[("get", "/me/sessions")]["parameters"]
    }

    for name in ("since", "until"):
        assert "sesiones sin inicio" in parameters[name]["description"], name
        assert parameters[name]["schema"]["anyOf"][0] == {"type": "string", "format": "date-time"}


def test_every_session_without_a_start_is_said_to_have_a_null_started_at(rendered: str) -> None:
    """«Sin inicio» alone could be read as a session whose start event has not arrived, which
    the end's copy of ``started_at`` may hide: the document always says which it means, however
    it words the missing start («no tenía inicio» too)."""
    found = [
        match.end()
        for match in re.finditer(
            r"\b(?:sin|no tenía|no tiene|no tenían|no tienen) inicio", rendered
        )
    ]

    assert found
    for end in found:
        assert rendered[end:].startswith(" (`started_at` nulo"), rendered[end - 60 : end + 40]


def test_the_scope_of_a_grant_says_what_its_sessions_deliver(document: dict[str, Any]) -> None:
    """A holder who grants ``sessions`` alone hands over the amounts and the means of payment
    of each session too, as their own ``/me/sessions`` shows them."""
    scope = document["components"]["schemas"]["GrantBody"]["properties"]["scope"]["description"]

    assert "`/me/sessions`" in scope
    assert "aunque la concesión no incluya `payment_receipts`" in scope


def test_the_manifest_promises_no_order_of_its_files(document: dict[str, Any]) -> None:
    """Postgres keeps the manifest as JSONB, which orders the keys its own way."""
    types = document["components"]["schemas"]["Manifest"]["properties"]["types"]

    assert "orden" not in types["description"]


def test_the_limit_of_a_page_states_the_page_sizes_the_service_takes_by_default(
    document: dict[str, Any],
) -> None:
    """Written as the rest of the text writes thousands (``4 000``): a new default of either size
    is a new description, and a new document to regenerate."""
    sizes = {
        name: f"{ApiSettings.model_fields[name].default:,}".replace(",", " ")
        for name in ("default_page_size", "max_page_size")
    }

    for key in PAGES:
        (limit,) = [p for p in _operations(document)[key]["parameters"] if p["name"] == "limit"]
        assert f"del servicio ({sizes['max_page_size']} salvo" in limit["description"], key
        assert f"por defecto ({sizes['default_page_size']} salvo" in limit["description"], key


def test_health_is_documented_by_its_get_alone(document: dict[str, Any]) -> None:
    """HEAD is GET without the body (RFC 9110), so it is no operation of its own; test_app.py
    checks that it is answered, and that a 405 at /health lists both methods."""
    assert document["paths"]["/health"].keys() == {"get"}


# --- descriptions and types -------------------------------------------------------------------


def test_the_descriptions_are_written_for_clients_not_copied_from_docstrings(
    app: FastAPI, rendered: str
) -> None:
    assert [text for text in FOREIGN_TEXT if text in rendered] == []
    for route in _documented_routes(app):
        # FastAPI's own summary is the name of the function, and its description the docstring.
        assert route.summary, route.path
        assert route.description != inspect.cleandoc(route.endpoint.__doc__ or ""), route.path


def test_every_operation_parameter_schema_and_property_is_described(
    document: dict[str, Any],
) -> None:
    for key, operation in _operations(document).items():
        assert operation.get("summary"), key
        assert operation.get("description"), key
        for parameter in operation.get("parameters", []):
            assert parameter.get("description"), (key, parameter["name"])
        for status, response in operation["responses"].items():
            # FastAPI's own description of a route's answer, the same for every route.
            assert response["description"] != "Successful Response", (key, status)
    for name, schema in document["components"]["schemas"].items():
        assert schema.get("description"), name
        for field, subschema in schema.get("properties", {}).items():
            assert subschema.get("description"), (name, field)


def test_times_are_date_times_and_only_what_the_table_holds_to_is_an_enumeration(
    document: dict[str, Any],
) -> None:
    """``outcome`` has a CHECK in the table, so its enumeration is true of every row. ``actor_role``
    has none: a row edited by hand may hold any text, so the document says text, and names the
    usual values in its description."""
    schemas = document["components"]["schemas"]
    times = {
        (name, field): subschema
        for name, schema in schemas.items()
        for field, subschema in schema.get("properties", {}).items()
        if field.endswith("_at")
    }
    row = schemas["AuditRow"]["properties"]

    assert {("AuditRow", "occurred_at"), ("GrantView", "revoked_at")} <= times.keys()
    for key, subschema in times.items():
        # A time that may be missing is a date-time or null, nothing else.
        kinds = {
            (variant.get("type"), variant.get("format"))
            for variant in subschema.get("anyOf", [subschema])
        }
        assert ("string", "date-time") in kinds, key
        assert kinds <= {("string", "date-time"), ("null", None)}, key
    assert row["outcome"]["enum"] == list(get_args(Outcome))
    assert row["actor_role"]["anyOf"] == [{"type": "string"}, {"type": "null"}]
    described = row["actor_role"]["description"]
    assert [role for role in get_args(Role) if f"`{role}`" not in described] == []


def test_every_response_documents_the_request_id_it_carries(document: dict[str, Any]) -> None:
    header = document["components"]["headers"][REQUEST_ID]

    assert header["schema"] == {"type": "string"}
    # The pattern the middleware keeps a client's request id by, not a copy of it.
    assert f"`^{middleware_module._CLIENT_REQUEST_ID.pattern}$`" in header["description"]
    for key, operation in _operations(document).items():
        for status, response in operation["responses"].items():
            assert response["headers"][REQUEST_ID] == {
                "$ref": f"#/components/headers/{REQUEST_ID}"
            }, (key, status)


# --- errors -----------------------------------------------------------------------------------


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
            headers = response.get("headers", {})
            assert set(headers) - {REQUEST_ID} == HEADERS[status], (key, status)
            for header in headers.values():
                assert _resolved(document, header)["schema"]["type"] in {"string", "integer"}, (
                    key,
                    status,
                )
