"""The legal basis of each operation, and the answers with personal data that no cache keeps.

Personal data is an identifier of a holder (``driver_pseudo_id``, global constraints) or their
data. A route that answers with any is marked once, with :func:`personal_data` as the
``openapi_extra`` of its decorator: it states the legal basis of the operation in the OpenAPI
document (``x-legal-basis``) and says that the operation answers with personal data
(``x-personal-data``). That one mark does the rest, for every route the same way:
:func:`document_no_store` documents ``Cache-Control: no-store`` on each of its successful
responses, and :class:`NoStoreMiddleware` sends it on each of them. An error answers with no
personal data, so it goes without.

Stating a legal basis is not answering with personal data: a route that gives what a holder needs
to read theirs, but none of it (the JSON Schema of each kind), takes :func:`legal_basis_only`,
which states the basis alone, so a cache may keep its answers. A test of the document puts every
operation in exactly one of three classes (with personal data, with a legal basis only, with
neither), so a new route cannot go unclassified.
"""

from __future__ import annotations

import copy
from typing import Any

from fastapi.routing import APIRoute
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

#: The OpenAPI extension that holds the legal basis of an operation.
LEGAL_BASIS = "x-legal-basis"
#: The OpenAPI extension of an operation that answers with personal data (always ``true``).
PERSONAL_DATA = "x-personal-data"
CACHE_CONTROL = "Cache-Control"
NO_STORE = "no-store"
#: What the document says of the header (the app points each marked response to it).
CACHE_CONTROL_DOC: dict[str, Any] = {
    "description": "Siempre `no-store`: ninguna caché, compartida ni privada, debe guardar la"
    " respuesta.",
    "schema": {"type": "string", "enum": [NO_STORE]},
}


def personal_data(*legal_basis: str) -> dict[str, Any]:
    """The ``openapi_extra`` of a route that answers with personal data, on ``legal_basis``."""
    return {**legal_basis_only(*legal_basis), PERSONAL_DATA: True}


def legal_basis_only(*legal_basis: str) -> dict[str, Any]:
    """The ``openapi_extra`` of a route that states ``legal_basis`` but answers with no personal
    data: no ``no-store``."""
    return {LEGAL_BASIS: list(legal_basis)}


def answers_personal_data(route: object) -> bool:
    """Whether ``route`` was marked with :func:`personal_data`."""
    if not isinstance(route, APIRoute) or not route.openapi_extra:
        return False
    return route.openapi_extra.get(PERSONAL_DATA) is True


def document_no_store(document: dict[str, Any]) -> dict[str, Any]:
    """``document`` with ``Cache-Control`` among the headers of each successful response of each
    operation that answers with personal data."""
    headers = document.setdefault("components", {}).setdefault("headers", {})
    headers[CACHE_CONTROL] = copy.deepcopy(CACHE_CONTROL_DOC)
    reference = f"#/components/headers/{CACHE_CONTROL}"
    for operations in document["paths"].values():
        for operation in operations.values():
            if operation.get(PERSONAL_DATA) is not True:
                continue
            for status, response in operation["responses"].items():
                if status.startswith("2"):
                    response.setdefault("headers", {})[CACHE_CONTROL] = {"$ref": reference}
    return document


class NoStoreMiddleware:
    """Sends ``Cache-Control: no-store`` on each successful answer of a route with personal data.

    The router puts the route it matched in the scope before the answer starts, so the start of
    the answer tells whether that route was marked (:func:`answers_personal_data`).
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_no_store(message: Message) -> None:
            if (
                message["type"] == "http.response.start"
                and 200 <= message["status"] < 300
                and answers_personal_data(scope.get("route"))
            ):
                MutableHeaders(scope=message)[CACHE_CONTROL] = NO_STORE
            await send(message)

        await self.app(scope, receive, send_no_store)
