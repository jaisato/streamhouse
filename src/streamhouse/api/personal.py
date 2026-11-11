"""The operations that answer with personal data: each states its legal basis, no cache keeps it.

Personal data is an identifier of a holder (``driver_pseudo_id``, global constraints) or their
data. A route that answers with any is marked once, with :func:`personal_data` as the
``openapi_extra`` of its decorator, which states the legal basis of the operation in the OpenAPI
document (``x-legal-basis``). That one mark does the rest, for every route the same way:
:func:`document_no_store` documents ``Cache-Control: no-store`` on each of its successful
responses, and :class:`NoStoreMiddleware` sends it on each of them. An error answers with no
personal data, so it goes without. A test of the document classifies every operation as marked or
as one that answers with no personal data at all, so a new route cannot go unclassified.
"""

from __future__ import annotations

import copy
from typing import Any

from fastapi.routing import APIRoute
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

#: The OpenAPI extension that holds the legal basis of an operation.
LEGAL_BASIS = "x-legal-basis"
CACHE_CONTROL = "Cache-Control"
NO_STORE = "no-store"
#: What the document says of the header (the app points each marked response to it).
CACHE_CONTROL_DOC: dict[str, Any] = {
    "description": "Siempre `no-store`: la operación trata datos personales (su base legal está en"
    " `x-legal-basis`) y ninguna caché debe guardar su respuesta.",
    "schema": {"type": "string", "enum": [NO_STORE]},
}


def personal_data(*legal_basis: str) -> dict[str, Any]:
    """The ``openapi_extra`` of a route that answers with personal data, on ``legal_basis``."""
    return {LEGAL_BASIS: list(legal_basis)}


def legal_basis_of(route: object) -> list[str] | None:
    """The legal basis ``route`` was marked with; ``None`` if it answers with no personal data."""
    if not isinstance(route, APIRoute) or not route.openapi_extra:
        return None
    basis = route.openapi_extra.get(LEGAL_BASIS)
    return list(basis) if basis else None


def document_no_store(document: dict[str, Any]) -> dict[str, Any]:
    """``document`` with ``Cache-Control`` among the headers of each successful response of each
    operation that states a legal basis."""
    headers = document.setdefault("components", {}).setdefault("headers", {})
    headers[CACHE_CONTROL] = copy.deepcopy(CACHE_CONTROL_DOC)
    reference = f"#/components/headers/{CACHE_CONTROL}"
    for operations in document["paths"].values():
        for operation in operations.values():
            if LEGAL_BASIS not in operation:
                continue
            for status, response in operation["responses"].items():
                if status.startswith("2"):
                    response.setdefault("headers", {})[CACHE_CONTROL] = {"$ref": reference}
    return document


class NoStoreMiddleware:
    """Sends ``Cache-Control: no-store`` on each successful answer of a route with personal data.

    The router puts the route it matched in the scope before the answer starts, so the start of
    the answer tells whether that route was marked (:func:`legal_basis_of`).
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
                and legal_basis_of(scope.get("route")) is not None
            ):
                MutableHeaders(scope=message)[CACHE_CONTROL] = NO_STORE
            await send(message)

        await self.app(scope, receive, send_no_store)
