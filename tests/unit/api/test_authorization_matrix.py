"""Who may call what: every operation of the API against a key of each role, and against none.

One table holds the status each operation answers each caller with: the holder A of the fixtures,
the organisation ``acme-fleet`` (a third party with a grant of A's that covers everything, and A
has an export asked for) and an operator, and a request without a key. A role refused is a 403
``forbidden`` with its refusal in the audit; no key, a 401 with nothing audited. The table holds
every operation of the OpenAPI document, so a new route fails here until someone decides who may
call it.
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from streamhouse.api.app import create_app
from streamhouse.api.auth import Principal
from streamhouse.api.context import ApiContext
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.sharing.exports import ExportRequest
from streamhouse.api.sharing.grants import GrantRequest
from tests.unit.api.support import HOLDERS, ORGANISATION, bearer

HOLDER_A: str = HOLDERS["HOLDER_A"]
CALLERS = ("holder", "third_party", "operator", "nobody")
PURPOSE = "Gestión de la flota: recargas, sesiones y pagos de los conductores"

#: The status of each operation for each of :data:`CALLERS`, in that order.
MATRIX: dict[tuple[str, str], tuple[int, int, int, int]] = {
    ("get", "/health"): (200, 200, 200, 200),
    ("get", "/ready"): (200, 200, 200, 200),
    ("get", "/me"): (200, 200, 200, 401),
    ("get", "/me/data"): (200, 403, 403, 401),
    ("get", "/me/data/schema"): (200, 200, 200, 401),
    ("get", "/me/sessions"): (200, 403, 403, 401),
    ("get", "/me/grants"): (200, 403, 403, 401),
    ("post", "/me/grants"): (201, 403, 403, 401),
    ("delete", "/me/grants/{grant_id}"): (204, 403, 403, 401),
    ("get", "/grants"): (403, 200, 403, 401),
    ("get", "/grants/{grant_id}/data"): (403, 200, 403, 401),
    ("get", "/grants/{grant_id}/sessions"): (403, 200, 403, 401),
    ("get", "/me/exports"): (200, 403, 403, 401),
    ("post", "/me/exports"): (202, 403, 403, 401),
    ("get", "/me/exports/{export_id}"): (200, 403, 403, 401),
    ("get", "/admin/audit"): (403, 403, 200, 401),
    ("post", "/admin/audit/verify"): (403, 403, 200, 401),
}
#: What an operation needs besides its key to be answered with success.
PARAMS: dict[tuple[str, str], dict[str, str]] = {
    ("get", "/me/data"): {"type": "meter_values"},
    ("get", "/grants/{grant_id}/data"): {"type": "meter_values"},
}
BODIES: dict[tuple[str, str], dict[str, Any]] = {
    ("post", "/me/grants"): {"grantee": ORGANISATION, "scope": ["sessions"], "purpose": PURPOSE},
    ("post", "/me/exports"): {"types": ["sessions"]},
}

CASES = [
    pytest.param(method, path, caller, status, id=f"{method.upper()} {path} {caller}")
    for (method, path), statuses in MATRIX.items()
    for caller, status in zip(CALLERS, statuses, strict=True)
]


@pytest.mark.parametrize(("method", "path", "caller", "status"), CASES)
def test_each_caller_gets_from_each_operation_the_status_of_the_matrix(
    client: TestClient, ctx: ApiContext, method: str, path: str, caller: str, status: int
) -> None:
    keys = {
        "holder": ctx.keys.create("holder", HOLDER_A, "phone")[0],
        "third_party": ctx.keys.create("third_party", ORGANISATION, "fleet manager")[0],
        "operator": ctx.keys.create("operator", None, "on call")[0],
    }
    actor = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER_A)
    request = GrantRequest(grantee=ORGANISATION, scope=list(GRANT_SCOPES), purpose=PURPOSE)
    grant = ctx.grants.create(HOLDER_A, request, actor)
    export = ctx.exports.request(HOLDER_A, ExportRequest(types=["sessions"]), actor)
    key = keys.get(caller)
    rows_before = len(ctx.audit.recent(ctx.engine, 500))

    response = client.request(
        method.upper(),
        path.format(grant_id=grant.id, export_id=export.id),
        params=PARAMS.get((method, path)),
        json=BODIES.get((method, path)),
        headers={} if key is None else bearer(key),
    )

    assert response.status_code == status, response.text
    if status == 401:
        assert response.json()["error"] == "unauthorized"
        assert len(ctx.audit.recent(ctx.engine, 500)) == rows_before
    if status == 403:
        assert response.json()["error"] == "forbidden"
        denied = ctx.audit.recent(ctx.engine, 1)[0]
        assert (denied["action"], denied["outcome"]) == ("access.denied", "denied")
        assert key is not None
        assert denied["actor_key_id"] == key.key_id
        assert denied["details"]["path"] == path


def test_the_matrix_holds_every_operation_of_the_api(ctx: ApiContext) -> None:
    document = create_app(ctx).openapi()
    operations = {
        (method, path) for path, methods in document["paths"].items() for method in methods
    }

    assert operations == MATRIX.keys()
