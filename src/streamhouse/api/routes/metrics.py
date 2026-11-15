"""``GET /metrics``: Prometheus exposition guarded by ``STREAMHOUSE_API_METRICS_TOKEN``."""

from __future__ import annotations

import hmac

from fastapi import APIRouter, Request, Response

from streamhouse.api.context import Ctx
from streamhouse.api.errors import ApiError

router = APIRouter()

_UNAUTHORIZED_DETAIL = "a valid metrics token is required: Authorization: Bearer <token>"


def _bearer_token(request: Request) -> str | None:
    raw = request.headers.get("authorization")
    if raw is None:
        return None
    scheme, separator, token = raw.partition(" ")
    if not separator or scheme.lower() != "bearer":
        return None
    stripped = token.strip()
    return stripped or None


@router.get("/metrics", include_in_schema=False)
def metrics(request: Request, ctx: Ctx) -> Response:
    """Render the API's Prometheus metrics when ``metrics_token`` is set and matches."""
    expected = ctx.settings.metrics_token
    if expected is None:
        raise ApiError(404, "not_found")
    presented = _bearer_token(request)
    expected_bytes = expected.get_secret_value().encode("utf-8")
    if presented is None or not hmac.compare_digest(presented.encode("utf-8"), expected_bytes):
        raise ApiError(
            401,
            "unauthorized",
            _UNAUTHORIZED_DETAIL,
            headers={"WWW-Authenticate": "Bearer"},
        )
    body, content_type = ctx.metrics.render()
    return Response(content=body, media_type=content_type)
