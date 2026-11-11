"""``/health`` (the process answers) and ``/ready`` (its dependencies do): no key, no rate limit."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field

import streamhouse
from streamhouse.api.context import Ctx
from streamhouse.api.errors import ApiError, error_responses

#: Seconds a client is told to wait before asking ``/ready`` again.
READY_RETRY_AFTER_S = 5

router = APIRouter(tags=["health"])


class Health(BaseModel):
    model_config = ConfigDict(json_schema_extra={"description": "El proceso está en marcha."})

    status: Literal["ok"] = Field(description="Siempre `ok`.")
    version: str = Field(description="La versión de la API que responde.")


class Check(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"description": "El resultado de una comprobación."}
    )

    ok: bool = Field(description="Si la comprobación ha pasado dentro de su plazo.")
    detail: str = Field(
        description="Lo que ha visto. De la base de datos, su revisión, cuatro cifras: `revision"
        " <base>` si es la del código; `revision <base> ahead of code <código>` si va por delante,"
        " que también está lista; `revision none, expected <código>` sin migrar o `revision"
        " <base>, expected <código>` por detrás, y `revision <base> not recognised` si no es"
        " ninguna (no son cuatro cifras, o es `0000`). De la tabla de sesiones, su versión"
        " (`version 3`) o `no Delta table`. Además,"
        " `timeout` si no acabó a tiempo, `busy` si ya había en marcha tantas consultas de datos"
        " como admite la API, o el tipo del error si falló."
    )


class Ready(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"description": "Todas las dependencias están listas."}
    )

    status: Literal["ready"] = Field(description="Siempre `ready`.")
    checks: dict[str, Check] = Field(
        description="El resultado de cada comprobación, por su nombre: `postgres` y `lakehouse`."
    )


# One route for GET and HEAD, so a 405 lists both; the document shows its GET alone. Asynchronous,
# as it blocks on nothing: it runs on the event loop, not in the pool of threads of the synchronous
# routes, so it still answers while /ready and the routes of data hold every thread of the pool.
@router.api_route(
    "/health",
    methods=["GET", "HEAD"],
    operation_id="get_health",
    summary="Comprobar que el proceso responde",
    description="200 mientras el proceso de la API está en marcha, con su versión. No consulta la"
    " base de datos ni el almacén, así que responde aunque no estén disponibles: para saber si lo"
    " están, usa `/ready`. `HEAD` da la misma respuesta sin cuerpo. No pide clave ni gasta límite.",
    response_description="El proceso está en marcha.",
)
async def health() -> Health:
    """The process is up. It asks nothing of the database or the store; HEAD answers too."""
    return Health(status="ok", version=streamhouse.__version__)


@router.get(
    "/ready",
    operation_id="get_ready",
    summary="Comprobar que las dependencias están listas",
    description="200 si todas las comprobaciones han pasado dentro de su plazo: `postgres` (la base"
    " de datos responde y está en su revisión) y `lakehouse` (la tabla de sesiones se puede leer)."
    " Si no, 503 `not_ready` con el resultado de cada una en `detail.checks`. Las llamadas que"
    " llegan a la vez comparten una misma ejecución de cada comprobación, y su resultado vale"
    " 2 s: mientras tanto, otra llamada lo recibe sin repetirla. No pide clave ni gasta límite.",
    response_description="Todas las dependencias están listas.",
    responses=error_responses("not_ready"),
)
def ready(ctx: Ctx) -> Ready:
    """Every probe passed within the deadline; otherwise 503 ``not_ready`` with each check.

    Calls at the same time share one execution of each probe, whose result is kept two seconds
    (``ctx.readiness``).
    """
    results = ctx.readiness.run()
    checks = {result.name: Check(ok=result.ok, detail=result.detail) for result in results}
    if not all(result.ok for result in results):
        raise ApiError(
            503,
            "not_ready",
            {"checks": {name: check.model_dump() for name, check in checks.items()}},
            headers={"Retry-After": str(READY_RETRY_AFTER_S)},
        )
    return Ready(status="ready", checks=checks)
