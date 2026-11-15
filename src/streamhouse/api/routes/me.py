"""``/me``: the key that asks, whatever its role, and the rate limit it is under."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field

from streamhouse.api.auth import KEY_ERRORS, Principal, authenticate
from streamhouse.api.context import Ctx
from streamhouse.api.errors import error_responses
from streamhouse.api.keys import Role
from streamhouse.api.personal import personal_data

router = APIRouter(tags=["me"])


class RateLimit(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"description": "El límite de peticiones, igual para todas las claves."}
    )

    per_minute: int = Field(description="Peticiones que la clave recupera cada minuto.")
    burst: int = Field(description="Peticiones que la clave puede hacer seguidas, como mucho.")


class Me(BaseModel):
    model_config = ConfigDict(json_schema_extra={"description": "La clave con la que llamas."})

    key_id: str = Field(description="El identificador público de la clave: 16 hexadecimales.")
    role: Role = Field(description="El rol de la clave.")
    subject: str | None = Field(
        description="De quién es la clave: el `driver_pseudo_id` del titular, el identificador de"
        " la organización del tercero o `null` para un operador."
    )
    rate_limit: RateLimit = Field(description="El límite de peticiones al que está sujeta.")


@router.get(
    "/me",
    operation_id="get_me",
    summary="Describir la clave con la que llamas",
    description="El identificador, el rol y el sujeto de la clave con la que llamas, y el límite de"
    " peticiones al que está sujeta. Cada clave ve solo su propio sujeto. La puede usar cualquier"
    " rol.",
    response_description="La clave con la que llamas.",
    responses=error_responses(*KEY_ERRORS),
    openapi_extra=personal_data("GDPR Art. 15(1)"),  # the subject of a holder key: its pseudonym
)
def me(ctx: Ctx, principal: Annotated[Principal, Depends(authenticate, scope="request")]) -> Me:
    """The key's id, role and subject (the holder's pseudonym, the organisation or none)."""
    return Me(
        key_id=principal.key_id,
        role=principal.role,
        subject=principal.subject,
        rate_limit=RateLimit(
            per_minute=ctx.settings.rate_limit_per_minute, burst=ctx.settings.rate_limit_burst
        ),
    )
