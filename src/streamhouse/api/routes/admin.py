"""``/admin/audit``: the operator reads the rows of the audit log, newest first and filtered by who
acted, about whom and what was done, page by page back through the log, and verifies its chain."""

from __future__ import annotations

from datetime import date
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, WithJsonSchema

from streamhouse.api.audit import BreakReason, Outcome
from streamhouse.api.auth import ROLE_ERRORS, Principal, require_role
from streamhouse.api.context import Ctx
from streamhouse.api.errors import ApiError, error_responses
from streamhouse.api.keys import PSEUDO_ID
from streamhouse.api.personal import personal_data

#: How many rows ``GET /admin/audit`` returns at most, and by default.
MAX_AUDIT_ROWS = 500
DEFAULT_AUDIT_ROWS = 100
#: Rows per query of ``POST /admin/audit/verify``: a tenth of the CLI's batch, about 3 MB at the
#: peak of a verification instead of 33, as a request shares the container's memory with others.
VERIFY_BATCH = 1_000
#: Seconds a client is told to wait when a verification is running already.
VERIFY_RETRY_AFTER_S = 5
#: The values of :class:`~streamhouse.api.audit.AuditAction`, spelt for the filter ``action`` (a
#: test keeps them equal): as a ``Literal`` the document lists them in the parameter, where an
#: enumeration would add a schema of its own, described by its docstring.
AuditActionName = Literal[
    "key.created",
    "key.revoked",
    "data.read",
    "sessions.read",
    "grant.created",
    "grant.revoked",
    "grant.expired",
    "grant.data.read",
    "export.requested",
    "export.succeeded",
    "export.failed",
    "export.url_issued",
    "export.expired",
    "access.denied",
]

router = APIRouter(prefix="/admin", tags=["admin"])

Operator = Annotated[Principal, Depends(require_role("operator"))]

#: The schema the document gives ``outcome``: the values the table's CHECK allows, so true of every
#: row. The model takes any text in it all the same, so a row is shown as the table holds it, as
#: ``details`` takes any JSON. ``actor_role`` has no such constraint, so the document calls it text.
_OUTCOME = WithJsonSchema(TypeAdapter[Outcome](Outcome).json_schema())


class AuditRow(BaseModel):
    """A row of the audit log as :meth:`~streamhouse.api.audit.AuditLog.recent` gives it."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Una fila del registro de auditoría."}
    )

    id: int = Field(description="El número de la fila, que crece en el orden de la cadena.")
    occurred_at: str = Field(
        description="Cuándo ocurrió, en UTC.", json_schema_extra={"format": "date-time"}
    )
    request_id: str | None = Field(
        description="El `X-Request-ID` de la petición que la escribió; `null` si no la escribió"
        " una petición (la CLI)."
    )
    actor_key_id: str | None = Field(
        description="El identificador de la clave que actuó; `null` si no actuó ninguna (la CLI)."
    )
    actor_role: str | None = Field(
        description="El rol de esa clave: `holder`, `third_party` u `operator`; `null` si no actuó"
        " ninguna (las acciones de la CLI). Es texto y no un enumerado porque la tabla no lo"
        " restringe: una fila editada a mano puede traer otro valor."
    )
    action: str = Field(description="Qué se hizo: `key.created`, `access.denied`…")
    holder: str | None = Field(
        description="El `driver_pseudo_id` del titular cuyos datos toca la acción; `null` si no"
        " toca los de ninguno."
    )
    grant_id: str | None = Field(
        description="La concesión con la que actuó un tercero; `null` si no hubo ninguna."
    )
    outcome: Annotated[str, _OUTCOME] = Field(
        description="Cómo acabó: `allowed` (se hizo), `denied` (se negó) o `error` (falló)."
    )
    # Any JSON, not only an object: the API writes objects, but a row edited by hand may hold
    # anything, and that is when the operator most needs to read it.
    details: Any = Field(description="Los detalles de la acción, en JSON.")
    prev_hash: str = Field(
        description="El `row_hash` de la fila anterior, en hexadecimal; 64 ceros en la primera."
    )
    row_hash: str = Field(
        description="El SHA-256 de `prev_hash` y del contenido de la fila, en hexadecimal."
    )


class AuditVerification(BaseModel):
    """The :class:`~streamhouse.api.audit.VerifyResult` of a walk, as the API answers it."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Lo que ha encontrado la verificación de la cadena."}
    )

    ok: bool = Field(
        description="Si la cadena está entera y cuadra con su ancla: `breaks` es 0 y `anchor_ok`"
        " no es `false`."
    )
    rows: int = Field(
        description="Las filas intactas desde el principio de la cadena hasta la primera rotura:"
        " todas, si está entera."
    )
    head_hash: str | None = Field(
        description="El `row_hash` de la última fila intacta, en hexadecimal; `null` si no hay"
        " ninguna. Guardado fuera de la base junto con `rows`, delata las filas quitadas del final,"
        " que la cadena no puede mostrar: es lo que guarda el ancla diaria."
    )
    first_broken_id: int | None = Field(
        description="La fila de la primera comprobación que falla; `null` si ninguna fila falla"
        " (también cuando solo falla el ancla)."
    )
    reason: BreakReason | None = Field(
        description="Qué comprobación falla ahí: `prev_hash_mismatch` (el enlace: se quitó una"
        " fila anterior o se editaron los hashes guardados) o `row_hash_mismatch` (el hash"
        " propio: se editó esa misma fila); si fallan las dos, el enlace. Si ninguna fila falla"
        " pero falla el ancla: `anchor_mismatch` (la cadena no cuadra con ella: se recortó o se"
        " reescribió el final) o `anchor_unreadable` (el objeto del ancla más reciente no es un"
        " ancla). `null` si la cadena está entera y cuadra."
    )
    breaks: int = Field(
        description="Cuántas comprobaciones fallan en toda la cadena. Cada fila tiene dos,"
        " independientes: su enlace (su `prev_hash` es el `row_hash` que guarda la anterior) y"
        " su hash propio (su `row_hash` es el hash de su `prev_hash` y su contenido). La"
        " verificación sigue tras cada rotura, enlazando con el `row_hash` que guarda la fila"
        " rota. Editar el contenido de una fila suma 1; editar su `prev_hash`, o su `row_hash` si"
        " es de una fila del medio, 2 (el `row_hash` guardado de la última fila suma 1: no hay"
        " fila siguiente que deje de enlazar); borrar una fila o una racha seguida, 1; recortar"
        " el final de la cadena, 0 (lo dice el ancla). 0 si la cadena está entera."
    )
    anchor_date: date | None = Field(
        description="El día (UTC) del ancla con la que se comparó la cadena: la más reciente, hasta"
        " hoy, de las que el barrido guarda fuera de la base, en el bucket de calidad. `null` si"
        " no hay ninguna o el almacén no respondió (lo distingue `anchor_consulted`)."
    )
    anchor_ok: bool | None = Field(
        description="Si la cadena cuadra con esa ancla: la fila que el ancla guarda como cabeza"
        " sigue ahí con su `row_hash`, y hasta ella hay tantas filas como dice. `false` delata"
        " filas recortadas del final hasta esa cabeza, o un ancla que no se entiende; las filas"
        " escritas después del ancla (hasta una hora, el intervalo del barrido) aún no las cubre"
        " ninguna. `null` sin ancla o con el almacén sin responder: entonces no falla nada y la"
        " verificación es la de la cadena sola."
    )
    anchor_consulted: bool = Field(
        description="Si se pudo consultar el almacén de las anclas. `true` si respondió: con un"
        " ancla, sin ninguna todavía (`anchor_date` nulo) o con una que no se entiende. `false`"
        " si no respondió o no hay almacén de anclas: `anchor_date` y `anchor_ok` son nulos porque"
        " no se pudo mirar, no porque no haya ancla, y la comprobación del final de la cadena está"
        " apagada. No cambia `ok`; el motivo queda en el log (`audit_anchor_unavailable`)."
    )


@router.get(
    "/audit",
    operation_id="list_audit_entries",
    summary="Leer las filas más recientes de la auditoría",
    description="Las `limit` filas más recientes del registro de auditoría, de la más nueva a la"
    " más antigua, con los hashes en hexadecimal. `actor_key_id`, `holder` y `action` dejan solo"
    " las filas iguales a cada uno que se dé, todos a la vez: lo que hizo una clave, lo que toca a"
    " un titular o un tipo de acción. Para seguir hacia atrás, repite la petición con `before_id`"
    " igual al `id` de la última fila (la más antigua) de la página: la siguiente empieza justo"
    " antes; una página vacía es el final. Solo para el rol `operator`.",
    response_description="Las filas, de la más nueva a la más antigua.",
    responses=error_responses(*ROLE_ERRORS, "invalid_request"),
    openapi_extra=personal_data("GDPR Art. 5(2)"),  # each row names the holder it concerns
)
def audit(
    ctx: Ctx,
    operator: Operator,
    limit: Annotated[
        int, Query(ge=1, le=MAX_AUDIT_ROWS, description="Cuántas filas devolver.")
    ] = DEFAULT_AUDIT_ROWS,
    before_id: Annotated[
        int | None,
        Query(
            ge=1,
            description="Solo las filas anteriores a esta: el `id` de la última fila de la página"
            " anterior. Sin él, desde la más nueva.",
        ),
    ] = None,
    actor_key_id: Annotated[
        str | None,
        Query(
            pattern=r"^[0-9a-f]{16}$",
            description="Solo las filas de lo que hizo esta clave: su identificador público, 16"
            " hexadecimales.",
        ),
    ] = None,
    holder: Annotated[
        str | None,
        Query(
            pattern=f"^{PSEUDO_ID.pattern}$",
            description="Solo las filas que tocan a este titular: su `driver_pseudo_id`, 64"
            " hexadecimales en minúscula.",
        ),
    ] = None,
    action: Annotated[
        AuditActionName | None, Query(description="Solo las filas de esta acción.")
    ] = None,
) -> list[AuditRow]:
    """The newest ``limit`` rows older than ``before_id`` that match every filter given."""
    rows = ctx.audit.recent(
        ctx.engine,
        limit,
        before_id=before_id,
        actor_key_id=actor_key_id,
        holder=holder,
        action=action,
    )
    return [AuditRow.model_validate(row) for row in rows]


@router.post(
    "/audit/verify",
    operation_id="verify_audit_chain",
    summary="Verificar la cadena de auditoría",
    description="Recorre la cadena entera desde la primera fila y dice cuántas filas siguen"
    " intactas desde el principio y, si se rompe, dónde se rompe por primera vez, por qué y"
    " cuántas roturas hay en total. Después la compara con su ancla más reciente, guardada fuera"
    " de la base, que delata las filas recortadas del final. Va una verificación a la vez: otra"
    " pedida mientras tanto recibe 503 `busy`. Solo para el rol `operator`.",
    response_description="Lo que ha encontrado la verificación, esté la cadena entera o rota.",
    responses=error_responses(*ROLE_ERRORS, "busy"),
)
def verify(ctx: Ctx, operator: Operator) -> AuditVerification:
    """Walk the whole chain: the rows intact from its start, its first break and how many; then
    check it against its newest anchor, if the context reads any.

    One verification runs at a time: one asked for while another runs is refused (503 `busy`).
    """
    # Each verification holds a connection and its memory for as long as the chain is long, so
    # they run one at a time and VERIFY_BATCH rows per query.
    if not ctx.verifying.acquire(blocking=False):
        raise ApiError(
            503,
            "busy",
            "a verification of the audit chain is running already; try again later",
            headers={"Retry-After": str(VERIFY_RETRY_AFTER_S)},
        )
    try:
        result = ctx.audit.verify(ctx.engine, batch=VERIFY_BATCH, anchors=ctx.anchors)
    finally:
        ctx.verifying.release()
    ctx.metrics.verified(result)
    return AuditVerification.model_validate(result, from_attributes=True)
