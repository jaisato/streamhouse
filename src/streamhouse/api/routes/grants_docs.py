"""What the OpenAPI document says of ``/me/grants`` and ``/grants``.

The texts of the operations and of their parameters, their legal basis, the model of the grant a
holder asks for and that of a grant as the API answers it; written for the clients, in Spanish, as
the rest of the document. :mod:`.grants` holds the routes and their logic, and takes all of this
from here; a page read under a grant is the page of a holder's own (:mod:`.data_docs`).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, PlainSerializer, WithJsonSchema
from pydantic.config import JsonDict

from streamhouse.api.keys import ORGANISATION_SLUG
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.routes import data_docs
from streamhouse.api.routes.data import SchemaTypeName
from streamhouse.api.sharing.grants import (
    DEFAULT_GRANT_DAYS,
    MAX_GRANT_DAYS,
    MAX_PURPOSE_LENGTH,
    MIN_PURPOSE_LENGTH,
    Grant,
    GrantRequest,
    GrantStatus,
)

#: The legal basis (``x-legal-basis``) of making and revoking a grant, of a holder's list of them,
#: of a third party's list and of the access under a grant.
GRANTING_LEGAL_BASIS = ("Data Act Art. 5(1)", "GDPR Art. 7(3)")
MY_GRANTS_LEGAL_BASIS = ("GDPR Art. 15(1)",)
RECEIVED_GRANTS_LEGAL_BASIS = ("Data Act Art. 5(1)",)
GRANTED_DATA_LEGAL_BASIS = ("Data Act Art. 5(1)", "Data Act Art. 6(1)", "GDPR Art. 20(2)")

# --- the operations ---------------------------------------------------------------------------

CREATE_SUMMARY = "Conceder a una organización acceso a tus datos"
CREATE_DESCRIPTION = (
    "Concede a la organización `grantee` (el sujeto de sus claves `third_party`) el acceso a lo"
    " que nombra `scope` de tus datos, para la finalidad `purpose`, hasta `expires_at` (como mucho"
    f" {MAX_GRANT_DAYS} días desde ahora; sin él, {DEFAULT_GRANT_DAYS}) y, con `data_since`, solo a"
    " los datos desde las 00:00 UTC de ese día. La organización los lee con"
    " `/grants/{grant_id}/data` y `/grants/{grant_id}/sessions` mientras la concesión esté"
    " vigente, y puedes revocarla cuando quieras. La concesión, con su finalidad, queda en la"
    " auditoría. El titular es siempre el de la clave: ningún campo lo cambia. Solo para el rol"
    " `holder`."
)
MY_GRANTS_SUMMARY = "Listar tus concesiones"
MY_GRANTS_DESCRIPTION = (
    "Todas las concesiones que has hecho, también las revocadas y las caducadas, de la más nueva a"
    " la más antigua, cada una con su estado en el momento de la respuesta. Solo para el rol"
    " `holder`."
)
REVOKE_SUMMARY = "Revocar una concesión"
REVOKE_DESCRIPTION = (
    "Revoca al momento tu concesión `grant_id`: desde la petición siguiente, la organización ya no"
    " lee nada con ella, tampoco a mitad de un recorrido. Revocar una que ya terminó (revocada o"
    " caducada) no cambia nada y responde igual. La revocación queda en la auditoría; si no puede"
    " auditarse, no se hace. Una concesión que no es tuya responde 404, como una que no existe."
    " Solo para el rol `holder`."
)
RECEIVED_SUMMARY = "Listar las concesiones vigentes que te han hecho"
RECEIVED_DESCRIPTION = (
    "Las concesiones vigentes hechas a tu organización, de la más nueva a la más antigua: de cada"
    " una, el titular, lo que cubre, desde qué día y hasta cuándo. Las revocadas y las caducadas no"
    " salen. Solo para el rol `third_party`."
)
_UNDER_A_GRANT = (
    " El titular es siempre el de la concesión, que se vuelve a leer en cada petición, y otra vez"
    " justo antes de entregar cada página, y la revocación vale desde que se confirma: la"
    " siguiente página de un recorrido ya no sale. Una lectura cuya segunda comprobación llega"
    " mientras se confirma la revocación (unos milisegundos) todavía se entrega, y su fila de"
    " auditoría queda detrás de la de la revocación. Una concesión que no"
    " es tuya, revocada, caducada o inexistente responde 404"
    " `not_found`, sin distinguir el motivo; lo que no está en su alcance, 403 `out_of_scope`, y"
    " la negativa queda en la auditoría. Si la concesión tiene `data_since`, ninguna página de un"
    " recorrido trae nada anterior a las 00:00 UTC de ese día: cuenta el más tardío de ese"
    " instante y `since`, y un `until` anterior da una página vacía. El cursor solo sigue un"
    " recorrido de la misma concesión. Cada página queda en la auditoría (`grant.data.read`, con"
    " la concesión y el titular) antes de enviarse; si no puede auditarse, no se envía. Solo para"
    " el rol `third_party`."
)
GRANTED_RECORDS_SUMMARY = "Leer con una concesión los registros de un titular"
GRANTED_RECORDS_DESCRIPTION = (
    "Una página de los registros del tipo `type` del titular de la concesión `grant_id`, con los"
    " mismos parámetros, formatos, orden y corte que `/me/data`." + _UNDER_A_GRANT
)
GRANTED_SESSIONS_SUMMARY = "Leer con una concesión las sesiones de un titular"
GRANTED_SESSIONS_DESCRIPTION = (
    "Una página de las sesiones de carga del titular de la concesión `grant_id`, con los mismos"
    " parámetros, formatos, orden y corte que `/me/sessions`; cada sesión, con su estado actual."
    + _UNDER_A_GRANT
)

# --- the parameters ---------------------------------------------------------------------------

GRANT_ID = "El identificador de la concesión, tal como lo da `GET /grants`."
MY_GRANT_ID = (
    "El identificador de tu concesión, tal como lo dan `POST /me/grants` y `GET /me/grants`."
)
GRANTED_RECORD_TYPE = data_docs.RECORD_TYPE + " Tiene que estar en el alcance de la concesión."
_LATER_OF_THE_TWO = " Si la concesión tiene `data_since`, cuenta el más tardío de los dos."
_EMPTY_BEFORE_DATA_SINCE = " Si es anterior al `data_since` de la concesión, la página va vacía."
GRANTED_RECORDS_SINCE = data_docs.RECORDS_SINCE + _LATER_OF_THE_TWO
GRANTED_RECORDS_UNTIL = data_docs.RECORDS_UNTIL + _EMPTY_BEFORE_DATA_SINCE
GRANTED_SESSIONS_SINCE = (
    data_docs.SESSIONS_SINCE
    + _LATER_OF_THE_TWO
    + " Con `data_since`, las sesiones sin inicio (`started_at` nulo) quedan siempre fuera."
)
GRANTED_SESSIONS_UNTIL = data_docs.SESSIONS_UNTIL + _EMPTY_BEFORE_DATA_SINCE

# --- the models -------------------------------------------------------------------------------

#: What the document says of each field of a grant asked for.
_REQUEST_FIELDS = {
    "grantee": "La organización a la que concedes el acceso: el identificador de sus claves"
    " `third_party`.",
    "scope": "Lo que concedes, cada cosa una vez y al menos una: tipos de registro de `/me/data` y,"
    " con `sessions`, las sesiones. `sessions` entrega cada sesión tal como la ves en"
    " `/me/sessions`, con los campos de su fin y de su recibo (la energía, los importes, el medio"
    " y el estado del pago y el id del recibo), aunque la concesión no incluya"
    " `payment_receipts`.",
    "purpose": f"Para qué: la finalidad del acceso, de {MIN_PURPOSE_LENGTH} a {MAX_PURPOSE_LENGTH}"
    " caracteres, sin caracteres de control (tampoco saltos de línea ni tabuladores), sin"
    " separadores de línea ni de párrafo (U+2028, U+2029) y sin los controles de incrustación,"
    " anulación y aislamiento de dirección (de U+202A a U+202E y de U+2066 a U+2069); las marcas"
    " de dirección y los caracteres de unión de ancho cero sí valen. Queda en la auditoría.",
    "expires_at": f"Cuándo caduca, con su zona: después de ahora y como mucho {MAX_GRANT_DAYS} días"
    f" después. Sin él, a los {DEFAULT_GRANT_DAYS} días.",
    "data_since": "El primer día (en UTC) de los datos que concedes, desde sus 00:00 UTC. Sin él,"
    " todos.",
}


def _describe_request(schema: JsonDict) -> None:
    """Give the schema of a grant asked for its descriptions, and say of ``grantee`` and ``scope``
    what the model checks of them in its validators, which the schema would not show."""
    schema["description"] = (
        "Lo que concede el titular: a qué organización, qué, para qué, hasta cuándo y desde qué"
        " día."
    )
    properties = cast(dict[str, JsonDict], schema["properties"])
    for name, text in _REQUEST_FIELDS.items():
        properties[name]["description"] = text
    properties["grantee"]["pattern"] = f"^{ORGANISATION_SLUG.pattern}$"
    properties["scope"].update(
        items={"type": "string", "enum": list(GRANT_SCOPES)}, minItems=1, uniqueItems=True
    )


class GrantBody(GrantRequest):
    """The body of ``POST /me/grants``: a :class:`GrantRequest`, validated as the store expects it,
    with the descriptions the document gives it."""

    model_config = ConfigDict(json_schema_extra=_describe_request)


#: A time as the API writes every one: in UTC, with microseconds and a final ``Z``.
UtcTime = Annotated[
    datetime,
    PlainSerializer(utc_text, return_type=str),
    WithJsonSchema({"type": "string", "format": "date-time"}),
]


class GrantView(BaseModel):
    """A grant as the API answers it: the store's, with its state at the time of the answer."""

    model_config = ConfigDict(
        json_schema_extra={
            "description": "Una concesión de un titular a una organización, con su estado en el"
            " momento de la respuesta."
        }
    )

    id: UUID = Field(description="El identificador de la concesión: el `grant_id` de sus rutas.")
    holder: str = Field(
        description="El `driver_pseudo_id` del titular que la hizo: de quién son los datos."
    )
    grantee: str = Field(
        description="La organización a la que se hizo: el sujeto de sus claves `third_party`."
    )
    scope: list[SchemaTypeName] = Field(
        description="Lo que cubre: tipos de registro de `/me/data` y, con `sessions`, las sesiones."
    )
    purpose: str = Field(description="Para qué: la finalidad que declaró el titular.")
    data_since: date | None = Field(
        description="El primer día (en UTC) de los datos que cubre, desde sus 00:00 UTC; `null`:"
        " todos."
    )
    created_at: UtcTime = Field(description="Cuándo se hizo, en UTC.")
    expires_at: UtcTime = Field(
        description="Cuándo caduca, en UTC: en ese mismo instante deja de valer."
    )
    revoked_at: UtcTime | None = Field(
        description="Cuándo la revocó el titular, en UTC; `null` si no la ha revocado."
    )
    status: GrantStatus = Field(
        description="Su estado al responder: `active` (vigente), `revoked` (revocada por el"
        " titular) o `expired` (caducada)."
    )

    @classmethod
    def of(cls, grant: Grant, now: datetime) -> GrantView:
        """``grant`` as the API answers it at ``now``."""
        return cls(
            id=grant.id,
            holder=grant.holder,
            grantee=grant.grantee,
            scope=cast(list[SchemaTypeName], list(grant.scope)),
            purpose=grant.purpose,
            data_since=grant.data_since,
            created_at=grant.created_at,
            expires_at=grant.expires_at,
            revoked_at=grant.revoked_at,
            status=grant.status(now),
        )
