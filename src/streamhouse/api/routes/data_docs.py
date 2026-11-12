"""What the OpenAPI document says of ``/me/data``, ``/me/sessions`` and ``/me/data/schema``.

The texts of the operations and of their parameters, their legal basis, the models of their JSON
answers and the table of a page's answer in its four formats; written for the clients, in Spanish,
as the rest of the document. :mod:`.data` holds the routes and their logic, and takes all of this
from here.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from streamhouse.api.portability.formats import MEDIA_TYPES
from streamhouse.config import ApiSettings


def _default_of(setting: str) -> str:
    """The default of an :class:`~streamhouse.config.ApiSettings` count, as the text writes
    thousands (``4 000``)."""
    return f"{ApiSettings.model_fields[setting].default:,}".replace(",", " ")


#: The legal basis (``x-legal-basis``) of the access to a holder's data, and of the metadata a
#: client needs to read them.
DATA_LEGAL_BASIS = ("Data Act Art. 4(1)", "GDPR Art. 15", "GDPR Art. 20(1)")
SCHEMA_LEGAL_BASIS = ("Data Act Art. 4(1) (metadatos necesarios para interpretar los datos)",)

# --- the operations ---------------------------------------------------------------------------

_THE_HOLDER = " El titular es siempre el de la clave: ningún parámetro ni cursor lo cambia."
_THE_REST_OF_A_PAGE = (
    " Para seguir, repite la petición con el `cursor` que da cada página (`next_cursor` en JSON,"
    " `X-Next-Cursor` en los demás formatos): todas las páginas de un recorrido cortan en el"
    " mismo `as_of`. El formato lo da `format` o, sin él, la cabecera `Accept`: JSON, NDJSON, CSV"
    " o Parquet. Cada página queda en la auditoría, con su número de registros, antes de"
    " enviarse; si no puede auditarse, no se envía. Solo para el rol `holder`."
)

RECORDS_SUMMARY = "Leer tus registros de un tipo"
RECORDS_DESCRIPTION = (
    "Una página de tus registros del tipo `type`: las filas de las tablas de eventos que llevan tu"
    " `driver_pseudo_id`, en el orden de `event_time` y `event_id`."
    + _THE_HOLDER
    + " `freshness=settled` (por defecto) solo trae lo anterior al momento de la primera página"
    " menos el tiempo de asentamiento (2 h por defecto), así que las páginas no cambian;"
    " `freshness=live` llega hasta ese momento, y lo último puede completarse después."
    + _THE_REST_OF_A_PAGE
)
SESSIONS_SUMMARY = "Leer tus sesiones de carga"
SESSIONS_DESCRIPTION = (
    "Una página de tus sesiones de carga: el inicio, el final y el recibo de cada una fusionados"
    " en una fila, con `is_complete` (si han llegado los tres eventos), en el orden de"
    " `started_at`, con las sesiones sin inicio (`started_at` nulo) al final, y `session_id`."
    + _THE_HOLDER
    + " El corte acota el inicio: `freshness=settled` (por defecto) trae las sesiones que"
    " empezaron antes del momento de la primera página menos el tiempo de asentamiento (2 h por"
    " defecto), y `freshness=live`, las que empezaron hasta ese momento. Cada sesión sale con su"
    " estado actual (final, energía, recibo), aunque llegara después del corte, así que la misma"
    " página puede traer otra cosa si se vuelve a pedir; `is_complete` dice si una sesión todavía"
    " puede cambiar. Las sesiones sin inicio (`started_at` nulo) salen siempre (sin `since` ni"
    " `until`), sea cual sea el corte, y cuando reciben su inicio pasan a su sitio en el orden: en"
    " un recorrido en curso, una de ellas puede quedarse sin salir. Un cliente que sincroniza"
    " vuelve a leer las sesiones con `is_complete` falso: desde el inicio de la más antigua"
    " (`since`) o, si alguna tenía `started_at` nulo, sin `since`." + _THE_REST_OF_A_PAGE
)
SCHEMA_SUMMARY = "Describir el formato de tus datos"
SCHEMA_DESCRIPTION = (
    "El JSON Schema (Draft 2020-12) de un registro del tipo `type` tal como lo dan `/me/data` y,"
    " con `type=sessions`, `/me/sessions`: cada columna, su tipo y si admite nulos. Sin `type`, la"
    " lista de los tipos con el `$id` de su esquema. No contiene datos personales: la puede usar"
    " cualquier rol y no queda en la auditoría."
)

# --- the parameters ---------------------------------------------------------------------------

RECORD_TYPE = (
    "El tipo de registro: `meter_values` (las lecturas del contador), `session_started`,"
    " `session_ended` o `payment_receipts`. Es obligatorio: cada tipo tiene sus propias columnas."
)
FORMAT = (
    "El formato de la respuesta: `json`, `ndjson`, `csv` o `parquet`. Gana a la cabecera `Accept`;"
    " sin él decide `Accept`, y sin `Accept`, JSON."
)
FRESHNESS = (
    "`settled`: solo lo asentado; en `/me/data`, en páginas que no cambian, y en `/me/sessions`,"
    " las sesiones que empezaron antes del corte, cada una con su estado actual. `live`: hasta"
    " ahora, con lo último quizá incompleto (`partial`). Con `cursor`, la de la primera página."
)
CURSOR = (
    "El cursor de la página anterior (`next_cursor` o `X-Next-Cursor`), tal cual; sin él, la"
    " primera página. Vale para el mismo tipo, la misma frescura y la misma vía: el de las rutas"
    " del titular (`/me/…`) no sigue un recorrido bajo una concesión, ni el de una concesión el de"
    " otra o el del titular."
)
LIMIT = (
    "Cuántos registros trae la página como mucho: al menos 1 y no más que la página más grande del"
    f" servicio ({_default_of('max_page_size')} salvo otra configuración). Sin él, el tamaño por"
    f" defecto ({_default_of('default_page_size')} salvo otra configuración)."
)
_NOT_AFTER_UNTIL = " No puede ser posterior a `until`."
_WITHOUT_A_START = (
    " Las sesiones sin inicio (`started_at` nulo: el recibo llegó antes que el inicio) quedan"
    " fuera, porque la cota es sobre el inicio; sin `since` ni `until`, salen al final."
)
RECORDS_SINCE = (
    "Solo los registros con `event_time` igual o posterior; con su zona." + _NOT_AFTER_UNTIL
)
RECORDS_UNTIL = "Solo los registros con `event_time` anterior; con su zona."
SESSIONS_SINCE = (
    "Solo las sesiones con `started_at` igual o posterior; con su zona."
    + _NOT_AFTER_UNTIL
    + _WITHOUT_A_START
)
SESSIONS_UNTIL = "Solo las sesiones con `started_at` anterior; con su zona." + _WITHOUT_A_START
SCHEMA_TYPE = (
    "El tipo cuyo esquema quieres: uno de los de `/me/data` o `sessions`. Sin él, la lista de los"
    " tipos."
)

# --- the answers ------------------------------------------------------------------------------


class DataPage(BaseModel):
    """A page in JSON, as :func:`~streamhouse.api.portability.formats.render` writes it."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Una página en JSON: sus datos y su corte."}
    )

    data: list[dict[str, Any]] = Field(
        description="Los registros de la página en el orden de su clave, cada uno con todas sus"
        " columnas; el esquema de cada tipo lo da `GET /me/data/schema`."
    )
    next_cursor: str | None = Field(
        description="El `cursor` de la página siguiente; `null` en la última."
    )
    as_of: str = Field(
        description="El corte de la página, en UTC, el mismo en todas las páginas de un recorrido."
        " En `/me/data` solo trae registros anteriores a este instante; en `/me/sessions`, sesiones"
        " que empezaron antes (y las que tienen `started_at` nulo), cada una con su estado actual.",
        json_schema_extra={"format": "date-time"},
    )
    complete_until: str = Field(
        description="Hasta dónde está completa la página, en UTC: en `settled`, el propio `as_of`;"
        " en `live`, `as_of` menos el tiempo de asentamiento.",
        json_schema_extra={"format": "date-time"},
    )
    partial: bool = Field(
        description="`true` si aún pueden llegar datos entre `complete_until` y `as_of`, como en"
        " `live`. En las sesiones habla de su inicio: una sesión con `is_complete` falso puede"
        " cambiar aunque sea `false`."
    )


class SchemaEntry(BaseModel):
    """A kind of record the API exports and the ``$id`` of its JSON Schema."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Un tipo de dato y el `$id` de su esquema."}
    )

    type: str = Field(description="El tipo: un valor de `type` en `/me/data`, o `sessions`.")
    id: str = Field(
        alias="$id",
        description="El `$id` de su JSON Schema (Draft 2020-12), que lleva la versión del formato.",
    )


class SchemaIndex(BaseModel):
    """What ``/me/data/schema`` answers without a type."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Los tipos de dato que exporta la API."}
    )

    types: list[SchemaEntry] = Field(
        description="Cada tipo con el `$id` de su esquema: los cuatro de `/me/data` y `sessions`."
    )


#: Said of every page's ``X-*`` headers: JSON carries the same in its body.
_IN_HEADERS = "Solo en NDJSON, CSV y Parquet (JSON lo lleva en el cuerpo):"


def page_response(what: str) -> dict[str, Any]:
    """The 200 of a page of ``what``: its four formats and the headers of its cut (new dicts).

    ``Cache-Control`` is not here: the app documents it on every route with personal data.
    """
    return {
        "model": DataPage,
        "description": f"Una página de {what}, en el formato pedido.",
        "content": {
            MEDIA_TYPES["ndjson"]: {
                "schema": {
                    "type": "string",
                    "description": "Un objeto JSON por registro, cada uno en su línea.",
                }
            },
            MEDIA_TYPES["csv"]: {
                "schema": {
                    "type": "string",
                    "description": "RFC 4180 en UTF-8, con una cabecera con los nombres de las"
                    " columnas; un nulo es un campo vacío.",
                }
            },
            MEDIA_TYPES["parquet"]: {
                "schema": {
                    "type": "string",
                    "format": "binary",
                    "description": "Un fichero Parquet con zstd, con los tipos de las columnas.",
                }
            },
        },
        "headers": {
            "X-Next-Cursor": {
                "description": f"{_IN_HEADERS} el `cursor` de la página siguiente; no está en la"
                " última.",
                "schema": {"type": "string"},
            },
            "X-As-Of": {
                "description": f"{_IN_HEADERS} el corte de la página (`as_of`), en UTC.",
                "schema": {"type": "string", "format": "date-time"},
            },
            "X-Complete-Until": {
                "description": f"{_IN_HEADERS} hasta dónde está completa (`complete_until`), en"
                " UTC.",
                "schema": {"type": "string", "format": "date-time"},
            },
            "X-Partial": {
                "description": f"{_IN_HEADERS} `true` si aún pueden llegar datos entre"
                " `complete_until` y `as_of` (`partial`); si no, `false`.",
                "schema": {"type": "string", "enum": ["true", "false"]},
            },
        },
    }


def schema_response() -> dict[str, Any]:
    """The 200 of ``/me/data/schema``: a type's JSON Schema, or the index of the types."""
    return {
        "model": SchemaIndex,
        "description": "El esquema del tipo pedido o, sin `type`, la lista de los tipos.",
        "content": {
            "application/schema+json": {
                "schema": {
                    "type": "object",
                    "description": "El JSON Schema (Draft 2020-12) de un registro del tipo.",
                }
            }
        },
    }
