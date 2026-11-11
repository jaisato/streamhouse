"""What the OpenAPI document says of ``/me/exports``.

The texts of the operations and of their parameter, their legal basis, the model of the export a
holder asks for and that of an export as the API answers it; written for the clients, in Spanish,
as the rest of the document. :mod:`.exports` holds the routes and their logic, and takes all of
this from here.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from pydantic.config import JsonDict

from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.routes.data import SchemaTypeName
from streamhouse.api.routes.grants_docs import UtcTime
from streamhouse.api.sharing.exports import (
    MAX_OPEN_EXPORTS,
    ExportFormat,
    ExportJob,
    ExportRequest,
    ExportStatus,
)

#: The legal basis (``x-legal-basis``) of the three operations: the copy of a holder's data that
#: they may take away and the right to port it.
EXPORTS_LEGAL_BASIS = ("Data Act Art. 4(1)", "GDPR Art. 20(1)")

# --- the operations ---------------------------------------------------------------------------

_HOLDER_ONLY = " El titular es siempre el de la clave. Solo para el rol `holder`."
REQUEST_SUMMARY = "Pedir una exportación de tus datos"
REQUEST_DESCRIPTION = (
    "Pide una copia de tus datos en ficheros: uno por cada tipo de `types` (sin él, todos los tipos"
    " de registro y las sesiones), en Parquet o en CSV. La exportación espera en una cola hasta que"
    " la API la escribe, con un `manifest.json` que da las filas de cada fichero y su SHA-256;"
    " consulta su estado con `GET /me/exports/{export_id}`. Cada fichero trae lo mismo que darían"
    " `/me/data` y `/me/sessions` con `freshness=settled` en el momento en que se escribe, en el"
    " mismo orden: en CSV, el mismo texto. Puedes tener a la vez unas pocas pendientes o en"
    f" curso ({MAX_OPEN_EXPORTS} por defecto); la petición queda en la auditoría y, si no puede"
    " auditarse, no se hace." + _HOLDER_ONLY
)
LIST_SUMMARY = "Listar tus exportaciones"
LIST_DESCRIPTION = (
    "Todas las exportaciones que has pedido, también las fallidas y las caducadas, de la más nueva"
    " a la más antigua, cada una con su estado en el momento de la respuesta. No trae enlaces de"
    " descarga: los da `GET /me/exports/{export_id}`." + _HOLDER_ONLY
)
GET_SUMMARY = "Consultar una exportación y descargar sus ficheros"
GET_DESCRIPTION = (
    "El estado de tu exportación `export_id`. Si terminó bien y no ha caducado, trae también su"
    " manifiesto y un enlace de descarga firmado para el fichero de cada tipo (`files`), que vale"
    " hasta `url_expires_at` (15 minutos por defecto, nunca más allá de la caducidad de la"
    " exportación): vuelve a consultarla para tener enlaces nuevos. Cada entrega de enlaces queda"
    " en la auditoría antes de responder; si no puede auditarse, no se dan. Si falló, `error` dice"
    " por qué, sin ubicaciones. Una caducada responde 410 `export_expired`, y una que no es tuya,"
    " 404, como una que no existe." + _HOLDER_ONLY
)

# --- the parameter ----------------------------------------------------------------------------

EXPORT_ID = (
    "El identificador de tu exportación, tal como lo dan `POST /me/exports` y `GET /me/exports`."
)

# --- the models -------------------------------------------------------------------------------

#: What the document says of each field of an export asked for.
_REQUEST_FIELDS = {
    "format": "El formato de los ficheros: `parquet` (por defecto, comprimido con zstd) o `csv`"
    " (RFC 4180, con cabecera, en UTF-8).",
    "types": "Qué exportar, cada cosa una vez y al menos una: tipos de registro de `/me/data` y,"
    " con `sessions`, las sesiones. Sin él, todo.",
}


def _describe_request(schema: JsonDict) -> None:
    """Give the schema of an export asked for its descriptions, and say of ``types`` what the
    model checks of it in its validator, which the schema would not show."""
    schema["description"] = "Lo que exporta el titular: en qué formato y qué tipos."
    properties = cast(dict[str, JsonDict], schema["properties"])
    for name, text in _REQUEST_FIELDS.items():
        properties[name]["description"] = text
    listed = cast(list[JsonDict], properties["types"]["anyOf"])[0]
    listed.update(
        items={"type": "string", "enum": list(GRANT_SCOPES)}, minItems=1, uniqueItems=True
    )


class ExportBody(ExportRequest):
    """The body of ``POST /me/exports``: an :class:`ExportRequest`, validated as the store expects
    it, with the descriptions the document gives it."""

    model_config = ConfigDict(json_schema_extra=_describe_request)


class ManifestFile(BaseModel):
    """One file of an export as its manifest describes it."""

    model_config = ConfigDict(
        json_schema_extra={"description": "Un fichero de la exportación: el de un tipo."}
    )

    object: str = Field(description="El nombre del fichero, junto al manifiesto.")
    rows: int = Field(description="Cuántas filas tiene.")
    sha256: str = Field(
        description="El SHA-256 del fichero tal como lo guarda el almacén, en hexadecimal: el de"
        " lo que se descarga."
    )


class Manifest(BaseModel):
    """The manifest of an export, as ``manifest.json`` holds it beside its files."""

    model_config = ConfigDict(
        json_schema_extra={
            "description": "El manifiesto de la exportación: lo mismo que su `manifest.json`."
        }
    )

    export_id: UUID = Field(description="El identificador de la exportación.")
    format: ExportFormat = Field(description="El formato de los ficheros.")
    as_of: UtcTime = Field(
        description="El corte, en UTC: los ficheros traen lo anterior a este instante (el inicio,"
        " para las sesiones; las sesiones sin inicio, siempre)."
    )
    schema_version: str = Field(
        description="La versión de la forma de los datos: la del `$id` de los esquemas de"
        " `/me/data/schema`."
    )
    types: dict[SchemaTypeName, ManifestFile] = Field(
        description="El fichero de cada tipo, en el orden en que se pidieron."
    )


class ExportView(BaseModel):
    """An export as the API answers it: the store's, with its state at the time of the answer."""

    model_config = ConfigDict(
        json_schema_extra={
            "description": "Una exportación de un titular, con su estado en el momento de la"
            " respuesta."
        }
    )

    id: UUID = Field(description="El identificador de la exportación: el `export_id` de su ruta.")
    holder: str = Field(
        description="El `driver_pseudo_id` del titular que la pidió: de quién son los datos."
    )
    format: ExportFormat = Field(description="El formato de los ficheros: `parquet` o `csv`.")
    types: list[SchemaTypeName] = Field(description="Lo que exporta, en el orden en que se pidió.")
    status: ExportStatus = Field(
        description="Su estado al responder: `pending` (en la cola), `running` (escribiéndose),"
        " `succeeded` (lista para descargar), `failed` (fallida) o `expired` (caducada: sus"
        " ficheros se borran)."
    )
    created_at: UtcTime = Field(description="Cuándo se pidió, en UTC.")
    started_at: UtcTime | None = Field(
        description="Cuándo empezó a escribirse su último intento, en UTC; `null` si aún no."
    )
    finished_at: UtcTime | None = Field(
        description="Cuándo terminó, bien o mal, en UTC; `null` si no ha terminado."
    )
    expires_at: UtcTime | None = Field(
        description="Cuándo caduca, en UTC: en ese mismo instante deja de poder descargarse."
        " `null` hasta que termina bien."
    )
    error: str | None = Field(
        description="Por qué falló, en una línea y sin ubicaciones; `null` si no ha fallado."
    )
    files: dict[SchemaTypeName, str] | None = Field(
        description="El enlace de descarga firmado del fichero de cada tipo. Solo en"
        " `GET /me/exports/{export_id}` de una exportación lista para descargar; `null` en lo"
        " demás."
    )
    url_expires_at: UtcTime | None = Field(
        description="Hasta cuándo valen los enlaces de `files`, en UTC; `null` sin ellos."
    )
    manifest: Manifest | None = Field(description="El manifiesto, con `files`; `null` sin ellos.")

    @classmethod
    def of(
        cls,
        job: ExportJob,
        now: datetime,
        *,
        files: dict[str, str] | None = None,
        url_expires_at: datetime | None = None,
    ) -> ExportView:
        """``job`` as the API answers it at ``now``: expired once ``now`` reaches its expiry,
        before the sweep marks it so. With ``files``, the links and the manifest."""
        expired = job.status == "succeeded" and job.expires_at is not None and now >= job.expires_at
        listed: Any = {
            "id": job.id,
            "holder": job.holder,
            "format": job.format,
            "types": list(job.record_types),
            "status": "expired" if expired else job.status,
            "created_at": job.created_at,
            "started_at": job.started_at,
            "finished_at": job.finished_at,
            "expires_at": job.expires_at,
            "error": job.error,
            "files": files,
            "url_expires_at": url_expires_at,
            "manifest": None if files is None else job.manifest,
        }
        return cls.model_validate(listed)
