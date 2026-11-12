"""JSON Schema (Draft 2020-12) of what a holder exports: one per record type, one for sessions.

A record is the flat object of its type's columns (:data:`~.records.RECORD_SPECS`). Each column has
the schema of the contract field it holds, generated from the event model in serialization mode,
so the patterns and enums are those of ``schemas/``: a decimal is text with the contract's pattern
(never a JSON number), a UUID carries its pattern. A time is the exception: the API
writes it in UTC with a final ``Z``, so its pattern is narrower than the contract's, which takes any
offset. The two columns the lakehouse adds, ``region`` and ``event_date``, have their own. A
session also has the derived ``is_complete``, a boolean. A column admits ``null``
where the table does: a record's where the contract's field is optional (Silver holds validated
events), a session's unless every event of the session sets it. Every column is always present
(``required``) and nothing else is (``additionalProperties: false``).
"""

from __future__ import annotations

import copy
from typing import Any

from pydantic.json_schema import GenerateJsonSchema, JsonSchemaValue
from pydantic_core import core_schema

from streamhouse.api.portability.records import RECORD_SPECS, SESSION_COLUMNS, RecordType
from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import EVENT_MODELS, WIRE_DECIMAL_REGEX, WIRE_UUID_REGEX

#: The version of the exported shape, in the ``$id`` of every schema. A change that could make a
#: client reject a row (a column removed, renamed or narrowed) takes a new one.
SCHEMA_VERSION = "1"

_DIALECT = "https://json-schema.org/draft/2020-12/schema"
_ID = "https://streamhouse.jasato.com/schemas/export/{name}.v{version}.json"

_DECIMAL_PATTERN = f"^{WIRE_DECIMAL_REGEX}$"
_UUID_PATTERN = f"^{WIRE_UUID_REGEX}$"
#: A time as the API writes it: RFC 3339 in UTC, seconds, a fraction of any length and ``Z``. Not
#: the contract's pattern, which also takes an offset (``+00:00``, ``+05:00``): a writer that sent
#: one would pass. ``[0-9]`` and not ``\d``, which a Python validator reads as any Unicode digit.
_DATETIME_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?Z$"
_DATETIME: JsonSchemaValue = {"type": "string", "format": "date-time", "pattern": _DATETIME_PATTERN}
_DATE: JsonSchemaValue = {
    "type": "string",
    "format": "date",
    "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}$",
}
_REGION: JsonSchemaValue = {
    "type": "string",
    "pattern": "^[A-Z]{3}$",
    "description": "The region: the third segment of charge_point_id.",
}

#: The columns of a record that the lakehouse adds to the event.
_RECORD_OWN: dict[str, JsonSchemaValue] = {
    "region": _REGION,
    "event_date": {**_DATE, "description": "The UTC date of event_time."},
}

#: The events a session is merged from; a field they share has the same schema in each.
_SESSION_EVENTS = (EventType.SessionStarted, EventType.SessionEnded, EventType.PaymentReceipt)
#: The columns of a session named after another field of its events.
_SESSION_RENAMED: dict[str, tuple[EventType, str]] = {
    "ended_at": (EventType.SessionEnded, "event_time"),
    "payment_status": (EventType.PaymentReceipt, "status"),
}
#: The columns of a session that no event brings: the lakehouse adds them, or the export derives
#: them (:data:`~.records.SESSION_DERIVED_COLUMNS`).
_SESSION_OWN: dict[str, JsonSchemaValue] = {
    "region": _REGION,
    "site_id": {"type": "string", "description": "The site of the charge point in the reference."},
    "updated_at": {**_DATETIME, "description": "When the session was last merged."},
    "start_date": {**_DATE, "description": "The UTC date of started_at."},
    "is_complete": {
        "type": "boolean",
        "description": "Whether the start event, the end event and the receipt have all arrived: "
        "started_at, meter_start_wh (only the start event brings it), ended_at and receipt_id "
        "are all set.",
    },
}
#: The columns every event of a session sets (its key, the pseudonym, the envelope), the merge
#: stamps or the export derives. Any other is NULL until the event that brings it arrives, or for
#: good: a receipt that comes before its start leaves ``started_at`` NULL, an unknown charge point
#: ``site_id``.
_SESSION_ALWAYS_SET = frozenset(
    {
        "session_id",
        "charge_point_id",
        "connector_id",
        "region",
        "driver_pseudo_id",
        "updated_at",
        "is_complete",
    }
)


class _ExportJsonSchema(GenerateJsonSchema):
    """Pydantic's generator with the contract's spellings of a decimal and a UUID, and UTC times.

    A column is described by its type, never by a serializer of the model: the API's formats write
    the values, not the model. The contract's only serializer writes a decimal as text in JSON,
    which pydantic would describe as any string; :meth:`decimal_schema` gives that text its pattern.
    :meth:`datetime_schema` gives a time the export's pattern, in UTC with ``Z``.
    """

    def ser_schema(
        self,
        schema: core_schema.SerSchema
        | core_schema.IncExSeqSerSchema
        | core_schema.IncExDictSerSchema,
    ) -> JsonSchemaValue | None:
        return None

    def decimal_schema(self, schema: core_schema.DecimalSchema) -> JsonSchemaValue:
        return {"type": "string", "pattern": _DECIMAL_PATTERN}

    def datetime_schema(self, schema: core_schema.DatetimeSchema) -> JsonSchemaValue:
        return {**super().datetime_schema(schema), "pattern": _DATETIME_PATTERN}

    def uuid_schema(self, schema: core_schema.UuidSchema) -> JsonSchemaValue:
        return {**super().uuid_schema(schema), "pattern": _UUID_PATTERN}


def _column(field: JsonSchemaValue) -> JsonSchemaValue:
    """A field of the model as a column: always present, so without the model's title or default."""
    return {key: value for key, value in field.items() if key not in {"title", "default"}}


def _event_fields(event_type: EventType) -> tuple[dict[str, JsonSchemaValue], JsonSchemaValue]:
    """The schemas of the envelope and payload fields of ``event_type``, and the enums they use."""
    model = EVENT_MODELS[event_type].model_json_schema(
        mode="serialization", schema_generator=_ExportJsonSchema
    )
    definitions: JsonSchemaValue = model.get("$defs", {})
    envelope: dict[str, JsonSchemaValue] = model["properties"]
    payload = definitions.pop(envelope.pop("payload")["$ref"].removeprefix("#/$defs/"))
    fields = {name: _column(field) for name, field in envelope.items()}
    fields.update({name: _column(field) for name, field in payload["properties"].items()})
    return fields, definitions


def _document(
    name: str,
    description: str,
    properties: dict[str, JsonSchemaValue],
    definitions: JsonSchemaValue,
) -> dict[str, Any]:
    schema: dict[str, Any] = {
        "$schema": _DIALECT,
        "$id": _ID.format(name=name, version=SCHEMA_VERSION),
        "title": name,
        "description": description,
        "type": "object",
        "properties": properties,
        "required": list(properties),
        "additionalProperties": False,
    }
    if definitions:
        schema["$defs"] = definitions
    return copy.deepcopy(schema)  # the module's constants never reach a caller


def record_schema(record_type: RecordType) -> dict[str, Any]:
    """The JSON Schema of one exported record of ``record_type``."""
    spec = RECORD_SPECS[record_type]
    fields, definitions = _event_fields(spec.event_type)
    available = {**fields, **_RECORD_OWN}
    properties = {column: available[column] for column in spec.columns}
    description = (
        f"A record of {spec.table.name} whose driver_pseudo_id is the holder's: the event "
        "(envelope and payload) with the region and UTC date the lakehouse adds."
    )
    return _document(str(record_type), description, properties, definitions)


def sessions_schema() -> dict[str, Any]:
    """The JSON Schema of one exported session of the holder."""
    by_event: dict[EventType, dict[str, JsonSchemaValue]] = {}
    definitions: JsonSchemaValue = {}
    for event_type in _SESSION_EVENTS:
        by_event[event_type], used = _event_fields(event_type)
        definitions.update(used)
    available = {name: field for fields in by_event.values() for name, field in fields.items()}
    available.update({column: by_event[e][name] for column, (e, name) in _SESSION_RENAMED.items()})
    available.update(_SESSION_OWN)
    properties = {
        column: available[column]
        if column in _SESSION_ALWAYS_SET
        else {"anyOf": [available[column], {"type": "null"}]}
        for column in SESSION_COLUMNS
    }
    description = (
        "A charging session of the holder: its start, end and receipt merged in one row, with "
        "the region, site and dates the lakehouse adds and whether all three have arrived."
    )
    return _document("sessions", description, properties, definitions)
