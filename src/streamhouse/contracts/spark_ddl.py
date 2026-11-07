"""Spark DDL of the wire format: the schema string that ``from_json`` needs to read an event.

The DDL is derived from :func:`~streamhouse.contracts.schema_export.wire_json_schema`, the JSON
Schema that is published under ``schemas/``, so the two cannot describe different messages. It types
the JSON as it is written, not as the lakehouse will store it:
UUIDs, datetimes, decimals and enumerations are ``STRING`` (the next layer casts them), integers are
``BIGINT`` (the contract bounds them to 64 bits), measurements are ``DOUBLE`` and ``payload`` is a
``STRUCT``. The DDL declares no ``NOT NULL``: every column accepts null.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from streamhouse.contracts.events import BaseEvent
from streamhouse.contracts.schema_export import wire_json_schema

#: Spark type of each JSON Schema type a field can have on the wire. Strings are plain ``STRING``
#: whatever their ``format``: that is how they are written.
_SCALAR_TYPES: Mapping[str, str] = {
    "string": "STRING",
    "integer": "BIGINT",
    "number": "DOUBLE",
    "boolean": "BOOLEAN",
}


def wire_ddl(model: type[BaseEvent]) -> str:
    """Return the Spark DDL schema of the messages of ``model``, columns in field order.

    For example ``event_id STRING, ..., payload STRUCT<session_id: STRING, meter_wh: BIGINT, ...>``,
    which ``from_json`` and ``spark.createDataFrame(..., schema=...)`` take as is.

    A ``ValueError`` names a field that has no Spark type (a list, a free-form object, a choice
    between several types), because the contract uses none of them.
    """
    return ", ".join(f"{name} {spark_type}" for name, spark_type in _columns(model).items())


def payload_ddl(model: type[BaseEvent]) -> str:
    """Return the Spark DDL of the fields of the ``payload`` of ``model``, in field order.

    It is the members of the ``payload STRUCT<...>`` that :func:`wire_ddl` gives, written as
    columns: ``session_id STRING, driver_pseudo_id STRING, meter_wh BIGINT, ...``. The next layer
    reads ``payload_json`` with it (``from_json``) and casts the strings it holds.
    """
    schema = wire_json_schema(model)
    payload = _resolve(schema["properties"]["payload"], schema.get("$defs", {}))
    return ", ".join(
        f"{name} {_spark_type(child, schema.get('$defs', {}))}"
        for name, child in payload["properties"].items()
    )


def _resolve(node: Mapping[str, Any], definitions: Mapping[str, Any]) -> Mapping[str, Any]:
    while "$ref" in node:
        node = definitions[node["$ref"].removeprefix("#/$defs/")]
    return node


def _columns(model: type[BaseEvent]) -> dict[str, str]:
    schema = wire_json_schema(model)
    definitions = schema.get("$defs", {})
    columns = {}
    for name, node in schema["properties"].items():
        if node.get("type") == "null":
            # The field is always null in this event (a heartbeat has no connector). It keeps the
            # type the envelope gives it, so that these columns are the same in every event type.
            columns[name] = _columns(BaseEvent)[name]
        else:
            columns[name] = _spark_type(node, definitions)
    return columns


def _spark_type(node: Mapping[str, Any], definitions: Mapping[str, Any]) -> str:
    if "$ref" in node:
        return _spark_type(_resolve(node, definitions), definitions)
    if "anyOf" in node:
        # An optional field is a type or null, and every column accepts null.
        alternatives = [option for option in node["anyOf"] if option.get("type") != "null"]
        if len(alternatives) != 1:
            raise ValueError("a field that may be one of several types has no Spark type")
        return _spark_type(alternatives[0], definitions)
    kind: Any = node.get("type")  # a JSON Schema type name, absent from some nodes
    if kind == "object" and "properties" in node:
        members = [
            f"{name}: {_spark_type(child, definitions)}"
            for name, child in node["properties"].items()
        ]
        return f"STRUCT<{', '.join(members)}>"
    try:
        return _SCALAR_TYPES[kind]
    except KeyError:
        raise ValueError(f"no Spark type for JSON Schema type {kind!r}") from None
