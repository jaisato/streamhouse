"""JSON Schema of the event wire format, exported as one versioned file per event type.

The files under ``schemas/`` are what a producer validates its messages against, so they describe
the JSON that :func:`~streamhouse.contracts.serde.encode_event` writes and
:func:`~streamhouse.contracts.serde.decode_event` reads. A test compares them byte by byte with what
this module generates, so a model cannot change without the published contract changing with it;
``make schemas`` regenerates them.

A schema can say what the shape of every field is, not every rule of the decoder: that the total of
a receipt is the sum of its parts, that a session started before it ended, how many digits a decimal
may have, or that a date exists. Those rules live in ``decode_event``, and the schema states the
ones it cannot express in its descriptions.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from pydantic.json_schema import GenerateJsonSchema, JsonSchemaMode, JsonSchemaValue
from pydantic_core import CoreSchema, core_schema

from streamhouse.contracts.events import (
    EVENT_MODELS,
    SCHEMA_MAJOR,
    WIRE_DATETIME_REGEX,
    WIRE_UUID_REGEX,
    BaseEvent,
)

# ``format`` is only an annotation for most validators, so each string that has one also carries the
# ``pattern`` that every validator enforces. The patterns spell out ``[0-9]`` and the hexadecimal
# classes: in JSON Schema (ECMA 262) ``\d`` is ASCII-only, but a Python validator reads it as any
# Unicode digit.

#: A decimal travels as plain text: digits with an optional fraction, no sign, exponent or spaces.
_DECIMAL_PATTERN = r"^[0-9]+(\.[0-9]+)?$"
#: The patterns of a UUID and of a date-time are the expressions that the decoder reads, and nothing
#: else (they live in ``events``, which this module imports), so a producer that follows the schema
#: is never refused for the spelling of one. A date-time needs an offset because a time without one
#: is ambiguous. That the month exists or the hour is below 24 is left to ``format`` and to the
#: decoder.
_UUID_PATTERN = f"^{WIRE_UUID_REGEX}$"
_DATETIME_PATTERN = f"^{WIRE_DATETIME_REGEX}$"

#: A reader of a schema file should know that it is not the place to change the contract.
_GENERATED = "Generated from streamhouse.contracts by `make schemas`; do not edit by hand."

#: The numeric bounds of a pydantic decimal, and how the description of a decimal words each.
_DECIMAL_LIMITS = (
    ("gt", "greater than"),
    ("ge", "not less than"),
    ("lt", "less than"),
    ("le", "not greater than"),
)


class _WireJsonSchema(GenerateJsonSchema):
    """Pydantic's schema generator, tightened to what the decoder accepts.

    By default pydantic describes how Python code may *build* a model: a decimal is a number or a
    string, a UUID or a datetime is any string with the right ``format``. On the wire a decimal is
    only canonical text, and a time needs an offset.
    """

    def generate(self, schema: CoreSchema, mode: JsonSchemaMode = "validation") -> JsonSchemaValue:
        json_schema = super().generate(schema, mode)
        json_schema["$schema"] = self.schema_dialect  # pydantic leaves it out
        json_schema["$comment"] = _GENERATED
        return json_schema

    def decimal_schema(self, schema: core_schema.DecimalSchema) -> JsonSchemaValue:
        max_digits = schema.get("max_digits")
        decimal_places = schema.get("decimal_places")
        if max_digits is None or decimal_places is None:
            raise ValueError("a decimal on the wire needs max_digits and decimal_places")
        bounds: Mapping[str, Any] = schema  # read by name: a TypedDict takes literal keys only
        limits = [f"{words} {bounds[key]}" for key, words in _DECIMAL_LIMITS if key in bounds]
        facts = [f"at most {max_digits} digits, {decimal_places} of them after the point", *limits]
        return {
            "type": "string",
            "pattern": _DECIMAL_PATTERN,
            "description": (
                "Decimal as plain text such as '19.44': digits with an optional fraction, "
                f"never a JSON number; {'; '.join(facts)}."
            ),
        }

    def datetime_schema(self, schema: core_schema.DatetimeSchema) -> JsonSchemaValue:
        if schema.get("tz_constraint") != "aware":
            raise ValueError("a datetime on the wire needs a timezone: use AwareDatetime")
        return {**super().datetime_schema(schema), "pattern": _DATETIME_PATTERN}

    def uuid_schema(self, schema: core_schema.UuidSchema) -> JsonSchemaValue:
        return {**super().uuid_schema(schema), "pattern": _UUID_PATTERN}


def wire_json_schema(model: type[BaseEvent]) -> dict[str, Any]:
    """Return the JSON Schema (Draft 2020-12) of the messages that ``model`` accepts.

    It is the schema of the input, so a field with a default may be missing: that is what a
    producer is allowed to send, and everything ``encode_event`` writes satisfies it.
    """
    return model.model_json_schema(schema_generator=_WireJsonSchema, mode="validation")


def export_schemas(out_dir: Path) -> list[Path]:
    """Write one ``<EventType>.v<major>.json`` file per event type to ``out_dir``.

    The directory is created if it does not exist, and files that are already there are replaced.
    The content is deterministic (sorted keys, two-space indent, one final newline) so that it can
    be compared byte by byte. Returns the files written, in the order of :class:`EventType`.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for event_type, model in EVENT_MODELS.items():
        path = out_dir / f"{event_type.value}.v{SCHEMA_MAJOR}.json"
        text = json.dumps(wire_json_schema(model), indent=2, sort_keys=True, ensure_ascii=False)
        path.write_bytes(f"{text}\n".encode())
        written.append(path)
    return written
