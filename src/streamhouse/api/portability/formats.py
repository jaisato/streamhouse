"""A page of a holder's data as JSON, NDJSON, CSV or Parquet, and which of them a request gets.

The format is the request's ``format=`` if it names one, or else the best of its ``Accept``,
weighed by quality (:func:`negotiate`); when none of the four is acceptable, 406
``not_acceptable``. Every format writes the same values (PR 14 decisions, ruling R28): the text
formats write each value as :func:`to_json_value` does (a time in UTC with six digits of
microseconds and a final ``Z``, an amount as exact text with its column's scale, ``"12.30"``, a
date in ISO 8601), and Parquet keeps the types (``timestamp[us, tz=UTC]``, ``decimal128``).

- ``json``: one object, ``{"data": [<row>, ...], "next_cursor", "as_of", "complete_until",
  "partial"}``; a null is ``null``.
- ``ndjson``: one JSON object per row, each on its line and ending in ``\\n``; a null is ``null``.
- ``csv``: RFC 4180 in UTF-8, a header with the column names, every line ending in ``\\r\\n``;
  a boolean is ``true`` or ``false`` and a null an empty field (no column holds an empty text: the
  contract's strings have a pattern or at least one character).
- ``parquet``: the page's table, compressed with zstd; a null is a null.

The last three carry the cursor and the cut in headers: ``X-Next-Cursor`` (absent on the last
page), ``X-As-Of``, ``X-Complete-Until`` and ``X-Partial`` (``true`` or ``false``, ruling R2).

A page holds up to ``max_page_size`` rows and the API has 512 MB, so the page is never turned into
Python objects whole: the text formats convert it :data:`BATCH_ROWS` rows at a time, and NDJSON
and CSV send each batch as it is written (a streamed answer). A column of times without a zone is
refused before anything is sent: such a time is no instant.
"""

from __future__ import annotations

import csv
import io
import json
import math
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from types import MappingProxyType
from typing import Any, Literal

import pyarrow as pa
import pyarrow.parquet as pq
from starlette.responses import Response, StreamingResponse

from streamhouse.api.errors import ApiError
from streamhouse.api.portability.query import Page

Format = Literal["json", "ndjson", "csv", "parquet"]

#: The media type of each format, in the order a tie in ``Accept`` prefers them. IANA registers
#: ``application/vnd.apache.parquet`` and ``text/csv`` (RFC 4180); NDJSON has no registered type.
MEDIA_TYPES: Mapping[Format, str] = MappingProxyType(
    {
        "json": "application/json",
        "ndjson": "application/x-ndjson",
        "csv": "text/csv; charset=utf-8",
        "parquet": "application/vnd.apache.parquet",
    }
)

#: A column's value in JSON: a record is flat, so it is never an array or an object.
type JsonValue = str | int | float | bool | None

#: The rows the text formats turn into Python objects, write and (NDJSON, CSV) send at a time.
BATCH_ROWS = 1_000

#: A qvalue (RFC 9110, section 12.4.2): from 0 to 1, with at most three decimals.
_QVALUE = re.compile(r"0(\.[0-9]{0,3})?|1(\.0{0,3})?")
#: How a range of ``Accept`` matches a media type, from the least specific to the most.
_ANY, _ANY_SUBTYPE, _EXACT = range(3)
_UTC_TIME = pa.timestamp("us", tz="UTC")


def negotiate(format_param: str | None, accept: str | None) -> Format:
    """The format of the answer: ``format_param`` if there is one, else the best of ``accept``.

    ``format_param`` is a format's name and wins over ``accept``. ``accept`` is weighed as RFC 9110
    says: a format takes the quality of the most specific range that matches its media type
    (``text/csv`` over ``text/*`` over ``*/*``), and the highest quality above 0 wins; on a tie,
    the format a range names more specifically, then the one the client lists first, then the
    order of :data:`MEDIA_TYPES`. Names and media types are compared without case; a range whose
    ``q`` is not a qvalue is left out, and other parameters do not count. No ``accept``, an empty
    one or ``*/*`` is ``json``.

    :class:`ApiError` 406 ``not_acceptable``, whose detail lists the formats and their media
    types, for a ``format_param`` that names no format (names are exact: ``JSON`` is none) or an
    ``accept`` that none of the four matches.
    """
    if format_param is not None:
        for fmt in MEDIA_TYPES:
            if format_param == fmt:
                return fmt
        raise _not_acceptable()
    if accept is None or not accept.strip():
        return "json"
    ranges = _media_ranges(accept)
    ranked = [(rank, fmt) for fmt in MEDIA_TYPES if (rank := _rank(fmt, ranges)) is not None]
    acceptable = [(rank, fmt) for rank, fmt in ranked if rank[0] > 0]
    if not acceptable:
        raise _not_acceptable()
    return max(acceptable, key=lambda ranked_format: ranked_format[0])[1]  # the first of the best


def _not_acceptable() -> ApiError:
    return ApiError(406, "not_acceptable", {"available": dict(MEDIA_TYPES)})


def _media_ranges(accept: str) -> list[tuple[str, str, float]]:
    """The ``(type, subtype, quality)`` of each range of ``accept``, in order and in lowercase.

    A range whose ``q`` is not a qvalue is left out; a malformed one stays and matches nothing.
    """
    ranges: list[tuple[str, str, float]] = []
    for item in accept.split(","):
        media, *params = item.split(";")
        kind, _, subtype = media.strip().lower().partition("/")
        quality = _quality(params)
        if quality is not None:
            ranges.append((kind, subtype, quality))
    return ranges


def _quality(params: list[str]) -> float | None:
    """The ``q`` among a range's parameters: 1 without one, ``None`` if it is not a qvalue."""
    for param in params:
        name, _, value = param.partition("=")
        if name.strip().lower() == "q":
            value = value.strip()
            return float(value) if _QVALUE.fullmatch(value) else None
    return 1.0


def _rank(fmt: Format, ranges: list[tuple[str, str, float]]) -> tuple[float, int, int] | None:
    """How ``fmt`` ranks against ``ranges`` (the larger, the better); ``None`` if none matches it.

    The rank is the quality of the most specific range that matches (the first, among equals),
    that specificity and minus that range's position.
    """
    kind, _, subtype = MEDIA_TYPES[fmt].partition(";")[0].partition("/")
    best: tuple[float, int, int] | None = None
    for position, (range_kind, range_subtype, quality) in enumerate(ranges):
        if (range_kind, range_subtype) == (kind, subtype):
            specificity = _EXACT
        elif (range_kind, range_subtype) == (kind, "*"):
            specificity = _ANY_SUBTYPE
        elif (range_kind, range_subtype) == ("*", "*"):
            specificity = _ANY
        else:
            continue
        if best is None or specificity > best[1]:
            best = (quality, specificity, -position)
    return best


def to_json_value(value: object) -> JsonValue:
    """``value`` as the text formats write it (ruling R28).

    A :class:`~decimal.Decimal` is its exact text, with the scale of its column and never in
    exponent notation (an amount of ``DECIMAL(12,2)`` is ``"12.30"``, not ``12.3``); a
    ``datetime`` is in UTC with six digits of microseconds and a final ``Z``
    (``"2026-11-02T23:58:00.123456Z"``); a ``date`` is ISO 8601; ``None``, a text, an integer, a
    boolean and a finite float are themselves. :class:`ValueError` for a datetime without a zone
    (no instant) and for a NaN or an infinity (JSON has none); :class:`TypeError` for a type that
    no column holds.
    """
    if value is None or isinstance(value, str | int):  # a bool is an int
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("JSON has no NaN or infinity")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("JSON has no NaN or infinity")
        return format(value, "f")
    if isinstance(value, datetime):
        return _utc_text(value)
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"no column holds a {type(value).__name__}: it has no JSON value")


def _utc_text(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("a datetime without a time zone is no instant")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def render(page: Page, fmt: Format) -> Response:
    """``page`` in ``fmt``, as the module says.

    :class:`ValueError`, before any answer exists, if a column of the page holds times without a
    zone.
    """
    return _RENDERERS[fmt](replace(page, rows=_in_utc(page.rows)))


def _in_utc(table: pa.Table) -> pa.Table:
    """``table`` with every column of times as ``timestamp[us, tz=UTC]``: the same instants.

    Arrow keeps a time as a count since the epoch in UTC whatever its zone, so a zone other than
    UTC is only relabelled. :class:`ValueError` for a column of times without a zone.
    """
    schema = table.schema
    for index, field in enumerate(table.schema):
        if pa.types.is_timestamp(field.type):
            if field.type.tz is None:
                raise ValueError(f"the column {field.name} holds times without a zone: no instants")
            schema = schema.set(index, field.with_type(_UTC_TIME))
    return table if schema.equals(table.schema) else table.cast(schema)


def _headers(page: Page) -> dict[str, str]:
    """The cursor and the cut of ``page``, for the formats that cannot hold them in the body."""
    headers = {
        "X-As-Of": _utc_text(page.as_of),
        "X-Complete-Until": _utc_text(page.complete_until),
        "X-Partial": "true" if page.partial else "false",
    }
    if page.next_cursor is not None:
        headers["X-Next-Cursor"] = page.next_cursor
    return headers


def _row_batches(table: pa.Table) -> Iterator[list[dict[str, Any]]]:
    """The rows of ``table`` as Python dicts, in order, :data:`BATCH_ROWS` at a time."""
    for batch in table.to_batches(max_chunksize=BATCH_ROWS):
        yield batch.to_pylist()


def _json_row(row: Mapping[str, object]) -> dict[str, JsonValue]:
    return {name: to_json_value(value) for name, value in row.items()}


def _dumps(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _json(page: Page) -> Response:
    """One JSON object, written a batch of rows at a time into one buffer."""
    body = io.BytesIO()
    body.write(b'{"data":[')
    for index, row in enumerate(row for rows in _row_batches(page.rows) for row in rows):
        if index:
            body.write(b",")
        body.write(_dumps(_json_row(row)).encode("utf-8"))
    body.write(b"]")
    cut: dict[str, JsonValue] = {
        "next_cursor": page.next_cursor,
        "as_of": _utc_text(page.as_of),
        "complete_until": _utc_text(page.complete_until),
        "partial": page.partial,
    }
    for name, value in cut.items():
        body.write(f",{_dumps(name)}:{_dumps(value)}".encode())
    body.write(b"}")
    return Response(body.getvalue(), media_type=MEDIA_TYPES["json"])


def _ndjson(page: Page) -> Response:
    return StreamingResponse(
        _ndjson_chunks(page.rows), media_type=MEDIA_TYPES["ndjson"], headers=_headers(page)
    )


def _ndjson_chunks(table: pa.Table) -> Iterator[bytes]:
    for rows in _row_batches(table):
        yield "".join(f"{_dumps(_json_row(row))}\n" for row in rows).encode("utf-8")


def _csv(page: Page) -> Response:
    return StreamingResponse(
        _csv_chunks(page.rows), media_type=MEDIA_TYPES["csv"], headers=_headers(page)
    )


def _csv_chunks(table: pa.Table) -> Iterator[bytes]:
    yield _csv_lines([table.column_names])
    for rows in _row_batches(table):
        yield _csv_lines([_csv_field(value) for value in row.values()] for row in rows)


def _csv_lines(records: Iterable[Iterable[str]]) -> bytes:
    text = io.StringIO()
    csv.writer(text, lineterminator="\r\n").writerows(records)
    return text.getvalue().encode("utf-8")


def _csv_field(value: object) -> str:
    """A value in CSV: the text of its JSON value, unquoted; empty for a null."""
    written = to_json_value(value)
    if written is None:
        return ""
    if isinstance(written, bool):
        return "true" if written else "false"
    return str(written)  # a float's str is its JSON text


def _parquet(page: Page) -> Response:
    body = io.BytesIO()
    pq.write_table(page.rows, body, compression="zstd")
    return Response(body.getvalue(), media_type=MEDIA_TYPES["parquet"], headers=_headers(page))


_RENDERERS: Mapping[Format, Callable[[Page], Response]] = MappingProxyType(
    {"json": _json, "ndjson": _ndjson, "csv": _csv, "parquet": _parquet}
)
