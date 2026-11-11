"""The four formats of a page, and which one a request gets.

A fixed page of three sessions (one with its amounts, one across midnight with fractions of a
second, one of which only the key is known, so every column that may be null is) must say the same
in every format: the same UTC time with a final ``Z`` in JSON, NDJSON and CSV and the same instant
as ``timestamp[us, tz=UTC]`` in Parquet; an amount as exact text (``"12.30"``) in JSON and CSV and
as ``decimal128(12, 2)`` in Parquet; a null as ``null``, an empty field and a null. Every row that
the JSON and NDJSON of a page hold, a real page of the fixtures or the fixed one, validates against
the schema of its type (ruling R28: times with ``Z``). The one free text, ``tariff_id``, comes back
intact from every format, quotes, commas, line breaks and formulas included (ruling R32: no
neutralising). The cursor and the cut travel in the JSON object, or in headers for the other three
(``partial`` and ``complete_until`` too, ruling R2), and every format is written whole before it
is answered, never streamed (ruling R41); a column no format can write is refused. The negotiation
takes ``format=`` over ``Accept``, weighs ``Accept`` by quality (a number, with or without its
leading zero) and answers 406 ``not_acceptable`` when ``Accept`` admits none; a ``format=`` that
names none is a bug of the caller, as the routes refuse it first.
"""

from __future__ import annotations

import csv
import io
import json
import secrets
from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from jsonschema import Draft202012Validator
from starlette.applications import Starlette
from starlette.responses import Response, StreamingResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from streamhouse.api.errors import ApiError
from streamhouse.api.portability.cursor import Cursor, encode
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.formats import (
    BATCH_ROWS,
    MEDIA_TYPES,
    Format,
    _csv_chunks,
    _ndjson_chunks,
    negotiate,
    render,
    to_json_value,
)
from streamhouse.api.portability.query import Page, fetch_page, fetch_sessions_page
from streamhouse.api.portability.records import (
    RECORD_SPECS,
    SESSION_COLUMNS,
    SESSIONS,
    RecordType,
)
from streamhouse.api.portability.schema import record_schema, sessions_schema
from streamhouse.api.portability.sources import DataSources, relation_sql
from streamhouse.lakehouse import duck

FIXTURES = Path(__file__).resolve().parents[3] / "fixtures" / "lakehouse"
HOLDERS = json.loads((FIXTURES / "holders.json").read_text(encoding="utf-8"))
HOLDER_A: str = HOLDERS["HOLDER_A"]
SOURCES = DataSources.from_root(FIXTURES)
KEY = secrets.token_bytes(32)
#: After every row of the fixtures.
LATER = datetime(2026, 12, 1, tzinfo=UTC)

FORMATS: tuple[Format, ...] = ("json", "ndjson", "csv", "parquet")
#: The formats that carry the cursor and the cut in headers.
HEADED: tuple[Format, ...] = ("ndjson", "csv", "parquet")

AS_OF = datetime(2026, 11, 3, 12, 0, tzinfo=UTC)
AS_OF_TEXT = "2026-11-03T12:00:00.000000Z"

#: A complete session with its amounts, at whole seconds.
AMOUNTS: dict[str, Any] = {
    "session_id": "01a1a000-0000-7000-8000-000000000001",
    "charge_point_id": "CP-ES-MAD-0003",
    "connector_id": 1,
    "region": "MAD",
    "site_id": "SITE-003",
    "driver_pseudo_id": HOLDER_A,
    "pepper_version": 1,
    "id_tag_type": "RFID",
    "tariff_id": "AC_STANDARD",
    "started_at": datetime(2026, 11, 2, 10, 0, tzinfo=UTC),
    "ended_at": datetime(2026, 11, 2, 10, 19, 30, tzinfo=UTC),
    "stop_reason": "EVDisconnected",
    "meter_start_wh": 120_000,
    "meter_stop_wh": 127_250,
    "energy_kwh": Decimal("7.250"),
    "price_energy": Decimal("10.15"),
    "price_time": Decimal("2.15"),
    "price_total": Decimal("12.30"),
    "vat_rate": Decimal("0.2100"),
    "payment_method": "CARD",
    "payment_status": "CAPTURED",
    "receipt_id": "01a1a000-0000-7000-8000-0000000000a1",
    "updated_at": datetime(2026, 11, 2, 10, 20, tzinfo=UTC),
    "start_date": date(2026, 11, 2),
    "is_complete": True,
}
#: A session that starts on the 2nd and ends on the 3rd, with fractions of a second.
MIDNIGHT: dict[str, Any] = {
    **AMOUNTS,
    "session_id": "01a1a000-0000-7000-8000-000000000002",
    "started_at": datetime(2026, 11, 2, 23, 58, 0, 123456, tzinfo=UTC),
    "ended_at": datetime(2026, 11, 3, 0, 1, 30, 654321, tzinfo=UTC),
    "energy_kwh": Decimal("0.700"),
    "price_energy": Decimal("0.98"),
    "price_time": Decimal("0.00"),
    "price_total": Decimal("0.98"),
    "receipt_id": "01a1a000-0000-7000-8000-0000000000a2",
    "updated_at": datetime(2026, 11, 3, 0, 2, tzinfo=UTC),
}
#: A session of which only the key is known: every column that may be null is.
NULLS: dict[str, Any] = {
    **dict.fromkeys(SESSION_COLUMNS),
    "session_id": "01a1a000-0000-7000-8000-000000000003",
    "charge_point_id": "CP-ES-MAD-0003",
    "connector_id": 1,
    "region": "MAD",
    "driver_pseudo_id": HOLDER_A,
    "updated_at": datetime(2026, 11, 3, 9, 0, tzinfo=UTC),
    "is_complete": False,
}
#: The rows of the fixed page in key order (``started_at NULLS LAST``), and where each one is.
FIXED_ROWS = (AMOUNTS, MIDNIGHT, NULLS)
AT_AMOUNTS, AT_MIDNIGHT, AT_NULLS = range(3)
CURSOR = encode(Cursor(SESSIONS, "settled", AS_OF, (None, NULLS["session_id"])), KEY)


@pytest.fixture(scope="module")
def pool() -> Iterator[DuckPool]:
    made = DuckPool(duck.connect, max_concurrent=1)
    yield made
    made.close()


def _records(pool: DuckPool, record_type: RecordType) -> Page:
    """The holder A's first page of ``record_type``, read from the fixtures as a route reads it."""
    uri = SOURCES.silver[record_type]
    with pool.cursor() as con:
        return fetch_page(
            con,
            relation_sql(uri),
            [uri],
            columns=RECORD_SPECS[record_type].columns,
            holder=HOLDER_A,
            as_of=LATER,
            complete_until=LATER,
            after=None,
            limit=1000,
            cursor_key=KEY,
            record_type=str(record_type),
            freshness="settled",
        )


def _sessions(pool: DuckPool) -> Page:
    """The holder A's first page of sessions, read from the fixtures as a route reads it."""
    with pool.cursor() as con:
        return fetch_sessions_page(
            con,
            relation_sql(SOURCES.sessions),
            [SOURCES.sessions],
            holder=HOLDER_A,
            as_of=LATER,
            complete_until=LATER,
            after=None,
            limit=1000,
            cursor_key=KEY,
            freshness="settled",
        )


@pytest.fixture(scope="module")
def session_schema(pool: DuckPool) -> pa.Schema:
    """The Arrow schema of a page of sessions as DuckDB returns it in UTC."""
    return _sessions(pool).rows.schema


def _fixed_page(
    schema: pa.Schema,
    *,
    next_cursor: str | None = CURSOR,
    complete_until: datetime = AS_OF,
) -> Page:
    rows = pa.Table.from_pylist(list(FIXED_ROWS), schema=schema)
    return Page(rows, next_cursor, AS_OF, complete_until)


@pytest.fixture(scope="module")
def page(session_schema: pa.Schema) -> Page:
    return _fixed_page(session_schema)


def _many(schema: pa.Schema, count: int) -> pa.Table:
    """``count`` sessions, one a minute from 2026-11-01 and every seventh full of nulls."""
    start = datetime(2026, 11, 1, tzinfo=UTC)
    rows: list[dict[str, Any]] = []
    for i in range(count):
        session_id = f"01a1a000-0000-7000-8000-{i:012x}"
        if i % 7 == 6:
            rows.append({**NULLS, "session_id": session_id})
            continue
        started = start + timedelta(minutes=i, microseconds=i)
        rows.append(
            {
                **AMOUNTS,
                "session_id": session_id,
                "started_at": started,
                "ended_at": started + timedelta(minutes=19, seconds=30),
                "start_date": started.date(),
                "price_total": Decimal(f"{i // 100}.{i % 100:02d}"),
            }
        )
    return pa.Table.from_pylist(rows, schema=schema)


def _served(response: Response) -> httpx.Response:
    """``response`` as a client gets it over HTTP."""
    app = Starlette(routes=[Route("/", lambda _request: response)])
    with TestClient(app) as client:
        return client.get("/")


def _ndjson_lines(content: bytes) -> list[bytes]:
    """The lines of an NDJSON body, each of which ends in ``\\n``."""
    assert content == b"" or content.endswith(b"\n")
    return content.split(b"\n")[:-1]


def _rows(fmt: Format, served: httpx.Response) -> list[dict[str, Any]]:
    """The rows a client reads from ``served`` in ``fmt``."""
    if fmt == "json":
        data: list[dict[str, Any]] = served.json()["data"]
        return data
    if fmt == "ndjson":
        return [json.loads(line) for line in _ndjson_lines(served.content)]
    if fmt == "csv":
        return list(csv.DictReader(io.StringIO(served.content.decode("utf-8"), newline="")))
    return pq.read_table(io.BytesIO(served.content)).to_pylist()


def _every_format(page: Page) -> dict[Format, list[dict[str, Any]]]:
    return {fmt: _rows(fmt, _served(render(page, fmt))) for fmt in FORMATS}


def _validator(schema: dict[str, Any]) -> Draft202012Validator:
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


# --- the same values in every format -----------------------------------------------------------


def test_the_same_row_has_the_same_utc_time_in_every_format(page: Page) -> None:
    rows = _every_format(page)
    parquet = pq.read_table(io.BytesIO(_served(render(page, "parquet")).content))

    for fmt in ("json", "ndjson", "csv"):
        midnight = rows[fmt][AT_MIDNIGHT]
        assert midnight["started_at"] == "2026-11-02T23:58:00.123456Z", fmt
        assert midnight["ended_at"] == "2026-11-03T00:01:30.654321Z", fmt
        assert midnight["start_date"] == "2026-11-02", fmt
        # a whole second keeps its six digits: every time of a column has the same width
        assert rows[fmt][AT_AMOUNTS]["started_at"] == "2026-11-02T10:00:00.000000Z", fmt
    for column in ("started_at", "ended_at", "updated_at"):
        assert parquet.schema.field(column).type == pa.timestamp("us", tz="UTC"), column
    midnight = rows["parquet"][AT_MIDNIGHT]
    assert midnight["started_at"] == datetime(2026, 11, 2, 23, 58, 0, 123456, tzinfo=UTC)
    assert midnight["ended_at"] == datetime(2026, 11, 3, 0, 1, 30, 654321, tzinfo=UTC)
    assert midnight["start_date"] == date(2026, 11, 2)


def test_an_amount_is_exact_text_in_json_and_csv_and_decimal128_in_parquet(page: Page) -> None:
    rows = _every_format(page)
    parquet = pq.read_table(io.BytesIO(_served(render(page, "parquet")).content))

    for fmt in ("json", "ndjson", "csv"):
        amounts, midnight = rows[fmt][AT_AMOUNTS], rows[fmt][AT_MIDNIGHT]
        assert amounts["price_total"] == "12.30", fmt
        assert amounts["energy_kwh"] == "7.250", fmt
        assert amounts["vat_rate"] == "0.2100", fmt
        assert midnight["price_time"] == "0.00", fmt
    assert '"price_total":"12.30"' in _served(render(page, "json")).text  # text, not a number
    assert parquet.schema.field("price_total").type == pa.decimal128(12, 2)
    assert parquet.schema.field("energy_kwh").type == pa.decimal128(12, 3)
    assert parquet.schema.field("vat_rate").type == pa.decimal128(5, 4)
    assert rows["parquet"][AT_AMOUNTS]["price_total"] == Decimal("12.30")
    assert str(rows["parquet"][AT_MIDNIGHT]["price_time"]) == "0.00"


def test_a_null_is_null_in_json_an_empty_field_in_csv_and_null_in_parquet(page: Page) -> None:
    rows = _every_format(page)
    nullable = [column for column in SESSION_COLUMNS if NULLS[column] is None]

    # a time, a date, an amount, an integer and a text among them
    assert {"started_at", "start_date", "price_total", "meter_stop_wh", "site_id"} <= set(nullable)
    for column in nullable:
        assert rows["json"][AT_NULLS][column] is None, column
        assert rows["ndjson"][AT_NULLS][column] is None, column
        assert rows["csv"][AT_NULLS][column] == "", column
        assert rows["parquet"][AT_NULLS][column] is None, column
    assert rows["csv"][AT_NULLS]["is_complete"] == "false"


def test_ndjson_holds_the_rows_of_the_json(page: Page) -> None:
    rows = _every_format(page)

    assert rows["ndjson"] == rows["json"]
    assert [list(row) for row in rows["json"]] == [list(SESSION_COLUMNS)] * len(FIXED_ROWS)


def test_csv_is_the_text_of_the_json_column_by_column(page: Page) -> None:
    rows = _every_format(page)

    def as_text(value: object) -> str:
        if value is None:
            return ""
        if isinstance(value, bool):
            return "true" if value else "false"
        return str(value)

    assert len(rows["csv"]) == len(rows["json"]) == len(FIXED_ROWS)
    for read, written in zip(rows["csv"], rows["json"], strict=True):
        assert read == {column: as_text(value) for column, value in written.items()}


def test_parquet_holds_the_page_as_it_is(page: Page) -> None:
    content = _served(render(page, "parquet")).content

    assert pq.read_table(io.BytesIO(content)).equals(page.rows)


# --- the shape of each format ------------------------------------------------------------------


def test_ndjson_is_one_json_object_per_line_with_a_final_newline(page: Page) -> None:
    served = _served(render(page, "ndjson"))
    lines = _ndjson_lines(served.content)

    assert served.content.endswith(b"\n")
    assert len(lines) == len(FIXED_ROWS)
    assert [json.loads(line)["session_id"] for line in lines] == [
        row["session_id"] for row in FIXED_ROWS
    ]


def test_csv_is_utf8_with_a_header_and_crlf_line_ends(page: Page) -> None:
    text = _served(render(page, "csv")).content.decode("utf-8")
    records = text.split("\r\n")

    assert records[0] == ",".join(SESSION_COLUMNS)
    assert records[-1] == ""  # the last line ends in \r\n too
    assert len(records) == 1 + len(FIXED_ROWS) + 1
    assert "\n" not in text.replace("\r\n", "")
    reader = csv.DictReader(io.StringIO(text, newline=""))
    assert reader.fieldnames == list(SESSION_COLUMNS)
    assert [row["session_id"] for row in reader] == [row["session_id"] for row in FIXED_ROWS]


def test_json_is_the_rows_with_the_cursor_and_the_cut(page: Page) -> None:
    served = _served(render(page, "json"))
    body = served.json()

    assert list(body) == ["data", "next_cursor", "as_of", "complete_until", "partial"]
    assert [row["session_id"] for row in body["data"]] == [row["session_id"] for row in FIXED_ROWS]
    assert body["next_cursor"] == CURSOR
    assert body["as_of"] == AS_OF_TEXT
    assert body["complete_until"] == AS_OF_TEXT
    assert body["partial"] is False
    assert served.headers["content-type"] == "application/json"
    assert served.headers["content-length"] == str(len(served.content))
    for header in ("x-next-cursor", "x-as-of", "x-complete-until", "x-partial"):
        assert header not in served.headers, header  # the JSON says it in the body


@pytest.mark.parametrize("fmt", HEADED)
def test_the_other_formats_carry_the_cursor_and_the_cut_in_headers(page: Page, fmt: Format) -> None:
    served = _served(render(page, fmt))

    assert served.headers["content-type"] == MEDIA_TYPES[fmt]
    assert served.headers["x-next-cursor"] == CURSOR
    assert served.headers["x-as-of"] == AS_OF_TEXT
    assert served.headers["x-complete-until"] == AS_OF_TEXT
    assert served.headers["x-partial"] == "false"


def test_the_media_types() -> None:
    assert dict(MEDIA_TYPES) == {
        "json": "application/json",
        "ndjson": "application/x-ndjson",
        "csv": "text/csv; charset=utf-8",
        "parquet": "application/vnd.apache.parquet",
    }


@pytest.mark.parametrize("fmt", FORMATS)
def test_a_live_page_says_it_is_partial_and_until_when_it_is_complete(
    session_schema: pa.Schema, fmt: Format
) -> None:
    live = _fixed_page(session_schema, complete_until=AS_OF - timedelta(hours=2))
    served = _served(render(live, fmt))

    if fmt == "json":
        assert served.json()["partial"] is True
        assert served.json()["complete_until"] == "2026-11-03T10:00:00.000000Z"
    else:
        assert served.headers["x-partial"] == "true"
        assert served.headers["x-complete-until"] == "2026-11-03T10:00:00.000000Z"


@pytest.mark.parametrize("fmt", FORMATS)
def test_the_last_page_has_no_cursor(session_schema: pa.Schema, fmt: Format) -> None:
    served = _served(render(_fixed_page(session_schema, next_cursor=None), fmt))

    if fmt == "json":
        assert served.json()["next_cursor"] is None
    else:
        assert "x-next-cursor" not in served.headers
        assert served.headers["x-as-of"] == AS_OF_TEXT


def test_an_empty_page_in_every_format(session_schema: pa.Schema) -> None:
    empty = Page(session_schema.empty_table(), None, AS_OF, AS_OF)

    assert _served(render(empty, "json")).json()["data"] == []
    assert _served(render(empty, "ndjson")).content == b""
    assert _served(render(empty, "csv")).content == (",".join(SESSION_COLUMNS) + "\r\n").encode()
    parquet = pq.read_table(io.BytesIO(_served(render(empty, "parquet")).content))
    assert parquet.num_rows == 0
    assert parquet.schema.equals(session_schema)


def test_parquet_of_ten_thousand_rows_reads_back_the_same_rows(session_schema: pa.Schema) -> None:
    table = _many(session_schema, 10_000)
    content = _served(render(Page(table, None, AS_OF, AS_OF), "parquet")).content

    back = pq.read_table(io.BytesIO(content))
    assert back.num_rows == 10_000
    assert back.equals(table)
    metadata = pq.ParquetFile(io.BytesIO(content)).metadata
    assert {
        metadata.row_group(g).column(c).compression
        for g in range(metadata.num_row_groups)
        for c in range(metadata.num_columns)
    } == {"ZSTD"}


@pytest.mark.parametrize("fmt", FORMATS)
def test_every_format_is_written_whole_before_it_is_answered(
    session_schema: pa.Schema, fmt: Format
) -> None:
    # The route writes the page within its slot of DuckDB (ruling R41): a streamed answer would
    # write it after the slot is given back, as many at a time as there are threads.
    big = Page(_many(session_schema, 2 * BATCH_ROWS + 1), None, AS_OF, AS_OF)

    response = render(big, fmt)

    assert not isinstance(response, StreamingResponse)
    assert response.headers["content-length"] == str(len(response.body))
    assert len(_rows(fmt, _served(response))) == 2 * BATCH_ROWS + 1


def test_the_text_formats_turn_a_page_into_python_a_batch_of_rows_at_a_time(
    session_schema: pa.Schema,
) -> None:
    """The whole page is never Python objects at once: the body is written batch by batch."""
    table = _many(session_schema, 2 * BATCH_ROWS + 1)

    ndjson = list(_ndjson_chunks(table))
    text = list(_csv_chunks(table))

    assert [chunk.count(b"\n") for chunk in ndjson] == [BATCH_ROWS, BATCH_ROWS, 1]
    assert [chunk.count(b"\r\n") for chunk in text] == [1, BATCH_ROWS, BATCH_ROWS, 1]  # header
    assert all(chunk.endswith(b"\n") for chunk in [*ndjson, *text])  # no row split in two


# --- times in UTC whatever the page ------------------------------------------------------------


def test_a_time_in_another_zone_is_written_in_utc() -> None:
    madrid = pa.timestamp("us", tz="Europe/Madrid")
    instant = datetime(2026, 11, 2, 23, 58, 0, 123456, tzinfo=UTC)
    table = pa.table({"event_time": pa.array([instant], type=madrid)})
    zoned = Page(table, None, AS_OF, AS_OF)

    parquet = pq.read_table(io.BytesIO(_served(render(zoned, "parquet")).content))
    assert parquet.schema.field("event_time").type == pa.timestamp("us", tz="UTC")
    assert parquet["event_time"][0].as_py() == instant
    for fmt in ("json", "ndjson", "csv"):
        assert _rows(fmt, _served(render(zoned, fmt)))[0]["event_time"] == (
            "2026-11-02T23:58:00.123456Z"
        ), fmt


@pytest.mark.parametrize("fmt", FORMATS)
def test_a_time_without_a_zone_is_refused_before_anything_is_sent(fmt: Format) -> None:
    table = pa.table({"event_time": pa.array([datetime(2026, 11, 2, 23, 58)], pa.timestamp("us"))})

    with pytest.raises(ValueError, match="event_time"):
        render(Page(table, None, AS_OF, AS_OF), fmt)


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize(
    ("data_type", "value"),
    [(pa.time64("us"), time(12, 0)), (pa.list_(pa.int64()), [1, 2]), (pa.binary(), b"\x00")],
    ids=["time", "list", "binary"],
)
def test_a_column_of_a_type_no_format_writes_is_refused_before_anything_is_sent(
    fmt: Format, data_type: pa.DataType, value: object
) -> None:
    table = pa.table({"event_id": ["e1"], "odd": pa.array([value], type=data_type)})

    with pytest.raises(TypeError, match="odd"):
        render(Page(table, None, AS_OF, AS_OF), fmt)


# --- free text ---------------------------------------------------------------------------------

#: What ``tariff_id``, the one free text exported (1 to 36 characters, no pattern), may hold: the
#: characters CSV quotes, text beyond ASCII, and what a spreadsheet would read as a formula.
FREE_TEXTS = (
    'Tarifa "Noche", ñ',
    "línea 1\nlínea 2",
    "fin\r\n",
    "=1+1",
    "+34",
    "-12.30",
    "@SUM(A1)",
)


def _free_text_page(schema: pa.Schema, *texts: str) -> Page:
    rows = [
        {**AMOUNTS, "session_id": f"01a1a000-0000-7000-8000-{i:012x}", "tariff_id": text}
        for i, text in enumerate(texts)
    ]
    return Page(pa.Table.from_pylist(rows, schema=schema), None, AS_OF, AS_OF)


@pytest.mark.parametrize("fmt", FORMATS)
def test_free_text_comes_back_intact(session_schema: pa.Schema, fmt: Format) -> None:
    page = _free_text_page(session_schema, *FREE_TEXTS)

    rows = _rows(fmt, _served(render(page, fmt)))
    assert [row["tariff_id"] for row in rows] == list(FREE_TEXTS)


def test_csv_writes_a_formula_as_it_is(session_schema: pa.Schema) -> None:
    """Ruling R32: portability owes the exact value, and a negative number starts with ``-``."""
    page = _free_text_page(session_schema, "=1+1")

    record = _served(render(page, "csv")).content.decode("utf-8").split("\r\n")[1]
    assert ",RFID,=1+1,2026-11-02T10:00:00.000000Z," in record  # no quote, apostrophe or tab


# --- every row validates against its schema ----------------------------------------------------


@pytest.mark.parametrize("fmt", ["json", "ndjson"])
@pytest.mark.parametrize("record_type", [*RecordType, SESSIONS])
def test_every_row_of_a_real_page_validates_against_its_schema(
    pool: DuckPool, record_type: str, fmt: Format
) -> None:
    if record_type == SESSIONS:
        page, schema = _sessions(pool), sessions_schema()
    else:
        kind = RecordType(record_type)
        page, schema = _records(pool, kind), record_schema(kind)
    validator = _validator(schema)

    rows = _rows(fmt, _served(render(page, fmt)))
    assert rows
    assert len(rows) == page.rows.num_rows
    for row in rows:
        validator.validate(row)


@pytest.mark.parametrize("fmt", ["json", "ndjson"])
def test_every_row_of_the_fixed_page_validates_against_the_sessions_schema(
    page: Page, fmt: Format
) -> None:
    validator = _validator(sessions_schema())

    for row in _rows(fmt, _served(render(page, fmt))):
        validator.validate(row)


# --- to_json_value -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("12.30"), "12.30"),
        (Decimal("7.250"), "7.250"),
        (Decimal("0.2100"), "0.2100"),
        (Decimal("0.00"), "0.00"),
        (Decimal("1E+2"), "100"),  # never in exponent notation
        (datetime(2026, 11, 2, 23, 58, 0, 123456, tzinfo=UTC), "2026-11-02T23:58:00.123456Z"),
        (datetime(2026, 11, 2, 10, 0, tzinfo=UTC), "2026-11-02T10:00:00.000000Z"),
        (
            datetime(2026, 11, 3, 0, 58, 0, 123456, tzinfo=timezone(timedelta(hours=1))),
            "2026-11-02T23:58:00.123456Z",
        ),
        (
            datetime(2026, 11, 3, 0, 58, tzinfo=ZoneInfo("Europe/Madrid")),
            "2026-11-02T23:58:00.000000Z",
        ),
        (date(2026, 11, 2), "2026-11-02"),
        (None, None),
        (True, True),
        (False, False),
        (7, 7),
        (7400.5, 7400.5),
        ("MAD", "MAD"),
    ],
)
def test_to_json_value(value: object, expected: object) -> None:
    written = to_json_value(value)

    assert written == expected
    assert type(written) is type(expected)


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (datetime(2026, 11, 2, 23, 58), "no instant"),
        (float("nan"), "no NaN or infinity"),
        (float("inf"), "no NaN or infinity"),
        (Decimal("NaN"), "no NaN or infinity"),
        (Decimal("-Infinity"), "no NaN or infinity"),
    ],
)
def test_to_json_value_refuses_what_is_no_json_value(value: object, reason: str) -> None:
    with pytest.raises(ValueError, match=reason):
        to_json_value(value)


@pytest.mark.parametrize("value", [b"bytes", time(12, 0), [1, 2], {"a": 1}])
def test_to_json_value_refuses_a_type_no_column_holds(value: object) -> None:
    with pytest.raises(TypeError):
        to_json_value(value)


# --- negotiate ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("format_param", "accept", "expected"),
    [
        (None, None, "json"),
        (None, "", "json"),
        (None, " ", "json"),
        (None, "*/*", "json"),
        (None, "text/csv;q=0.9, application/json;q=0.1", "csv"),
        ("parquet", "application/json", "parquet"),
        ("ndjson", None, "ndjson"),
        ("csv", "image/png", "csv"),
        (None, "application/json", "json"),
        (None, "application/x-ndjson", "ndjson"),
        (None, "text/csv", "csv"),
        (None, "application/vnd.apache.parquet", "parquet"),
        (None, "text/*", "csv"),
        (None, "application/*", "json"),
        # the type it names beats a wildcard of the same quality, whatever the order
        (None, "*/*, text/csv", "csv"),
        (None, "application/*, application/vnd.apache.parquet", "parquet"),
        # a higher quality beats a type named
        (None, "text/csv;q=0.5, */*", "json"),
        (None, "*/*;q=0.1, text/csv;q=0.5", "csv"),
        # the most specific range gives a format its quality: csv refused, in either order
        (None, "text/*;q=0.8, text/csv;q=0, application/json;q=0.2", "json"),
        (None, "text/csv;q=0, text/*;q=0.8, application/json;q=0.2", "json"),
        # same quality and specificity: the order of the client
        (None, "application/x-ndjson, application/json", "ndjson"),
        (None, "TEXT/CSV; Q=0.5", "csv"),
        (None, "text/csv; charset=utf-8", "csv"),
        (None, "text/csv;q=1.000, application/json;q=0.999", "csv"),
        # q is a number, with or without its leading zero; above 1 it counts as 1
        (None, "text/html, image/gif, image/jpeg, *; q=.2, */*; q=.2", "json"),  # Java's default
        (None, "*/*;q=.2", "json"),
        (None, "*/*;q=0.8,text/csv;q=.9", "csv"),
        (None, "application/json;q=.5", "json"),
        (None, "text/csv;q=0.1234, application/json;q=0.5", "json"),
        (None, "text/csv;q=0.5678, application/json;q=0.5", "csv"),
        (None, "text/csv;q=2, application/json;q=0.5", "csv"),
        (None, "application/json, text/csv;q=5", "json"),  # 5 counts as 1: the client's order
        (None, "text/csv;q=-1, */*;q=0.1", "json"),  # below 0: csv refused
        # a q that is no number leaves its range out
        (None, "text/csv;q=abc, application/json;q=0.5", "json"),
        (None, "text/csv;q=nan, application/json;q=0.5", "json"),
        (None, "text/csv;q=, application/json;q=0.5", "json"),
        (None, "image/png, text/csv;q=0.1", "csv"),
    ],
)
def test_negotiate(format_param: str | None, accept: str | None, expected: Format) -> None:
    assert negotiate(format_param, accept) == expected


@pytest.mark.parametrize(
    ("format_param", "accept"),
    [
        (None, "image/png"),
        (None, "text/csv;q=0, application/*;q=0"),
        (None, "*/*;q=0"),
        (None, "garbage"),
        (None, "text/csv;q=abc"),
    ],
)
def test_an_accept_that_matches_no_format_is_406(format_param: str | None, accept: str) -> None:
    with pytest.raises(ApiError) as caught:
        negotiate(format_param, accept)

    assert caught.value.status == 406
    assert caught.value.code == "not_acceptable"
    assert caught.value.detail == {"available": dict(MEDIA_TYPES)}


@pytest.mark.parametrize(
    ("format_param", "accept"),
    [("xml", None), ("JSON", "application/json"), ("", "application/json")],
)
def test_a_format_that_is_none_of_the_four_is_a_bug_of_the_caller(
    format_param: str, accept: str | None
) -> None:
    """The routes refuse it with 422 when they type the parameter, before negotiating."""
    with pytest.raises(ValueError, match="no format"):
        negotiate(format_param, accept)
