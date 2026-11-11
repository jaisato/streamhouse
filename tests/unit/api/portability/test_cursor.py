"""The pagination cursor: opaque text, signed, and good only for the query that issued it.

The format is the base64url (no padding) of the JSON ``{"v":2,"t":<type>,"f":<freshness>,
"g":<grant id or null>,"a":<as_of>,"k":[<last time or null>,<last id>]}`` followed by its
HMAC-SHA256, truncated to 16 bytes, under the cursor subkey. ``g`` is the way the walk came in:
the holder's own routes (``null``) or one grant. Anything else is an :class:`InvalidCursor`:
another signature, version, type, freshness or way in, text that is not base64url or JSON, or
more than 512 characters. A cursor holds no holder: the holder of a page always comes from the key
that asks for it, or from the grant it reads under.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest

from streamhouse.api.portability.cursor import (
    MAX_CURSOR_LENGTH,
    Cursor,
    InvalidCursor,
    decode,
    encode,
)

KEY = secrets.token_bytes(32)
AS_OF = datetime(2026, 11, 10, 10, 0, tzinfo=UTC)
LAST = (
    datetime(2026, 11, 2, 10, 0, 0, 500_000, tzinfo=UTC),
    "01a19bb3-9500-7000-8000-5e550000001b",
)
CURSOR = Cursor("meter_values", "settled", AS_OF, LAST)
GRANT = UUID("01a19bb3-9500-7000-8000-5e5500000a01")
BASE64URL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"


def _signed(payload: bytes, key: bytes = KEY) -> str:
    """A cursor in the published format around ``payload``, whatever the payload says."""
    tag = hmac.new(key, payload, hashlib.sha256).digest()[:16]
    return base64.urlsafe_b64encode(payload + tag).rstrip(b"=").decode("ascii")


def _payload(**changes: object) -> bytes:
    fields: dict[str, object] = {
        "v": 2,
        "t": "meter_values",
        "f": "settled",
        "g": None,
        "a": "2026-11-10T10:00:00.000000Z",
        "k": ["2026-11-02T10:00:00.500000Z", LAST[1]],
    }
    fields.update(changes)
    return json.dumps(fields, separators=(",", ":")).encode()


def _decode(
    raw: str,
    record_type: str = "meter_values",
    freshness: Any = "settled",
    grant_id: UUID | None = None,
) -> Cursor:
    return decode(raw, KEY, record_type=record_type, freshness=freshness, grant_id=grant_id)


def test_a_cursor_comes_back_as_it_went() -> None:
    assert _decode(encode(CURSOR, KEY)) == CURSOR


def test_the_cursor_is_the_published_format_url_safe_and_short() -> None:
    raw = encode(CURSOR, KEY)
    granted = encode(Cursor("meter_values", "settled", AS_OF, LAST, GRANT), KEY)

    assert raw == _signed(_payload())
    assert granted == _signed(_payload(g=str(GRANT)))
    assert re.fullmatch(r"[A-Za-z0-9_-]+", raw)
    assert re.fullmatch(r"[A-Za-z0-9_-]+", granted)
    assert len(raw) < MAX_CURSOR_LENGTH / 2  # UUIDs and microsecond times: about 230 characters
    assert len(granted) < MAX_CURSOR_LENGTH * 0.6  # and a grant's id: about 280


def test_a_cursor_issued_under_a_grant_comes_back_with_it() -> None:
    cursor = Cursor("sessions", "live", AS_OF, (None, "s"), GRANT)

    assert _decode(encode(cursor, KEY), "sessions", "live", GRANT) == cursor


@pytest.mark.parametrize(
    ("issued_under", "presented_under"),
    [(None, GRANT), (GRANT, None), (GRANT, uuid4())],
    ids=["holder-to-grant", "grant-to-holder", "grant-to-another-grant"],
)
def test_a_cursor_presented_by_another_way_in_is_invalid(
    issued_under: UUID | None, presented_under: UUID | None
) -> None:
    """The holder's own routes and each grant are walks of their own: none takes another's."""
    raw = encode(Cursor("meter_values", "settled", AS_OF, LAST, issued_under), KEY)

    with pytest.raises(InvalidCursor, match="another way in"):
        _decode(raw, grant_id=presented_under)


def test_a_cursor_after_a_session_without_a_start_carries_a_null_time() -> None:
    cursor = Cursor("sessions", "live", AS_OF, (None, "01a19cc6-3d80-7000-8000-5e5500000014"))

    raw = encode(cursor, KEY)

    assert _decode(raw, "sessions", "live") == cursor
    assert raw == _signed(_payload(t="sessions", f="live", k=[None, cursor.last[1]]))


def test_times_in_another_zone_travel_as_the_same_instant_in_utc() -> None:
    madrid = datetime.fromisoformat("2026-11-10T11:00:00+01:00")
    cursor = Cursor("meter_values", "live", madrid, (madrid, "x"))

    raw = encode(cursor, KEY)
    decoded = _decode(raw, freshness="live")

    assert raw == _signed(_payload(f="live", k=["2026-11-10T10:00:00.000000Z", "x"]))
    assert decoded.as_of == AS_OF
    assert decoded.as_of.utcoffset() == AS_OF.utcoffset()
    assert decoded.last == (AS_OF, "x")


def test_any_changed_character_makes_the_cursor_invalid() -> None:
    raw = encode(CURSOR, KEY)
    for position, original in enumerate(raw):
        for replacement in BASE64URL.replace(original, ""):
            changed = raw[:position] + replacement + raw[position + 1 :]

            with pytest.raises(InvalidCursor):
                _decode(changed)


def test_another_spelling_of_the_same_bytes_is_not_the_issued_cursor() -> None:
    # base64 ignores the unused bits of the last character, so several texts decode to the issued
    # bytes; only the issued text is a cursor.
    # One of three consecutive lengths leaves no unused bits; the other two do.
    texts = (
        encode(Cursor("meter_values", "settled", AS_OF, (LAST[0], "x" * n)), KEY) for n in (1, 2, 3)
    )
    raw = next(text for text in texts if len(text) % 4)
    alias = raw[:-1] + BASE64URL[BASE64URL.index(raw[-1]) ^ 1]
    padding = "=" * (-len(raw) % 4)
    assert base64.urlsafe_b64decode(alias + padding) == base64.urlsafe_b64decode(raw + padding)

    with pytest.raises(InvalidCursor, match="malformed"):
        _decode(alias)


def test_a_cursor_signed_with_another_key_is_invalid() -> None:
    raw = encode(CURSOR, secrets.token_bytes(32))

    with pytest.raises(InvalidCursor, match="not a cursor of this service"):
        _decode(raw)


@pytest.mark.parametrize(
    ("record_type", "freshness", "message"),
    [
        ("payment_receipts", "settled", "another record type"),
        ("sessions", "settled", "another record type"),
        ("meter_values", "live", "another freshness"),
    ],
)
def test_a_cursor_of_another_query_is_invalid(
    record_type: str, freshness: str, message: str
) -> None:
    raw = encode(CURSOR, KEY)

    with pytest.raises(InvalidCursor, match=message):
        _decode(raw, record_type, freshness)


def test_a_cursor_of_another_version_is_invalid() -> None:
    """The first version named no way in: one of its cursors is refused, never read."""
    first = json.dumps(
        {
            "v": 1,
            "t": "meter_values",
            "f": "settled",
            "a": "2026-11-10T10:00:00.000000Z",
            "k": ["2026-11-02T10:00:00.500000Z", LAST[1]],
        },
        separators=(",", ":"),
    ).encode()

    with pytest.raises(InvalidCursor):
        _decode(_signed(first))
    with pytest.raises(InvalidCursor, match="another version"):
        _decode(_signed(_payload(v=3)))


@pytest.mark.parametrize(
    "raw",
    [
        "A" * 600,
        "A" * (MAX_CURSOR_LENGTH + 1),
        # Signed and otherwise valid: the length alone refuses it.
        _signed(_payload(k=["2026-11-02T10:00:00.500000Z", "x" * 400])),
    ],
    ids=["600", "513", "signed"],
)
def test_a_cursor_longer_than_512_characters_is_invalid(raw: str) -> None:
    assert len(raw) > MAX_CURSOR_LENGTH

    with pytest.raises(InvalidCursor, match="too long"):
        _decode(raw)


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "!!!!",
        "a b c d",
        "abc=",
        encode(CURSOR, KEY) + "=",
        "+/+/+/+/",
        "ABCDEFGHIJKLMNOPQRSTU",  # 21 characters: no base64 text has that length
        "AAAAAAAA",  # six bytes: shorter than the signature alone
    ],
    ids=["empty", "symbols", "spaces", "padding", "padded", "standard", "length", "short"],
)
def test_text_that_is_not_base64url_of_a_signed_cursor_is_invalid(raw: str) -> None:
    with pytest.raises(InvalidCursor, match="malformed"):
        _decode(raw)


@pytest.mark.parametrize(
    "payload",
    [
        b"not json",
        b"\xff\xfe",
        b"[]",
        b'{"v":2}',
        _payload(v="2"),
        _payload(v=True),
        _payload(f="stale"),
        _payload(a="yesterday"),
        _payload(a="2026-11-10T10:00:00"),  # no zone
        _payload(k=["2026-11-02T10:00:00.500000Z"]),
        _payload(k=["2026-11-02T10:00:00.500000Z", 7]),
        _payload(holder="a" * 64),
        _payload(g="not-a-grant"),
        _payload(g=7),
    ],
    ids=[
        "text",
        "bytes",
        "list",
        "fields-missing",
        "version-text",
        "version-bool",
        "freshness",
        "time-text",
        "naive-time",
        "key-short",
        "key-id-number",
        "extra-field",
        "grant-text",
        "grant-number",
    ],
)
def test_a_signed_payload_that_is_not_a_cursor_is_invalid(payload: bytes) -> None:
    with pytest.raises(InvalidCursor, match="malformed"):
        _decode(_signed(payload))


def test_the_message_never_quotes_the_cursor() -> None:
    raw = encode(CURSOR, KEY)
    first = BASE64URL[(BASE64URL.index(raw[0]) + 1) % len(BASE64URL)]
    for changed in (first + raw[1:], raw[:30], "A" * 600):
        with pytest.raises(InvalidCursor) as excinfo:
            _decode(changed)

        assert changed[:16] not in f"{excinfo.value}\n{excinfo.value!r}"


@pytest.mark.parametrize(
    "cursor",
    [
        Cursor("meter_values", "settled", datetime(2026, 11, 10, 10, 0), LAST),
        Cursor("meter_values", "settled", AS_OF, (datetime(2026, 11, 2, 10, 0), "x")),
    ],
    ids=["as_of", "last"],
)
def test_a_time_without_a_zone_is_never_encoded(cursor: Cursor) -> None:
    with pytest.raises(ValueError, match="time zone"):
        encode(cursor, KEY)
