"""The one spelling of an instant the API writes: UTC, six digits of microseconds and ``Z``.

The cursor and the formats both write times with it, so the ``as_of`` a cursor carries is the
text a page says.
"""

from __future__ import annotations

import base64
import json
import secrets
from datetime import UTC, datetime, timedelta, timezone

import pytest

from streamhouse.api.portability.cursor import Cursor, encode
from streamhouse.api.portability.formats import to_json_value
from streamhouse.api.portability.utc import utc_text


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (datetime(2026, 11, 2, 23, 58, 0, 123456, tzinfo=UTC), "2026-11-02T23:58:00.123456Z"),
        (datetime(2026, 11, 2, 10, 0, tzinfo=UTC), "2026-11-02T10:00:00.000000Z"),
        (
            datetime(2026, 11, 3, 1, 58, tzinfo=timezone(timedelta(hours=2))),
            "2026-11-02T23:58:00.000000Z",
        ),
    ],
)
def test_utc_text(value: datetime, expected: str) -> None:
    assert utc_text(value) == expected


def test_a_datetime_without_a_zone_is_no_instant() -> None:
    with pytest.raises(ValueError, match="no instant"):
        utc_text(datetime(2026, 11, 2, 23, 58))


def test_the_cursor_and_the_formats_spell_an_instant_alike() -> None:
    as_of = datetime(2026, 11, 3, 13, 0, 0, 5, tzinfo=timezone(timedelta(hours=1)))
    text = encode(Cursor("sessions", "settled", as_of, (None, "s")), secrets.token_bytes(32))
    payload = json.loads(base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))[:-16])

    assert payload["a"] == to_json_value(as_of) == "2026-11-03T12:00:00.000005Z"
