"""The one spelling of an instant that the API writes (ruling R28).

RFC 3339 in UTC, with six digits of microseconds and a final ``Z``: ``2026-11-02T23:58:00.123456Z``.
The cursor (:mod:`.cursor`) and the formats (:mod:`.formats`) write every time with
:func:`utc_text`, so the ``as_of`` of a cursor, of a JSON page and of an ``X-As-Of`` header are the
same text, and every time of a column has the same width.
"""

from __future__ import annotations

from datetime import UTC, datetime


def utc_text(value: datetime) -> str:
    """``value`` in UTC, with six digits of microseconds and a final ``Z``.

    :class:`ValueError` for a datetime without a time zone, which is no instant.
    """
    if value.utcoffset() is None:
        raise ValueError("a datetime without a time zone is no instant")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
