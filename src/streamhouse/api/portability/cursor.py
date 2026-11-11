"""The opaque, signed cursor of a holder's pages (keyset pagination, PR 14 decisions).

A cursor is the base64url text, without padding, of the JSON
``{"v":1,"t":<record type>,"f":<freshness>,"a":<as_of>,"k":[<last time or null>,<last id>]}``
followed by its HMAC-SHA256 under the cursor subkey (``derive_subkey(pepper, LABEL_CURSOR)``),
truncated to 16 bytes. It says where the next page starts and which ``as_of`` the walk keeps, so
every page of a walk cuts at the same instant; it never says whose rows: the holder always comes
from the key that asks. The signature keeps a client from moving the cursor, and the record type
and freshness it names must be the request's. Times travel in UTC with a final ``Z``; the last
time is ``null`` after a session whose start is not known yet (ruling R9).

The text is not encrypted: what it carries (a type, two instants, an event or session id the
holder already has) is no secret, it only must not be changed.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError

Freshness = Literal["settled", "live"]

#: The version of the format; a cursor of another one is refused, never read.
CURSOR_VERSION = 1
#: The longest text taken as a cursor: one of this format, with UUIDs, is about 220 characters.
MAX_CURSOR_LENGTH = 512
_TAG_BYTES = 16
_BASE64URL = re.compile(r"[A-Za-z0-9_-]+")


class InvalidCursor(ValueError):
    """The text is not a cursor this service issued for this query. Never quotes the text."""


@dataclass(frozen=True, slots=True)
class Cursor:
    """Where the next page of a walk starts: after ``last`` (time, id), cutting at ``as_of``."""

    record_type: str
    freshness: Freshness
    as_of: datetime
    last: tuple[datetime | None, str]


class _Payload(BaseModel):
    """The JSON of a cursor, read strictly: every field, of its type, and nothing else."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    v: int
    t: str
    f: Freshness
    a: AwareDatetime
    k: tuple[AwareDatetime | None, str]


def _utc_text(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("a cursor's times need a time zone: a naive datetime is no instant")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _tag(payload: bytes, key: bytes) -> bytes:
    return hmac.new(key, payload, hashlib.sha256).digest()[:_TAG_BYTES]


def encode(c: Cursor, key: bytes) -> str:
    """The text of ``c``, signed with ``key``. :class:`ValueError` for a time without a zone."""
    last_time, last_id = c.last
    payload = json.dumps(
        {
            "v": CURSOR_VERSION,
            "t": c.record_type,
            "f": c.freshness,
            "a": _utc_text(c.as_of),
            "k": [None if last_time is None else _utc_text(last_time), last_id],
        },
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload + _tag(payload, key)).rstrip(b"=").decode("ascii")


def decode(raw: str, key: bytes, *, record_type: str, freshness: Freshness) -> Cursor:
    """The cursor ``raw`` names, if this service issued it with ``key`` for this query.

    :class:`InvalidCursor` when ``raw`` is longer than :data:`MAX_CURSOR_LENGTH`, is not the
    exact base64url text of a signed payload (another spelling of the same bytes included), its
    signature is not ``key``'s, its JSON is not a cursor's, or its version, record type or
    freshness are not :data:`CURSOR_VERSION`, ``record_type`` and ``freshness``. The times come
    back in UTC.
    """
    if len(raw) > MAX_CURSOR_LENGTH:
        raise InvalidCursor(f"the cursor is too long (at most {MAX_CURSOR_LENGTH} characters)")
    data = _unwrap(raw)
    payload, tag = data[:-_TAG_BYTES], data[-_TAG_BYTES:]
    if not hmac.compare_digest(tag, _tag(payload, key)):
        raise InvalidCursor("not a cursor of this service")
    try:
        fields = _Payload.model_validate_json(payload)
    except ValidationError:
        raise InvalidCursor("the cursor is malformed") from None
    if fields.v != CURSOR_VERSION:
        raise InvalidCursor("a cursor of another version")
    if fields.t != record_type:
        raise InvalidCursor("a cursor of another record type")
    if fields.f != freshness:
        raise InvalidCursor("a cursor of another freshness")
    last_time, last_id = fields.k
    return Cursor(
        record_type=fields.t,
        freshness=fields.f,
        as_of=fields.a.astimezone(UTC),
        last=(None if last_time is None else last_time.astimezone(UTC), last_id),
    )


def _unwrap(raw: str) -> bytes:
    """The bytes ``raw`` spells, if it is their one base64url text and they can hold a tag."""
    malformed = InvalidCursor("the cursor is malformed")
    if not _BASE64URL.fullmatch(raw):
        raise malformed
    try:
        data = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
    except binascii.Error:
        raise malformed from None
    # base64 ignores the unused bits of the last character: only the issued text is the cursor.
    canonical = base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")
    if canonical != raw or len(data) <= _TAG_BYTES:
        raise malformed
    return data
