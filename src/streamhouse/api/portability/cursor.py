"""The opaque, signed cursor of a holder's pages (keyset pagination).

A cursor is the base64url text, without padding, of the JSON
``{"v":2,"t":<record type>,"f":<freshness>,"g":<grant id or null>,"a":<as_of>,
"k":[<last time or null>,<last id>]}`` followed by its HMAC-SHA256 under the cursor subkey
(``derive_subkey(pepper, LABEL_CURSOR)``), truncated to 16 bytes. It says where the next page
starts and which ``as_of`` the walk keeps, so every page of a walk cuts at the same instant; it
never says whose rows: the holder always comes from the key that asks, or from the grant it reads
under. The signature keeps a client from moving the cursor, and the record type, the freshness
and the way in it names must be the request's: ``g`` is ``null`` for a walk of the holder's own
routes and the grant's id for a walk under a grant, so a cursor of one never continues another.
Times travel as the API writes every time (:func:`.utc.utc_text`: UTC, microseconds and a final
``Z``); the last time is ``null`` after a session whose start is not known yet (its receipt came
first).

The text is not encrypted: what it carries (a type, a grant's id, two instants, an event or
session id the reader already has) is no secret, it only must not be changed.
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
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError

from streamhouse.api.portability.utc import utc_text

Freshness = Literal["settled", "live"]

#: The version of the format; a cursor of another one is refused, never read. The first one named
#: no way in.
CURSOR_VERSION = 2
#: The longest text taken as a cursor: one of this format, with UUIDs, is about 230 characters,
#: and about 280 under a grant.
MAX_CURSOR_LENGTH = 512
_TAG_BYTES = 16
_BASE64URL = re.compile(r"[A-Za-z0-9_-]+")


class InvalidCursor(ValueError):
    """The text is not a cursor this service issued for this query. Never quotes the text."""


@dataclass(frozen=True, slots=True)
class Cursor:
    """Where the next page of a walk starts: after ``last`` (time, id), cutting at ``as_of``.

    ``grant_id`` is the grant the walk reads under; ``None`` for the holder's own routes.
    """

    record_type: str
    freshness: Freshness
    as_of: datetime
    last: tuple[datetime | None, str]
    grant_id: UUID | None = None


class _Payload(BaseModel):
    """The JSON of a cursor, read strictly: every field, of its type, and nothing else."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    v: int
    t: str
    f: Freshness
    g: UUID | None
    a: AwareDatetime
    k: tuple[AwareDatetime | None, str]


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
            "g": None if c.grant_id is None else str(c.grant_id),
            "a": utc_text(c.as_of),
            "k": [None if last_time is None else utc_text(last_time), last_id],
        },
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload + _tag(payload, key)).rstrip(b"=").decode("ascii")


def decode(
    raw: str,
    key: bytes,
    *,
    record_type: str,
    freshness: Freshness,
    grant_id: UUID | None = None,
) -> Cursor:
    """The cursor ``raw`` names, if this service issued it with ``key`` for this query.

    ``grant_id`` is the grant the request reads under, ``None`` for the holder's own routes.
    :class:`InvalidCursor` when ``raw`` is longer than :data:`MAX_CURSOR_LENGTH`, is not the
    exact base64url text of a signed payload (another spelling of the same bytes included), its
    signature is not ``key``'s, its JSON is not a cursor's, or its version, record type,
    freshness or grant are not :data:`CURSOR_VERSION`, ``record_type``, ``freshness`` and
    ``grant_id``. The times come back in UTC.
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
    if fields.g != grant_id:
        raise InvalidCursor(
            "a cursor of another way in: the holder's own routes and each grant walk apart"
        )
    last_time, last_id = fields.k
    return Cursor(
        record_type=fields.t,
        freshness=fields.f,
        as_of=fields.a.astimezone(UTC),
        last=(None if last_time is None else last_time.astimezone(UTC), last_id),
        grant_id=fields.g,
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
