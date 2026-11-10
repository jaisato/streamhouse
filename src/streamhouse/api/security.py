"""API keys (``shk_<key_id>_<secret>``) and the HMAC subkeys derived from the API pepper.

``key_id`` (16 random hex digits) is the lookup index; ``secret`` (``token_urlsafe(32)``, 256
bits) is kept only as ``HMAC-SHA256(k_api, secret)``, with ``k_api = HMAC-SHA256(pepper,
LABEL_API_KEY)`` (ADR-0011). Each use of the single ``STREAMHOUSE_API_KEY_PEPPER`` gets its own
subkey through its label, so a value made for one use never validates as another. With 256 bits
of entropy in the secret a slow KDF would add nothing.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass, field

from pydantic import SecretStr

KEY_PREFIX = "shk"
#: The label of the subkey that hashes the secrets of API keys.
LABEL_API_KEY = "streamhouse/api-key"
#: The label of the subkey that signs pagination cursors.
LABEL_CURSOR = "streamhouse/cursor"

_KEY_ID_BYTES = 8  # 16 hex digits
_SECRET_BYTES = 32  # 43 URL-safe base64 characters, without padding
#: Used with ``fullmatch``: a ``$`` would also accept the key followed by a newline.
_KEY_PATTERN = re.compile(
    rf"{KEY_PREFIX}_(?P<key_id>[0-9a-f]{{16}})_(?P<secret>[A-Za-z0-9_-]{{43}})"
)


class InvalidKeyFormat(ValueError):
    """The text is not an API key. The message never quotes it: it may be a mistyped real key."""


@dataclass(frozen=True, slots=True)
class ApiKey:
    """An API key as its holder gets it, once, when it is created: ``str(key)`` is the key.

    The ``repr`` shows ``key_id`` only, so a key that ends up in a log or a traceback by way of
    its ``repr`` does not leak its secret.
    """

    key_id: str
    secret: str = field(repr=False)

    def __str__(self) -> str:
        return f"{KEY_PREFIX}_{self.key_id}_{self.secret}"


def generate_key() -> ApiKey:
    """Return a new random key: a 64-bit ``key_id`` to find it, a 256-bit ``secret`` to prove it."""
    return ApiKey(
        key_id=secrets.token_hex(_KEY_ID_BYTES), secret=secrets.token_urlsafe(_SECRET_BYTES)
    )


def parse_key(raw: str) -> ApiKey:
    """Split ``shk_<key_id>_<secret>`` into its parts; :class:`InvalidKeyFormat` otherwise."""
    match = _KEY_PATTERN.fullmatch(raw)
    if match is None:
        raise InvalidKeyFormat(
            f"not an API key: expected {KEY_PREFIX}_<16 hex digits>_<43 base64url characters>"
        )
    return ApiKey(key_id=match["key_id"], secret=match["secret"])


def derive_subkey(pepper: SecretStr, label: str) -> bytes:
    """Return ``HMAC-SHA256(pepper, label)``: the key of one use of the pepper."""
    return hmac.new(
        pepper.get_secret_value().encode("utf-8"), label.encode("utf-8"), hashlib.sha256
    ).digest()


def hash_secret(subkey: bytes, secret: str) -> bytes:
    """Return the 32 bytes stored for ``secret``: ``HMAC-SHA256(subkey, secret)``."""
    return hmac.new(subkey, secret.encode("utf-8"), hashlib.sha256).digest()


def secret_matches(subkey: bytes, secret: str, stored: bytes) -> bool:
    """Tell whether ``secret`` hashes to ``stored``, comparing in constant time."""
    return hmac.compare_digest(hash_secret(subkey, secret), stored)
