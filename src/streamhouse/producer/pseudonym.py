"""Pseudonymisation of driver identifiers: the raw ``id_tag`` never leaves the producer."""

import hashlib
import hmac

#: Which secret pseudonymised the ids; ``SessionStarted`` carries it so a rotation is traceable.
PEPPER_VERSION = 1


def pseudonymize(id_tag: str, pepper: bytes) -> str:
    """Return the HMAC-SHA256 of ``id_tag`` keyed by ``pepper``, as 64 lowercase hex digits."""
    return hmac.new(pepper, id_tag.encode("utf-8"), hashlib.sha256).hexdigest()
