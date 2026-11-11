"""API keys: their text form, the subkeys derived from the pepper and the check of a secret."""

import dataclasses
import hashlib
import hmac
import re
import secrets

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import SecretStr

from streamhouse.api.security import (
    KEY_PREFIX,
    LABEL_API_KEY,
    LABEL_CURSOR,
    ApiKey,
    InvalidKeyFormat,
    derive_subkey,
    generate_key,
    hash_secret,
    parse_key,
    secret_matches,
)


def a_pepper() -> SecretStr:
    return SecretStr(secrets.token_hex(24))


# --- the key ----------------------------------------------------------------------------------


def test_a_key_reads_as_the_prefix_its_id_and_its_secret() -> None:
    key = generate_key()

    assert KEY_PREFIX == "shk"
    assert str(key) == f"shk_{key.key_id}_{key.secret}"
    assert re.fullmatch(r"[0-9a-f]{16}", key.key_id)
    assert re.fullmatch(r"[A-Za-z0-9_-]{43}", key.secret)  # token_urlsafe(32): 256 bits


def test_generated_keys_are_distinct_and_parse_back_to_themselves() -> None:
    keys = [generate_key() for _ in range(64)]

    assert len({key.key_id for key in keys}) == len(keys)
    assert len({key.secret for key in keys}) == len(keys)
    assert [parse_key(str(key)) for key in keys] == keys


def test_the_repr_of_a_key_shows_its_id_but_not_its_secret() -> None:
    key = generate_key()

    text = repr(key)

    assert key.key_id in text
    assert key.secret not in text


def test_a_key_cannot_be_changed() -> None:
    key = generate_key()

    with pytest.raises(dataclasses.FrozenInstanceError):
        key.secret = generate_key().secret  # type: ignore[misc]


def _variants(key: ApiKey) -> dict[str, str]:
    return {
        "other_prefix": f"shx_{key.key_id}_{key.secret}",
        "no_prefix": f"{key.key_id}_{key.secret}",
        "upper_case_key_id": f"shk_ABCDEF{key.key_id[6:]}_{key.secret}",
        "short_key_id": f"shk_{key.key_id[:15]}_{key.secret}",
        "short_secret": f"shk_{key.key_id}_{key.secret[:42]}",
        "long_secret": f"shk_{key.key_id}_{key.secret}A",
        "secret_outside_base64url": f"shk_{key.key_id}_{key.secret[:42]}+",
        "trailing_newline": f"{key}\n",
        "surrounding_spaces": f" {key} ",
        "bearer_scheme_left_in": f"Bearer {key}",
        "empty": "",
    }


VARIANTS = list(_variants(generate_key()))


@pytest.mark.parametrize("variant", VARIANTS)
def test_parse_key_rejects_what_is_not_a_key_without_repeating_it(variant: str) -> None:
    key = generate_key()
    raw = _variants(key)[variant]

    with pytest.raises(InvalidKeyFormat) as excinfo:
        parse_key(raw)

    text = f"{excinfo.value}\n{excinfo.value!r}"
    assert key.key_id[6:] not in text
    assert key.secret[:42] not in text


def test_an_invalid_key_is_a_value_error() -> None:
    with pytest.raises(ValueError, match="shk_"):
        parse_key("shk_")


# --- subkeys and hashes -----------------------------------------------------------------------


def test_the_labels_name_each_use_of_the_pepper() -> None:
    assert LABEL_API_KEY == "streamhouse/api-key"
    assert LABEL_CURSOR == "streamhouse/cursor"


def test_a_subkey_is_deterministic_and_differs_by_label_and_by_pepper() -> None:
    pepper = a_pepper()

    api_key = derive_subkey(pepper, LABEL_API_KEY)

    assert derive_subkey(SecretStr(pepper.get_secret_value()), LABEL_API_KEY) == api_key
    assert derive_subkey(pepper, LABEL_CURSOR) != api_key
    assert derive_subkey(a_pepper(), LABEL_API_KEY) != api_key


def test_the_stored_hash_is_the_documented_construction() -> None:
    # ADR-0011: k_api = HMAC-SHA256(pepper, "streamhouse/api-key") and the stored hash is
    # HMAC-SHA256(k_api, secret). Changing either would lock every issued key out.
    pepper = a_pepper()
    secret = generate_key().secret
    k_api = hmac.new(pepper.get_secret_value().encode(), b"streamhouse/api-key", hashlib.sha256)

    assert derive_subkey(pepper, LABEL_API_KEY) == k_api.digest()
    assert hash_secret(k_api.digest(), secret) == (
        hmac.new(k_api.digest(), secret.encode(), hashlib.sha256).digest()
    )


def test_the_hash_of_a_secret_is_32_bytes_that_depend_on_the_subkey_and_the_secret() -> None:
    subkey = derive_subkey(a_pepper(), LABEL_API_KEY)
    secret = generate_key().secret

    digest = hash_secret(subkey, secret)

    assert len(digest) == 32
    assert hash_secret(subkey, secret) == digest
    assert hash_secret(derive_subkey(a_pepper(), LABEL_API_KEY), secret) != digest
    assert hash_secret(subkey, generate_key().secret) != digest


def test_a_secret_matches_its_own_hash_only() -> None:
    subkey = derive_subkey(a_pepper(), LABEL_API_KEY)
    secret = generate_key().secret
    stored = hash_secret(subkey, secret)

    assert secret_matches(subkey, secret, stored)
    assert not secret_matches(subkey, generate_key().secret, stored)
    assert not secret_matches(derive_subkey(a_pepper(), LABEL_API_KEY), secret, stored)
    assert not secret_matches(subkey, secret, stored[:31])
    assert not secret_matches(subkey, secret, b"")


@settings(max_examples=64)
@given(bit=st.integers(min_value=0, max_value=255))
def test_a_secret_does_not_match_a_hash_with_one_bit_flipped(bit: int) -> None:
    subkey = derive_subkey(a_pepper(), LABEL_API_KEY)
    secret = generate_key().secret
    flipped = bytearray(hash_secret(subkey, secret))
    flipped[bit // 8] ^= 1 << (bit % 8)

    assert not secret_matches(subkey, secret, bytes(flipped))
