import re

from streamhouse.producer.pseudonym import PEPPER_VERSION, pseudonymize

PEPPER_A = bytes(range(32))
PEPPER_B = bytes(range(1, 33))


def test_pseudonym_is_64_lowercase_hex() -> None:
    assert re.fullmatch(r"[0-9a-f]{64}", pseudonymize("04A1B2C3D4E5F6", PEPPER_A))


def test_pseudonym_is_stable() -> None:
    assert pseudonymize("04A1B2C3D4E5F6", PEPPER_A) == pseudonymize("04A1B2C3D4E5F6", PEPPER_A)


def test_pseudonym_depends_on_pepper_and_on_tag() -> None:
    base = pseudonymize("04A1B2C3D4E5F6", PEPPER_A)
    assert pseudonymize("04A1B2C3D4E5F6", PEPPER_B) != base
    assert pseudonymize("04A1B2C3D4E5F7", PEPPER_A) != base


def test_pepper_version_is_one() -> None:
    assert PEPPER_VERSION == 1
