"""The key store: keys with a role and a subject, kept as HMACs, that stop working when revoked."""

import secrets
import string
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import Engine, event, select

from streamhouse.api import keys as keys_module
from streamhouse.api.audit import AuditLog
from streamhouse.api.db import api_keys, audit_log
from streamhouse.api.keys import KeyCheck, KeyRecord, KeyStore, Role
from streamhouse.api.security import ApiKey, generate_key, hash_secret
from tests.unit.api.support import START, FakeClock

#: A driver_pseudo_id, as the producer derives it: 64 lowercase hex digits.
HOLDER = secrets.token_hex(32)


@pytest.fixture
def subkey() -> bytes:
    return secrets.token_bytes(32)


@pytest.fixture
def store(engine: Engine, subkey: bytes, clock: FakeClock) -> KeyStore:
    return KeyStore(engine, subkey, clock)


def a_holder_key(store: KeyStore, **kwargs: Any) -> tuple[ApiKey, KeyRecord]:
    return store.create("holder", HOLDER, "phone of the holder", **kwargs)


def with_secret_char_changed(key: ApiKey) -> str:
    """The key with the first character of its secret replaced by another valid one."""
    alphabet = string.ascii_letters + string.digits + "-_"
    other = alphabet[(alphabet.index(key.secret[0]) + 1) % len(alphabet)]
    return str(ApiKey(key_id=key.key_id, secret=other + key.secret[1:]))


# --- create and authenticate ------------------------------------------------------------------


def test_a_new_key_authenticates_as_its_record(store: KeyStore) -> None:
    key, record = a_holder_key(store)

    assert store.authenticate(str(key)) == record
    assert record.key_id == key.key_id
    assert (record.role, record.subject, record.label) == ("holder", HOLDER, "phone of the holder")
    assert (record.created_at, record.expires_at, record.revoked_at) == (START, None, None)


@pytest.mark.parametrize(
    ("role", "subject"),
    [("holder", HOLDER), ("third_party", "acme-fleet-2"), ("operator", None)],
)
def test_each_role_gets_keys_with_its_kind_of_subject(
    store: KeyStore, role: Role, subject: str | None
) -> None:
    key, record = store.create(role, subject, "a key")

    assert store.authenticate(str(key)) == record
    assert (record.role, record.subject) == (role, subject)


def test_a_revoked_key_no_longer_authenticates(store: KeyStore, clock: FakeClock) -> None:
    key, record = a_holder_key(store)
    clock.advance(timedelta(minutes=5))

    assert store.revoke(record.key_id) is True

    assert store.authenticate(str(key)) is None
    assert [listed.revoked_at for listed in store.list()] == [START + timedelta(minutes=5)]


def test_a_key_is_revoked_once_and_an_unknown_one_never(store: KeyStore) -> None:
    _, record = a_holder_key(store)
    store.revoke(record.key_id)

    assert store.revoke(record.key_id) is False
    assert store.revoke(generate_key().key_id) is False


def test_a_key_stops_working_at_the_instant_it_expires(store: KeyStore, clock: FakeClock) -> None:
    expiry = START + timedelta(days=30)
    key, record = a_holder_key(store, expires_at=expiry)
    assert record.expires_at == expiry

    clock.set(expiry - timedelta(microseconds=1))
    assert store.authenticate(str(key)) == record

    clock.set(expiry)
    assert store.authenticate(str(key)) is None


def test_a_secret_with_one_character_changed_is_refused(store: KeyStore) -> None:
    key, _ = a_holder_key(store)

    assert store.authenticate(with_secret_char_changed(key)) is None


def test_a_key_the_store_never_issued_is_refused(store: KeyStore) -> None:
    a_holder_key(store)

    assert store.authenticate(str(generate_key())) is None


@pytest.mark.parametrize(
    "mangle",
    [
        lambda raw: "",
        lambda raw: raw[:-1],
        lambda raw: raw + "\n",
        lambda raw: f"Bearer {raw}",
        lambda raw: raw.upper(),
    ],
    ids=["empty", "short", "newline", "with_scheme", "upper_case"],
)
def test_text_that_is_not_a_key_is_refused(store: KeyStore, mangle: Any) -> None:
    key, _ = a_holder_key(store)

    assert store.authenticate(mangle(str(key))) is None


@pytest.fixture
def statements(engine: Engine) -> Iterator[list[str]]:
    """The SQL statements the engine runs from now on."""
    seen: list[str] = []

    def _record(*args: Any) -> None:
        seen.append(args[2])

    event.listen(engine, "before_cursor_execute", _record)
    yield seen
    event.remove(engine, "before_cursor_execute", _record)


def test_every_refusal_costs_one_lookup_and_one_hmac_comparison(
    store: KeyStore,
    clock: FakeClock,
    statements: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unknown, revoked, expired or wrong: the caller cannot tell them apart by the time taken."""
    valid, _ = a_holder_key(store)
    revoked, revoked_record = a_holder_key(store)
    store.revoke(revoked_record.key_id)
    expired, _ = a_holder_key(store, expires_at=START + timedelta(seconds=1))
    clock.advance(timedelta(seconds=1))
    comparisons: list[str] = []
    real = keys_module.secret_matches

    def counting(subkey: bytes, secret: str, stored: bytes) -> bool:
        comparisons.append(secret)
        return real(subkey, secret, stored)

    monkeypatch.setattr(keys_module, "secret_matches", counting)
    refused = [
        "not a key",
        str(generate_key()),
        str(revoked),
        str(expired),
        with_secret_char_changed(valid),
    ]

    for raw in refused:
        statements.clear()
        comparisons.clear()
        assert store.authenticate(raw) is None
        assert (len(statements), len(comparisons)) == (1, 1), raw


def test_check_costs_one_lookup_and_one_hmac_whatever_the_failure(
    store: KeyStore,
    clock: FakeClock,
    statements: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    valid, valid_record = a_holder_key(store)
    revoked, revoked_record = a_holder_key(store)
    store.revoke(revoked_record.key_id)
    expired, expired_record = a_holder_key(store, expires_at=START + timedelta(seconds=1))
    clock.advance(timedelta(seconds=1))
    unknown = generate_key()
    comparisons: list[str] = []
    real = keys_module.secret_matches

    def counting(subkey: bytes, secret: str, stored: bytes) -> bool:
        comparisons.append(secret)
        return real(subkey, secret, stored)

    monkeypatch.setattr(keys_module, "secret_matches", counting)
    cases = [
        (str(valid), KeyCheck(record=valid_record, failure=None, presented_key_id=valid.key_id)),
        ("not a key", KeyCheck(record=None, failure="malformed", presented_key_id=None)),
        (str(unknown), KeyCheck(record=None, failure="unknown", presented_key_id=unknown.key_id)),
        (
            with_secret_char_changed(valid),
            KeyCheck(record=None, failure="bad_secret", presented_key_id=valid.key_id),
        ),
        (
            with_secret_char_changed(revoked),
            KeyCheck(record=None, failure="bad_secret", presented_key_id=revoked.key_id),
        ),
        (
            str(revoked),
            KeyCheck(record=None, failure="revoked", presented_key_id=revoked_record.key_id),
        ),
        (
            str(expired),
            KeyCheck(record=None, failure="expired", presented_key_id=expired_record.key_id),
        ),
    ]

    for raw, expected in cases:
        statements.clear()
        comparisons.clear()
        assert store.check(raw) == expected
        assert (len(statements), len(comparisons)) == (1, 1), raw


# --- what the table keeps ---------------------------------------------------------------------


def test_the_database_keeps_an_hmac_of_the_secret_and_no_text_of_it(
    engine: Engine, store: KeyStore, subkey: bytes
) -> None:
    key, _ = a_holder_key(store)

    with engine.connect() as conn:
        keys = conn.execute(select(api_keys)).all()
        audits = conn.execute(select(audit_log)).all()

    assert [row.secret_hash for row in keys] == [hash_secret(subkey, key.secret)]
    values = [value for row in [*keys, *audits] for value in row]
    assert not [v for v in values if isinstance(v, bytes) and key.secret.encode() in v]
    assert not [v for v in values if not isinstance(v, bytes) and key.secret in str(v)]


# --- subjects ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("role", "subject"),
    [
        ("holder", None),
        ("holder", HOLDER.upper()),
        ("holder", HOLDER[:-1]),
        ("holder", "acme-fleet"),
        ("third_party", None),
        ("third_party", "ab"),  # three characters at least
        ("third_party", "-acme"),
        ("third_party", "Acme"),
        ("third_party", "a" * 64),  # 63 at most
        ("third_party", "acme\n"),
        ("operator", "acme"),
        ("operator", HOLDER),
        ("admin", None),
    ],
)
def test_a_subject_that_does_not_fit_the_role_is_refused_before_writing(
    engine: Engine, store: KeyStore, role: Any, subject: str | None
) -> None:
    with pytest.raises(ValueError, match=r"subject|role") as raised:
        store.create(role, subject, "a key")

    assert subject is None or subject not in str(raised.value)
    assert store.list() == []
    assert AuditLog(FakeClock()).verify(engine).rows == 0


def test_the_longest_and_shortest_organisation_names_are_valid(store: KeyStore) -> None:
    for subject in ("abc", "a" * 63):
        _, record = store.create("third_party", subject, "edge")
        assert record.subject == subject


# --- audit ------------------------------------------------------------------------------------


def test_creating_a_key_audits_key_created_at_the_time_of_the_clock(
    engine: Engine, store: KeyStore, clock: FakeClock
) -> None:
    clock.advance(timedelta(seconds=90, microseconds=7))
    key, record = a_holder_key(store)

    [row] = AuditLog(FakeClock()).recent(engine, 10)

    assert row["action"] == "key.created"
    assert row["outcome"] == "allowed"
    assert row["occurred_at"] == "2026-11-10T12:01:30.000007Z"
    assert record.created_at == START + timedelta(seconds=90, microseconds=7)
    assert row["holder"] == HOLDER
    assert (row["actor_key_id"], row["actor_role"], row["request_id"]) == (None, None, None)
    assert row["details"] == {"key_id": key.key_id, "role": "holder"}


def test_a_key_of_a_third_party_names_its_organisation_but_no_holder_in_the_audit(
    engine: Engine, store: KeyStore
) -> None:
    """The subject of the table can be edited; the row of the chain keeps whose key it was.

    An organisation is not personal data; a holder's subject goes in the ``holder`` column.
    """
    _, record = store.create("third_party", "acme-fleet", "partner")
    store.revoke(record.key_id)

    revoked, created = AuditLog(FakeClock()).recent(engine, 10)

    for row in (created, revoked):
        assert row["holder"] is None
        assert row["details"] == {
            "key_id": record.key_id,
            "role": "third_party",
            "subject": "acme-fleet",
        }


def test_revoking_a_key_audits_key_revoked(
    engine: Engine, store: KeyStore, clock: FakeClock
) -> None:
    _, record = a_holder_key(store)
    clock.advance(timedelta(hours=1))
    store.revoke(record.key_id)
    store.revoke(record.key_id)  # nothing changes, so nothing to audit

    newest, _ = AuditLog(FakeClock()).recent(engine, 10)

    assert newest["action"] == "key.revoked"
    assert newest["occurred_at"] == "2026-11-10T13:00:00.000000Z"
    assert newest["holder"] == HOLDER
    assert newest["details"] == {"key_id": record.key_id, "role": "holder"}
    assert AuditLog(FakeClock()).verify(engine).ok


def test_a_key_whose_audit_fails_is_not_created(
    store: KeyStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    def failing(*_args: Any) -> int:
        raise RuntimeError("audit unavailable")

    monkeypatch.setattr(AuditLog, "append", failing)

    with pytest.raises(RuntimeError, match="audit unavailable"):
        a_holder_key(store)

    assert store.list() == []


def test_a_revocation_whose_audit_fails_does_not_happen(
    store: KeyStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    key, record = a_holder_key(store)

    def failing(*_args: Any) -> int:
        raise RuntimeError("audit unavailable")

    monkeypatch.setattr(AuditLog, "append", failing)

    with pytest.raises(RuntimeError, match="audit unavailable"):
        store.revoke(record.key_id)

    assert store.authenticate(str(key)) == record


# --- list -------------------------------------------------------------------------------------


def test_list_returns_every_key_oldest_first(store: KeyStore, clock: FakeClock) -> None:
    kinds: list[tuple[Role, str | None]] = [
        ("operator", None),
        ("holder", HOLDER),
        ("third_party", "acme"),
    ]
    created = []
    for role, subject in kinds:
        created.append(store.create(role, subject, f"{role} key")[1])
        clock.advance(timedelta(seconds=1))

    assert store.list() == created
