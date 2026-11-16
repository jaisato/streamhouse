"""Grants to third parties: a scope, a purpose, 90 days at most, revoked at once, expired once."""

import secrets
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import Engine, event, func, select

from streamhouse.api.audit import AuditLog
from streamhouse.api.auth import Principal
from streamhouse.api.db import grants
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.sharing import grants as grants_module
from streamhouse.api.sharing.grants import (
    DEFAULT_GRANT_DAYS,
    GRANT_REQUESTS_LOCK,
    MAX_GRANT_DAYS,
    MAX_GRANTS_PER_DAY,
    Grant,
    GrantQuotaExceeded,
    GrantRequest,
    GrantStore,
    grant_requests_lock_sql,
)
from tests.unit.api.support import HOLDER, ORGANISATION, START, FakeClock, stored_grant

#: A second holder, with a key of their own.
OTHER_HOLDER = secrets.token_hex(32)
ACTOR = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER)
OTHER_ACTOR = Principal(key_id="fedcba9876543210", role="holder", subject=OTHER_HOLDER)
PURPOSE = "Gestión de la flota de Cataluña: recargas y pagos"
MICROSECOND = timedelta(microseconds=1)


@pytest.fixture
def store(engine: Engine, clock: FakeClock) -> GrantStore:
    return GrantStore(engine, AuditLog(clock), clock)


def a_request(**changes: Any) -> GrantRequest:
    values: dict[str, Any] = {
        "grantee": ORGANISATION,
        "scope": ["meter_values", "sessions"],
        "purpose": PURPOSE,
    }
    return GrantRequest(**(values | changes))


def audit_rows(engine: Engine) -> list[dict[str, Any]]:
    """Every audit row, oldest first."""
    return list(reversed(AuditLog(FakeClock()).recent(engine, 100)))


def actions(engine: Engine) -> list[str]:
    return [row["action"] for row in audit_rows(engine)]


# --- what a holder asks for -------------------------------------------------------------------


@pytest.mark.parametrize(
    "scope",
    [
        [],
        ["meter_values", "meter_values"],
        ["status_notifications"],  # describes the charge point, never a holder
        ["heartbeats"],
        ["sessions", "Meter_Values"],
    ],
    ids=["empty", "repeated", "status_notifications", "heartbeats", "misspelt"],
)
def test_a_grant_covers_record_types_or_the_sessions_each_once(scope: list[str]) -> None:
    with pytest.raises(ValidationError, match="scope"):
        a_request(scope=scope)


def test_a_grant_may_cover_every_record_type_and_the_sessions() -> None:
    assert a_request(scope=list(GRANT_SCOPES)).scope == list(GRANT_SCOPES)


@pytest.mark.parametrize(
    "grantee",
    ["ac", "-acme", "Acme-fleet", "acme_fleet", "acme fleet", "a" * 64, "acme-fleet\n", ""],
)
def test_the_grantee_is_the_slug_of_an_organisation(grantee: str) -> None:
    """The subject of the third-party keys it names: ``^[a-z0-9][a-z0-9-]{2,62}$``."""
    with pytest.raises(ValidationError, match="grantee"):
        a_request(grantee=grantee)


@pytest.mark.parametrize("grantee", ["acm", "0-a", "a" * 63, "otra-org"])
def test_any_slug_of_an_organisation_may_be_the_grantee(grantee: str) -> None:
    assert a_request(grantee=grantee).grantee == grantee


@pytest.mark.parametrize("length", [10, 500])
def test_the_purpose_says_why_in_ten_to_five_hundred_characters(length: int) -> None:
    purpose = ("ñ" + "x" * length)[:length]  # characters, not bytes

    assert a_request(purpose=purpose).purpose == purpose


@pytest.mark.parametrize("length", [0, 9, 501])
def test_a_purpose_too_short_or_too_long_is_refused(length: int) -> None:
    with pytest.raises(ValidationError, match="purpose"):
        a_request(purpose="x" * length)


@pytest.mark.parametrize(
    "control",
    ["\n", "\r", "\t", "\x00", "\x1b", "\x7f", "\x85"],
    ids=["LF", "CR", "TAB", "NUL", "ESC", "DEL", "NEL"],
)
def test_the_purpose_holds_no_control_characters(control: str) -> None:
    """Postgres refuses a NUL in TEXT and JSONB, and the purpose is shown in the audit log."""
    with pytest.raises(ValidationError, match="control characters"):
        a_request(purpose=f"Gestión de{control} la flota")


@pytest.mark.parametrize(
    "control",
    [
        "\u2028",
        "\u2029",
        *(chr(code) for code in range(0x202A, 0x202F)),
        *(chr(code) for code in range(0x2066, 0x206A)),
    ],
    ids=["LS", "PS", "LRE", "RLE", "PDF", "LRO", "RLO", "LRI", "RLI", "FSI", "PDI"],
)
def test_the_purpose_holds_no_line_separators_nor_controls_of_direction(control: str) -> None:
    """The text stays in the chain for ever and is shown to the holder: a line separator breaks it
    like a line break, and an embedding, override or isolate makes it read otherwise than it is
    kept. The same refusal as a control character."""
    with pytest.raises(ValidationError, match="control characters"):
        a_request(purpose=f"Gestión de{control} la flota")


@pytest.mark.parametrize(
    "mark",
    ["\u200e", "\u200f", "\u200c", "\u200d"],
    ids=["LRM", "RLM", "ZWNJ", "ZWJ"],
)
def test_the_marks_of_direction_and_the_joiners_are_text_the_purpose_keeps(mark: str) -> None:
    """Other formatting characters are part of how some scripts are written: they stay."""
    purpose = f"Gestión de{mark} la flota"

    assert a_request(purpose=purpose).purpose == purpose


def test_an_expiry_without_a_time_zone_is_refused() -> None:
    with pytest.raises(ValidationError, match="expires_at"):
        a_request(expires_at=datetime(2026, 12, 1, 12, 0))


def test_the_request_takes_no_field_it_does_not_know() -> None:
    """The holder comes from the key that asks, never from the request."""
    with pytest.raises(ValidationError, match="holder"):
        a_request(holder=OTHER_HOLDER)


# --- creating a grant -------------------------------------------------------------------------


def test_a_grant_lasts_thirty_days_unless_asked_otherwise(store: GrantStore) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)

    assert DEFAULT_GRANT_DAYS == 30
    assert grant == Grant(
        id=grant.id,
        holder=HOLDER,
        grantee=ORGANISATION,
        scope=("meter_values", "sessions"),
        purpose=PURPOSE,
        data_since=None,
        created_at=START,
        expires_at=START + timedelta(days=30),
        revoked_at=None,
    )
    assert stored_grant(store, grant.id, HOLDER) == grant


def test_a_grant_may_last_exactly_ninety_days(store: GrantStore) -> None:
    grant = store.create(HOLDER, a_request(expires_at=START + timedelta(days=90)), ACTOR)

    assert MAX_GRANT_DAYS == 90
    assert stored_grant(store, grant.id, HOLDER) == grant
    assert grant.expires_at == START + timedelta(days=90)


@pytest.mark.parametrize(
    "expires_at",
    [
        START + timedelta(days=90, seconds=1),
        START + timedelta(days=90) + MICROSECOND,
        START,
        START - timedelta(days=1),
    ],
    ids=["a_second_past_ninety_days", "a_microsecond_past_ninety_days", "now", "yesterday"],
)
def test_a_grant_expires_after_now_and_within_ninety_days_or_is_not_made(
    store: GrantStore, engine: Engine, expires_at: datetime
) -> None:
    with pytest.raises(ValueError, match="within 90 days"):
        store.create(HOLDER, a_request(expires_at=expires_at), ACTOR)

    with engine.connect() as conn:
        assert conn.execute(select(func.count()).select_from(grants)).scalar_one() == 0
    assert actions(engine) == []


def test_an_expiry_in_another_time_zone_is_the_same_instant_kept_in_utc(store: GrantStore) -> None:
    madrid = timezone(timedelta(hours=1))
    expiry = datetime(2026, 11, 20, 13, 0, tzinfo=madrid)

    grant = store.create(HOLDER, a_request(expires_at=expiry), ACTOR)

    stored = stored_grant(store, grant.id, HOLDER)
    assert stored is not None
    assert grant.expires_at == stored.expires_at == datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    assert grant.expires_at.tzinfo is stored.expires_at.tzinfo is UTC


def test_a_grant_keeps_the_day_its_data_start_from(store: GrantStore) -> None:
    grant = store.create(HOLDER, a_request(data_since=date(2026, 11, 1)), ACTOR)

    stored = stored_grant(store, grant.id, HOLDER)
    assert stored is not None
    assert grant.data_since == stored.data_since == date(2026, 11, 1)


def test_creating_a_grant_is_audited_with_who_whose_to_whom_what_and_why(
    store: GrantStore, engine: Engine
) -> None:
    grant = store.create(
        HOLDER,
        a_request(expires_at=START + timedelta(days=7), data_since=date(2026, 11, 1)),
        ACTOR,
    )

    [row] = audit_rows(engine)
    assert row["action"] == "grant.created"
    assert row["outcome"] == "allowed"
    assert (row["actor_key_id"], row["actor_role"]) == (ACTOR.key_id, "holder")
    assert (row["holder"], row["grant_id"]) == (HOLDER, str(grant.id))
    assert row["details"] == {
        "grantee": ORGANISATION,
        "scope": ["meter_values", "sessions"],
        "purpose": PURPOSE,
        "expires_at": "2026-11-17T12:00:00.000000Z",
        "data_since": "2026-11-01",
    }
    assert row["request_id"] is None


def test_making_and_revoking_a_grant_are_audited_with_the_id_of_the_request_that_asked(
    store: GrantStore, engine: Engine
) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR, request_id="req-1a2b")
    store.revoke(grant.id, HOLDER, ACTOR, request_id="req-3c4d")

    assert [(row["action"], row["request_id"]) for row in audit_rows(engine)] == [
        ("grant.created", "req-1a2b"),
        ("grant.revoked", "req-3c4d"),
    ]


def test_two_grants_never_share_an_id(store: GrantStore) -> None:
    first = store.create(HOLDER, a_request(), ACTOR)
    second = store.create(HOLDER, a_request(), ACTOR)

    assert first.id != second.id


# --- in force, revoked, expired ---------------------------------------------------------------


def test_a_grant_stops_at_the_instant_it_expires(store: GrantStore) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)

    assert grant.is_active(grant.expires_at - MICROSECOND)
    assert grant.status(grant.expires_at - MICROSECOND) == "active"
    assert not grant.is_active(grant.expires_at)
    assert grant.status(grant.expires_at) == "expired"


def test_the_holder_revokes_their_grant_at_once(store: GrantStore, clock: FakeClock) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)
    clock.advance(timedelta(minutes=5))

    revoked = store.revoke(grant.id, HOLDER, ACTOR)

    assert revoked == replace(grant, revoked_at=START + timedelta(minutes=5))
    assert stored_grant(store, grant.id, HOLDER) == revoked
    assert not revoked.is_active(clock.now())
    assert revoked.status(clock.now()) == revoked.status(grant.expires_at) == "revoked"


def test_a_revocation_is_audited_with_who_revoked_whose_grant(
    store: GrantStore, engine: Engine
) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)

    store.revoke(grant.id, HOLDER, ACTOR)

    row = audit_rows(engine)[-1]
    assert (row["action"], row["outcome"]) == ("grant.revoked", "allowed")
    assert (row["actor_key_id"], row["actor_role"]) == (ACTOR.key_id, "holder")
    assert (row["holder"], row["grant_id"]) == (HOLDER, str(grant.id))
    assert row["details"] == {"grantee": ORGANISATION}
    assert row["request_id"] is None


def test_another_holder_cannot_revoke_a_grant_and_leaves_no_trail(
    store: GrantStore, engine: Engine
) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)

    assert store.revoke(grant.id, OTHER_HOLDER, OTHER_ACTOR) is None

    assert stored_grant(store, grant.id, HOLDER) == grant
    assert actions(engine) == ["grant.created"]


def test_revoking_a_grant_that_does_not_exist_gives_nothing(
    store: GrantStore, engine: Engine
) -> None:
    assert store.revoke(uuid4(), HOLDER, ACTOR) is None
    assert actions(engine) == []


def test_revoking_twice_changes_nothing_the_second_time_and_audits_once(
    store: GrantStore, engine: Engine, clock: FakeClock
) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)
    first = store.revoke(grant.id, HOLDER, ACTOR)
    clock.advance(timedelta(minutes=1))

    assert store.revoke(grant.id, HOLDER, ACTOR) == first
    assert actions(engine) == ["grant.created", "grant.revoked"]


def test_revoking_a_grant_that_expired_leaves_it_expired_and_audits_nothing(
    store: GrantStore, engine: Engine, clock: FakeClock
) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)
    clock.set(grant.expires_at)

    assert store.revoke(grant.id, HOLDER, ACTOR) == grant
    assert grant.status(clock.now()) == "expired"
    assert actions(engine) == ["grant.created"]


# --- listing ----------------------------------------------------------------------------------


def test_a_holder_lists_every_grant_they_made_ended_ones_too_newest_first(
    store: GrantStore, clock: FakeClock
) -> None:
    first = store.create(HOLDER, a_request(), ACTOR)
    clock.advance(timedelta(seconds=1))
    second = store.create(HOLDER, a_request(grantee="otra-org"), ACTOR)
    clock.advance(timedelta(seconds=1))
    others = store.create(OTHER_HOLDER, a_request(), OTHER_ACTOR)
    revoked = store.revoke(first.id, HOLDER, ACTOR)

    assert store.for_holder(HOLDER) == [second, revoked]
    assert store.for_holder(OTHER_HOLDER) == [others]
    assert store.for_holder(secrets.token_hex(32)) == []


def test_a_grantee_lists_only_the_grants_in_force_made_to_it_newest_first(
    store: GrantStore, clock: FakeClock
) -> None:
    """Never a grant revoked, expired or made to someone else, nor its holder or purpose."""
    revoked = store.create(HOLDER, a_request(), ACTOR)
    clock.advance(timedelta(seconds=1))
    expiring = store.create(HOLDER, a_request(expires_at=clock.now() + timedelta(days=1)), ACTOR)
    clock.advance(timedelta(seconds=1))
    others = store.create(OTHER_HOLDER, a_request(), OTHER_ACTOR)
    elsewhere = store.create(HOLDER, a_request(grantee="otra-org"), ACTOR)
    store.revoke(revoked.id, HOLDER, ACTOR)

    assert store.for_grantee(ORGANISATION, clock.now()) == [others, expiring]
    assert store.for_grantee(ORGANISATION, expiring.expires_at) == [others]
    assert store.for_grantee("otra-org", clock.now()) == [elsewhere]
    assert store.for_grantee("nadie", clock.now()) == []


# --- looking a grant up -----------------------------------------------------------------------


def test_a_holder_finds_their_grant_in_any_state_and_never_another_s(
    store: GrantStore, clock: FakeClock
) -> None:
    grant = store.create(HOLDER, a_request(), ACTOR)
    expiring = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)
    revoked = store.revoke(grant.id, HOLDER, ACTOR)
    clock.set(START + timedelta(days=2))

    assert stored_grant(store, grant.id, HOLDER) == revoked
    assert stored_grant(store, expiring.id, HOLDER) == expiring
    assert stored_grant(store, grant.id, OTHER_HOLDER) is None
    assert stored_grant(store, uuid4(), HOLDER) is None


def test_a_grantee_finds_a_grant_only_while_it_is_its_own_and_in_force(
    store: GrantStore, clock: FakeClock
) -> None:
    """Another's, revoked, expired or none at all: the same nothing, whatever the reason."""
    grant = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)
    in_force = grant.expires_at - MICROSECOND

    assert store.get_active(grant.id, ORGANISATION, in_force) == grant
    assert store.get_active(grant.id, "otra-org", in_force) is None
    assert store.get_active(grant.id, ORGANISATION, grant.expires_at) is None
    assert store.get_active(uuid4(), ORGANISATION, in_force) is None
    store.revoke(grant.id, HOLDER, ACTOR)
    assert store.get_active(grant.id, ORGANISATION, clock.now()) is None


# --- the sweep of the expired -----------------------------------------------------------------


def test_each_expired_grant_is_due_once_and_its_row_is_left_as_it_was(
    store: GrantStore, clock: FakeClock
) -> None:
    soon = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)
    later = store.create(OTHER_HOLDER, a_request(expires_at=START + timedelta(days=9)), OTHER_ACTOR)
    in_force = store.create(HOLDER, a_request(expires_at=START + timedelta(days=30)), ACTOR)

    assert store.expire_due(START + timedelta(days=1) - MICROSECOND) == []
    assert store.expire_due(START + timedelta(days=1)) == [soon.id]  # at its expiry, not after
    assert store.expire_due(START + timedelta(days=2)) == []
    assert store.expire_due(START + timedelta(days=10)) == [later.id]
    assert store.expire_due(START + timedelta(days=10)) == []
    assert [stored_grant(store, grant.id, grant.holder) for grant in (soon, later, in_force)] == [
        soon,
        later,
        in_force,
    ]


def test_the_grants_due_together_come_by_their_expiry(store: GrantStore) -> None:
    second = store.create(HOLDER, a_request(expires_at=START + timedelta(days=2)), ACTOR)
    first = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)

    assert store.expire_due(START + timedelta(days=3)) == [first.id, second.id]


def test_a_grant_revoked_before_it_expired_never_expires(store: GrantStore, engine: Engine) -> None:
    grant = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)
    store.revoke(grant.id, HOLDER, ACTOR)

    assert store.expire_due(START + timedelta(days=2)) == []
    assert actions(engine) == ["grant.created", "grant.revoked"]


def test_the_expiry_of_a_grant_is_audited_with_whose_and_when_by_nobody(
    store: GrantStore, engine: Engine, clock: FakeClock
) -> None:
    grant = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)
    clock.set(START + timedelta(days=1, hours=1))

    store.expire_due(clock.now())

    row = audit_rows(engine)[-1]
    assert (row["action"], row["outcome"]) == ("grant.expired", "allowed")
    assert (row["actor_key_id"], row["actor_role"]) == (None, None)
    assert (row["holder"], row["grant_id"]) == (HOLDER, str(grant.id))
    assert row["occurred_at"] == "2026-11-11T13:00:00.000000Z"
    assert row["details"] == {"grantee": ORGANISATION, "expires_at": "2026-11-11T12:00:00.000000Z"}
    assert AuditLog(clock).verify(engine).ok


def test_a_grant_whose_expiry_another_sweep_audited_meanwhile_is_not_audited_again(
    store: GrantStore, engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second sweep listed the grant before the first one audited it: it checks again under
    the grant's lock. (Two sweeps at once on Postgres: tests/integration.)"""
    grant = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)
    later = START + timedelta(days=2)
    listed_before = store._due(later)
    assert store.expire_due(later) == [grant.id]
    monkeypatch.setattr(store, "_due", lambda _now: listed_before)

    assert store.expire_due(later) == []
    assert actions(engine) == ["grant.created", "grant.expired"]


def test_a_grant_revoked_after_the_sweep_listed_it_is_not_audited_as_expired(
    store: GrantStore, engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A revocation that took its time before the expiry and committed after the listing: the
    grant ends once, revoked, and the sweep checks again under the grant's lock."""
    grant = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)
    later = START + timedelta(days=2)
    listed_before = store._due(later)
    store.revoke(grant.id, HOLDER, ACTOR)
    monkeypatch.setattr(store, "_due", lambda _now: listed_before)

    assert store.expire_due(later) == []
    assert actions(engine) == ["grant.created", "grant.revoked"]


def test_only_the_expiry_of_a_grant_marks_it_as_done(store: GrantStore, engine: Engine) -> None:
    """Another audit row about the grant (its creation) is no expiry."""
    grant = store.create(HOLDER, a_request(expires_at=START + timedelta(days=1)), ACTOR)

    assert store.expire_due(START + timedelta(days=1)) == [grant.id]
    assert actions(engine) == ["grant.created", "grant.expired"]


# --- daily quota and advisory lock ------------------------------------------------------------


def test_the_grant_requests_lock_is_by_holder_on_postgres_alone() -> None:
    assert GRANT_REQUESTS_LOCK == 7245
    statements = grant_requests_lock_sql("postgresql", HOLDER, timeout_ms=5_000)
    assert statements[0] == "SET LOCAL lock_timeout = '5000ms'"
    assert statements[1].startswith("SELECT pg_advisory_xact_lock(7245, ")
    assert statements[2] == "SET LOCAL lock_timeout = DEFAULT"
    assert grant_requests_lock_sql("sqlite", HOLDER) == []
    with pytest.raises(ValueError, match="at least 1 ms"):
        grant_requests_lock_sql("postgresql", HOLDER, timeout_ms=0)


def test_creating_a_grant_takes_the_holders_lock_before_counting(
    engine: Engine, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[tuple[str, str, int]] = []

    def lock_sql(dialect: str, holder: str, timeout_ms: int) -> list[str]:
        asked.append((dialect, holder, timeout_ms))
        return ["SELECT 'grant requests lock'"]

    monkeypatch.setattr(grants_module, "grant_requests_lock_sql", lock_sql)
    statements: list[str] = []
    event.listen(engine, "before_cursor_execute", lambda *args: statements.append(args[2]))

    GrantStore(engine, AuditLog(clock, lock_timeout_ms=250), clock).create(
        HOLDER, a_request(), ACTOR
    )

    assert asked == [("sqlite", HOLDER, 250)]
    assert statements[0] == "SELECT 'grant requests lock'"
    assert "created_at" in statements[1]


def test_the_twenty_first_grant_in_a_day_is_refused_with_when_to_come_back(
    engine: Engine, clock: FakeClock
) -> None:
    ten_am = START.replace(hour=10, minute=0, second=0, microsecond=0)
    clock.set(ten_am)
    store = GrantStore(engine, AuditLog(clock), clock)
    assert MAX_GRANTS_PER_DAY == 20
    first = store.create(HOLDER, a_request(expires_at=ten_am + timedelta(minutes=10)), ACTOR)
    second = store.create(HOLDER, a_request(), ACTOR)
    store.revoke(second.id, HOLDER, ACTOR)
    for _ in range(18):
        store.create(HOLDER, a_request(), ACTOR)

    clock.set(ten_am + timedelta(hours=1))
    assert store.expire_due(clock.now()) == [first.id]  # revoked and expired still count
    grants_before = store.for_holder(HOLDER)
    audit_before = audit_rows(engine)

    with pytest.raises(GrantQuotaExceeded) as excinfo:
        store.create(HOLDER, a_request(), ACTOR)

    assert excinfo.value.retry_after_s == 82_800
    assert store.for_holder(HOLDER) == grants_before
    assert audit_rows(engine) == audit_before
    assert store.create(OTHER_HOLDER, a_request(), OTHER_ACTOR).holder == OTHER_HOLDER

    clock.set(ten_am + timedelta(days=1, seconds=1))
    assert store.create(HOLDER, a_request(), ACTOR).holder == HOLDER


@pytest.mark.parametrize("bad", [0, -1])
def test_max_grants_per_day_must_be_at_least_one(
    engine: Engine, clock: FakeClock, bad: int
) -> None:
    with pytest.raises(ValueError, match="at least one"):
        GrantStore(engine, AuditLog(clock), clock, max_per_day=bad)
