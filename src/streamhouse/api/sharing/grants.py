"""Grants: a holder lets an organisation read some of their data for a while (Data Act Art. 5).

A grant names the organisation (``grantee``, the subject of its ``third_party`` keys), what it
covers (``scope``: some of :data:`~streamhouse.api.portability.records.GRANT_SCOPES`), why
(``purpose``, free text that the audit log keeps, Art. 6(1)), the day its data start from
(``data_since``, none: all of them) and when it ends: :data:`DEFAULT_GRANT_DAYS` after it was made
unless asked otherwise, :data:`MAX_GRANT_DAYS` at most. It is in force while it is neither revoked
nor expired (:meth:`Grant.is_active`), read again on each request, so a revocation counts from the
next request on. A grant ends once, by its holder's revocation or by its expiry, whichever comes
first. Creating and revoking a grant are audited in the transaction that writes them; the expiry
is audited once by :meth:`GrantStore.expire_due`, and the row of the grant is left as it is.
"""

from __future__ import annotations

import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import ColumnElement, Engine, Row, insert, select, update
from uuid_utils.compat import uuid7

from streamhouse.api.audit import AuditAction, AuditLog
from streamhouse.api.db import as_utc, audit_log, grants
from streamhouse.api.keys import ORGANISATION_SLUG
from streamhouse.api.portability.records import GRANT_SCOPES
from streamhouse.api.portability.utc import utc_text
from streamhouse.clock import Clock

if TYPE_CHECKING:
    # Only a type: ``auth`` brings the web layer (FastAPI, the API context) that a store needs not.
    from streamhouse.api.auth import Principal

#: The longest a grant lasts, in days from the instant it is made.
MAX_GRANT_DAYS = 90
#: How long a grant lasts when its holder does not say.
DEFAULT_GRANT_DAYS = 30
MIN_PURPOSE_LENGTH = 10
MAX_PURPOSE_LENGTH = 500

GrantStatus = Literal["active", "revoked", "expired"]


def check_scope(scope: Sequence[str]) -> None:
    """Raise :class:`ValueError` unless ``scope`` names some of :data:`GRANT_SCOPES`, each once."""
    if not scope:
        raise ValueError("name one record type or the sessions at least")
    if not set(scope) <= set(GRANT_SCOPES):
        raise ValueError(f"the record types are {', '.join(GRANT_SCOPES)}")
    if len(set(scope)) != len(scope):
        raise ValueError("name each record type once")


class GrantRequest(BaseModel):
    """What a holder grants: to which organisation, what, why, until when and from which day.

    No ``expires_at`` means :data:`DEFAULT_GRANT_DAYS` from now; whether a given one falls within
    :data:`MAX_GRANT_DAYS` depends on the clock, so :meth:`GrantStore.create` checks it.
    """

    model_config = ConfigDict(extra="forbid")

    grantee: str
    scope: list[str]
    purpose: str = Field(min_length=MIN_PURPOSE_LENGTH, max_length=MAX_PURPOSE_LENGTH)
    expires_at: AwareDatetime | None = None
    data_since: date | None = None

    @field_validator("grantee")
    @classmethod
    def _an_organisation(cls, grantee: str) -> str:
        if ORGANISATION_SLUG.fullmatch(grantee) is None:
            raise ValueError(
                "the grantee is the slug of an organisation: ^[a-z0-9][a-z0-9-]{2,62}$"
            )
        return grantee

    @field_validator("scope")
    @classmethod
    def _known_scopes_each_once(cls, scope: list[str]) -> list[str]:
        check_scope(scope)
        return scope

    @field_validator("purpose")
    @classmethod
    def _no_control_characters(cls, purpose: str) -> str:
        # Postgres refuses a NUL in TEXT and JSONB, and the purpose is shown in the audit log.
        if any(unicodedata.category(character) == "Cc" for character in purpose):
            raise ValueError("the purpose holds no control characters, line breaks and tabs too")
        return purpose


@dataclass(frozen=True, slots=True)
class Grant:
    """A grant as the store keeps it; every time is in UTC."""

    id: UUID
    holder: str
    grantee: str
    scope: tuple[str, ...]
    purpose: str
    data_since: date | None
    created_at: datetime
    expires_at: datetime
    revoked_at: datetime | None

    def is_active(self, now: datetime) -> bool:
        """Whether the grant is in force at ``now``: not revoked, and ``now`` before its expiry."""
        return self.revoked_at is None and now < self.expires_at

    def status(self, now: datetime) -> GrantStatus:
        """``active`` while in force at ``now``, then ``revoked`` or ``expired``, as it ended."""
        if self.revoked_at is not None:
            return "revoked"
        return "active" if now < self.expires_at else "expired"


class GrantStore:
    """Creates, reads, revokes and expires the grants in the ``grants`` table.

    The store does not decide who may do what: the routes do, and hand it the holder and the
    principal that asked, which the audit rows name.
    """

    def __init__(self, engine: Engine, audit: AuditLog, clock: Clock) -> None:
        self._engine = engine
        self._audit = audit
        self._clock = clock

    def create(self, holder: str, req: GrantRequest, actor: Principal) -> Grant:
        """Write a grant of ``holder`` as ``req`` asks and audit ``grant.created``; return it.

        :class:`ValueError`, and nothing written, unless it expires after now and within
        :data:`MAX_GRANT_DAYS` of now.
        """
        now = self._clock.now()
        expires_at = (
            now + timedelta(days=DEFAULT_GRANT_DAYS)
            if req.expires_at is None
            else as_utc(req.expires_at)
        )
        if not now < expires_at <= now + timedelta(days=MAX_GRANT_DAYS):
            raise ValueError(f"a grant expires after now and within {MAX_GRANT_DAYS} days of it")
        grant = Grant(
            id=uuid7(),
            holder=holder,
            grantee=req.grantee,
            scope=tuple(req.scope),
            purpose=req.purpose,
            data_since=req.data_since,
            created_at=now,
            expires_at=expires_at,
            revoked_at=None,
        )
        entry = self._audit.entry(
            AuditAction.GRANT_CREATED,
            "allowed",
            actor_key_id=actor.key_id,
            actor_role=actor.role,
            holder=holder,
            grant_id=grant.id,
            details={
                "grantee": grant.grantee,
                "scope": [*grant.scope],
                "purpose": grant.purpose,
                "expires_at": utc_text(grant.expires_at),
                "data_since": None if grant.data_since is None else grant.data_since.isoformat(),
            },
        )
        with self._engine.begin() as conn:
            conn.execute(
                insert(grants).values(
                    id=grant.id,
                    holder=grant.holder,
                    grantee=grant.grantee,
                    scope=[*grant.scope],
                    purpose=grant.purpose,
                    data_since=grant.data_since,
                    created_at=grant.created_at,
                    expires_at=grant.expires_at,
                    revoked_at=None,
                )
            )
            self._audit.append(conn, entry)
        return grant

    def get(self, grant_id: UUID) -> Grant | None:
        """Return the grant ``grant_id`` whatever its state, or ``None`` if there is none."""
        with self._engine.connect() as conn:
            row = conn.execute(select(grants).where(grants.c.id == grant_id)).first()
        return None if row is None else _grant(row)

    def for_holder(self, holder: str) -> list[Grant]:
        """Return every grant ``holder`` made, ended ones too, newest first."""
        return self._list(grants.c.holder == holder)

    def for_grantee(self, grantee: str) -> list[Grant]:
        """Return every grant made to ``grantee``, ended ones too, newest first."""
        return self._list(grants.c.grantee == grantee)

    def revoke(self, grant_id: UUID, holder: str, actor: Principal) -> Grant | None:
        """End the grant ``grant_id`` of ``holder`` now; return it as it is afterwards.

        ``None`` if ``holder`` has no grant with that id, whoever else may. A grant that already
        ended, revoked or expired, is returned as it is: only ending one that was in force is
        written and audited (``grant.revoked``).
        """
        now = self._clock.now()
        theirs = (grants.c.id == grant_id, grants.c.holder == holder)
        with self._engine.begin() as conn:
            row = conn.execute(
                update(grants)
                .where(*theirs, grants.c.revoked_at.is_(None), grants.c.expires_at > now)
                .values(revoked_at=now)
                .returning(*grants.c)
            ).first()
            if row is None:
                ended = conn.execute(select(grants).where(*theirs)).first()
                return None if ended is None else _grant(ended)
            revoked = _grant(row)
            entry = self._audit.entry(
                AuditAction.GRANT_REVOKED,
                "allowed",
                actor_key_id=actor.key_id,
                actor_role=actor.role,
                holder=holder,
                grant_id=grant_id,
                details={"grantee": revoked.grantee},
            )
            self._audit.append(conn, entry)
        return revoked

    def expire_due(self, now: datetime) -> list[UUID]:
        """Audit ``grant.expired`` for each grant that expired by ``now``; return their ids.

        A grant is due once it is past its expiry (at ``expires_at`` itself too) without having
        been revoked, until a ``grant.expired`` row names it, so a second call does not see it
        again. They come by their expiry, each audited in a transaction of its own; their rows
        are left as they are. Should two calls run at once, a grant could be audited twice: the
        sweep that calls this runs one at a time.
        """
        expired = select(audit_log.c.id).where(
            audit_log.c.action == str(AuditAction.GRANT_EXPIRED),
            audit_log.c.grant_id == grants.c.id,
        )
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(grants)
                .where(
                    grants.c.expires_at <= as_utc(now),
                    grants.c.revoked_at.is_(None),
                    ~expired.exists(),
                )
                .order_by(grants.c.expires_at, grants.c.id)
            ).all()
        due = [_grant(row) for row in rows]
        for grant in due:
            entry = self._audit.entry(
                AuditAction.GRANT_EXPIRED,
                "allowed",
                holder=grant.holder,
                grant_id=grant.id,
                details={"grantee": grant.grantee, "expires_at": utc_text(grant.expires_at)},
            )
            with self._engine.begin() as conn:
                self._audit.append(conn, entry)
        return [grant.id for grant in due]

    def _list(self, condition: ColumnElement[bool]) -> list[Grant]:
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(grants)
                .where(condition)
                .order_by(grants.c.created_at.desc(), grants.c.id.desc())
            ).all()
        return [_grant(row) for row in rows]


def _grant(row: Row[Any]) -> Grant:
    return Grant(
        id=row.id,
        holder=row.holder,
        grantee=row.grantee,
        scope=tuple(row.scope),
        purpose=row.purpose,
        data_since=row.data_since,
        created_at=as_utc(row.created_at),
        expires_at=as_utc(row.expires_at),
        revoked_at=None if row.revoked_at is None else as_utc(row.revoked_at),
    )
