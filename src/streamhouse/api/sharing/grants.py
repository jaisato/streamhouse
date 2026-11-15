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

import hashlib
import math
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import ColumnElement, Engine, Exists, Row, exists, insert, select, text, update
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
#: How many grants a holder may create in a rolling 24-hour window, unless told otherwise.
MAX_GRANTS_PER_DAY = 20
#: First key of the transaction advisory lock that serialises grant creation per holder.
GRANT_REQUESTS_LOCK = 7245
MIN_PURPOSE_LENGTH = 10
MAX_PURPOSE_LENGTH = 500
#: What a purpose never holds besides the control characters (category ``Cc``): the line and
#: paragraph separators (``Zl``, ``Zp``) and the embeddings, overrides and isolates of direction
#: (U+202A to U+202E, U+2066 to U+2069). The marks of direction and the joiners, also of category
#: ``Cf``, are text some scripts need, and stay.
_REFUSED_IN_PURPOSE = frozenset(
    {*map(chr, range(0x202A, 0x202F)), *map(chr, range(0x2066, 0x206A))}
)
_REFUSED_CATEGORIES = frozenset({"Cc", "Zl", "Zp"})

GrantStatus = Literal["active", "revoked", "expired"]


class GrantQuotaExceeded(Exception):
    """The holder already created as many grants in the last 24 hours as the store allows."""

    def __init__(self, retry_after_s: int) -> None:
        super().__init__(
            f"the daily grant quota was reached: wait {retry_after_s} s until the oldest leaves"
            " the 24-hour window"
        )
        self.retry_after_s = retry_after_s


def grant_requests_lock_sql(dialect: str, holder: str, timeout_ms: int = 5_000) -> list[str]:
    """Return the statements that take the lock of ``holder``'s grant creations; none elsewhere."""
    if timeout_ms < 1:
        raise ValueError(f"the wait for the lock is at least 1 ms, not {timeout_ms}")
    if dialect != "postgresql":
        return []
    key = int.from_bytes(hashlib.sha256(holder.encode("utf-8")).digest()[:4], "big", signed=True)
    return [
        f"SET LOCAL lock_timeout = '{int(timeout_ms)}ms'",
        f"SELECT pg_advisory_xact_lock({GRANT_REQUESTS_LOCK}, {key})",
        "SET LOCAL lock_timeout = DEFAULT",
    ]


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
        # Postgres refuses a NUL in TEXT and JSONB, and the purpose stays in the audit chain for
        # ever and is shown to the holder: nothing in it may break its line or turn its direction.
        if any(
            unicodedata.category(character) in _REFUSED_CATEGORIES
            or character in _REFUSED_IN_PURPOSE
            for character in purpose
        ):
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
    principal that asked, which the audit rows name. Every lookup names whose grant it is: a
    holder finds their own in any state, an organisation only those in force made to it, so a
    third party never learns of a grant that is another's, revoked or expired.
    """

    def __init__(
        self,
        engine: Engine,
        audit: AuditLog,
        clock: Clock,
        *,
        max_per_day: int = MAX_GRANTS_PER_DAY,
    ) -> None:
        if max_per_day < 1:
            raise ValueError(f"a holder may create at least one grant per day, not {max_per_day}")
        self._engine = engine
        self._audit = audit
        self._clock = clock
        self.max_per_day = max_per_day

    def create(
        self, holder: str, req: GrantRequest, actor: Principal, *, request_id: str | None = None
    ) -> Grant:
        """Write a grant of ``holder`` as ``req`` asks and audit ``grant.created``; return it.

        :class:`ValueError`, and nothing written, unless it expires after now and within
        :data:`MAX_GRANT_DAYS` of now. The audit row carries ``request_id``, the id of the request
        that asked, if there is one.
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
            request_id=request_id,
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
        lock = grant_requests_lock_sql(
            self._engine.dialect.name, holder, self._audit.lock_timeout_ms
        )
        window_start = as_utc(now) - timedelta(days=1)
        with self._engine.begin() as conn:
            for statement in lock:
                conn.execute(text(statement))
            recent = (
                conn.execute(
                    select(grants.c.created_at)
                    .where(
                        grants.c.holder == holder,
                        grants.c.created_at > window_start,
                    )
                    .order_by(grants.c.created_at.asc())
                )
                .scalars()
                .all()
            )
            if len(recent) >= self.max_per_day:
                oldest = as_utc(recent[0])
                retry_after_s = max(
                    1,
                    math.ceil((oldest + timedelta(days=1) - as_utc(now)).total_seconds()),
                )
                raise GrantQuotaExceeded(retry_after_s)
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

    def get_active(self, grant_id: UUID, grantee: str, now: datetime) -> Grant | None:
        """Return the grant ``grant_id`` made to ``grantee`` if it is in force at ``now``.

        ``None`` otherwise, whether it was made to another, was revoked, expired (at
        ``expires_at`` itself too) or never existed: the answer does not tell them apart.
        """
        return self._one(grants.c.id == grant_id, *_in_force(grantee, now))

    def for_holder(self, holder: str) -> list[Grant]:
        """Return every grant ``holder`` made, ended ones too, newest first."""
        return self._list(grants.c.holder == holder)

    def for_grantee(self, grantee: str, now: datetime) -> list[Grant]:
        """Return the grants made to ``grantee`` that are in force at ``now``, newest first."""
        return self._list(*_in_force(grantee, now))

    def revoke(
        self, grant_id: UUID, holder: str, actor: Principal, *, request_id: str | None = None
    ) -> Grant | None:
        """End the grant ``grant_id`` of ``holder`` now; return it as it is afterwards.

        ``None`` if ``holder`` has no grant with that id, whoever else may. A grant that already
        ended, revoked or expired, is returned as it is: only ending one that was in force is
        written and audited (``grant.revoked``), with ``request_id`` as :meth:`create` does.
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
                request_id=request_id,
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
        again. They come by their expiry, each audited in a transaction of its own that first
        locks the grant's row, still unrevoked, and looks for that row of the audit log again: two
        calls at once audit each grant once, and a grant revoked meanwhile is not audited. A grant
        whose row another transaction holds (another sweep auditing it, a revocation, an
        operator's ``UPDATE``) is skipped without waiting and left out of the result: a later
        call audits it. The rows of the grants are left as they are.
        """
        return [grant.id for grant in self._due(now) if self._audit_expiry(grant)]

    def _due(self, now: datetime) -> list[Grant]:
        """The grants past their expiry at ``now``, not revoked and not yet audited as expired."""
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(grants)
                .where(
                    grants.c.expires_at <= as_utc(now),
                    grants.c.revoked_at.is_(None),
                    ~_expiry_audited(grants.c.id),
                )
                .order_by(grants.c.expires_at, grants.c.id)
            ).all()
        return [_grant(row) for row in rows]

    def _audit_expiry(self, grant: Grant) -> bool:
        """Audit ``grant.expired`` for ``grant`` unless it was revoked, its row is held elsewhere
        or a row of the audit log already does; whether it did.

        The grant's row is locked only if it is free (``SKIP LOCKED``) and still unrevoked. Once
        another transaction that held it commits, ``READ COMMITTED`` lets the next statement see
        what it wrote: its revocation, or the ``grant.expired`` row of another sweep.
        """
        entry = self._audit.entry(
            AuditAction.GRANT_EXPIRED,
            "allowed",
            holder=grant.holder,
            grant_id=grant.id,
            details={"grantee": grant.grantee, "expires_at": utc_text(grant.expires_at)},
        )
        with self._engine.begin() as conn:
            locked = conn.execute(
                select(grants.c.id)
                .where(grants.c.id == grant.id, grants.c.revoked_at.is_(None))
                .with_for_update(skip_locked=True)
            ).first()
            if locked is None or conn.execute(select(_expiry_audited(grant.id))).scalar_one():
                return False
            self._audit.append(conn, entry)
        return True

    def _one(self, *conditions: ColumnElement[bool]) -> Grant | None:
        with self._engine.connect() as conn:
            row = conn.execute(select(grants).where(*conditions)).first()
        return None if row is None else _grant(row)

    def _list(self, *conditions: ColumnElement[bool]) -> list[Grant]:
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(grants)
                .where(*conditions)
                .order_by(grants.c.created_at.desc(), grants.c.id.desc())
            ).all()
        return [_grant(row) for row in rows]


def _in_force(grantee: str, now: datetime) -> tuple[ColumnElement[bool], ...]:
    """The grants made to ``grantee`` and in force at ``now``, as :meth:`Grant.is_active` says."""
    return (
        grants.c.grantee == grantee,
        grants.c.revoked_at.is_(None),
        grants.c.expires_at > as_utc(now),
    )


def _expiry_audited(grant_id: ColumnElement[UUID] | UUID) -> Exists:
    """Whether a ``grant.expired`` row names the grant ``grant_id`` (a value or a column)."""
    return exists().where(
        audit_log.c.action == str(AuditAction.GRANT_EXPIRED), audit_log.c.grant_id == grant_id
    )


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
