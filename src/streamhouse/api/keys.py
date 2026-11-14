"""The key store: API keys with a role and a subject, kept as the HMAC of their secret.

A key acts as one of three roles: ``holder`` (its subject is the ``driver_pseudo_id`` whose data
it reads), ``third_party`` (its subject is the slug of an organisation, which reads a holder's
data under a grant) or ``operator`` (no subject: it runs the service). The secret is shown once,
by :meth:`KeyStore.create`, and never stored: the table keeps ``HMAC-SHA256(subkey, secret)``.
Creating and revoking a key are audited in the same transaction as the change.
"""

from __future__ import annotations

import builtins
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import Connection, Engine, Row, insert, select, update
from uuid_utils.compat import uuid7

from streamhouse.api.audit import AuditAction, AuditLog, JsonValue
from streamhouse.api.db import api_keys, as_utc
from streamhouse.api.security import (
    ApiKey,
    InvalidKeyFormat,
    generate_key,
    hash_secret,
    parse_key,
    secret_matches,
)
from streamhouse.clock import Clock

Role = Literal["holder", "third_party", "operator"]
AuthFailure = Literal["missing", "malformed", "unknown", "bad_secret", "revoked", "expired"]

#: A holder's ``driver_pseudo_id``, matched whole: 64 lowercase hex digits. The subject of a
#: ``holder`` key, and so the holder of a grant, an export and a row of the audit log.
PSEUDO_ID = re.compile(r"[0-9a-f]{64}")
#: The slug of an organisation, matched whole: the subject of a ``third_party`` key, and the
#: grantee of a grant (:mod:`streamhouse.api.sharing.grants`).
ORGANISATION_SLUG = re.compile(r"[a-z0-9][a-z0-9-]{2,62}")

#: Stands in for a key that does not parse, so a malformed key costs a lookup and an HMAC as an
#: unknown one does. No stored ``key_id`` matches it: they are all hex.
_NOT_A_KEY = ApiKey(key_id="x" * 16, secret="x" * 43)
#: Compared against when no row matched; no secret hashes to it but by a 2**-256 chance.
_NO_HASH = bytes(32)


@dataclass(frozen=True, slots=True)
class KeyRecord:
    """What the store knows about a key: everything but its secret."""

    id: UUID
    key_id: str
    role: Role
    subject: str | None
    label: str
    created_at: datetime
    expires_at: datetime | None
    revoked_at: datetime | None


@dataclass(frozen=True, slots=True)
class KeyCheck:
    """Outcome of checking a presented API key: its record, or why it was refused."""

    record: KeyRecord | None
    failure: AuthFailure | None
    presented_key_id: str | None


class KeyStore:
    """Creates, authenticates, revokes and lists API keys in the ``api_keys`` table.

    ``subkey`` is the HMAC key of the secrets, derived from the API pepper with
    :data:`streamhouse.api.security.LABEL_API_KEY`.
    """

    def __init__(
        self, engine: Engine, subkey: bytes, clock: Clock, *, audit: AuditLog | None = None
    ) -> None:
        self._engine = engine
        self._subkey = subkey
        self._clock = clock
        self._audit = AuditLog(clock) if audit is None else audit

    def create(
        self,
        role: Role,
        subject: str | None,
        label: str,
        *,
        expires_at: datetime | None = None,
    ) -> tuple[ApiKey, KeyRecord]:
        """Issue a key; return it (the only time its secret is seen) and its record.

        :class:`ValueError` if ``subject`` does not fit ``role``: 64 lowercase hex digits for a
        holder, an organisation slug (``^[a-z0-9][a-z0-9-]{2,62}$``) for a third party, ``None``
        for an operator.
        """
        _check_subject(role, subject)
        key = generate_key()
        now = self._clock.now()
        record = KeyRecord(
            id=uuid7(),
            key_id=key.key_id,
            role=role,
            subject=subject,
            label=label,
            created_at=now,
            expires_at=None if expires_at is None else as_utc(expires_at),
            revoked_at=None,
        )
        with self._engine.begin() as conn:
            conn.execute(
                insert(api_keys).values(
                    id=record.id,
                    key_id=record.key_id,
                    secret_hash=hash_secret(self._subkey, key.secret),
                    role=record.role,
                    subject=record.subject,
                    label=record.label,
                    created_at=record.created_at,
                    expires_at=record.expires_at,
                    revoked_at=None,
                )
            )
            self._audit_change(conn, AuditAction.KEY_CREATED, record)
        return key, record

    def check(self, raw: str) -> KeyCheck:
        """Check ``raw`` at constant lookup and HMAC cost; return its record or refusal cause.

        Malformed, unknown, revoked, expired or with a wrong secret: every refusal costs one
        lookup and one HMAC comparison, so the time taken does not tell them apart.
        ``presented_key_id`` is kept only when ``raw`` has the form of a key.
        """
        try:
            key = parse_key(raw)
        except InvalidKeyFormat:
            key = _NOT_A_KEY
            presented: str | None = None
        else:
            presented = key.key_id
        with self._engine.connect() as conn:
            row = conn.execute(select(api_keys).where(api_keys.c.key_id == key.key_id)).first()
        stored = _NO_HASH if row is None else row.secret_hash
        matches = secret_matches(self._subkey, key.secret, stored)
        if presented is None:
            return KeyCheck(record=None, failure="malformed", presented_key_id=None)
        if row is None:
            return KeyCheck(record=None, failure="unknown", presented_key_id=presented)
        if not matches:
            return KeyCheck(record=None, failure="bad_secret", presented_key_id=presented)
        record = _record(row)
        now = self._clock.now()
        if record.revoked_at is not None:
            return KeyCheck(record=None, failure="revoked", presented_key_id=presented)
        if record.expires_at is not None and now >= record.expires_at:
            return KeyCheck(record=None, failure="expired", presented_key_id=presented)
        return KeyCheck(record=record, failure=None, presented_key_id=presented)

    def authenticate(self, raw: str) -> KeyRecord | None:
        """Return the record of the key ``raw`` if it is valid now, ``None`` otherwise."""
        return self.check(raw).record

    def revoke(self, key_id: str) -> bool:
        """Revoke the key ``key_id``; ``False`` if no key has that id or it was already revoked."""
        now = self._clock.now()
        with self._engine.begin() as conn:
            row = conn.execute(
                update(api_keys)
                .where(api_keys.c.key_id == key_id, api_keys.c.revoked_at.is_(None))
                .values(revoked_at=now)
                .returning(*api_keys.c)
            ).first()
            if row is None:
                return False
            self._audit_change(conn, AuditAction.KEY_REVOKED, _record(row))
        return True

    def _audit_change(self, conn: Connection, action: AuditAction, record: KeyRecord) -> None:
        """Audit a change to ``record`` in ``conn``; the store does not know who asked for it.

        The row says whose key it was, as the subject of the table can be edited later: a
        holder's ``driver_pseudo_id`` goes in the ``holder`` column, an organisation (not personal
        data) in the details.
        """
        details: dict[str, JsonValue] = {"key_id": record.key_id, "role": record.role}
        if record.role == "third_party":
            details["subject"] = record.subject
        entry = self._audit.entry(
            action,
            "allowed",
            holder=record.subject if record.role == "holder" else None,
            details=details,
        )
        self._audit.append(conn, entry)

    def list(self) -> builtins.list[KeyRecord]:
        """Return every key, revoked and expired ones too, oldest first."""
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(api_keys).order_by(api_keys.c.created_at, api_keys.c.key_id)
            ).all()
        return [_record(row) for row in rows]


def _check_subject(role: str, subject: str | None) -> None:
    """Raise :class:`ValueError` unless ``subject`` fits ``role``; the message never quotes it."""
    if role == "operator":
        if subject is not None:
            raise ValueError("an operator key has no subject")
    elif role == "holder":
        if subject is None or PSEUDO_ID.fullmatch(subject) is None:
            raise ValueError(
                "the subject of a holder key is its driver_pseudo_id: 64 lowercase hex digits"
            )
    elif role == "third_party":
        if subject is None or ORGANISATION_SLUG.fullmatch(subject) is None:
            raise ValueError(
                "the subject of a third_party key is an organisation: ^[a-z0-9][a-z0-9-]{2,62}$"
            )
    else:
        raise ValueError("unknown role: expected holder, third_party or operator")


def _record(row: Row[Any]) -> KeyRecord:
    return KeyRecord(
        id=row.id,
        key_id=row.key_id,
        role=row.role,
        subject=row.subject,
        label=row.label,
        created_at=as_utc(row.created_at),
        expires_at=None if row.expires_at is None else as_utc(row.expires_at),
        revoked_at=None if row.revoked_at is None else as_utc(row.revoked_at),
    )
