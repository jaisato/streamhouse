"""The audit log: an append-only table whose rows are chained by SHA-256 (ADR-0011).

Each row stores ``row_hash = SHA-256(prev_hash || canonical_json(entry))``, where ``prev_hash``
is the ``row_hash`` of the row before it, or :data:`GENESIS` for the first. Editing a row breaks
the chain at that row and removing one breaks it at the next, and :meth:`AuditLog.verify` reports
where the first break is and how many there are. An append runs in the transaction of the change
it audits, after taking the chain's lock (:func:`streamhouse.api.migrate.chain_lock_sql`):
concurrent writers read the head of the chain one at a time, and a change that rolls back takes
its row with it.

Reading the right head needs ``READ COMMITTED``, which :func:`streamhouse.api.db.make_engine`
sets on every transaction: a transaction that kept one snapshot (``REPEATABLE READ``) would have
taken it before the lock and could read a head that is no longer the last. Should that happen
anyway, the chain fails closed: ``prev_hash`` is unique, so the second row after the same head
is refused with an integrity error, and the change it audits rolls back with it. In Postgres, a
trigger also refuses ``UPDATE``, ``DELETE`` and ``TRUNCATE`` on the table.

What the chain cannot show: rows cut from the end (the shorter chain is still whole) or a chain
rewritten from some row onwards by someone who can write the table and drop its triggers. That
is why ``verify`` reports the head hash and the row count: kept somewhere else, they expose both.
The daily :class:`Anchor` keeps them somewhere else (the sweep writes it in the quality bucket,
:mod:`streamhouse.api.audit_anchors`), and ``verify`` checks the chain against the newest one.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum
from typing import Any, Literal, Protocol
from uuid import UUID

from sqlalchemy import Connection, Engine, Row, Select, func, insert, select, text

from streamhouse.api.db import as_utc, audit_log
from streamhouse.api.migrate import CHAIN_LOCK_TIMEOUT_MS, chain_lock_sql
from streamhouse.clock import Clock

#: The ``prev_hash`` of the first row.
GENESIS = bytes(32)

#: What ``details`` may hold: no floats, because ``verify`` hashes the details again as the
#: database gives them back, and Postgres does not give every float back as it was written.
type JsonValue = str | int | bool | list[JsonValue] | Mapping[str, JsonValue] | None

Outcome = Literal["allowed", "denied", "error"]
#: The two checks of each row of the chain, the link and the row's own hash.
RowCheck = Literal["prev_hash_mismatch", "row_hash_mismatch"]
#: What the check against the anchor finds when it fails: a chain that does not hold the anchor,
#: or an anchor kept that holds no anchor.
AnchorCheck = Literal["anchor_mismatch", "anchor_unreadable"]
#: What :meth:`AuditLog.verify` reports as the reason of a chain that does not verify: the first
#: check of a row that fails, or the check against the anchor of a chain whole otherwise.
BreakReason = Literal[
    "prev_hash_mismatch", "row_hash_mismatch", "anchor_mismatch", "anchor_unreadable"
]


class AuditAction(StrEnum):
    """What an audit row records."""

    KEY_CREATED = "key.created"
    KEY_REVOKED = "key.revoked"
    DATA_READ = "data.read"
    SESSIONS_READ = "sessions.read"
    GRANT_CREATED = "grant.created"
    GRANT_REVOKED = "grant.revoked"
    GRANT_EXPIRED = "grant.expired"
    GRANT_DATA_READ = "grant.data.read"
    EXPORT_REQUESTED = "export.requested"
    EXPORT_SUCCEEDED = "export.succeeded"
    EXPORT_FAILED = "export.failed"
    EXPORT_URL_ISSUED = "export.url_issued"
    EXPORT_EXPIRED = "export.expired"
    ACCESS_DENIED = "access.denied"


@dataclass(frozen=True, slots=True)
class AuditEntry:
    """What one audit row says: who did what, about whom, with which outcome.

    ``action`` is an :class:`AuditAction`; ``holder`` is the ``driver_pseudo_id`` whose data the
    action concerns, if any.
    """

    occurred_at: datetime
    request_id: str | None
    actor_key_id: str | None
    actor_role: str | None
    action: str
    holder: str | None
    grant_id: UUID | None
    outcome: Outcome
    details: Mapping[str, JsonValue]


@dataclass(frozen=True, slots=True)
class VerifyResult:
    """What :meth:`AuditLog.verify` found.

    ``rows`` counts the rows found intact from the start of the chain up to its first break and
    ``head_hash`` is the ``row_hash`` (hex) of the last of them, ``None`` if there is none.
    ``breaks`` counts the checks that failed in the whole chain, two per row and each on its own:
    its link (``prev_hash_mismatch``: its ``prev_hash`` is not the ``row_hash`` the row before
    keeps, as when a row before it was removed or the hashes edited) and its own hash
    (``row_hash_mismatch``: its ``row_hash`` is not the hash of its ``prev_hash`` and content, as
    when the row was edited). ``first_broken_id`` is the row of the first failed check and
    ``reason`` that check, the link if both failed there. ``anchor_date`` is the day of the anchor
    the chain was checked against and ``anchor_ok`` whether the chain holds it, both ``None``
    without one (:meth:`AuditLog.verify`); an anchor kept that holds no anchor is not held.
    ``anchor_consulted`` says whether the store of the anchors answered: true with an anchor, with
    none kept yet or with one that holds no anchor; false when there was no store to ask or it
    could not be read, and then the two above are ``None`` for want of an answer, not of an anchor.
    ``ok`` is ``breaks`` being 0 and ``anchor_ok`` not false. A chain whole that does not hold its
    anchor has no ``first_broken_id`` and, as its ``reason``, ``anchor_mismatch`` (rows were cut
    from its end, or rewritten) or ``anchor_unreadable`` (the anchor kept holds no anchor).
    """

    ok: bool
    rows: int
    head_hash: str | None
    first_broken_id: int | None
    reason: BreakReason | None
    breaks: int
    anchor_date: date | None = None
    anchor_ok: bool | None = None
    anchor_consulted: bool = False


@dataclass(frozen=True, slots=True)
class Anchor:
    """The chain as it stood once, kept outside the database: how long it was and its last row.

    ``rows`` rows went up to the row ``head_id``, the last one then, whose ``row_hash`` was
    ``head_hash`` (hex). ``date`` is the day in UTC it anchors and ``written_at`` the time it was
    taken (:meth:`AuditLog.anchor`). A chain holds it while that row is there with that hash and
    that many rows go up to it: rows cut from the end, the row itself among them, no longer do.
    Anchors only go forward: a new one is written only over a chain that holds the one before
    (:func:`~streamhouse.api.audit_anchors.write_anchor`), so a cut stays seen once an anchor
    covered the rows it took.

    What it cannot show: a cut made by whoever can also rewrite the anchors, and a cut of the rows
    written after the newest one, the tail not anchored yet (up to the interval of the sweep that
    writes the anchors: an hour).
    """

    date: date
    written_at: datetime
    rows: int
    head_id: int
    head_hash: str


class UnreadableAnchor(Exception):
    """The anchor kept for ``day`` holds no anchor: another shape, someone else's object, or the
    anchor of another day."""

    def __init__(self, day: date) -> None:
        super().__init__(f"the object of the anchor of {day.isoformat()} holds no anchor")
        self.day = day


class AnchorsUnavailable(Exception):
    """The store of the anchors could not be read: it did not answer, or refused the read."""

    def __init__(self) -> None:
        super().__init__("the store of the anchors could not be read")


class AnchorSource(Protocol):
    """Where the anchors of the chain are kept, for :meth:`AuditLog.verify` to read."""

    def latest(self, today: date) -> Anchor | None:
        """The anchor of the latest day up to ``today``.

        ``None`` if none is kept. :class:`AnchorsUnavailable` if the store cannot be read (said
        in the log): the chain is then checked alone. :class:`UnreadableAnchor` if the newest one
        kept holds no anchor.
        """
        ...


class AuditTimings(Protocol):
    """Observer notified of lock wait and total duration of :meth:`AuditLog.append`."""

    def observe_append(self, lock_wait_s: float, total_s: float) -> None: ...


def canonical_json(entry: AuditEntry) -> bytes:
    """Return the bytes the chain hashes for ``entry``.

    JSON with sorted keys, no spaces and UTF-8 text without escapes; times in UTC as
    ``YYYY-MM-DDTHH:MM:SS.ffffffZ`` (a naive one is read as UTC) and UUIDs as text. A float
    anywhere in ``details`` raises :class:`TypeError`, as does any value that is not text, an
    integer, a boolean, a null, a list or a mapping with text keys.
    """
    document = {
        "occurred_at": _timestamp(entry.occurred_at),
        "request_id": entry.request_id,
        "actor_key_id": entry.actor_key_id,
        "actor_role": entry.actor_role,
        "action": str(entry.action),
        "holder": entry.holder,
        "grant_id": None if entry.grant_id is None else str(entry.grant_id),
        "outcome": entry.outcome,
        "details": _plain(entry.details),
    }
    serialised = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return serialised.encode("utf-8")


def chain_hash(prev: bytes, entry: AuditEntry) -> bytes:
    """Return ``SHA-256(prev || canonical_json(entry))``: the ``row_hash`` of ``entry``."""
    return hashlib.sha256(prev + canonical_json(entry)).digest()


class AuditLog:
    """Builds audit entries, appends them to the chain, verifies it and reads its newest rows.

    ``clock`` stamps the entries :meth:`entry` builds, which is how the code of the service
    builds them; an :class:`AuditEntry` made by hand is for the tests and for :meth:`verify`.
    ``lock_timeout_ms`` is how long :meth:`append` waits for the chain's lock in Postgres.
    """

    def __init__(
        self,
        clock: Clock,
        *,
        lock_timeout_ms: int = CHAIN_LOCK_TIMEOUT_MS,
        timings: AuditTimings | None = None,
    ) -> None:
        self.clock = clock
        self.lock_timeout_ms = lock_timeout_ms
        self._timings = timings

    def entry(
        self,
        action: str,
        outcome: Outcome,
        *,
        request_id: str | None = None,
        actor_key_id: str | None = None,
        actor_role: str | None = None,
        holder: str | None = None,
        grant_id: UUID | None = None,
        details: Mapping[str, JsonValue] | None = None,
    ) -> AuditEntry:
        """Return an entry of ``action`` with ``outcome``, stamped with the clock's time now.

        No ``details`` means empty ones.
        """
        return AuditEntry(
            occurred_at=self.clock.now(),
            request_id=request_id,
            actor_key_id=actor_key_id,
            actor_role=actor_role,
            action=action,
            holder=holder,
            grant_id=grant_id,
            outcome=outcome,
            details={} if details is None else details,
        )

    def append(self, conn: Connection, entry: AuditEntry) -> int:
        """Chain ``entry`` to the head of the log in the transaction of ``conn``; return its id.

        The row is only there once the caller commits, and goes away if the caller rolls back.
        A chain lock still held by another transaction after ``lock_timeout_ms`` raises an
        :class:`~sqlalchemy.exc.OperationalError` and writes nothing.
        """
        started = time.perf_counter()
        lock_statements = chain_lock_sql(conn.dialect.name, self.lock_timeout_ms)
        if lock_statements:
            for statement in lock_statements:
                conn.execute(text(statement))
            lock_wait_s = max(0.0, time.perf_counter() - started)
        else:
            lock_wait_s = 0.0
        head = conn.execute(
            select(audit_log.c.row_hash).order_by(audit_log.c.id.desc()).limit(1)
        ).scalar()
        prev_hash = GENESIS if head is None else head
        row_hash = chain_hash(prev_hash, entry)  # refuses a bad entry before anything is written
        inserted = conn.execute(
            insert(audit_log)
            .values(
                occurred_at=as_utc(entry.occurred_at),
                request_id=entry.request_id,
                actor_key_id=entry.actor_key_id,
                actor_role=entry.actor_role,
                action=str(entry.action),
                holder=entry.holder,
                grant_id=entry.grant_id,
                outcome=entry.outcome,
                details=_plain(entry.details),
                prev_hash=prev_hash,
                row_hash=row_hash,
            )
            .returning(audit_log.c.id)
        )
        row_id: int = inserted.scalar_one()
        if self._timings is not None:
            total_s = max(lock_wait_s, time.perf_counter() - started)
            self._timings.observe_append(lock_wait_s, total_s)
        return row_id

    def anchor(self, engine: Engine, now: datetime) -> Anchor | None:
        """The :class:`Anchor` of the chain as it stands, taken at ``now``; ``None`` if it is empty.

        Its head is the newest row committed and its ``rows`` those up to it. A row committed
        meanwhile goes after that head, as appends take the chain's lock until they commit, so it
        is not counted and does not change the count.
        """
        with engine.connect() as conn:
            head = conn.execute(
                select(audit_log.c.id, audit_log.c.row_hash)
                .order_by(audit_log.c.id.desc())
                .limit(1)
            ).first()
            if head is None:
                return None
            rows = conn.execute(_rows_up_to(head.id)).scalar_one()
        written_at = as_utc(now)
        return Anchor(
            date=written_at.date(),
            written_at=written_at,
            rows=rows,
            head_id=head.id,
            head_hash=head.row_hash.hex(),
        )

    def verify(
        self, engine: Engine, *, batch: int = 10_000, anchors: AnchorSource | None = None
    ) -> VerifyResult:
        """Walk the whole chain from its first row, ``batch`` rows per query, counting its breaks;
        then check it against the newest anchor of ``anchors``, if there is one.

        Each row gets two checks, its link and its own hash (:class:`VerifyResult`), and the next
        row is linked to the ``row_hash`` this one keeps, broken or not: one break does not break
        every row after it, and the rest of the chain is still checked. An edited row fails one
        check; an edited ``prev_hash``, or ``row_hash`` of a row in the middle, two (the stored
        ``row_hash`` of the last row, with no row after it to stop linking, one); a run of removed
        rows, one (a single gap); rows cut from the end, none. The order is that of the ids, never
        their count: a gap that a rolled back append left in the identity is not a break.

        The anchor is the newest of ``anchors`` up to the day of the log's clock in UTC. It holds
        if its row ``head_id`` is there with its ``head_hash`` and ``rows`` rows go up to it: rows
        cut from the end past the anchor's head, which the walk cannot see, do not hold it
        (:class:`Anchor` says what it cannot see), and neither does an anchor kept that holds no
        anchor (:class:`UnreadableAnchor`). No ``anchors``, none kept there, or a store that
        cannot be read is no failure: the result says nothing of an anchor, and its
        ``anchor_consulted`` tells the store that answered with none from the one never asked or
        that could not be read.
        """
        if batch < 1:
            raise ValueError(f"batch must be at least 1, not {batch}")
        expected, last_id = GENESIS, 0
        rows, head, breaks = 0, GENESIS, 0
        first: tuple[int, RowCheck] | None = None
        with engine.begin() as conn:
            if conn.dialect.name == "postgresql":
                conn.execute(text("SET LOCAL statement_timeout = 0"))
            while True:
                page = conn.execute(
                    select(audit_log)
                    .where(audit_log.c.id > last_id)
                    .order_by(audit_log.c.id)
                    .limit(batch)
                ).all()
                for row in page:
                    failed = _failed_checks(row, expected)
                    if failed:
                        breaks += len(failed)
                        if first is None:
                            first = (row.id, failed[0])
                    elif first is None:
                        rows, head = rows + 1, row.row_hash
                    expected = row.row_hash
                if len(page) < batch:
                    break
                last_id = page[-1].id
        anchor_date: date | None = None
        anchor_failure: AnchorCheck | None = None
        consulted = False
        if anchors is not None:
            try:
                anchor = anchors.latest(as_utc(self.clock.now()).date())
            except AnchorsUnavailable:
                pass
            except UnreadableAnchor as unreadable:
                consulted = True
                anchor_date, anchor_failure = unreadable.day, "anchor_unreadable"
            else:
                consulted = True
                if anchor is not None:
                    anchor_date = anchor.date
                    if not self.holds(engine, anchor):
                        anchor_failure = "anchor_mismatch"
        anchor_ok = None if anchor_date is None else anchor_failure is None
        return VerifyResult(
            ok=breaks == 0 and anchor_ok is not False,
            rows=rows,
            head_hash=head.hex() if rows else None,
            first_broken_id=None if first is None else first[0],
            reason=anchor_failure if first is None else first[1],
            breaks=breaks,
            anchor_date=anchor_date,
            anchor_ok=anchor_ok,
            anchor_consulted=consulted,
        )

    def holds(self, engine: Engine, anchor: Anchor) -> bool:
        """Whether the chain in ``engine`` holds ``anchor``: its row ``head_id`` there with its
        ``head_hash``, and ``rows`` rows up to it."""
        with engine.connect() as conn:
            return _holds(conn, anchor)

    def recent(
        self,
        engine: Engine,
        limit: int,
        *,
        before_id: int | None = None,
        actor_key_id: str | None = None,
        holder: str | None = None,
        action: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return the newest ``limit`` rows, newest first, with JSON values only.

        ``before_id`` keeps the rows older than that id: given the oldest id of a page, it gives
        the next one. ``actor_key_id``, ``holder`` and ``action`` keep the rows equal to each one
        given, all of them at once. Times come as ``YYYY-MM-DDTHH:MM:SS.ffffffZ``, hashes as hex
        and the grant id as text.
        """
        if limit < 1:
            raise ValueError(f"limit must be at least 1, not {limit}")
        query = select(audit_log).order_by(audit_log.c.id.desc()).limit(limit)
        if before_id is not None:
            query = query.where(audit_log.c.id < before_id)
        for column, value in (
            (audit_log.c.actor_key_id, actor_key_id),
            (audit_log.c.holder, holder),
            (audit_log.c.action, action),
        ):
            if value is not None:
                query = query.where(column == str(value))  # an AuditAction as text, as stored
        with engine.connect() as conn:
            rows = conn.execute(query).all()
        return [
            {
                "id": row.id,
                "occurred_at": _timestamp(row.occurred_at),
                "request_id": row.request_id,
                "actor_key_id": row.actor_key_id,
                "actor_role": row.actor_role,
                "action": row.action,
                "holder": row.holder,
                "grant_id": None if row.grant_id is None else str(row.grant_id),
                "outcome": row.outcome,
                "details": row.details,
                "prev_hash": row.prev_hash.hex(),
                "row_hash": row.row_hash.hex(),
            }
            for row in rows
        ]


def _rows_up_to(head_id: int) -> Select[int]:
    """The query of how many rows of the chain go up to the row ``head_id``, that one included."""
    return select(func.count()).select_from(audit_log).where(audit_log.c.id <= head_id)


def _holds(conn: Connection, anchor: Anchor) -> bool:
    """Whether the chain in ``conn`` holds ``anchor``: its head row there with its hash, and as
    many rows up to it as it says."""
    head = conn.execute(
        select(audit_log.c.row_hash).where(audit_log.c.id == anchor.head_id)
    ).scalar()
    if head is None or head.hex() != anchor.head_hash:
        return False
    rows: int = conn.execute(_rows_up_to(anchor.head_id)).scalar_one()
    return rows == anchor.rows


def _failed_checks(row: Row[Any], expected_prev: bytes) -> list[RowCheck]:
    """The checks ``row`` fails after a row whose ``row_hash`` is ``expected_prev``, link first.

    The link and the row's own hash are checked each on its own: a row that fails its link is
    still checked against the ``prev_hash`` it keeps, so an edit of its content shows too.
    """
    failed: list[RowCheck] = []
    if row.prev_hash != expected_prev:
        failed.append("prev_hash_mismatch")
    entry = AuditEntry(
        occurred_at=row.occurred_at,
        request_id=row.request_id,
        actor_key_id=row.actor_key_id,
        actor_role=row.actor_role,
        action=row.action,
        holder=row.holder,
        grant_id=row.grant_id,
        outcome=row.outcome,
        details=row.details,
    )
    try:
        intact = chain_hash(row.prev_hash, entry) == row.row_hash
    except TypeError:  # a float in the details: append refuses those, so someone edited the row
        intact = False
    if not intact:
        failed.append("row_hash_mismatch")
    return failed


def _timestamp(value: datetime) -> str:
    return as_utc(value).replace(tzinfo=None).isoformat(timespec="microseconds") + "Z"


def _plain(value: object) -> JsonValue:
    """Return ``value`` as plain JSON values (mappings become dicts), checking every one."""
    if value is None or isinstance(value, str | int):  # bool is an int
        return value
    if isinstance(value, float):
        raise TypeError(
            "audit details hold no floats: Postgres does not give every float back as written;"
            " store the value as text or as an integer of a smaller unit"
        )
    if isinstance(value, list):
        return [_plain(item) for item in value]
    if isinstance(value, Mapping):
        if not all(isinstance(key, str) for key in value):
            raise TypeError("audit details take text keys only")
        return {key: _plain(item) for key, item in value.items()}
    raise TypeError(
        "audit details hold text, integers, booleans, nulls, lists and mappings only,"
        f" not {type(value).__name__}"
    )
