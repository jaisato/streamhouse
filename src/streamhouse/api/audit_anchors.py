"""The daily anchors of the audit chain, kept in the quality bucket of the object store.

The chain shows a row edited or removed from its middle, never rows cut from its end: the shorter
chain is still whole. An :class:`~streamhouse.api.audit.Anchor` (how many rows the chain had and
its last row, with its hash) kept outside the database shows that too, to whoever holds the
database and not the bucket. The sweep writes one a day (:func:`write_anchor`), over the day's
own as it runs again, at ``audit/anchors/<YYYY-MM-DD>.json`` in the quality bucket
(:class:`S3AuditAnchors`); ``audit verify`` and ``POST /admin/audit/verify`` check the chain
against the newest (:meth:`~streamhouse.api.audit.AuditLog.verify`). Anchors only go forward: a
new one is written only over a chain that holds the newest before it, so the sweep after a cut
does not make the cut chain whole again; it fails, each hour, until someone looks.

What it cannot show: a cut made by whoever can also rewrite the anchors, and a cut of the rows
written since the newest anchor, a tail of up to the interval of the sweep (an hour) that no
anchor covers yet.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import threading
from typing import TYPE_CHECKING, Protocol

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import Engine

from streamhouse.api.audit import (
    Anchor,
    AnchorSource,
    AnchorsUnavailable,
    AuditLog,
    UnreadableAnchor,
)
from streamhouse.api.db import as_utc
from streamhouse.api.error_text import log_fields
from streamhouse.api.portability.utc import utc_text
from streamhouse.config import S3Settings
from streamhouse.logging import get_logger
from streamhouse.storage.s3 import make_s3_client

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client

#: Where the anchors live in the quality bucket, one object a day.
ANCHOR_PREFIX = "audit/anchors/"
#: Seconds the client of the anchors waits for the store to connect, and then for each answer.
#: It tries once: the verification of the chain waits for the anchor with its turn taken, and a
#: store that hangs costs it seconds (a listing and a read, about 14 s at most), not the minutes
#: of the default waits and retries. The sweep that cannot write an anchor tries in an hour.
ANCHOR_CONNECT_TIMEOUT_S = 2.0
ANCHOR_READ_TIMEOUT_S = 5.0
#: The key of an anchor: the day it anchors, in UTC. Any other key under the prefix is no anchor,
#: and neither is one that names no real day.
_ANCHOR_KEY = re.compile(rf"{re.escape(ANCHOR_PREFIX)}(?P<day>\d{{4}}-\d{{2}}-\d{{2}})\.json")

_log = get_logger(__name__)


class AnchorStore(AnchorSource, Protocol):
    """Where the anchors are written, and read back."""

    def newest(self, today: dt.date) -> Anchor | None:
        """The anchor of the latest day up to ``today``, ``None`` if none is kept; any error of
        the store is raised, and :class:`~streamhouse.api.audit.UnreadableAnchor` if the newest
        one kept holds no anchor."""
        ...

    def write(self, anchor: Anchor) -> None:
        """Keep ``anchor`` as the anchor of its day, over any kept for that day before."""
        ...


def anchor_key(day: dt.date) -> str:
    """The key of the anchor of ``day``: ``audit/anchors/<YYYY-MM-DD>.json``."""
    return f"{ANCHOR_PREFIX}{day.isoformat()}.json"


def anchor_body(anchor: Anchor) -> bytes:
    """``anchor`` as its object keeps it: JSON with sorted keys, its time in UTC with ``Z``."""
    document = {
        "date": anchor.date.isoformat(),
        "written_at": utc_text(anchor.written_at),
        "rows": anchor.rows,
        "head_id": anchor.head_id,
        "head_hash": anchor.head_hash,
    }
    return (json.dumps(document, sort_keys=True, indent=2) + "\n").encode("utf-8")


class _AnchorDocument(BaseModel):
    """What the object of an anchor must hold, strictly: no number as text, no time without zone."""

    model_config = ConfigDict(strict=True)

    date: dt.date
    written_at: AwareDatetime
    rows: int = Field(ge=1)
    head_id: int = Field(ge=1)
    head_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


def parse_anchor(body: bytes) -> Anchor:
    """The anchor that ``body`` holds; :class:`ValueError` if it holds none."""
    try:
        document = _AnchorDocument.model_validate_json(body)
    except ValidationError as error:
        raise ValueError(f"the object holds no anchor: {error.error_count()} errors") from None
    return Anchor(
        date=document.date,
        written_at=document.written_at.astimezone(dt.UTC),
        rows=document.rows,
        head_id=document.head_id,
        head_hash=document.head_hash,
    )


class S3AuditAnchors:
    """The anchors in the quality bucket of ``s3``, through boto3; never another bucket's.

    The client is made on the first call, once, with short waits and a single try
    (:data:`ANCHOR_CONNECT_TIMEOUT_S`, :data:`ANCHOR_READ_TIMEOUT_S`).
    """

    def __init__(self, s3: S3Settings) -> None:
        self._settings = s3
        self.bucket = s3.quality_bucket
        self._client: S3Client | None = None
        self._lock = threading.Lock()

    def write(self, anchor: Anchor) -> None:
        """Keep ``anchor`` as the object of its day, over the one there; an error is raised."""
        self._s3().put_object(
            Bucket=self.bucket,
            Key=anchor_key(anchor.date),
            Body=anchor_body(anchor),
            ContentType="application/json",
        )

    def newest(self, today: dt.date) -> Anchor | None:
        """The anchor of the latest day up to ``today``; ``None`` if none is kept.

        The keys of the days after ``today`` are left aside, each said in the log: one written by
        a clock that ran ahead, or copied by hand, would be the newest for ever. Any error of the
        store is raised; :class:`~streamhouse.api.audit.UnreadableAnchor` if the object of the
        newest day holds no anchor, or the anchor of another day.
        """
        client = self._s3()
        days: list[dt.date] = []
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=ANCHOR_PREFIX
        ):
            for obj in page.get("Contents", []):
                day = _day_of(obj["Key"])
                if day is not None and day > today:
                    _log.warning("audit_anchor_ahead", date=day.isoformat())
                elif day is not None:
                    days.append(day)
        if not days:
            return None
        newest = max(days)
        body = client.get_object(Bucket=self.bucket, Key=anchor_key(newest))["Body"].read()
        try:
            anchor = parse_anchor(body)
        except ValueError:
            raise UnreadableAnchor(newest) from None
        if anchor.date != newest:
            raise UnreadableAnchor(newest)
        return anchor

    def latest(self, today: dt.date) -> Anchor | None:
        """:meth:`newest`, but an error of the store is
        :class:`~streamhouse.api.audit.AnchorsUnavailable`.

        The error is said in the log by its type and its first line, without the bucket or any
        other place, and the one raised names none either: the verification checks the chain
        alone, as it was checked before there were anchors, and says that it could not consult
        them. An object that holds no anchor is still
        :class:`~streamhouse.api.audit.UnreadableAnchor`: it fails the check, never turns it off.
        """
        try:
            return self.newest(today)
        except UnreadableAnchor:
            raise
        except Exception as error:
            _log.warning("audit_anchor_unavailable", **log_fields(error, self.bucket))
            raise AnchorsUnavailable from None

    def _s3(self) -> S3Client:
        with self._lock:
            if self._client is None:
                self._client = make_s3_client(
                    self._settings,
                    connect_timeout=ANCHOR_CONNECT_TIMEOUT_S,
                    read_timeout=ANCHOR_READ_TIMEOUT_S,
                    retries=0,
                )
            return self._client


def _day_of(key: str) -> dt.date | None:
    """The day an anchor's key names; ``None`` for a key that is no anchor of a real day."""
    match = _ANCHOR_KEY.fullmatch(key)
    if match is None:
        return None
    try:
        return dt.date.fromisoformat(match["day"])
    except ValueError:
        return None


class AnchorNotHeld(Exception):
    """The chain does not hold its newest ``anchor``, so no new one is written over it."""

    def __init__(self, anchor: Anchor) -> None:
        super().__init__(
            f"the audit chain does not hold its anchor of {anchor.date.isoformat()}:"
            " no new anchor is written over it"
        )
        self.anchor = anchor


def write_anchor(
    audit: AuditLog, engine: Engine, anchors: AnchorStore, now: dt.datetime
) -> Anchor | None:
    """Take the anchor of the chain in ``engine`` at ``now`` and keep it in ``anchors``; return it.

    Anchors only go forward. First the newest one kept up to the day of ``now`` in UTC is read,
    strictly (:meth:`AnchorStore.newest`), and the chain must hold it
    (:meth:`~streamhouse.api.audit.AuditLog.holds`): over a chain cut or rewritten up to its head
    a new anchor would make that chain whole again for ``verify``, so :class:`AnchorNotHeld` is
    raised instead and nothing is written; the anchor before stays, and so does what it shows.
    Nor is anything written over an anchor that could not be read: an error of the store, or
    :class:`~streamhouse.api.audit.UnreadableAnchor`, is raised as it comes. An empty chain has no
    anchor of its own, and with none before nothing is written. An error of the database is
    raised too.
    """
    before = anchors.newest(as_utc(now).date())
    if before is not None and not audit.holds(engine, before):
        raise AnchorNotHeld(before)
    anchor = audit.anchor(engine, now)
    if anchor is not None:
        anchors.write(anchor)
    return anchor
