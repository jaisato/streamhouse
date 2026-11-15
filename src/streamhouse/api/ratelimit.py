"""The rate limit of the API: a token bucket per key, in memory.

Memory is enough because the API runs as a single uvicorn process (ADR-0011). A key's bucket
starts with ``burst`` requests and earns ``per_minute`` more a minute, never holding more than
``burst``; each request spends one. The arithmetic is exact: a request is worth
:data:`_UNITS_PER_REQUEST` units, so a bucket earns ``per_minute`` units every microsecond of the
clock and no rounding can grant one request too many.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import datetime, timedelta

from streamhouse.clock import Clock

#: Microseconds in a minute: at this many units a request, ``per_minute`` requests a minute is
#: ``per_minute`` units a microsecond.
_UNITS_PER_REQUEST = 60_000_000
_MICROSECOND = timedelta(microseconds=1)
_MICROSECONDS_PER_SECOND = 1_000_000
#: A full bucket unused for this long is dropped: a new one would start just as full.
_IDLE_BUCKET_TTL = timedelta(minutes=10)


@dataclass(frozen=True, slots=True)
class Decision:
    """The verdict on one request.

    ``retry_after_s`` is 0 for an allowed request and, for a refused one, the whole seconds
    (rounded up, so at least 1) until the bucket has a request again; ``remaining`` is how many
    requests the bucket still holds.
    """

    allowed: bool
    retry_after_s: int
    remaining: int


@dataclass(slots=True)
class _Bucket:
    units: int
    #: The latest instant the bucket has earned up to; a clock that goes back never lowers it.
    updated: datetime


class TokenBucketLimiter:
    """One token bucket per key, safe to share between the threads of the server.

    Buckets that are full and unused for 10 minutes are forgotten, so the map only holds the keys
    in use; a bucket still refilling is kept, however long it has been idle, because a new one
    would start full.
    """

    def __init__(self, per_minute: int, burst: int, clock: Clock) -> None:
        if per_minute <= 0 or burst <= 0:
            raise ValueError("per_minute and burst must be positive")
        self._per_minute = per_minute
        self._capacity = burst * _UNITS_PER_REQUEST
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[str, _Bucket] = {}
        self._next_sweep: datetime | None = None

    def bucket_count(self) -> int:
        """How many keys have a bucket in memory.

        A method and not ``__len__``: with a length, a limiter no key has used yet would be false.
        """
        with self._lock:
            return len(self._buckets)

    def check(self, key: str) -> Decision:
        """Spend one request of ``key``'s bucket if it has one, and say whether it did."""
        with self._lock:
            now = self._clock.now()
            if self._next_sweep is None or now >= self._next_sweep:
                self._forget_idle_full_buckets(now)
                self._next_sweep = now + _IDLE_BUCKET_TTL
            bucket = self._buckets.setdefault(key, _Bucket(self._capacity, now))
            bucket.units = self._refilled(bucket, now)
            bucket.updated = max(bucket.updated, now)
            if bucket.units >= _UNITS_PER_REQUEST:
                bucket.units -= _UNITS_PER_REQUEST
                return Decision(
                    allowed=True, retry_after_s=0, remaining=bucket.units // _UNITS_PER_REQUEST
                )
            missing = _UNITS_PER_REQUEST - bucket.units
            per_second = self._per_minute * _MICROSECONDS_PER_SECOND
            wait_s = -(-missing // per_second)  # integer ceiling division
            return Decision(allowed=False, retry_after_s=wait_s, remaining=0)

    def peek(self, key: str) -> Decision:
        """Inspect ``key``'s bucket without spending a token or creating a bucket."""
        with self._lock:
            bucket = self._buckets.get(key)
            if bucket is None:
                return Decision(
                    allowed=True,
                    retry_after_s=0,
                    remaining=self._capacity // _UNITS_PER_REQUEST,
                )
            units = self._refilled(bucket, self._clock.now())
            if units >= _UNITS_PER_REQUEST:
                return Decision(
                    allowed=True, retry_after_s=0, remaining=units // _UNITS_PER_REQUEST
                )
            missing = _UNITS_PER_REQUEST - units
            per_second = self._per_minute * _MICROSECONDS_PER_SECOND
            wait_s = -(-missing // per_second)
            return Decision(allowed=False, retry_after_s=wait_s, remaining=0)

    def _refilled(self, bucket: _Bucket, now: datetime) -> int:
        """The units ``bucket`` holds at ``now``: none earned for time it has already counted."""
        elapsed_us = max(0, (now - bucket.updated) // _MICROSECOND)
        return min(self._capacity, bucket.units + elapsed_us * self._per_minute)

    def _forget_idle_full_buckets(self, now: datetime) -> None:
        idle = [
            key
            for key, bucket in self._buckets.items()
            if now - bucket.updated >= _IDLE_BUCKET_TTL
            and self._refilled(bucket, now) == self._capacity
        ]
        for key in idle:
            del self._buckets[key]


class InFlightLimiter:
    """Thread-safe per-key bound on requests currently executing, dropping idle keys."""

    def __init__(self, per_key: int) -> None:
        if per_key <= 0:
            raise ValueError("per_key must be positive")
        self._per_key = per_key
        self._lock = threading.Lock()
        self._active: dict[str, int] = {}

    def acquire(self, key: str) -> bool:
        """Claim one in-flight slot for ``key`` if fewer than ``per_key`` are held."""
        with self._lock:
            current = self._active.get(key, 0)
            if current >= self._per_key:
                return False
            self._active[key] = current + 1
            return True

    def release(self, key: str) -> None:
        """Give back one in-flight slot of ``key``; drop the key when it reaches zero."""
        with self._lock:
            current = self._active.get(key, 0)
            if current <= 1:
                self._active.pop(key, None)
            else:
                self._active[key] = current - 1

    def in_flight(self, key: str) -> int:
        """How many slots ``key`` holds right now."""
        with self._lock:
            return self._active.get(key, 0)
