"""The token bucket per key: burst, refill, retry hint, one bucket per key, threads and memory."""

import threading
from collections.abc import Sequence
from datetime import datetime, timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from streamhouse.api.ratelimit import Decision, InFlightLimiter, TokenBucketLimiter
from tests.unit.api.support import START, FakeClock


def drain(limiter: TokenBucketLimiter, key: str) -> list[Decision]:
    """Spend every request ``key`` has left, plus the first one refused."""
    decisions = [limiter.check(key)]
    while decisions[-1].allowed:
        decisions.append(limiter.check(key))
    return decisions


def test_the_burst_passes_and_the_next_request_waits_one_second() -> None:
    limiter = TokenBucketLimiter(per_minute=120, burst=30, clock=FakeClock())

    decisions = [limiter.check("k") for _ in range(31)]

    assert decisions[:30] == [
        Decision(allowed=True, retry_after_s=0, remaining=left) for left in range(29, -1, -1)
    ]
    assert decisions[30] == Decision(allowed=False, retry_after_s=1, remaining=0)


def test_a_minute_later_the_whole_burst_is_back() -> None:
    clock = FakeClock()
    limiter = TokenBucketLimiter(per_minute=120, burst=30, clock=clock)
    drain(limiter, "k")

    clock.advance(timedelta(minutes=1))

    assert len(drain(limiter, "k")) == 31


def test_the_bucket_refills_at_the_per_minute_rate_and_never_above_the_burst() -> None:
    clock = FakeClock()
    limiter = TokenBucketLimiter(per_minute=120, burst=30, clock=clock)
    drain(limiter, "k")

    clock.advance(timedelta(seconds=0.5))  # 120 a minute is one every half second
    assert limiter.check("k") == Decision(allowed=True, retry_after_s=0, remaining=0)
    assert not limiter.check("k").allowed

    clock.advance(timedelta(hours=1))
    assert limiter.check("k").remaining == 29


@pytest.mark.parametrize(("waited", "retry_after"), [(0, 60), (1, 59), (59.5, 1)])
def test_the_retry_hint_is_the_whole_seconds_until_the_next_token(
    waited: float, retry_after: int
) -> None:
    clock = FakeClock()
    limiter = TokenBucketLimiter(per_minute=1, burst=1, clock=clock)
    assert limiter.check("k").allowed

    clock.advance(timedelta(seconds=waited))

    assert limiter.check("k") == Decision(allowed=False, retry_after_s=retry_after, remaining=0)
    clock.advance(timedelta(seconds=retry_after))
    assert limiter.check("k").allowed


def test_two_keys_do_not_share_a_bucket() -> None:
    limiter = TokenBucketLimiter(per_minute=120, burst=30, clock=FakeClock())
    drain(limiter, "a")

    assert len(drain(limiter, "b")) == 31
    assert not limiter.check("a").allowed


def test_a_clock_that_goes_back_earns_nothing_and_the_time_is_not_counted_twice() -> None:
    clock = FakeClock()
    limiter = TokenBucketLimiter(per_minute=120, burst=30, clock=clock)
    drain(limiter, "k")

    clock.advance(timedelta(seconds=-30))
    assert not limiter.check("k").allowed
    clock.advance(timedelta(seconds=30))  # back where the bucket ran dry: no time has passed for it
    assert not limiter.check("k").allowed
    clock.advance(timedelta(seconds=0.5))
    assert limiter.check("k").allowed


@pytest.mark.parametrize(("per_minute", "burst"), [(0, 30), (120, 0), (-1, 30), (120, -1)])
def test_the_rate_and_the_burst_must_be_positive(per_minute: int, burst: int) -> None:
    with pytest.raises(ValueError, match="positive"):
        TokenBucketLimiter(per_minute=per_minute, burst=burst, clock=FakeClock())


# --- memory -----------------------------------------------------------------------------------


def test_the_buckets_in_memory_are_counted_by_name_and_an_empty_limiter_is_still_true() -> None:
    # Were the count its length, a limiter without buckets yet would be false, and an
    # `if limiter:` would read "no limiter" where it means "no key has asked yet".
    limiter = TokenBucketLimiter(per_minute=120, burst=30, clock=FakeClock())
    assert limiter.bucket_count() == 0
    assert bool(limiter) is True

    for key in ("a", "b", "a"):
        limiter.check(key)

    assert limiter.bucket_count() == 2


def test_full_buckets_unused_for_ten_minutes_are_forgotten() -> None:
    clock = FakeClock()
    limiter = TokenBucketLimiter(per_minute=120, burst=30, clock=clock)
    limiter.check("a")
    clock.advance(timedelta(minutes=9))
    limiter.check("b")
    assert limiter.bucket_count() == 2

    clock.advance(timedelta(minutes=1))  # "a" has been idle 10 minutes, "b" one
    limiter.check("c")

    assert limiter.bucket_count() == 2  # "b" and "c"
    assert len(drain(limiter, "a")) == 31  # a forgotten bucket comes back full


def test_a_bucket_still_refilling_is_kept_however_long_it_has_been_idle() -> None:
    # One request a minute with a burst of 30: an empty bucket takes 30 minutes to fill up, and
    # forgetting it after 10 would hand back 30 requests instead of the 10 it has earned.
    clock = FakeClock()
    limiter = TokenBucketLimiter(per_minute=1, burst=30, clock=clock)
    drain(limiter, "a")

    clock.advance(timedelta(minutes=10))
    limiter.check("b")

    assert limiter.bucket_count() == 2
    assert limiter.check("a") == Decision(allowed=True, retry_after_s=0, remaining=9)


# --- threads ----------------------------------------------------------------------------------

THREADS = 8
CALLS = 100
MICROSECONDS_PER_MINUTE = 60_000_000


class SteppingClock:
    """Each reading moves time on by the next step (cycling) and remembers the span it covered."""

    def __init__(self, steps_us: Sequence[int]) -> None:
        self._steps = steps_us
        self._readings = 0
        self._now = START
        self.first: datetime | None = None
        self._lock = threading.Lock()

    def now(self) -> datetime:
        with self._lock:
            self._now += timedelta(microseconds=self._steps[self._readings % len(self._steps)])
            self._readings += 1
            if self.first is None:
                self.first = self._now
            return self._now

    def sleep(self, seconds: float) -> None:
        raise AssertionError("the limiter never sleeps")

    def span_us(self) -> int:
        with self._lock:
            assert self.first is not None
            return (self._now - self.first) // timedelta(microseconds=1)


@settings(max_examples=40, deadline=None)  # threads on a loaded machine: no deadline
@given(
    per_minute=st.integers(min_value=1, max_value=600),
    burst=st.integers(min_value=1, max_value=60),
    steps_us=st.lists(st.integers(min_value=0, max_value=2_000_000), min_size=1, max_size=16),
)
def test_threads_never_get_more_than_the_burst_plus_what_the_elapsed_time_earns(
    per_minute: int, burst: int, steps_us: list[int]
) -> None:
    clock = SteppingClock(steps_us)
    limiter = TokenBucketLimiter(per_minute=per_minute, burst=burst, clock=clock)
    granted = [0] * THREADS
    start = threading.Barrier(THREADS)

    def hammer(index: int) -> None:
        start.wait()
        for _ in range(CALLS):
            if limiter.check("k").allowed:
                granted[index] += 1

    threads = [threading.Thread(target=hammer, args=(index,)) for index in range(THREADS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    total = sum(granted)
    # total <= burst + per_minute * t, with t in minutes, compared exactly in microseconds.
    assert total * MICROSECONDS_PER_MINUTE <= (
        burst * MICROSECONDS_PER_MINUTE + per_minute * clock.span_us()
    )
    assert total >= min(burst, THREADS * CALLS)  # the bucket starts full


# --- peek and in-flight slots -----------------------------------------------------------------


def test_peek_inspects_without_spending_or_allocating_a_bucket() -> None:
    clock = FakeClock()
    limiter = TokenBucketLimiter(per_minute=20, burst=10, clock=clock)

    assert limiter.peek("203.0.113.7") == Decision(allowed=True, retry_after_s=0, remaining=10)
    assert limiter.bucket_count() == 0

    for _ in range(9):
        assert limiter.check("203.0.113.7").allowed
    for _ in range(5):
        assert limiter.peek("203.0.113.7") == Decision(allowed=True, retry_after_s=0, remaining=1)

    assert limiter.check("203.0.113.7").allowed
    assert limiter.peek("203.0.113.7") == Decision(allowed=False, retry_after_s=3, remaining=0)
    clock.advance(timedelta(seconds=3))
    assert limiter.peek("203.0.113.7") == Decision(allowed=True, retry_after_s=0, remaining=1)


def test_in_flight_limiter_bounds_each_key_and_drops_idle_keys() -> None:
    with pytest.raises(ValueError, match="positive"):
        InFlightLimiter(0)
    with pytest.raises(ValueError, match="positive"):
        InFlightLimiter(-1)

    limiter = InFlightLimiter(per_key=2)
    assert limiter.in_flight("a") == 0
    assert limiter.acquire("a") is True
    assert limiter.acquire("a") is True
    assert limiter.acquire("a") is False
    assert limiter.in_flight("a") == 2
    assert limiter.acquire("b") is True

    limiter.release("a")
    assert limiter.in_flight("a") == 1
    limiter.release("a")
    assert limiter.in_flight("a") == 0
    limiter.release("a")  # extra release never goes negative
    assert limiter.in_flight("a") == 0
    limiter.release("b")
    assert limiter.in_flight("b") == 0


def test_in_flight_limiter_is_thread_safe() -> None:
    limiter = InFlightLimiter(per_key=2)
    peak = 0
    peak_lock = threading.Lock()
    start = threading.Barrier(THREADS)

    def worker() -> None:
        nonlocal peak
        start.wait()
        for _ in range(CALLS):
            if limiter.acquire("k"):
                try:
                    current = limiter.in_flight("k")
                    with peak_lock:
                        peak = max(peak, current)
                finally:
                    limiter.release("k")

    threads = [threading.Thread(target=worker) for _ in range(THREADS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert 1 <= peak <= 2
    assert limiter.in_flight("k") == 0
