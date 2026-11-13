"""How far the few tests that compare a time with the host's wall clock let it stray.

The host's wall clock can step a few seconds, back or forth, while a test runs: a virtual
machine's clock is stepped to its host's every so often. Most tests inject a clock, but these
cannot: ``uuid7()`` reads the time inside ``uuid_utils``, and Spark's ``current_timestamp()`` is
the JVM's, which reads the same wall clock as Python. So they read the wall clock before and after
and widen that span by :data:`WALL_CLOCK_SLACK` on each side: far wider than any step seen, still
far narrower than a time taken from the wrong place (a fixed date, the epoch, another day).
"""

from __future__ import annotations

from datetime import timedelta

#: How far the wall clock may step, either way, while one of those tests runs.
WALL_CLOCK_SLACK = timedelta(seconds=30)
