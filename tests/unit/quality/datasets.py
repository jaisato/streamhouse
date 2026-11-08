"""Good and bad frames for each suite of ``streamhouse.quality.suites``.

``GOOD`` maps every frame name (a suite and its ``__profile`` sibling) to a small frame that
satisfies every expectation of that suite. ``BAD`` maps ``(frame name, expectation label)`` to a
copy of the good frame that breaks that one expectation and no other, so a suite run on it must fail
exactly the label, under the expectation's own severity. The labels are the runner's:
``<expectation type>[<columns>]``.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence

import pandas as pd

from streamhouse.contracts import (
    TOPICS,
    ContractErrorReason,
    PaymentMethod,
    PaymentStatus,
)
from streamhouse.producer.network import Region

PROFILE = "__profile"
#: The key of the unknown member of a dimension: ``md5('__unknown__')``, as in the dbt project.
UNKNOWN_KEY = hashlib.md5(b"__unknown__", usedforsecurity=False).hexdigest()

NOT_NULL = "expect_column_values_to_not_be_null"
BETWEEN = "expect_column_values_to_be_between"
IN_SET = "expect_column_values_to_be_in_set"
NOT_IN_SET = "expect_column_values_to_not_be_in_set"
REGEX = "expect_column_values_to_match_regex"
UNIQUE = "expect_column_values_to_be_unique"
PAIR = "expect_column_pair_values_a_to_be_greater_than_b"
NON_NULL_SHARE = "expect_column_proportion_of_non_null_values_to_be_between"


def _label(expectation: str, *columns: str) -> str:
    return f"{expectation}[{','.join(columns)}]"


def _minutes(count: int) -> pd.DatetimeIndex:
    return pd.date_range("2026-11-02T10:00:00Z", periods=count, freq="min")


def _day(count: int) -> pd.DatetimeIndex:
    return pd.to_datetime(["2026-11-02"] * count)


def _keys(prefix: str, count: int = 100) -> list[str]:
    digests = (hashlib.md5(f"{prefix}{n}".encode(), usedforsecurity=False) for n in range(count))
    return [digest.hexdigest() for digest in digests]


def _profile(**columns: float) -> pd.DataFrame:
    return pd.DataFrame({name: [value] for name, value in columns.items()})


def _sessions() -> pd.DataFrame:
    """Twenty sessions: one whose start has not arrived (so 95 % have one) and one still open."""
    started = _minutes(20)
    ended = started + pd.Timedelta(minutes=30)
    frame = pd.DataFrame(
        {
            "session_id": [f"s{n}" for n in range(20)],
            "started_at": started,
            "ended_at": ended,
            "energy_kwh": [round(n * 10.5, 1) for n in range(20)],
        }
    )
    frame.loc[0, ["started_at", "ended_at"]] = pd.NaT  # the receipt came first: nothing to compare
    frame.loc[1, "ended_at"] = pd.NaT  # still charging
    frame.loc[19, "energy_kwh"] = 200.0
    return frame


_REGIONS = [region.value for region in Region]
_TOPICS = [topic.name for topic in TOPICS]
_REASONS = [reason.value for reason in ContractErrorReason]


def _one_percent_unknown(keys: list[str]) -> list[str]:
    """One row in a hundred on the unknown member: the most the warning allows."""
    return [UNKNOWN_KEY, *keys[1:]]


GOOD: dict[str, pd.DataFrame] = {
    "bronze_events": pd.DataFrame(
        {
            "topic": _TOPICS[:3],
            "partition": [0, 1, 2],
            "offset": [0, 1, 2],
            "ingest_date": _day(3),
        }
    ),
    "bronze_events" + PROFILE: _profile(rows=75, duplicate_keys=0, quarantine_rows=1),
    "silver_meter_values": pd.DataFrame(
        {
            "event_id": ["e0", "e1", "e2"],
            "charge_point_id": ["CP-ES-MAD-0001", "CP-ES-BCN-0001", "CP-ES-ZAZ-0999"],
            "event_time": _minutes(3),
            "region": _REGIONS[:2] + _REGIONS[-1:],
            "power_w": [0.0, 7400.0, 350_000.0],
            "soc_pct": [0.0, 55.5, 100.0],
            "voltage_v": [0.0, 230.0, 1000.0],
        }
    ),
    "silver_meter_values" + PROFILE: _profile(rows=52, duplicate_keys=0),
    "silver_payment_receipts": pd.DataFrame(
        {
            "receipt_id": ["r0", "r1", "r2"],
            "price_total": [0.0, 12.5, 30.0],
            "status": [status.value for status in PaymentStatus],
            "payment_method": [method.value for method in PaymentMethod],
            "vat_rate": [0.0, 0.21, 0.3],
        }
    ),
    "silver_payment_receipts" + PROFILE: _profile(rows=3, duplicate_keys=0),
    "silver_quarantine": pd.DataFrame({"reason": _REASONS}),
    "silver_quarantine" + PROFILE: _profile(
        rows=1, duplicate_keys=0, quarantine_rows=1, bronze_rows=75, quarantine_rate=1 / 75
    ),
    "aggregates_cp_metrics_1m": pd.DataFrame(
        {
            "charge_point_id": ["CP-ES-MAD-0001"] * 3,
            "connector_id": [1, 1, 1],
            "window_start": _minutes(3),
            "window_end": _minutes(3) + pd.Timedelta(minutes=1),
            "samples": [1, 2, 30],
            "energy_wh": [0, 10, 500],
        }
    ),
    "aggregates_cp_metrics_1m" + PROFILE: _profile(rows=30, duplicate_keys=0),
    "aggregates_charging_sessions": _sessions(),
    "aggregates_charging_sessions" + PROFILE: _profile(rows=20, duplicate_keys=0),
    "gold_fact_charging_session": pd.DataFrame(
        {
            "session_key": _keys("session"),
            "charge_point_key": _keys("charge_point"),
            "site_key": _one_percent_unknown(_keys("site")),
            "driver_key": _keys("driver"),
            "tariff_key": _keys("tariff"),
            "start_date_key": [20261102] * 100,
            "start_time_key": list(range(1000, 1100)),
            "end_date_key": [20261102] * 99 + [-1],  # -1: still charging, not an unknown start
        }
    ),
    "gold_fact_charging_session" + PROFILE: _profile(rows=100, duplicate_keys=0),
    "gold_fact_meter_reading_1min": pd.DataFrame(
        {
            "meter_reading_key": _keys("reading"),
            "charge_point_key": _keys("charge_point"),
            "site_key": _keys("site"),
            "date_key": [20261102] * 100,
            "time_key": list(range(1000, 1100)),
        }
    ),
    "gold_fact_meter_reading_1min" + PROFILE: _profile(rows=100, duplicate_keys=0),
}


def _broken(frame: str, at: Sequence[int] | int = 0, **cells: object) -> pd.DataFrame:
    """The good ``frame`` with ``cells`` (column to value) set on row(s) ``at`` (the first)."""
    broken = GOOD[frame].copy()
    for column, value in cells.items():
        for row in [at] if isinstance(at, int) else at:
            broken.loc[row, column] = value
    return broken


def _unknown_share(frame: str, column: str, unknown: object) -> pd.DataFrame:
    """Two rows of a hundred on the unknown member: just over the 1 % the warning allows."""
    return _broken(frame, [0, 1], **{column: unknown})


def _bad_profile(frame: str, column: str, value: float) -> pd.DataFrame:
    return _broken(frame + PROFILE, **{column: value})


BAD: dict[tuple[str, str], pd.DataFrame] = {
    # bronze_events
    ("bronze_events", _label(IN_SET, "topic")): _broken("bronze_events", topic="ev.unknown"),
    ("bronze_events", _label(BETWEEN, "offset")): _broken("bronze_events", **{"offset": -1}),
    ("bronze_events", _label(NOT_NULL, "ingest_date")): _broken(
        "bronze_events", ingest_date=pd.NaT
    ),
    ("bronze_events" + PROFILE, _label(BETWEEN, "rows")): _bad_profile("bronze_events", "rows", 0),
    ("bronze_events" + PROFILE, _label(BETWEEN, "duplicate_keys")): _bad_profile(
        "bronze_events", "duplicate_keys", 1
    ),
    # silver_meter_values
    ("silver_meter_values", _label(NOT_NULL, "event_id")): _broken(
        "silver_meter_values", event_id=None
    ),
    ("silver_meter_values", _label(NOT_NULL, "charge_point_id")): _broken(
        "silver_meter_values", charge_point_id=None
    ),
    ("silver_meter_values", _label(NOT_NULL, "event_time")): _broken(
        "silver_meter_values", event_time=pd.NaT
    ),
    ("silver_meter_values", _label(REGEX, "charge_point_id")): _broken(
        "silver_meter_values", charge_point_id="CP-ES-MADRID-1"
    ),
    ("silver_meter_values", _label(IN_SET, "region")): _broken("silver_meter_values", region="XXX"),
    ("silver_meter_values", _label(BETWEEN, "power_w")): _broken(
        "silver_meter_values", power_w=350_000.5
    ),
    ("silver_meter_values", _label(BETWEEN, "soc_pct")): _broken(
        "silver_meter_values", soc_pct=100.5
    ),
    ("silver_meter_values", _label(BETWEEN, "voltage_v")): _broken(
        "silver_meter_values", voltage_v=-1.0
    ),
    ("silver_meter_values" + PROFILE, _label(BETWEEN, "duplicate_keys")): _bad_profile(
        "silver_meter_values", "duplicate_keys", 2
    ),
    # silver_payment_receipts
    ("silver_payment_receipts", _label(UNIQUE, "receipt_id")): _broken(
        "silver_payment_receipts", receipt_id="r0", at=1
    ),
    ("silver_payment_receipts", _label(BETWEEN, "price_total")): _broken(
        "silver_payment_receipts", price_total=-0.01
    ),
    ("silver_payment_receipts", _label(IN_SET, "status")): _broken(
        "silver_payment_receipts", status="PENDING"
    ),
    ("silver_payment_receipts", _label(IN_SET, "payment_method")): _broken(
        "silver_payment_receipts", payment_method="CASH"
    ),
    ("silver_payment_receipts", _label(BETWEEN, "vat_rate")): _broken(
        "silver_payment_receipts", vat_rate=21.0
    ),
    ("silver_payment_receipts" + PROFILE, _label(BETWEEN, "duplicate_keys")): _bad_profile(
        "silver_payment_receipts", "duplicate_keys", 1
    ),
    # silver_quarantine
    ("silver_quarantine", _label(IN_SET, "reason")): _broken("silver_quarantine", reason="OTHER"),
    ("silver_quarantine" + PROFILE, _label(BETWEEN, "quarantine_rate")): _bad_profile(
        "silver_quarantine", "quarantine_rate", 0.051
    ),
    # aggregates_cp_metrics_1m
    ("aggregates_cp_metrics_1m", _label(BETWEEN, "samples")): _broken(
        "aggregates_cp_metrics_1m", samples=0
    ),
    ("aggregates_cp_metrics_1m", _label(BETWEEN, "energy_wh")): _broken(
        "aggregates_cp_metrics_1m", energy_wh=-1
    ),
    ("aggregates_cp_metrics_1m", _label(PAIR, "window_end", "window_start")): _broken(
        "aggregates_cp_metrics_1m", window_end=_minutes(1)[0]
    ),
    ("aggregates_cp_metrics_1m" + PROFILE, _label(BETWEEN, "duplicate_keys")): _bad_profile(
        "aggregates_cp_metrics_1m", "duplicate_keys", 1
    ),
    # aggregates_charging_sessions
    ("aggregates_charging_sessions", _label(PAIR, "ended_at", "started_at")): _broken(
        "aggregates_charging_sessions", at=5, ended_at=_minutes(20)[5]
    ),
    ("aggregates_charging_sessions", _label(BETWEEN, "energy_kwh")): _broken(
        "aggregates_charging_sessions", energy_kwh=200.5
    ),
    ("aggregates_charging_sessions", _label(NON_NULL_SHARE, "started_at")): _broken(
        "aggregates_charging_sessions", at=[2, 3], started_at=pd.NaT, ended_at=pd.NaT
    ),
    ("aggregates_charging_sessions" + PROFILE, _label(BETWEEN, "duplicate_keys")): _bad_profile(
        "aggregates_charging_sessions", "duplicate_keys", 1
    ),
}


#: Facts' keys that must never be NULL, and those whose unknown member should be rare.
_SESSION_KEYS = (
    "session_key",
    "charge_point_key",
    "site_key",
    "driver_key",
    "tariff_key",
    "start_date_key",
    "start_time_key",
    "end_date_key",
)
#: ``end_date_key`` is left out: -1 is a session still charging, not a missing fact.
_SESSION_DIMENSIONS = (
    "charge_point_key",
    "site_key",
    "driver_key",
    "tariff_key",
    "start_date_key",
    "start_time_key",
)
_READING_KEYS = ("meter_reading_key", "charge_point_key", "site_key", "date_key", "time_key")
_READING_DIMENSIONS = ("charge_point_key", "site_key")


def _add_gold(frame: str, keys: Sequence[str], dimensions: Sequence[str]) -> None:
    for column in keys:
        BAD[(frame, _label(NOT_NULL, column))] = _broken(frame, **{column: None})
    for column in dimensions:
        unknown = -1 if GOOD[frame][column].dtype.kind == "i" else UNKNOWN_KEY
        BAD[(frame, _label(NOT_IN_SET, column))] = _unknown_share(frame, column, unknown)
    BAD[(frame + PROFILE, _label(BETWEEN, "rows"))] = _bad_profile(frame, "rows", 0)


_add_gold("gold_fact_charging_session", _SESSION_KEYS, _SESSION_DIMENSIONS)
_add_gold("gold_fact_meter_reading_1min", _READING_KEYS, _READING_DIMENSIONS)
