"""The suites of Great Expectations, as code: what each layer of the lakehouse must satisfy.

``SUITES`` holds, for each of the eight validated tables, two :class:`SuiteSpec` objects, because a
suite validates one frame (:mod:`streamhouse.quality.frames`):

- ``<suite>`` checks the rows of the day's (sampled) partition, one by one: types of data, domains,
  ranges, nulls;
- ``<suite>__profile`` checks the one-row profile of the whole partition: ``rows``,
  ``duplicate_keys`` and, for the quarantine, ``quarantine_rate``.

An expectation of severity ``critical`` stops the pipeline (a broken key, an impossible value, an
unknown topic); one of severity ``warning`` is reported in the run and in the Data Docs but lets the
day go on (an implausible reading, a share of unknown keys). Every expectation states its severity:
GX's default would be ``critical``. The domains come from the contracts (topics, enums, the
charge point id pattern) and from the simulated network (regions), never written here a second time.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from typing import Any, get_args

from great_expectations.expectations.core.expect_column_pair_values_a_to_be_greater_than_b import (
    ExpectColumnPairValuesAToBeGreaterThanB,
)
from great_expectations.expectations.core.expect_column_proportion_of_non_null_values_to_be_between import (  # noqa: E501
    ExpectColumnProportionOfNonNullValuesToBeBetween,
)
from great_expectations.expectations.core.expect_column_values_to_be_between import (
    ExpectColumnValuesToBeBetween,
)
from great_expectations.expectations.core.expect_column_values_to_be_in_set import (
    ExpectColumnValuesToBeInSet,
)
from great_expectations.expectations.core.expect_column_values_to_be_unique import (
    ExpectColumnValuesToBeUnique,
)
from great_expectations.expectations.core.expect_column_values_to_match_regex import (
    ExpectColumnValuesToMatchRegex,
)
from great_expectations.expectations.core.expect_column_values_to_not_be_in_set import (
    ExpectColumnValuesToNotBeInSet,
)
from great_expectations.expectations.core.expect_column_values_to_not_be_null import (
    ExpectColumnValuesToNotBeNull,
)
from great_expectations.expectations.expectation import Expectation
from great_expectations.expectations.metadata_types import FailureSeverity

from streamhouse.contracts import TOPICS, ContractErrorReason, PaymentMethod, PaymentStatus
from streamhouse.contracts.events import ChargePointId
from streamhouse.producer.network import Region
from streamhouse.quality.frames import Layer
from streamhouse.quality.runner import SuiteSpec

CRITICAL = FailureSeverity.CRITICAL
WARNING = FailureSeverity.WARNING

PROFILE = "__profile"

#: Largest power a charge point can deliver (350 kW DC), in W; and the physical bounds of the rest.
MAX_POWER_W = 350_000
MAX_VOLTAGE_V = 1_000
MAX_SESSION_ENERGY_KWH = 200
MAX_VAT_RATE = 0.3
#: Share of the quarantine over the Bronze records of the day above which the day is suspicious.
MAX_QUARANTINE_RATE = 0.05
#: Least share of sessions with a known start, and most share of unknown keys, that are normal.
MIN_STARTED_SHARE = 0.95
MAX_UNKNOWN_KEY_SHARE = 0.01
#: The unknown member of a dimension has the key ``md5('__unknown__')`` (``streamhouse.unknown_key``
#: in the dbt project); the date and time dimensions use -1.
UNKNOWN_KEY = hashlib.md5(b"__unknown__", usedforsecurity=False).hexdigest()
UNKNOWN_NUMERIC_KEY = -1


def _charge_point_pattern() -> str:
    """The regular expression of ``charge_point_id`` in the event contract.

    ``StopIteration`` at import time if the contract ever stops constraining it with a pattern.
    """
    constraints = get_args(ChargePointId)[1].metadata
    return str(next(c.pattern for c in constraints if hasattr(c, "pattern")))


CHARGE_POINT_PATTERN = _charge_point_pattern()


def _not_null(*columns: str, severity: FailureSeverity = CRITICAL) -> list[Expectation]:
    return [ExpectColumnValuesToNotBeNull(column=c, severity=severity) for c in columns]


def _between(
    column: str,
    low: float | None,
    high: float | None,
    severity: FailureSeverity,
) -> Expectation:
    return ExpectColumnValuesToBeBetween(
        column=column, min_value=low, max_value=high, severity=severity
    )


def _in_set(column: str, values: Sequence[str]) -> Expectation:
    return ExpectColumnValuesToBeInSet(column=column, value_set=list(values), severity=CRITICAL)


def _no_duplicates() -> Expectation:
    """On a profile: the table has no key seen more than once."""
    return _between("duplicate_keys", 0, 0, CRITICAL)


def _known_keys(*columns: str, unknown: Any) -> list[Expectation]:
    """At most 1 % of the rows on the unknown member of each dimension."""
    return [
        ExpectColumnValuesToNotBeInSet(
            column=c,
            value_set=[unknown],
            mostly=1 - MAX_UNKNOWN_KEY_SHARE,
            severity=WARNING,
        )
        for c in columns
    ]


def _pair(
    layer: Layer, name: str, rows: Sequence[Expectation], profile: Sequence[Expectation]
) -> list[SuiteSpec]:
    """The suite of a table's rows and the sibling suite of its profile."""
    return [
        SuiteSpec(name, layer, tuple(rows)),
        SuiteSpec(f"{name}{PROFILE}", layer, tuple(profile)),
    ]


_REGIONS = [region.value for region in Region]
_TOPICS = [topic.name for topic in TOPICS]

SUITES: tuple[SuiteSpec, ...] = (
    *_pair(
        "bronze",
        "bronze_events",
        [
            _in_set("topic", _TOPICS),
            _between("offset", 0, None, CRITICAL),
            *_not_null("ingest_date"),
        ],
        [_between("rows", 1, None, CRITICAL), _no_duplicates()],
    ),
    *_pair(
        "silver",
        "silver_meter_values",
        [
            *_not_null("event_id", "charge_point_id", "event_time"),
            ExpectColumnValuesToMatchRegex(
                column="charge_point_id", regex=CHARGE_POINT_PATTERN, severity=CRITICAL
            ),
            _in_set("region", _REGIONS),
            _between("power_w", 0, MAX_POWER_W, WARNING),
            _between("soc_pct", 0, 100, WARNING),
            _between("voltage_v", 0, MAX_VOLTAGE_V, WARNING),
        ],
        [_no_duplicates()],
    ),
    *_pair(
        "silver",
        "silver_payment_receipts",
        [
            ExpectColumnValuesToBeUnique(column="receipt_id", severity=CRITICAL),
            _between("price_total", 0, None, CRITICAL),
            _in_set("status", [status.value for status in PaymentStatus]),
            _in_set("payment_method", [method.value for method in PaymentMethod]),
            _between("vat_rate", 0, MAX_VAT_RATE, WARNING),
        ],
        [_no_duplicates()],
    ),
    *_pair(
        "silver",
        "silver_quarantine",
        [_in_set("reason", [reason.value for reason in ContractErrorReason])],
        [_between("quarantine_rate", 0, MAX_QUARANTINE_RATE, WARNING)],
    ),
    *_pair(
        "aggregates",
        "aggregates_cp_metrics_1m",
        [
            _between("samples", 1, None, CRITICAL),
            _between("energy_wh", 0, None, WARNING),
            ExpectColumnPairValuesAToBeGreaterThanB(
                column_A="window_end",
                column_B="window_start",
                ignore_row_if="either_value_is_missing",
                severity=CRITICAL,
            ),
        ],
        [_no_duplicates()],
    ),
    *_pair(
        "aggregates",
        "aggregates_charging_sessions",
        [
            # A session still charging, or whose start has not arrived, has nothing to compare.
            ExpectColumnPairValuesAToBeGreaterThanB(
                column_A="ended_at",
                column_B="started_at",
                ignore_row_if="either_value_is_missing",
                severity=CRITICAL,
            ),
            _between("energy_kwh", 0, MAX_SESSION_ENERGY_KWH, WARNING),
            ExpectColumnProportionOfNonNullValuesToBeBetween(
                column="started_at", min_value=MIN_STARTED_SHARE, max_value=1, severity=WARNING
            ),
        ],
        [_no_duplicates()],
    ),
    *_pair(
        "gold",
        "gold_fact_charging_session",
        [
            *_not_null(
                "session_key",
                "charge_point_key",
                "site_key",
                "driver_key",
                "tariff_key",
                "start_date_key",
                "start_time_key",
                "end_date_key",
            ),
            *_known_keys(
                "charge_point_key", "site_key", "driver_key", "tariff_key", unknown=UNKNOWN_KEY
            ),
            # Not end_date_key: a session still charging has no end, by design.
            *_known_keys("start_date_key", "start_time_key", unknown=UNKNOWN_NUMERIC_KEY),
        ],
        [_between("rows", 1, None, CRITICAL)],
    ),
    *_pair(
        "gold",
        "gold_fact_meter_reading_1min",
        [
            *_not_null("meter_reading_key", "charge_point_key", "site_key", "date_key", "time_key"),
            *_known_keys("charge_point_key", "site_key", unknown=UNKNOWN_KEY),
        ],
        [_between("rows", 1, None, CRITICAL)],
    ),
)
