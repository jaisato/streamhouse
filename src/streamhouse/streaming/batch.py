"""Composable batch execution of the three streaming aggregations, without Delta or streams.

Both the local parity oracle (:mod:`streamhouse.parity.expected`) and the Databricks serverless job
(:mod:`streamhouse.parity.jobs`) call :func:`aggregate_batch`, reusing the exact pure
transformations of :mod:`streamhouse.streaming.aggregations` on static DataFrames. On static
frames ``withWatermark`` is a no-op and every window is emitted, so both engines compute identical
aggregates from the same Silver sample.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import cast

from pyspark.sql import DataFrame

from streamhouse.config import StreamingSettings
from streamhouse.streaming.aggregations.cp_metrics_1m import cp_metrics
from streamhouse.streaming.aggregations.session_rows import session_rows, union_kinds
from streamhouse.streaming.aggregations.site_power_15m import site_power, site_rows

#: Default watermarks taken from the settings schema without instantiating ``StreamingSettings``
#: (Databricks jobs have no S3 or control-plane environment variables).
WINDOW_WATERMARK: str = cast(str, StreamingSettings.model_fields["window_watermark"].default)
AGGREGATION_WATERMARK: str = cast(
    str, StreamingSettings.model_fields["aggregation_watermark"].default
)


@dataclass(frozen=True)
class SilverFrames:
    """The four Silver tables and the charge-point reference read as static DataFrames."""

    meter_values: DataFrame
    session_started: DataFrame
    session_ended: DataFrame
    payment_receipts: DataFrame
    charge_points: DataFrame


@dataclass(frozen=True)
class AggregateFrames:
    """The three aggregate DataFrames produced by :func:`aggregate_batch`."""

    cp_metrics_1m: DataFrame
    site_power_15m: DataFrame
    charging_sessions: DataFrame


def aggregate_batch(
    silver: SilverFrames,
    *,
    window_watermark: str = WINDOW_WATERMARK,
    aggregation_watermark: str = AGGREGATION_WATERMARK,
) -> AggregateFrames:
    """Compose ``cp_metrics_1m``, ``site_power_15m`` and ``charging_sessions`` in batch."""
    cp = cp_metrics(silver.meter_values, window_watermark)
    reference = silver.charge_points.select("charge_point_id", "site_id", "region")
    site = site_rows(site_power(cp, aggregation_watermark), reference)
    sessions = session_rows(
        union_kinds(silver.session_started, silver.session_ended, silver.payment_receipts),
        reference,
    )
    return AggregateFrames(cp_metrics_1m=cp, site_power_15m=site, charging_sessions=sessions)
