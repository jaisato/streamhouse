"""Pure session-row collapse for ``charging_sessions``, without Delta imports.

Both the streaming query (:mod:`streamhouse.streaming.aggregations.sessions`) and the batch
composition (:mod:`streamhouse.streaming.batch`, also run on Databricks serverless where
``delta-spark`` is not installed as a wheel dependency) call these functions.
"""

from __future__ import annotations

from typing import cast

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from streamhouse.lakehouse.specs import CHARGING_SESSIONS

STARTED, ENDED, RECEIPT = "started", "ended", "receipt"


def charging_sessions_schema() -> StructType:
    """The ``charging_sessions`` schema parsed from its DDL (requires an active Spark session)."""
    return cast(StructType, StructType.fromDDL(CHARGING_SESSIONS.schema_ddl))


def union_kinds(started: DataFrame, ended: DataFrame, receipts: DataFrame) -> DataFrame:
    """The rows of the three Silver session tables in one frame, tagged with their ``kind``."""
    return (
        started.withColumn("kind", F.lit(STARTED))
        .unionByName(ended.withColumn("kind", F.lit(ENDED)), allowMissingColumns=True)
        .unionByName(receipts.withColumn("kind", F.lit(RECEIPT)), allowMissingColumns=True)
    )


def _of(column: str, *kinds: str) -> Column:
    """The first non-null ``column`` of the session's events of ``kinds``."""
    return F.first(F.when(F.col("kind").isin(*kinds), F.col(column)), ignorenulls=True)


def session_rows(batch: DataFrame, charge_points: DataFrame) -> DataFrame:
    """One row per ``session_id`` of ``batch``, with the columns of ``charging_sessions``.

    ``batch`` has the columns of :func:`union_kinds`; ``charge_points`` those of
    :func:`~streamhouse.streaming.aggregations.site_power_15m.charge_points_reference`. The
    events of a session agree on what they share, so any non-null value is the value; the
    envelope (charge point, connector, region) comes from any of them, a receipt included.
    ``started_at`` prefers the start's ``event_time`` to the end's copy of it, and
    ``driver_pseudo_id`` the start's pseudonym, then the end's, then the receipt's (after a pepper
    rotation it stays the one ``pepper_version`` describes). That preference holds within a
    batch: across batches the first value merged stays (fill-only), so a receipt merged before
    its start keeps its pseudonym while ``pepper_version`` comes from the start. MERGE rejects two
    source rows for one target row, hence the collapse and a reference with each charge point once.
    """
    collapsed = batch.groupBy("session_id").agg(
        _of("charge_point_id", STARTED, ENDED, RECEIPT).alias("charge_point_id"),
        _of("connector_id", STARTED, ENDED, RECEIPT).alias("connector_id"),
        _of("region", STARTED, ENDED, RECEIPT).alias("region"),
        F.coalesce(
            _of("driver_pseudo_id", STARTED),
            _of("driver_pseudo_id", ENDED),
            _of("driver_pseudo_id", RECEIPT),
        ).alias("driver_pseudo_id"),
        _of("pepper_version", STARTED).alias("pepper_version"),
        _of("id_tag_type", STARTED).alias("id_tag_type"),
        _of("tariff_id", STARTED, RECEIPT).alias("tariff_id"),
        F.coalesce(_of("event_time", STARTED), _of("started_at", ENDED)).alias("started_at"),
        _of("event_time", ENDED).alias("ended_at"),
        _of("stop_reason", ENDED).alias("stop_reason"),
        _of("meter_start_wh", STARTED).alias("meter_start_wh"),
        _of("meter_stop_wh", ENDED).alias("meter_stop_wh"),
        *(
            _of(name, RECEIPT).alias(name)
            for name in (
                "energy_kwh",
                "price_energy",
                "price_time",
                "price_total",
                "vat_rate",
                "payment_method",
            )
        ),
        _of("status", RECEIPT).alias("payment_status"),
        _of("receipt_id", RECEIPT).alias("receipt_id"),
    )
    sites = charge_points.select("charge_point_id", "site_id").dropDuplicates(["charge_point_id"])
    rows = (
        collapsed.join(F.broadcast(sites), "charge_point_id", "left")
        .withColumn("updated_at", F.current_timestamp())
        .withColumn("start_date", F.to_date("started_at"))
    )
    return rows.select(
        *(F.col(f.name).cast(f.dataType).alias(f.name) for f in charging_sessions_schema().fields)
    )
