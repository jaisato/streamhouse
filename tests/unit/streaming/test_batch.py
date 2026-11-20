"""Batch composition of the streaming aggregations without Delta or streaming sinks."""

from __future__ import annotations

import importlib
import sys
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any, cast

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from streamhouse.config import StreamingSettings
from streamhouse.lakehouse.specs import (
    CHARGING_SESSIONS,
    CP_METRICS_1M,
    SILVER_METER_VALUES,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_SESSION_ENDED,
    SILVER_SESSION_STARTED,
    SITE_POWER_15M,
    TableSpec,
)
from streamhouse.streaming.batch import (
    AGGREGATION_WATERMARK,
    WINDOW_WATERMARK,
    SilverFrames,
    aggregate_batch,
)

T0 = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
DAY = date(2026, 11, 6)
CP1 = "CP-ES-MAD-0001"
CP2 = "CP-ES-MAD-0002"
CP9 = "CP-ES-MAD-0099"
S1 = "00000000-0000-4000-8000-000000000001"
S2 = "00000000-0000-4000-8000-000000000002"
S3 = "00000000-0000-4000-8000-000000000003"

REFERENCE_DDL = "charge_point_id STRING, site_id STRING, region STRING, vendor STRING"

_offsets = iter(range(100_000))


def _schema(spec: TableSpec) -> StructType:
    return cast(StructType, StructType.fromDDL(spec.schema_ddl))


def _shape(schema: StructType) -> list[tuple[str, str]]:
    return [(f.name, f.dataType.simpleString()) for f in schema.fields]


def _utc(value: Any) -> Any:
    return value.astimezone(UTC) if isinstance(value, datetime) else value


def _silver_row(spec: TableSpec, event_type: str, cp: str, when: datetime, **payload: Any) -> Any:
    offset = next(_offsets)
    envelope = {
        "event_id": f"ev-{offset}",
        "event_type": event_type,
        "schema_version": "1.0",
        "event_time": when,
        "produced_at": when,
        "charge_point_id": cp,
        "region": cp.split("-")[2],
        "connector_id": 1,
        "topic": "ev.telemetry",
        "partition": 0,
        "offset": offset,
        "kafka_timestamp": when,
        "ingested_at": when,
        "processed_at": when,
        "event_date": when.date(),
    }
    values = {**envelope, **payload}
    return tuple(values.get(name) for name in _schema(spec).fieldNames())


def _meter(
    cp: str,
    connector: int,
    when: datetime,
    meter_wh: int,
    power_w: float,
    soc_pct: float | None = 50.0,
) -> Any:
    return _silver_row(
        SILVER_METER_VALUES,
        "MeterValues",
        cp,
        when,
        connector_id=connector,
        session_id=S1,
        driver_pseudo_id="driver-1",
        meter_wh=meter_wh,
        power_w=power_w,
        voltage_v=230.0,
        current_a=power_w / 230.0,
        soc_pct=soc_pct,
        temperature_c=25.0,
    )


def _started(session: str, cp: str, when: datetime) -> Any:
    return _silver_row(
        SILVER_SESSION_STARTED,
        "SessionStarted",
        cp,
        when,
        topic="ev.sessions",
        session_id=session,
        driver_pseudo_id=f"driver-{session[-1]}",
        pepper_version=1,
        id_tag_type="RFID",
        meter_start_wh=1_000,
        tariff_id="TARIFF-AC",
    )


def _ended(session: str, cp: str, when: datetime, started_at: datetime) -> Any:
    return _silver_row(
        SILVER_SESSION_ENDED,
        "SessionEnded",
        cp,
        when,
        topic="ev.sessions",
        session_id=session,
        driver_pseudo_id=f"driver-{session[-1]}",
        meter_stop_wh=13_000,
        stop_reason="EVDisconnected",
        started_at=started_at,
    )


def _receipt(session: str, cp: str, when: datetime) -> Any:
    return _silver_row(
        SILVER_PAYMENT_RECEIPTS,
        "PaymentReceipt",
        cp,
        when,
        topic="ev.sessions",
        receipt_id=f"receipt-{session[-1]}",
        session_id=session,
        driver_pseudo_id=f"driver-{session[-1]}",
        energy_kwh=Decimal("12.000"),
        tariff_id="TARIFF-AC",
        price_energy=Decimal("3.60"),
        price_time=Decimal("0.00"),
        price_total=Decimal("3.60"),
        currency="EUR",
        vat_rate=Decimal("0.2100"),
        payment_method="CARD",
        status="CAPTURED",
    )


def _frames(
    spark: SparkSession,
    *,
    meters: list[Any],
    starts: list[Any] | None = None,
    ends: list[Any] | None = None,
    receipts: list[Any] | None = None,
    reference: list[tuple[str, str, str, str]] | None = None,
) -> SilverFrames:
    ref_rows = (
        reference
        if reference is not None
        else [
            (CP1, "SITE-MAD-01", "MAD", "Vendor"),
            (CP2, "SITE-MAD-01", "MAD", "Vendor"),
        ]
    )
    return SilverFrames(
        meter_values=spark.createDataFrame(meters, _schema(SILVER_METER_VALUES)),
        session_started=spark.createDataFrame(starts or [], _schema(SILVER_SESSION_STARTED)),
        session_ended=spark.createDataFrame(ends or [], _schema(SILVER_SESSION_ENDED)),
        payment_receipts=spark.createDataFrame(receipts or [], _schema(SILVER_PAYMENT_RECEIPTS)),
        charge_points=spark.createDataFrame(
            ref_rows, cast(StructType, StructType.fromDDL(REFERENCE_DDL))
        ),
    )


def test_default_watermarks_come_from_streaming_settings_schema() -> None:
    assert StreamingSettings.model_fields["window_watermark"].default == WINDOW_WATERMARK
    assert StreamingSettings.model_fields["aggregation_watermark"].default == AGGREGATION_WATERMARK


def test_session_rows_and_batch_import_without_delta(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(sys.modules):
        if name == "delta" or name.startswith("delta."):
            monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "delta", None)
    monkeypatch.delitem(
        sys.modules, "streamhouse.streaming.aggregations.session_rows", raising=False
    )
    monkeypatch.delitem(sys.modules, "streamhouse.streaming.batch", raising=False)

    sr = importlib.import_module("streamhouse.streaming.aggregations.session_rows")
    batch = importlib.import_module("streamhouse.streaming.batch")

    assert callable(sr.session_rows)
    assert callable(batch.aggregate_batch)


def test_five_minute_meter_series_reset_and_idle_minute(spark: SparkSession) -> None:
    # 5 minutes of readings every 10 s (30 readings: 10:00:00..10:04:50), +50 Wh per step.
    # Minute 10:05 has only the `prev` copy from 10:04:50 and must not appear.
    # On CP2 connector 1, meter resets inside minute 10:00 (500 -> 100 -> 160): non-negative energy.
    series = [
        _meter(CP1, 1, T0 + timedelta(seconds=10 * i), 10_000 + 50 * i, 18_000.0) for i in range(30)
    ]
    reset = [
        _meter(CP2, 1, T0 + timedelta(seconds=10), 500, 7_200.0),
        _meter(CP2, 1, T0 + timedelta(seconds=30), 100, 7_200.0),
        _meter(CP2, 1, T0 + timedelta(seconds=50), 160, 7_200.0),
    ]
    agg = aggregate_batch(_frames(spark, meters=series + reset))

    cp1_rows = sorted(
        (r.window_start.astimezone(UTC), r.energy_wh, r.samples)
        for r in agg.cp_metrics_1m.where(f"charge_point_id = '{CP1}'").collect()
    )
    assert len(cp1_rows) == 5
    assert [ws for ws, _, _ in cp1_rows] == [T0 + timedelta(minutes=m) for m in range(5)]
    assert sum(energy for _, energy, _ in cp1_rows) == (10_000 + 50 * 29) - 10_000

    (cp2_row,) = agg.cp_metrics_1m.where(f"charge_point_id = '{CP2}'").collect()
    assert cp2_row.energy_wh == 60
    assert cp2_row.energy_wh >= 0


def test_site_power_weighted_average_and_unknown_charge_point_excluded(
    spark: SparkSession,
) -> None:
    # Two connectors at SITE-MAD-01:
    # - CP1 conn 1: 3 readings at 10_000 W in minute 10:00 (energy 100)
    # - CP2 conn 2: 1 reading at 2_000 W in minute 10:00 (energy 0)
    # Weighted avg power = (3 * 10_000 + 1 * 2_000) / 4 = 8_000 W.
    # CP9 is absent from reference and must not count toward any site.
    meters = [
        _meter(CP1, 1, T0 + timedelta(seconds=0), 1_000, 10_000.0),
        _meter(CP1, 1, T0 + timedelta(seconds=20), 1_050, 10_000.0),
        _meter(CP1, 1, T0 + timedelta(seconds=40), 1_100, 10_000.0),
        _meter(CP2, 2, T0 + timedelta(seconds=10), 2_000, 2_000.0),
        _meter(CP9, 1, T0 + timedelta(seconds=10), 5_000, 50_000.0),
    ]
    agg = aggregate_batch(_frames(spark, meters=meters))
    site_rows_collected = agg.site_power_15m.collect()

    assert site_rows_collected
    assert {r.site_id for r in site_rows_collected} == {"SITE-MAD-01"}
    for row in site_rows_collected:
        assert row.active_connectors == 2
        assert row.avg_power_w == pytest.approx(8_000.0)
        assert row.energy_wh == 100


def test_sessions_complete_receipt_only_orphan_end_and_schemas(spark: SparkSession) -> None:
    # S1: complete (start + end + receipt)
    # S2: receipt only -> start_date NULL
    # S3: end only (orphan end arriving without start) -> started_at from the end event
    end_started_at = T0 - timedelta(minutes=15)
    frames = _frames(
        spark,
        meters=[_meter(CP1, 1, T0, 1_000, 7_200.0)],
        starts=[_started(S1, CP1, T0)],
        ends=[
            _ended(S1, CP1, T0 + timedelta(minutes=30), T0),
            _ended(S3, CP2, T0 + timedelta(minutes=10), end_started_at),
        ],
        receipts=[
            _receipt(S1, CP1, T0 + timedelta(minutes=31)),
            _receipt(S2, CP1, T0 + timedelta(minutes=5)),
        ],
    )
    agg = aggregate_batch(frames)

    assert _shape(agg.cp_metrics_1m.schema) == _shape(_schema(CP_METRICS_1M))
    assert _shape(agg.site_power_15m.schema) == _shape(_schema(SITE_POWER_15M))
    assert _shape(agg.charging_sessions.schema) == _shape(_schema(CHARGING_SESSIONS))

    by_id = {
        r.session_id: {k: _utc(v) for k, v in r.asDict().items()}
        for r in agg.charging_sessions.collect()
    }
    assert set(by_id) == {S1, S2, S3}
    assert (by_id[S1]["site_id"], by_id[S1]["started_at"], by_id[S1]["receipt_id"]) == (
        "SITE-MAD-01",
        T0,
        "receipt-1",
    )
    assert (by_id[S2]["started_at"], by_id[S2]["start_date"], by_id[S2]["receipt_id"]) == (
        None,
        None,
        "receipt-2",
    )
    assert (by_id[S3]["started_at"], by_id[S3]["start_date"], by_id[S3]["meter_start_wh"]) == (
        end_started_at,
        DAY,
        None,
    )
