"""Seed deterministic historical partitions into ``cp_metrics_1m`` and ``charging_sessions``.

Used in isolated verification (with the streaming driver stopped so the single-writer invariant on
Delta tables holds) to measure ``gold build``, dashboard pages and ``/me/sessions`` at 30 and 90
days of production density:

    uv run python scripts/history_seed.py --days 30 --until 2026-11-15 --seed 42

Refuses to run (exit code 1) if the streaming driver's control plane answers on ``--control-url``
(or ``STREAMHOUSE_ORCHESTRATION_CONTROL_URL``, default ``http://streaming:8090``).
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import shutil
import sys
import tempfile
import time
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

from pydantic import SecretStr
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from streamhouse.config import S3Settings, StreamingSettings, load_settings
from streamhouse.lakehouse.specs import CHARGING_SESSIONS, CP_METRICS_1M
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.orchestration.control_client import CONTROL_URL_ENV, DEFAULT_CONTROL_URL
from streamhouse.producer.network import build_network
from streamhouse.producer.pseudonym import PEPPER_VERSION, pseudonymize
from streamhouse.streaming.session import build_spark_session
from streamhouse.streaming.versions import SPARK_PACKAGES

DEFAULT_SESSIONS_PER_DAY = 21_024
EPOCH_DATE = date(1970, 1, 1)


def control_plane_alive(url: str, *, timeout_s: float = 2.0) -> bool:
    """Return True if any HTTP server answers at ``url`` (even 401/403/503)."""
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        return False
    conn_cls = (
        http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    )
    port = parts.port or (443 if parts.scheme == "https" else 80)
    conn = conn_cls(parts.hostname, port, timeout=timeout_s)
    try:
        conn.request("GET", "/health")
        resp = conn.getresponse()
        resp.read()
        return True
    except (OSError, http.client.HTTPException):
        return False
    finally:
        conn.close()


def _uuid_expr(*cols: Column | str) -> Column:
    """Build a deterministic 36-char lowercase UUID string from two 64-bit hashes."""
    h_hi = F.lpad(F.lower(F.hex(F.xxhash64(F.lit("hi"), *cols))), 16, "0")
    h_lo = F.lpad(F.lower(F.hex(F.xxhash64(F.lit("lo"), *cols))), 16, "0")
    raw = F.concat(h_hi, h_lo)
    return F.concat(
        F.substring(raw, 1, 8),
        F.lit("-"),
        F.substring(raw, 9, 4),
        F.lit("-4"),
        F.substring(raw, 14, 3),
        F.lit("-a"),
        F.substring(raw, 18, 3),
        F.lit("-"),
        F.substring(raw, 21, 12),
    )


def _metrics_frame(
    spark: SparkSession,
    cps_df: DataFrame,
    *,
    start_date: date,
    days: int,
    seed: int,
) -> DataFrame:
    start_epoch_s = int(
        datetime(start_date.year, start_date.month, start_date.day, tzinfo=UTC).timestamp()
    )
    base_epoch_min = start_epoch_s // 60
    num_parts = max(2, min(16, days))
    minutes = spark.range(0, days * 1_440, 1, numPartitions=num_parts).select(
        (F.lit(base_epoch_min) + F.col("id")).alias("epoch_min")
    )
    joined = minutes.crossJoin(F.broadcast(cps_df.select("charge_point_id", "max_power_kw")))
    h = F.pmod(
        F.xxhash64(F.lit(seed), F.col("charge_point_id"), F.col("epoch_min")),
        F.lit(1_000_000),
    )
    active = (h % F.lit(2)) == F.lit(1)
    energy_wh = F.when(active, (F.lit(60) + (h % F.lit(340))).cast("bigint")).otherwise(
        F.lit(0).cast("bigint")
    )
    meter_start_wh = (
        (F.col("epoch_min") - F.lit(base_epoch_min)) * F.lit(200) + (h % F.lit(50))
    ).cast("bigint")
    meter_end_wh = (meter_start_wh + energy_wh).cast("bigint")
    avg_power_w = (energy_wh * F.lit(60.0)).cast("double")
    max_power_w = F.least(
        (F.col("max_power_kw") * F.lit(1000.0)).cast("double"),
        (avg_power_w * F.lit(1.05)).cast("double"),
    )
    last_soc_pct = F.when(
        active, (F.lit(20.0) + (h % F.lit(700)) / F.lit(10.0)).cast("double")
    ).otherwise(F.lit(None).cast("double"))
    window_start = F.timestamp_seconds(F.col("epoch_min") * F.lit(60))
    window_end = F.timestamp_seconds((F.col("epoch_min") + F.lit(1)) * F.lit(60))

    return joined.select(
        F.col("charge_point_id").cast("string").alias("charge_point_id"),
        F.lit(1).cast("int").alias("connector_id"),
        window_start.cast("timestamp").alias("window_start"),
        window_end.cast("timestamp").alias("window_end"),
        F.lit(6).cast("int").alias("samples"),
        meter_start_wh.alias("meter_start_wh"),
        meter_end_wh.alias("meter_end_wh"),
        energy_wh.alias("energy_wh"),
        avg_power_w.alias("avg_power_w"),
        max_power_w.alias("max_power_w"),
        last_soc_pct.alias("last_soc_pct"),
        F.to_date(window_start).alias("event_date"),
    )


def _sessions_frame(
    spark: SparkSession,
    cps_rows: Sequence[tuple[str, str, str, int]],
    drivers_rows: Sequence[tuple[str, str, str]],
    *,
    start_date: date,
    days: int,
    sessions_per_day: int,
    seed: int,
) -> DataFrame:
    cp_count = len(cps_rows)
    drv_count = len(drivers_rows)
    cps_indexed = spark.createDataFrame(
        [
            (idx, cp_id, site_id, region, connectors)
            for idx, (cp_id, site_id, region, connectors) in enumerate(cps_rows)
        ],
        schema=(
            "cp_idx BIGINT, charge_point_id STRING, site_id STRING, region STRING, connectors INT"
        ),
    )
    drivers_indexed = spark.createDataFrame(
        [
            (idx, pseudo_id, tag_type, tariff_id)
            for idx, (pseudo_id, tag_type, tariff_id) in enumerate(drivers_rows)
        ],
        schema="drv_idx BIGINT, driver_pseudo_id STRING, id_tag_type STRING, tariff_id STRING",
    )

    base_epoch_day = (start_date - EPOCH_DATE).days
    num_parts = max(2, min(16, days))
    slots = spark.range(0, days * sessions_per_day, 1, numPartitions=num_parts).select(
        (F.lit(base_epoch_day) + (F.col("id") / F.lit(sessions_per_day)).cast("bigint")).alias(
            "epoch_day"
        ),
        (F.col("id") % F.lit(sessions_per_day)).cast("bigint").alias("slot_idx"),
    )
    h1 = F.pmod(
        F.xxhash64(F.lit(seed), F.col("epoch_day"), F.col("slot_idx")),
        F.lit(1_000_000_000),
    )
    h2 = F.pmod(
        F.xxhash64(F.lit(seed + 17), F.col("epoch_day"), F.col("slot_idx")),
        F.lit(1_000_000_000),
    )
    with_keys = slots.withColumn("cp_idx", F.pmod(h1, F.lit(cp_count))).withColumn(
        "drv_idx", F.pmod(h2, F.lit(drv_count))
    )
    joined = with_keys.join(F.broadcast(cps_indexed), on="cp_idx").join(
        F.broadcast(drivers_indexed), on="drv_idx"
    )

    day_start_s = F.col("epoch_day") * F.lit(86_400)
    # Start between 00:00 and 22:30 UTC so a 10..60 min session stays inside the calendar day.
    sec_in_day = F.pmod(h1, F.lit(81_000))
    duration_min = F.lit(10) + F.pmod(h2, F.lit(51))
    ended_s = day_start_s + sec_in_day + duration_min * F.lit(60)
    started_at = F.timestamp_seconds(day_start_s + sec_in_day)
    ended_at = F.timestamp_seconds(ended_s)
    updated_at = F.timestamp_seconds(ended_s + F.lit(15))

    connector_id = (F.lit(1) + F.pmod(h1, F.col("connectors").cast("bigint"))).cast("int")
    meter_start_wh = (F.lit(10_000) + F.pmod(h1, F.lit(500_000))).cast("bigint")
    energy_wh = (F.lit(5_000) + F.pmod(h2, F.lit(45_000))).cast("bigint")
    meter_stop_wh = (meter_start_wh + energy_wh).cast("bigint")
    energy_kwh = (energy_wh.cast("decimal(12,3)") / F.lit(Decimal("1000"))).cast("decimal(12,3)")

    rate_kwh = (
        F.when(F.col("tariff_id") == F.lit("DC_FAST"), F.lit(Decimal("0.59")))
        .when(F.col("tariff_id") == F.lit("SUBSCRIPTION"), F.lit(Decimal("0.29")))
        .otherwise(F.lit(Decimal("0.39")))
    )
    price_energy = F.round(energy_kwh * rate_kwh, 2).cast("decimal(12,2)")
    price_time = (
        F.when(
            (F.col("tariff_id") == F.lit("DC_FAST")) & (duration_min > F.lit(45)),
            F.round((duration_min - F.lit(45)).cast("decimal(12,2)") * F.lit(Decimal("0.10")), 2),
        )
        .otherwise(F.lit(Decimal("0.00")))
        .cast("decimal(12,2)")
    )
    price_total = (price_energy + price_time).cast("decimal(12,2)")

    stop_reason = F.when(F.pmod(h1, F.lit(10)) < F.lit(8), F.lit("EVDisconnected")).otherwise(
        F.lit("Local")
    )
    payment_method = (
        F.when(F.pmod(h2, F.lit(10)) < F.lit(4), F.lit("CARD"))
        .when(F.pmod(h2, F.lit(10)) < F.lit(8), F.lit("APP_WALLET"))
        .otherwise(F.lit("RFID_CONTRACT"))
    )

    session_id = _uuid_expr(F.lit("sess"), F.lit(seed), F.col("epoch_day"), F.col("slot_idx"))
    receipt_id = _uuid_expr(F.lit("rcpt"), F.lit(seed), F.col("epoch_day"), F.col("slot_idx"))

    return joined.select(
        session_id.cast("string").alias("session_id"),
        F.col("charge_point_id").cast("string").alias("charge_point_id"),
        connector_id.alias("connector_id"),
        F.col("region").cast("string").alias("region"),
        F.col("site_id").cast("string").alias("site_id"),
        F.col("driver_pseudo_id").cast("string").alias("driver_pseudo_id"),
        F.lit(PEPPER_VERSION).cast("bigint").alias("pepper_version"),
        F.col("id_tag_type").cast("string").alias("id_tag_type"),
        F.col("tariff_id").cast("string").alias("tariff_id"),
        started_at.cast("timestamp").alias("started_at"),
        ended_at.cast("timestamp").alias("ended_at"),
        stop_reason.cast("string").alias("stop_reason"),
        meter_start_wh.alias("meter_start_wh"),
        meter_stop_wh.alias("meter_stop_wh"),
        energy_kwh.alias("energy_kwh"),
        price_energy.alias("price_energy"),
        price_time.alias("price_time"),
        price_total.alias("price_total"),
        F.lit(Decimal("0.2100")).cast("decimal(5,4)").alias("vat_rate"),
        payment_method.cast("string").alias("payment_method"),
        F.lit("CAPTURED").cast("string").alias("payment_status"),
        receipt_id.cast("string").alias("receipt_id"),
        updated_at.cast("timestamp").alias("updated_at"),
        F.to_date(started_at).alias("start_date"),
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Seed historical cp_metrics_1m and charging_sessions partitions."
    )
    parser.add_argument("--days", type=int, required=True, help="Days before --until to seed.")
    parser.add_argument(
        "--until",
        type=date.fromisoformat,
        required=True,
        help="Exclusive end UTC date (YYYY-MM-DD).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument(
        "--sessions-per-day",
        type=int,
        default=DEFAULT_SESSIONS_PER_DAY,
        help="Sessions per UTC day.",
    )
    parser.add_argument(
        "--lakehouse-uri",
        default=None,
        help="Base URI or path (default: s3a://<STREAMHOUSE_STREAMING_BUCKET>).",
    )
    parser.add_argument(
        "--reference-prefix",
        default=None,
        help="Reference directory under the lakehouse root (default: reference).",
    )
    parser.add_argument(
        "--control-url",
        default=None,
        help="Streaming control-plane URL checked for single-writer safety.",
    )
    parser.add_argument(
        "--max-points",
        type=int,
        default=0,
        help="Optional cap on reference charge points (0 = use every point in reference).",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.days < 1 or args.sessions_per_day < 1 or args.max_points < 0:
        parser.error("--days and --sessions-per-day must be >= 1, --max-points >= 0")
    return args


def _own_spark_session(
    *, scratch_root: Path | None = None
) -> tuple[SparkSession, StreamingSettings]:
    errors: list[str] = []
    s3 = load_settings(S3Settings, errors)
    if s3 is None:
        s3 = S3Settings(
            endpoint="http://127.0.0.1:1",
            access_key=SecretStr("unused"),
            secret_key=SecretStr("unused"),
        )
    raw_streaming = load_settings(StreamingSettings, [])
    if raw_streaming is None:
        raw_streaming = StreamingSettings(control_token=SecretStr("unused-history-seed-token"))
    local_settings = raw_streaming.model_copy(update={"master": "local[2]", "driver_host": None})
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    packages = () if local_settings.jars_baked else SPARK_PACKAGES
    base_dir = scratch_root or Path(tempfile.mkdtemp(prefix="streamhouse-history-seed-"))
    warehouse = base_dir / "warehouse"
    session = build_spark_session(
        local_settings,
        s3,
        "streamhouse-history-seed",
        packages=packages,
        warehouse=warehouse,
    )
    return session, local_settings


def main(
    argv: Sequence[str] | None = None,
    *,
    spark: SparkSession | None = None,
) -> int:
    args = parse_args(argv)
    control_url = args.control_url or os.environ.get(CONTROL_URL_ENV) or DEFAULT_CONTROL_URL
    if control_plane_alive(control_url):
        print(
            f"el plano de control de streaming responde en {control_url}; "
            "para el driver antes de sembrar historia (un solo escritor Delta)",
            file=sys.stderr,
        )
        return 1

    owns_spark = spark is None
    scratch_root: Path | None = None
    t0 = time.monotonic()
    if spark is None:
        scratch_root = Path(tempfile.mkdtemp(prefix="streamhouse-history-seed-"))
        session, streaming_cfg = _own_spark_session(scratch_root=scratch_root)
        default_base = f"s3a://{streaming_cfg.bucket}"
        default_ref = streaming_cfg.reference_prefix
    else:
        session = spark
        default_base = "s3a://lakehouse"
        default_ref = "reference"

    try:
        base_uri = (args.lakehouse_uri or default_base).rstrip("/")
        ref_prefix = args.reference_prefix or default_ref
        until_date: date = args.until
        start_date: date = until_date - timedelta(days=args.days)

        cps_path = f"{base_uri}/{ref_prefix}/charge_points"
        cps_df = session.read.parquet(cps_path).orderBy("charge_point_id")
        if args.max_points > 0:
            cps_df = cps_df.limit(args.max_points)
        cps_collected = cps_df.select(
            "charge_point_id", "site_id", "region", "connectors"
        ).collect()
        if not cps_collected:
            print(f"no hay puntos de carga en {cps_path}", file=sys.stderr)
            return 1

        cps_rows = [
            (
                str(r["charge_point_id"]),
                str(r["site_id"]),
                str(r["region"]),
                int(r["connectors"]),
            )
            for r in cps_collected
        ]

        n_sites = max(6, math.ceil(len(cps_rows) / 4))
        network = build_network(
            seed=args.seed,
            n_sites=n_sites,
            cps_per_site=4,
            n_drivers=max(500, 10 * len(cps_rows)),
        )
        pepper_raw = os.environ.get(
            "STREAMHOUSE_PRODUCER_PEPPER", f"history-seed-pepper-{args.seed:08d}"
        )
        pepper_bytes = pepper_raw.encode("utf-8")
        drivers_rows = [
            (
                pseudonymize(drv.id_tag, pepper_bytes),
                drv.id_tag_type.value,
                drv.tariff_id,
            )
            for drv in network.drivers
        ]

        metrics_uri = f"{base_uri}/{CP_METRICS_1M.path}"
        sessions_uri = f"{base_uri}/{CHARGING_SESSIONS.path}"
        ensure_table(session, metrics_uri, CP_METRICS_1M)
        ensure_table(session, sessions_uri, CHARGING_SESSIONS)

        metrics_df = _metrics_frame(
            session, cps_df, start_date=start_date, days=args.days, seed=args.seed
        )
        sessions_df = _sessions_frame(
            session,
            cps_rows,
            drivers_rows,
            start_date=start_date,
            days=args.days,
            sessions_per_day=args.sessions_per_day,
            seed=args.seed,
        )

        # Ensure exact column names and data types match lakehouse.specs before writing.
        expected_metrics = cast(StructType, StructType.fromDDL(CP_METRICS_1M.schema_ddl))
        expected_sessions = cast(StructType, StructType.fromDDL(CHARGING_SESSIONS.schema_ddl))
        if [(f.name, f.dataType) for f in metrics_df.schema] != [
            (f.name, f.dataType) for f in expected_metrics
        ]:
            raise RuntimeError("cp_metrics_1m schema mismatch against lakehouse.specs")
        if [(f.name, f.dataType) for f in sessions_df.schema] != [
            (f.name, f.dataType) for f in expected_sessions
        ]:
            raise RuntimeError("charging_sessions schema mismatch against lakehouse.specs")

        metrics_where = (
            f"event_date >= DATE '{start_date.isoformat()}' "
            f"AND event_date < DATE '{until_date.isoformat()}'"
        )
        sessions_where = (
            f"start_date >= DATE '{start_date.isoformat()}' "
            f"AND start_date < DATE '{until_date.isoformat()}'"
        )

        (
            metrics_df.repartition("event_date")
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", metrics_where)
            .save(metrics_uri)
        )
        (
            sessions_df.repartition("start_date")
            .write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", sessions_where)
            .save(sessions_uri)
        )

        elapsed_s = round(time.monotonic() - t0, 2)
        summary = {
            "start_date": start_date.isoformat(),
            "until_date": until_date.isoformat(),
            "days": args.days,
            "charge_points": len(cps_rows),
            "cp_metrics_1m_rows": len(cps_rows) * 1_440 * args.days,
            "charging_sessions_rows": args.sessions_per_day * args.days,
            "sample_driver_pseudo_id": drivers_rows[0][0],
            "elapsed_monotonic_s": elapsed_s,
        }
        print(json.dumps(summary))
        return 0
    finally:
        if owns_spark:
            session.stop()
        if scratch_root is not None:
            shutil.rmtree(scratch_root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
