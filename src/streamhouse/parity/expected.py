"""Local parity oracle: Spark batch aggregations + dbt-duckdb Gold + DuckDB metrics."""

from __future__ import annotations

import json
import os
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
from pyspark.sql import DataFrame, SparkSession

from streamhouse.gold.dbt_runner import LOG_PATH_ENV, TARGET_PATH_ENV, build_gold, dbt_environment
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import (
    AGGREGATE_TABLES,
    CHARGING_SESSIONS,
    CP_METRICS_1M,
    SITE_POWER_15M,
    TableSpec,
)
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.parity.metrics import METRIC_SPECS, MetricsDoc, collect_duckdb
from streamhouse.parity.sample import REFERENCE_TABLES, SampleManifest
from streamhouse.streaming.batch import SilverFrames, aggregate_batch

DEFAULT_DBT_PROJECT = Path(__file__).resolve().parents[3] / "dbt"
GOLD_MARTS: tuple[str, ...] = tuple(
    spec.table for spec in METRIC_SPECS if spec.table not in {s.name for s in AGGREGATE_TABLES}
)


def _sql_literal(value: str) -> str:
    return value.replace("'", "''")


@contextmanager
def _utc_session(spark: SparkSession) -> Iterator[None]:
    """Force ``spark.sql.session.timeZone=UTC`` for the block and restore the prior value."""
    previous = spark.conf.get("spark.sql.session.timeZone", None)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        yield
    finally:
        if previous is None:
            spark.conf.unset("spark.sql.session.timeZone")
        else:
            spark.conf.set("spark.sql.session.timeZone", previous)


@contextmanager
def _dbt_paths(target_path: Path, log_path: Path) -> Iterator[None]:
    previous = {
        TARGET_PATH_ENV: os.environ.get(TARGET_PATH_ENV),
        LOG_PATH_ENV: os.environ.get(LOG_PATH_ENV),
    }
    os.environ[TARGET_PATH_ENV] = str(target_path)
    os.environ[LOG_PATH_ENV] = str(log_path)
    try:
        yield
    finally:
        for key, old in previous.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old


def _write_delta(spark: SparkSession, uri: str, spec: TableSpec, frame: DataFrame) -> None:
    ensure_table(spark, uri, spec)
    frame.write.format("delta").mode("append").save(uri)


def compute_expected(
    sample: Path,
    out: Path,
    *,
    spark: SparkSession,
    project_dir: Path = DEFAULT_DBT_PROJECT,
) -> MetricsDoc:
    """Compute local expected metrics for ``sample`` and write ``out/expected.json``.

    Reads the sample Parquet files with Spark in UTC, runs :func:`aggregate_batch`, writes the
    three Delta aggregates with protocol ``(1, 2)``, copies the reference tables, runs
    ``dbt build --target ci`` into ``out/gold``, and collects the 11 table metrics via DuckDB.
    """
    sample = sample.resolve()
    out = out.resolve()
    manifest = SampleManifest.read(sample / "manifest.json")

    work = out / "_local"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)

    with _utc_session(spark):
        silver = SilverFrames(
            meter_values=spark.read.parquet(str(sample / "silver" / "meter_values")),
            session_started=spark.read.parquet(str(sample / "silver" / "session_started")),
            session_ended=spark.read.parquet(str(sample / "silver" / "session_ended")),
            payment_receipts=spark.read.parquet(str(sample / "silver" / "payment_receipts")),
            charge_points=spark.read.parquet(str(sample / "reference" / "charge_points")),
        )
        agg = aggregate_batch(silver)
        for spec, frame in (
            (CP_METRICS_1M, agg.cp_metrics_1m),
            (SITE_POWER_15M, agg.site_power_15m),
            (CHARGING_SESSIONS, agg.charging_sessions),
        ):
            _write_delta(spark, str(work / spec.path), spec, frame)

    for ref in REFERENCE_TABLES:
        shutil.copytree(sample / "reference" / ref, work / "reference" / ref)

    gold_dir = work / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)
    environ = dbt_environment(
        None,
        lakehouse_uri=str(work),
        aggregates_uri=str(work),
        external_root=str(gold_dir),
        extension_directory="",
    )
    with _dbt_paths(work / "dbt-target", work / "dbt-logs"):
        exit_code = build_gold(target="ci", project_dir=project_dir, environ=environ)
    if exit_code != 0:
        raise RuntimeError(f"dbt build --target ci falló al calcular expected.json ({exit_code})")

    relations: dict[str, str] = {}
    for spec in AGGREGATE_TABLES:
        uri = _sql_literal(str(work / spec.path))
        relations[spec.name] = f"delta_scan('{uri}')"
    for mart in GOLD_MARTS:
        uri = _sql_literal(str(gold_dir / f"{mart}.parquet"))
        relations[mart] = f"read_parquet('{uri}')"

    con = duck.connect()
    try:
        doc = collect_duckdb(
            con,
            relations,
            manifest_sha256=manifest.sha256(),
            engine=f"spark-{spark.version}+duckdb-{duckdb.__version__}",
        )
    finally:
        con.close()

    expected_path = out / "expected.json"
    expected_path.write_text(
        f"{json.dumps(doc, indent=2, sort_keys=True, ensure_ascii=False)}\n",
        encoding="utf-8",
    )
    return doc
