"""Databricks serverless job entry points (``streamhouse-dbx``) using stdlib ``argparse``.

Runs inside the Databricks serverless Python environment with only the ``streamhouse`` wheel
installed (no ``duckdb``, no ``delta-spark``, no ``typer``):

* ``probe``: report Spark/Pydantic versions, session UTC timezone and pure-transform imports;
* ``load``: read Parquet files of a sample from a Unity Catalog volume, verify row counts against
  ``manifest.json`` and write them as Delta tables with DuckDB-compatible properties;
* ``aggregate``: compose ``cp_metrics_1m``, ``site_power_15m`` and ``charging_sessions`` using
  :func:`streamhouse.streaming.batch.aggregate_batch` and write them to Unity Catalog;
* ``parity``: run the Spark SQL metrics of :data:`METRIC_SPECS` on the aggregates and Gold marts,
  verify ``manifest_sha256``, compare against ``expected.json`` and write ``results/parity.json``.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pydantic
from pyspark.sql import DataFrame, SparkSession

from streamhouse.lakehouse.specs import (
    AGGREGATE_TABLES,
    CHARGING_SESSIONS,
    COMPAT_PROPERTIES,
    CP_METRICS_1M,
    SITE_POWER_15M,
    TableSpec,
)
from streamhouse.parity.compare import compare
from streamhouse.parity.metrics import METRIC_SPECS, MetricsDoc, MetricValue, normalize, render_sql
from streamhouse.parity.sample import (
    REFERENCE_TABLES,
    SAMPLE_TABLES,
    SILVER_SPECS,
    SampleManifest,
    utc_iso,
)
from streamhouse.streaming.aggregations.cp_metrics_1m import cp_metrics
from streamhouse.streaming.aggregations.session_rows import charging_sessions_schema, session_rows
from streamhouse.streaming.aggregations.site_power_15m import site_power, site_rows
from streamhouse.streaming.batch import SilverFrames, aggregate_batch

_IDENT = re.compile(r"^[A-Za-z0-9_]+$")
_SAMPLE_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_AGGREGATE_NAMES = frozenset(spec.name for spec in AGGREGATE_TABLES)


def _validate_ident(value: str, label: str) -> str:
    if not _IDENT.fullmatch(value):
        raise ValueError(f"Identificador SQL no válido para {label}: {value!r}")
    return value


def _ensure_schemas(spark: SparkSession, catalog: str, schemas: Sequence[str]) -> None:
    for schema in schemas:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")


def write_table(df: DataFrame, name: str, spec: TableSpec | None) -> None:
    """Replace ``name`` as a Delta table with :data:`COMPAT_PROPERTIES` and optional partitions."""
    writer = df.writeTo(name).using("delta")
    for key, value in COMPAT_PROPERTIES.items():
        writer = writer.tableProperty(key, value)
    if spec is not None and spec.partition_by:
        writer = writer.partitionedBy(*spec.partition_by)
    writer.createOrReplace()


def _run_probe(spark: SparkSession) -> int:
    schema = charging_sessions_schema()
    payload = {
        "spark_version": spark.version,
        "pydantic_version": pydantic.__version__,
        "timezone": spark.conf.get("spark.sql.session.timeZone", ""),
        "charging_sessions_columns": len(schema.fields),
        "transforms": [
            fn.__name__ for fn in (cp_metrics, site_power, site_rows, session_rows, aggregate_batch)
        ],
    }
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0


def _run_load(
    spark: SparkSession,
    *,
    catalog: str,
    sample_schema: str,
    sample_dir: Path,
) -> int:
    manifest = SampleManifest.read(sample_dir / "manifest.json")
    for name in SAMPLE_TABLES:
        short = name.removeprefix("silver_")
        frame = spark.read.parquet(str(sample_dir / "silver" / short))
        actual_rows = frame.count()
        expected_rows = manifest.tables[name].rows
        if actual_rows != expected_rows:
            print(
                f"Recuento distinto al manifiesto en {name}: {actual_rows} != {expected_rows}",
                file=sys.stderr,
            )
            return 1
        write_table(frame, f"{catalog}.{sample_schema}.{name}", SILVER_SPECS[name])

    for ref in REFERENCE_TABLES:
        frame = spark.read.parquet(str(sample_dir / "reference" / ref))
        actual_rows = frame.count()
        expected_rows = manifest.tables[ref].rows
        if actual_rows != expected_rows:
            print(
                f"Recuento distinto al manifiesto en {ref}: {actual_rows} != {expected_rows}",
                file=sys.stderr,
            )
            return 1
        write_table(frame, f"{catalog}.{sample_schema}.{ref}", None)
    return 0


def _run_aggregate(
    spark: SparkSession,
    *,
    catalog: str,
    sample_schema: str,
    aggregates_schema: str,
) -> int:
    silver = SilverFrames(
        meter_values=spark.table(f"{catalog}.{sample_schema}.silver_meter_values"),
        session_started=spark.table(f"{catalog}.{sample_schema}.silver_session_started"),
        session_ended=spark.table(f"{catalog}.{sample_schema}.silver_session_ended"),
        payment_receipts=spark.table(f"{catalog}.{sample_schema}.silver_payment_receipts"),
        charge_points=spark.table(f"{catalog}.{sample_schema}.charge_points"),
    )
    agg = aggregate_batch(silver)
    for spec, frame in (
        (CP_METRICS_1M, agg.cp_metrics_1m),
        (SITE_POWER_15M, agg.site_power_15m),
        (CHARGING_SESSIONS, agg.charging_sessions),
    ):
        write_table(frame, f"{catalog}.{aggregates_schema}.{spec.name}", spec)
    return 0


def _collect_spark(
    spark: SparkSession,
    *,
    catalog: str,
    aggregates_schema: str,
    gold_schema: str,
    manifest_sha256: str,
) -> MetricsDoc:
    tables: dict[str, dict[str, MetricValue]] = {}
    by_day: dict[str, dict[str, int]] = {}
    for spec in METRIC_SPECS:
        schema = aggregates_schema if spec.table in _AGGREGATE_NAMES else gold_schema
        relation = f"{catalog}.{schema}.{spec.table}"
        sql = render_sql(spec, relation, "spark")
        row = spark.sql(sql.summary).first()
        assert row is not None  # noqa: S101 - aggregate query without GROUP BY returns 1 row
        # PySpark collects TIMESTAMP values as naive datetimes in the Python process's local TZ;
        # ``.astimezone(UTC)`` recovers the exact UTC instant on both UTC and non-UTC hosts.
        raw = {
            k: (v.astimezone(UTC) if isinstance(v, datetime) else v)
            for k, v in row.asDict(recursive=False).items()
        }
        tables[spec.table] = normalize(raw)
        if sql.by_day is not None:
            day_rows = spark.sql(sql.by_day).collect()
            by_day[spec.table] = {str(r["day"]): int(r["rows"]) for r in day_rows}
    return {
        "manifest_sha256": manifest_sha256,
        "engine": f"spark-{spark.version}",
        "computed_at": utc_iso(datetime.now(UTC)),
        "tables": tables,
        "by_day": by_day,
    }


def _run_parity(
    spark: SparkSession,
    *,
    catalog: str,
    aggregates_schema: str,
    gold_schema: str,
    sample_dir: Path,
) -> int:
    manifest = SampleManifest.read(sample_dir / "manifest.json")
    expected: MetricsDoc = json.loads((sample_dir / "expected.json").read_text(encoding="utf-8"))
    manifest_hash = manifest.sha256()
    if expected["manifest_sha256"] != manifest_hash:
        print(
            "El manifest_sha256 de expected.json no coincide con manifest.json: "
            f"{expected['manifest_sha256']} != {manifest_hash}",
            file=sys.stderr,
        )
        return 3

    actual = _collect_spark(
        spark,
        catalog=catalog,
        aggregates_schema=aggregates_schema,
        gold_schema=gold_schema,
        manifest_sha256=manifest_hash,
    )
    result = compare(expected, actual)
    results_dir = sample_dir / "results"
    results_dir.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "run_at": utc_iso(datetime.now(UTC)),
        "result": result.to_dict(),
        "actual": actual,
    }
    (results_dir / "parity.json").write_text(
        f"{json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False)}\n",
        encoding="utf-8",
    )
    return 0 if result.ok else 1


def _build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--catalog", default="workspace")
    common.add_argument("--sample-schema", default="streamhouse_sample")
    common.add_argument("--aggregates-schema", default="streamhouse_aggregates")
    common.add_argument("--gold-schema", default="streamhouse_gold")
    common.add_argument("--volume-root", default="/Volumes/workspace/streamhouse_sample/samples")
    common.add_argument("--sample-id", default="")

    parser = argparse.ArgumentParser(prog="streamhouse-dbx")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("probe", "load", "aggregate", "parity"):
        sub.add_parser(name, parents=[common])
    return parser


def main(argv: Sequence[str] | None = None, *, spark: SparkSession | None = None) -> int:
    """Run one Databricks parity job task (``probe``, ``load``, ``aggregate``, ``parity``)."""
    args = _build_parser().parse_args(argv)
    try:
        catalog = _validate_ident(args.catalog, "--catalog")
        sample_schema = _validate_ident(args.sample_schema, "--sample-schema")
        aggregates_schema = _validate_ident(args.aggregates_schema, "--aggregates-schema")
        gold_schema = _validate_ident(args.gold_schema, "--gold-schema")
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 2

    sample_id = str(args.sample_id).strip()
    if args.command != "probe" and not _SAMPLE_ID.fullmatch(sample_id):
        print(
            "Valor no válido en --sample-id (solo [A-Za-z0-9_-], de 1 a 64 caracteres)",
            file=sys.stderr,
        )
        return 2

    session = spark if spark is not None else SparkSession.builder.getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")

    if args.command == "probe":
        return _run_probe(session)

    _ensure_schemas(session, catalog, (sample_schema, aggregates_schema, gold_schema))
    sample_dir = Path(args.volume_root) / sample_id

    if args.command == "load":
        return _run_load(
            session, catalog=catalog, sample_schema=sample_schema, sample_dir=sample_dir
        )
    if args.command == "aggregate":
        return _run_aggregate(
            session,
            catalog=catalog,
            sample_schema=sample_schema,
            aggregates_schema=aggregates_schema,
        )
    return _run_parity(
        session,
        catalog=catalog,
        aggregates_schema=aggregates_schema,
        gold_schema=gold_schema,
        sample_dir=sample_dir,
    )


def entrypoint(argv: Sequence[str] | None = None) -> None:
    """Console/wheel entry point: raise ``SystemExit`` on non-zero return codes.

    Databricks ``python_wheel_task`` calls the entry-point function directly rather than running
    the generated console script wrapper, so returning a non-zero integer would mark the task as
    succeeded unless raised.
    """
    code = main(argv)
    if code != 0:
        raise SystemExit(code)


if __name__ == "__main__":
    entrypoint()
