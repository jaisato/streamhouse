"""Dialect-neutral table metrics for DuckDB and Spark SQL parity checks."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, TypedDict

from streamhouse.parity.sample import utc_iso

if TYPE_CHECKING:
    import duckdb

Dialect = Literal["duckdb", "spark"]
MetricValue = int | float | str | None


class MetricsDoc(TypedDict):
    """Serializable metrics snapshot produced by either the local oracle or Databricks."""

    manifest_sha256: str
    engine: str
    computed_at: str
    tables: dict[str, dict[str, MetricValue]]
    by_day: dict[str, dict[str, int]]


@dataclass(frozen=True)
class MetricSpec:
    """Declarative metrics to compute for a single aggregate or Gold table.

    Never names non-deterministic columns such as ``updated_at``.
    """

    table: str
    key: str | None = None
    exact_sums: tuple[str, ...] = ()
    float_sums: tuple[str, ...] = ()
    times: tuple[str, ...] = ()
    day_column: str | None = None
    flags: tuple[str, ...] = ()

    def columns(self) -> tuple[str, ...]:
        """Every table column referenced by this specification, deduplicated in order."""
        candidates = (
            *((self.key,) if self.key is not None else ()),
            *self.exact_sums,
            *self.float_sums,
            *self.times,
            *((self.day_column,) if self.day_column is not None else ()),
            *self.flags,
        )
        return tuple(dict.fromkeys(candidates))


@dataclass(frozen=True)
class RenderedSQL:
    """The summary query and optional per-day row-count query rendered for one dialect."""

    summary: str
    by_day: str | None


#: Parity metrics for the three Delta aggregates and the eight Gold star-schema marts.
METRIC_SPECS: tuple[MetricSpec, ...] = (
    MetricSpec(
        table="cp_metrics_1m",
        exact_sums=("samples", "energy_wh"),
        float_sums=("avg_power_w", "max_power_w"),
        times=("window_start", "window_end"),
        day_column="event_date",
    ),
    MetricSpec(
        table="site_power_15m",
        exact_sums=("active_connectors", "energy_wh"),
        float_sums=("avg_power_w",),
        times=("window_start", "window_end"),
        day_column="event_date",
    ),
    MetricSpec(
        table="charging_sessions",
        key="session_id",
        exact_sums=(
            "meter_start_wh",
            "meter_stop_wh",
            "energy_kwh",
            "price_energy",
            "price_time",
            "price_total",
        ),
        times=("started_at", "ended_at"),
        day_column="start_date",
    ),
    MetricSpec(table="dim_charge_point", key="charge_point_key"),
    MetricSpec(table="dim_site", key="site_key"),
    MetricSpec(table="dim_driver", key="driver_key"),
    MetricSpec(table="dim_tariff", key="tariff_key"),
    MetricSpec(table="dim_date", key="date_key"),
    MetricSpec(table="dim_time", key="time_key"),
    MetricSpec(
        table="fact_charging_session",
        key="session_key",
        exact_sums=("energy_kwh", "meter_energy_kwh", "price_energy", "price_time", "price_total"),
        float_sums=("duration_min",),
        day_column="start_date_key",
        flags=("is_complete",),
    ),
    MetricSpec(
        table="fact_meter_reading_1min",
        key="meter_reading_key",
        exact_sums=("samples", "meter_start_wh", "meter_end_wh", "energy_wh"),
        float_sums=("max_power_w",),
        day_column="date_key",
    ),
)

METRIC_SPECS_BY_TABLE: Mapping[str, MetricSpec] = MappingProxyType(
    {spec.table: spec for spec in METRIC_SPECS}
)


def render_sql(spec: MetricSpec, relation: str, dialect: Dialect) -> RenderedSQL:
    """Render the summary and optional by-day SQL for ``spec`` on ``relation`` in ``dialect``."""
    exprs: list[str] = ["COUNT(*) AS rows"]
    if spec.key is not None:
        exprs.append(f"COUNT(DISTINCT {spec.key}) AS distinct_keys")
        exprs.append(f"MIN({spec.key}) AS min_key")
        exprs.append(f"MAX({spec.key}) AS max_key")
    for col in spec.exact_sums:
        exprs.append(f"SUM({col}) AS sum_{col}")
    for col in spec.float_sums:
        exprs.append(f"SUM(CAST({col} AS DOUBLE)) AS sum_{col}")
    for col in spec.times:
        exprs.append(f"MIN({col}) AS min_{col}")
        exprs.append(f"MAX({col}) AS max_{col}")
    for col in spec.flags:
        if dialect == "duckdb":
            exprs.append(f"COUNT(*) FILTER (WHERE {col}) AS true_{col}")
        else:
            exprs.append(f"COUNT_IF({col}) AS true_{col}")

    summary = f"SELECT {', '.join(exprs)} FROM {relation}"  # noqa: S608 - fixed spec columns
    if spec.day_column is None:
        return RenderedSQL(summary=summary, by_day=None)

    day_type = "VARCHAR" if dialect == "duckdb" else "STRING"
    by_day = (
        f"SELECT COALESCE(CAST({spec.day_column} AS {day_type}), '__null__') AS day, "  # noqa: S608
        f"COUNT(*) AS rows FROM {relation} GROUP BY 1 ORDER BY 1"
    )
    return RenderedSQL(summary=summary, by_day=by_day)


def _normalize_decimal(value: Decimal) -> str:
    if value == 0:
        return "0"
    text = format(value.normalize(), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def normalize_value(value: Any) -> MetricValue:
    """Normalize a single metric value from DuckDB or Spark into a canonical JSON scalar."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return _normalize_decimal(value)
    if isinstance(value, datetime):
        return utc_iso(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        return float(value)
    return str(value)


def normalize(row: Mapping[str, Any]) -> dict[str, MetricValue]:
    """Normalize every column of a summary metric row."""
    return {str(key): normalize_value(value) for key, value in row.items()}


def collect_duckdb(
    con: duckdb.DuckDBPyConnection,
    relations: Mapping[str, str],
    *,
    manifest_sha256: str,
    engine: str,
    specs: Sequence[MetricSpec] = METRIC_SPECS,
) -> MetricsDoc:
    """Execute ``specs`` over ``relations`` using DuckDB in UTC and build a :class:`MetricsDoc`."""
    con.execute("SET TimeZone = 'UTC'")
    tables: dict[str, dict[str, MetricValue]] = {}
    by_day: dict[str, dict[str, int]] = {}
    for spec in specs:
        relation = relations[spec.table]
        sql = render_sql(spec, relation, "duckdb")
        cursor = con.execute(sql.summary)
        names = [column[0] for column in cursor.description]
        row = cursor.fetchone()
        assert row is not None  # noqa: S101 - aggregate query without GROUP BY always returns 1 row
        tables[spec.table] = normalize(dict(zip(names, row, strict=True)))
        if sql.by_day is not None:
            day_rows = con.execute(sql.by_day).fetchall()
            by_day[spec.table] = {str(day): int(count) for day, count in day_rows}
    return {
        "manifest_sha256": manifest_sha256,
        "engine": engine,
        "computed_at": utc_iso(datetime.now(UTC)),
        "tables": tables,
        "by_day": by_day,
    }
