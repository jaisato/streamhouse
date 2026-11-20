"""Compare expected (local) and actual (Databricks) parity metrics with strict type rules."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from streamhouse.parity.metrics import MetricsDoc, MetricValue

Status = Literal["ok", "diff", "missing"]


@dataclass(frozen=True)
class ParityRow:
    """Comparison outcome for a single metric of a single table."""

    table: str
    metric: str
    expected: MetricValue
    actual: MetricValue
    status: Status

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-compatible dictionary."""
        return {
            "table": self.table,
            "metric": self.metric,
            "expected": self.expected,
            "actual": self.actual,
            "status": self.status,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ParityRow:
        """Deserialize from a parsed JSON dictionary."""
        status = data["status"]
        if status not in ("ok", "diff", "missing"):
            raise ValueError(f"Estado de paridad no válido: {status!r}")
        return cls(
            table=str(data["table"]),
            metric=str(data["metric"]),
            expected=data["expected"],
            actual=data["actual"],
            status=status,
        )


@dataclass(frozen=True)
class ParityResult:
    """Full comparison between an expected and an actual :class:`MetricsDoc`."""

    ok: bool
    rows: list[ParityRow]
    expected_engine: str
    actual_engine: str
    manifest_sha256: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-compatible dictionary."""
        return {
            "ok": self.ok,
            "expected_engine": self.expected_engine,
            "actual_engine": self.actual_engine,
            "manifest_sha256": self.manifest_sha256,
            "rows": [row.to_dict() for row in self.rows],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ParityResult:
        """Deserialize from a parsed JSON dictionary."""
        return cls(
            ok=bool(data["ok"]),
            rows=[ParityRow.from_dict(item) for item in data["rows"]],
            expected_engine=str(data["expected_engine"]),
            actual_engine=str(data["actual_engine"]),
            manifest_sha256=str(data["manifest_sha256"]),
        )


def _values_equal(
    expected: MetricValue, actual: MetricValue, *, rel_tol: float, abs_tol: float
) -> bool:
    if expected is None or actual is None:
        return expected is None and actual is None
    if isinstance(expected, float) or isinstance(actual, float):
        if isinstance(expected, int | float) and isinstance(actual, int | float):
            return math.isclose(float(expected), float(actual), rel_tol=rel_tol, abs_tol=abs_tol)
        return False
    return type(expected) is type(actual) and expected == actual


def compare(
    expected: MetricsDoc,
    actual: MetricsDoc,
    *,
    rel_tol: float = 1e-9,
    abs_tol: float = 1e-9,
) -> ParityResult:
    """Compare all table metrics and per-day counts between ``expected`` and ``actual``.

    Floats use ``math.isclose(rel_tol=rel_tol, abs_tol=abs_tol)``; integers, strings (including
    canonical Decimal strings and UTC ISO timestamps) and ``None`` require exact equality.
    ``None`` versus ``0`` is always ``diff``; a missing table or metric on either side is
    ``missing``.
    """
    rows: list[ParityRow] = []

    exp_tables = expected["tables"]
    act_tables = actual["tables"]
    for table in sorted(set(exp_tables) | set(act_tables)):
        if table not in exp_tables or table not in act_tables:
            rows.append(
                ParityRow(
                    table=table,
                    metric="__table__",
                    expected="present" if table in exp_tables else None,
                    actual="present" if table in act_tables else None,
                    status="missing",
                )
            )
            continue
        exp_metrics = exp_tables[table]
        act_metrics = act_tables[table]
        for metric in sorted(set(exp_metrics) | set(act_metrics)):
            if metric not in exp_metrics or metric not in act_metrics:
                rows.append(
                    ParityRow(
                        table=table,
                        metric=metric,
                        expected=exp_metrics.get(metric),
                        actual=act_metrics.get(metric),
                        status="missing",
                    )
                )
                continue
            exp_val = exp_metrics[metric]
            act_val = act_metrics[metric]
            status: Status = (
                "ok"
                if _values_equal(exp_val, act_val, rel_tol=rel_tol, abs_tol=abs_tol)
                else "diff"
            )
            rows.append(
                ParityRow(
                    table=table,
                    metric=metric,
                    expected=exp_val,
                    actual=act_val,
                    status=status,
                )
            )

    exp_days_all = expected["by_day"]
    act_days_all = actual["by_day"]
    for table in sorted(set(exp_days_all) | set(act_days_all)):
        if table not in exp_days_all or table not in act_days_all:
            rows.append(
                ParityRow(
                    table=table,
                    metric="by_day",
                    expected="present" if table in exp_days_all else None,
                    actual="present" if table in act_days_all else None,
                    status="missing",
                )
            )
            continue
        exp_days = exp_days_all[table]
        act_days = act_days_all[table]
        for day in sorted(set(exp_days) | set(act_days)):
            metric_name = f"by_day.{day}"
            if day not in exp_days or day not in act_days:
                rows.append(
                    ParityRow(
                        table=table,
                        metric=metric_name,
                        expected=exp_days.get(day),
                        actual=act_days.get(day),
                        status="missing",
                    )
                )
                continue
            exp_count = exp_days[day]
            act_count = act_days[day]
            day_status: Status = "ok" if exp_count == act_count else "diff"
            rows.append(
                ParityRow(
                    table=table,
                    metric=metric_name,
                    expected=exp_count,
                    actual=act_count,
                    status=day_status,
                )
            )

    return ParityResult(
        ok=all(row.status == "ok" for row in rows),
        rows=rows,
        expected_engine=expected["engine"],
        actual_engine=actual["engine"],
        manifest_sha256=expected["manifest_sha256"],
    )
