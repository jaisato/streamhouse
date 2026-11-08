"""AI Act Art. 10 representativeness and bias: the metrics and the report over loaded inputs.

Pure Python over :class:`Art10Inputs` (``art10_inputs`` loads them): no DuckDB, no I/O and no
clock, so the same inputs and ``generated_at`` give the same report. The defaults are ADR-0010's.
Every metric is ``pass``, ``breach`` or, when the data cannot support a verdict,
``insufficient_data`` with ``value=None`` and the ``reason`` in its ``detail``:

Without the marts (``Art10Inputs.marts_present`` false: Gold has not been built, or was moved) every
Gold metric (all but ``malformed_rate``) is ``insufficient_data`` with the reason ``no_marts``,
which a day with no sessions does not share.

- ``psi_<variable>`` (:data:`PSI_VARIABLES`): population stability index of the day against the
  reference window, over the values that are present; a breach above :data:`PSI_THRESHOLD`.
  Insufficient below :data:`MIN_CURRENT_ROWS` values on the day or :data:`MIN_REFERENCE_ROWS` in the
  reference, or if the source the variable comes from (sessions or meter readings) has days of the
  window without data. The ``current_rows`` and ``reference_rows`` are the sampled counts, capped
  at ``ROW_SAMPLE_SIZE`` values each.
- ``region_share_max_gap_pp``: the largest difference, in percentage points, between a region's
  share of the day's sessions and its share of the network's connectors, rounded to six decimals
  so that float noise cannot make an exact tolerance a breach; a breach above
  :data:`REGION_SHARE_TOLERANCE_PP`. Insufficient below :data:`MIN_CURRENT_ROWS` sessions or with no
  connectors at all. The connectors are a census of the network, not a sample, so
  :data:`MIN_REFERENCE_ROWS` does not apply to them. A region with sessions and no connectors
  counts against 0 %: above the tolerance it is a breach, and under it the metric is insufficient,
  because the reference does not describe that region. Sessions without a region are left out of
  the shares and counted in the detail's ``null_regions``.
- ``missing_energy_kwh``, ``missing_price_total``, ``unknown_site_key``: share of the day's sessions
  without the value, or on the unknown site; a breach above :data:`MISSINGNESS_THRESHOLD`.
  Insufficient below :data:`MIN_CURRENT_ROWS` sessions.
- ``malformed_rate``: quarantined records over Bronze records of the day; a breach only above
  :data:`MALFORMED_RATE_MAX` **and** above :data:`MALFORMED_DRIFT_FACTOR` times the reference's
  rate. Insufficient as the PSI, with Bronze as its source.

The PSI bins come from the reference only, as equal-frequency bins whose cuts are the nearest-rank
quantiles (values of the reference, computed with integer arithmetic). Bins are closed on the right,
and a cut at the reference's maximum is dropped, so every bin holds reference values and a current
value outside the reference's range falls in the first or last bin.
"""

from __future__ import annotations

import json
import math
from bisect import bisect_left
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from typing import Any, Final, Literal

PSI_THRESHOLD: Final = 0.2
PSI_BINS: Final = 10
PSI_EPSILON: Final = 1e-4
REGION_SHARE_TOLERANCE_PP: Final = 10.0
MISSINGNESS_THRESHOLD: Final = 0.01
MALFORMED_RATE_MAX: Final = 0.01
MALFORMED_DRIFT_FACTOR: Final = 2.0
MIN_CURRENT_ROWS: Final = 100
MIN_REFERENCE_ROWS: Final = 500
REFERENCE_DAYS: Final = 7

#: The variables compared with the PSI: three of ``fact_charging_session``, one of the meter fact.
PSI_VARIABLES: Final = ("energy_kwh", "duration_min", "price_total", "avg_power_w")

Status = Literal["pass", "breach", "insufficient_data"]
#: A source whose days are counted separately: a short one voids only the metrics read from it.
ReferenceSource = Literal["sessions", "readings", "bronze"]

#: The source each :data:`PSI_VARIABLES` comes from.
_PSI_SOURCES: Final[Mapping[str, ReferenceSource]] = {
    "energy_kwh": "sessions",
    "duration_min": "sessions",
    "price_total": "sessions",
    "avg_power_w": "readings",
}
_REGION_METRIC: Final = "region_share_max_gap_pp"
_MALFORMED_METRIC: Final = "malformed_rate"
#: Metric name and key of :attr:`Art10Inputs.null_rates`.
_NULL_METRICS: Final = (
    ("missing_energy_kwh", "energy_kwh"),
    ("missing_price_total", "price_total"),
    ("unknown_site_key", "site_key"),
)
#: Decimals of the floats in the JSON and of the region gap that is compared with the tolerance:
#: enough for a rate, and they absorb the float noise of a difference of shares.
_DECIMALS: Final = 6
_LABELS: Final[Mapping[str, str]] = {
    **{f"psi_{variable}": f"PSI de {variable}" for variable in PSI_VARIABLES},
    _REGION_METRIC: "Brecha máxima de cuota por región (pp)",
    "missing_energy_kwh": "Ausencias en energy_kwh",
    "missing_price_total": "Ausencias en price_total",
    "unknown_site_key": "site_key desconocido",
    _MALFORMED_METRIC: "Tasa de malformados",
}
_STATUS_LABELS: Final[Mapping[Status, str]] = {
    "pass": "cumple",
    "breach": "incumple",
    "insufficient_data": "datos insuficientes",
}
_REASON_LABELS: Final[Mapping[str, str]] = {
    "too_few_current_rows": "pocas filas en el día",
    "too_few_reference_rows": "pocas filas en la referencia",
    "incomplete_reference_window": "ventana de referencia incompleta",
    "no_connectors_in_reference": "referencia sin conectores",
    "region_without_connectors": "región sin conectores",
    "rate_not_a_number": "tasa no numérica",
    "no_marts": "Gold aún no existe",
}
#: Metrics whose value and threshold are rates, shown as percentages.
_RATE_METRICS: Final = frozenset({*(name for name, _ in _NULL_METRICS), _MALFORMED_METRIC})
#: The detail key that holds the rows each metric used, for the ``n`` column.
_ROWS_KEYS: Final[Mapping[str, str]] = {
    _REGION_METRIC: "sessions",
    **dict.fromkeys((name for name, _ in _NULL_METRICS), "rows"),
    _MALFORMED_METRIC: "current_rows",
}


@dataclass(frozen=True)
class Metric:
    """A metric's value (``None`` if ``insufficient_data``), threshold, verdict and evidence."""

    name: str
    value: float | None
    threshold: float
    status: Status
    detail: dict[str, Any]


@dataclass(frozen=True)
class Art10Inputs:
    """Everything the report needs, already loaded.

    ``current`` and ``reference`` map each of :data:`PSI_VARIABLES` to its values on the day and in
    the window ``reference_start`` .. ``reference_end``. ``null_rates`` maps a key of
    ``_NULL_METRICS`` to ``(rate, sessions of the day)``; the ``malformed_*`` pairs are
    ``(quarantined records, Bronze records)``. ``reference_days`` maps each
    :data:`ReferenceSource` to the days of the window with data in it; a source that is absent is
    unknown, and then only the row minimums apply to its metrics. ``marts_present`` is false when
    Gold does not exist, and then every Gold metric is ``no_marts``. ``null_regions`` counts the
    day's sessions without a region, which ``sessions_by_region`` leaves out.
    """

    report_date: date
    reference_start: date
    reference_end: date
    current: Mapping[str, Sequence[float]]
    reference: Mapping[str, Sequence[float]]
    sessions_by_region: Mapping[str, int]
    connectors_by_region: Mapping[str, int]
    null_rates: Mapping[str, tuple[float, int]]
    malformed_current: tuple[int, int]
    malformed_reference: tuple[int, int]
    reference_days: Mapping[ReferenceSource, int] = field(default_factory=dict)
    marts_present: bool = True
    null_regions: int = 0


@dataclass(frozen=True)
class Art10Report:
    """The day's metrics, with their worst verdict in :attr:`status` and two serialisations."""

    report_date: date
    reference_start: date
    reference_end: date
    generated_at: datetime
    metrics: tuple[Metric, ...]

    @property
    def status(self) -> Status:
        """``breach`` if any metric is; ``pass`` only if all are; otherwise insufficient data."""
        statuses = {metric.status for metric in self.metrics}
        if "breach" in statuses:
            return "breach"
        return "pass" if statuses == {"pass"} else "insufficient_data"

    def to_json(self) -> str:
        """Stable JSON: sorted keys, floats rounded, and no NaN or Infinity (they become null)."""
        payload = {
            "report_date": self.report_date.isoformat(),
            "reference_start": self.reference_start.isoformat(),
            "reference_end": self.reference_end.isoformat(),
            "generated_at": self.generated_at.isoformat(),
            "status": self.status,
            "metrics": [asdict(metric) for metric in self.metrics],
        }
        return json.dumps(
            _stable(payload), sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False
        )

    def to_markdown(self) -> str:
        """The report in Spanish: the verdict, the reference window and the table of metrics.

        The table gives each metric's threshold (for the malformed rate, its whole condition and
        the reference's rate), the rows ``n`` it used (sampled for the PSI) and the reason of a
        ``datos insuficientes``. Rates are percentages and the region gap is in ``pp``.
        """
        rows = [
            f"| {_LABELS.get(metric.name, metric.name)} | {_value(metric, metric.value)} "
            f"| {_threshold(metric)} | {_rows(metric)} | {_STATUS_LABELS[metric.status]} "
            f"| {_reason(metric)} |"
            for metric in self.metrics
        ]
        lines = [
            "# Informe de representatividad y sesgo (Art. 10 del Reglamento de IA)",
            "",
            f"- **Día evaluado:** {self.report_date.isoformat()}",
            f"- **Ventana de referencia:** {self.reference_start.isoformat()}"
            f" a {self.reference_end.isoformat()}",
            f"- **Generado:** {self.generated_at.isoformat()}",
            f"- **Estado:** {_STATUS_LABELS[self.status]}",
            "",
            "| Métrica | Valor | Umbral | n | Estado | Motivo |",
            "| --- | ---: | ---: | ---: | --- | --- |",
            *rows,
            "",
            "> Informe técnico generado automáticamente, sin valor de asesoramiento legal.",
        ]
        return "\n".join(lines) + "\n"


def quantile_edges(reference: Sequence[float], bins: int = PSI_BINS) -> list[float]:
    """The sorted, unique interior cuts of ``bins`` equal-frequency bins of ``reference``.

    Nearest-rank quantiles in integer arithmetic; values that are not finite numbers are dropped.
    A cut equal to the maximum is dropped, so a constant sample has no cuts and one bin.
    """
    values = sorted(_present(reference))
    if not values:
        raise ValueError("quantile edges need at least one finite value")
    count = len(values)
    cuts = {values[(index * count + bins - 1) // bins - 1] for index in range(1, bins)}
    return sorted(cut for cut in cuts if cut < values[-1])


def psi(
    reference: Sequence[float],
    current: Sequence[float],
    *,
    bins: int = PSI_BINS,
    epsilon: float = PSI_EPSILON,
) -> float:
    """Population stability index: ``Σ (a - e)·ln(a / e)``, with both proportions floored at ε.

    Values that are not finite numbers are dropped from both samples first. The edges come from
    the reference only. Finite and non-negative for any samples with a finite value each; a sample
    without one is a ``ValueError``.
    """
    expected_values = _present(reference)
    actual_values = _present(current)
    if not expected_values or not actual_values:
        raise ValueError("the PSI needs at least one finite value in each sample")
    edges = quantile_edges(expected_values, bins)
    expected = _proportions(expected_values, edges, epsilon)
    actual = _proportions(actual_values, edges, epsilon)
    return sum((a - e) * math.log(a / e) for a, e in zip(actual, expected, strict=True))


def region_share_gaps(
    observed: Mapping[str, int], reference: Mapping[str, int]
) -> dict[str, float]:
    """Observed minus reference share, in percentage points, for every region in either mapping.

    A region missing from a mapping has a share of 0 %, and so has every region of an empty mapping.
    """
    observed_shares = _shares(observed)
    reference_shares = _shares(reference)
    regions = sorted(observed_shares.keys() | reference_shares.keys())
    return {
        region: observed_shares.get(region, 0.0) - reference_shares.get(region, 0.0)
        for region in regions
    }


def build_report(inputs: Art10Inputs, *, generated_at: datetime) -> Art10Report:
    """Evaluate every metric of the module docstring over ``inputs``."""
    psi_metrics = [_psi_metric(inputs, variable) for variable in PSI_VARIABLES]
    null_metrics = [
        _null_rate_metric(name, *inputs.null_rates.get(key, (0.0, 0)), inputs.marts_present)
        for name, key in _NULL_METRICS
    ]
    return Art10Report(
        report_date=inputs.report_date,
        reference_start=inputs.reference_start,
        reference_end=inputs.reference_end,
        generated_at=generated_at,
        metrics=(
            *psi_metrics,
            _region_metric(inputs),
            *null_metrics,
            _malformed_metric(inputs),
        ),
    )


def _present(values: Iterable[float | None]) -> list[float]:
    """The values that are finite numbers: ``None``, NaN and the infinities are dropped."""
    return [value for value in values if value is not None and math.isfinite(value)]


def _proportions(values: Sequence[float], edges: Sequence[float], epsilon: float) -> list[float]:
    """The share of ``values`` in each bin (closed on the right), floored at ``epsilon``."""
    counts = [0] * (len(edges) + 1)
    for value in values:
        counts[bisect_left(edges, value)] += 1
    return [max(count / len(values), epsilon) for count in counts]


def _shares(counts: Mapping[str, int]) -> dict[str, float]:
    """Each key's percentage of the total; empty if the total is zero."""
    total = sum(counts.values())
    return {key: 100 * count / total for key, count in counts.items()} if total else {}


def _insufficient(name: str, threshold: float, **detail: Any) -> Metric:
    """A verdict of ``insufficient_data``: no value, and the reason in the detail."""
    return Metric(name, None, threshold, "insufficient_data", detail)


def _size_problem(
    inputs: Art10Inputs, current_rows: int, reference_rows: int, source: ReferenceSource
) -> dict[str, Any] | None:
    """Why a metric that compares against the window cannot be computed; ``None`` if it can.

    The window is complete when the metric's own ``source`` covers it: a backfill's whole history
    lands in Bronze on one ``ingest_date``, and that says nothing about the sessions it contains.
    """
    if current_rows < MIN_CURRENT_ROWS:
        return {"reason": "too_few_current_rows", "minimum": MIN_CURRENT_ROWS}
    if reference_rows < MIN_REFERENCE_ROWS:
        return {"reason": "too_few_reference_rows", "minimum": MIN_REFERENCE_ROWS}
    observed = inputs.reference_days.get(source)
    expected = (inputs.reference_end - inputs.reference_start).days + 1
    if observed is not None and observed < expected:
        return {
            "reason": "incomplete_reference_window",
            "reference_source": source,
            "reference_days_observed": observed,
            "reference_days_expected": expected,
        }
    return None


def _psi_metric(inputs: Art10Inputs, variable: str) -> Metric:
    name = f"psi_{variable}"
    if not inputs.marts_present:
        return _insufficient(name, PSI_THRESHOLD, reason="no_marts")
    current = _present(inputs.current.get(variable, ()))
    reference = _present(inputs.reference.get(variable, ()))
    detail: dict[str, Any] = {"current_rows": len(current), "reference_rows": len(reference)}
    problem = _size_problem(inputs, len(current), len(reference), _PSI_SOURCES[variable])
    if problem is not None:
        return _insufficient(name, PSI_THRESHOLD, **detail, **problem)
    value = psi(reference, current)
    detail["bins"] = len(quantile_edges(reference)) + 1
    return Metric(name, value, PSI_THRESHOLD, "breach" if value > PSI_THRESHOLD else "pass", detail)


def _region_metric(inputs: Art10Inputs) -> Metric:
    tolerance = REGION_SHARE_TOLERANCE_PP
    if not inputs.marts_present:
        return _insufficient(_REGION_METRIC, tolerance, reason="no_marts")
    sessions_by_region = inputs.sessions_by_region
    connectors_by_region = inputs.connectors_by_region
    detail: dict[str, Any] = {
        "sessions": sum(sessions_by_region.values()),
        "connectors": sum(connectors_by_region.values()),
        "null_regions": inputs.null_regions,
    }
    if detail["sessions"] < MIN_CURRENT_ROWS:
        return _insufficient(
            _REGION_METRIC,
            tolerance,
            reason="too_few_current_rows",
            minimum=MIN_CURRENT_ROWS,
            **detail,
        )
    if detail["connectors"] <= 0:
        return _insufficient(
            _REGION_METRIC, tolerance, reason="no_connectors_in_reference", **detail
        )
    gaps = region_share_gaps(sessions_by_region, connectors_by_region)
    uncovered = sorted(
        region
        for region, sessions in sessions_by_region.items()
        if sessions > 0 and connectors_by_region.get(region, 0) <= 0
    )
    detail |= {"gaps_pp": gaps, "regions_without_connectors": uncovered}
    value = round(max(abs(gap) for gap in gaps.values()), _DECIMALS)
    if value > tolerance:
        return Metric(_REGION_METRIC, value, tolerance, "breach", detail)
    if uncovered:
        return _insufficient(
            _REGION_METRIC, tolerance, reason="region_without_connectors", **detail
        )
    return Metric(_REGION_METRIC, value, tolerance, "pass", detail)


def _null_rate_metric(name: str, rate: float, rows: int, marts_present: bool) -> Metric:
    if not marts_present:
        return _insufficient(name, MISSINGNESS_THRESHOLD, reason="no_marts")
    if rows < MIN_CURRENT_ROWS:
        return _insufficient(
            name,
            MISSINGNESS_THRESHOLD,
            reason="too_few_current_rows",
            rows=rows,
            minimum=MIN_CURRENT_ROWS,
        )
    if not math.isfinite(rate):
        return _insufficient(name, MISSINGNESS_THRESHOLD, reason="rate_not_a_number", rows=rows)
    status: Status = "breach" if rate > MISSINGNESS_THRESHOLD else "pass"
    return Metric(name, rate, MISSINGNESS_THRESHOLD, status, {"rows": rows})


def _malformed_metric(inputs: Art10Inputs) -> Metric:
    malformed, rows = inputs.malformed_current
    reference_malformed, reference_rows = inputs.malformed_reference
    detail: dict[str, Any] = {
        "current_rows": rows,
        "reference_rows": reference_rows,
        "malformed_rows": malformed,
        "reference_malformed_rows": reference_malformed,
    }
    problem = _size_problem(inputs, rows, reference_rows, "bronze")
    if problem is not None:
        return _insufficient(_MALFORMED_METRIC, MALFORMED_RATE_MAX, **detail, **problem)
    rate = malformed / rows
    reference_rate = reference_malformed / reference_rows
    detail["reference_rate"] = reference_rate
    drifted = rate > MALFORMED_DRIFT_FACTOR * reference_rate
    status: Status = "breach" if rate > MALFORMED_RATE_MAX and drifted else "pass"
    return Metric(_MALFORMED_METRIC, rate, MALFORMED_RATE_MAX, status, detail)


def _stable(value: Any) -> Any:
    """``value`` ready for JSON: floats rounded, NaN and the infinities ``None``, no minus zero."""
    if isinstance(value, float):
        return round(value, _DECIMALS) + 0.0 if math.isfinite(value) else None
    if isinstance(value, Mapping):
        return {str(key): _stable(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_stable(item) for item in value]
    return value


def _threshold(metric: Metric) -> str:
    """The Markdown cell of a metric's threshold: the malformed rate's has two conditions."""
    if metric.name != _MALFORMED_METRIC:
        return _value(metric, metric.threshold)
    reference = _percentage(metric.detail.get("reference_rate"))
    factor = f"{MALFORMED_DRIFT_FACTOR:g}"
    return f"> {metric.threshold * 100:g} % y > {factor} × referencia ({reference})"  # noqa: RUF001


def _value(metric: Metric, value: float | None) -> str:
    """A value or threshold as the metric reads: a percentage, points (``pp``) or a plain number."""
    if value is None:
        return "—"
    if metric.name in _RATE_METRICS:
        return _percentage(value)
    if metric.name == _REGION_METRIC:
        return f"{_comma(value, 2)} pp"
    return _decimal(value)


def _rows(metric: Metric) -> str:
    """The rows the metric used, for the ``n`` column; a dash if it has no such count."""
    rows = metric.detail.get(_ROWS_KEYS.get(metric.name, ""))
    if rows is None and metric.name.startswith("psi_"):
        rows = metric.detail.get("current_rows")
    return "—" if rows is None else str(rows)


def _reason(metric: Metric) -> str:
    """The Markdown cell of why a metric has no verdict; a dash if it has one."""
    reason = metric.detail.get("reason")
    return "—" if reason is None else _REASON_LABELS.get(reason, reason)


def _comma(value: float, decimals: int) -> str:
    return f"{value:.{decimals}f}".replace(".", ",")


def _percentage(value: float | None) -> str:
    """A rate as a Spanish percentage (``2,63 %``); a dash for ``None``."""
    return "—" if value is None else f"{_comma(value * 100, 2)} %"


def _decimal(value: float | None) -> str:
    """The value with four decimals and a decimal comma; a dash for ``None``."""
    return "—" if value is None else _comma(value, 4)
