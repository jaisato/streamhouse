"""Prometheus text exposition 0.0.4 renderer, parser and histogram helpers (stdlib only).

Imported by ``streamhouse.orchestration`` (which runs in the Airflow image without third-party
extras) and by ``streamhouse.dashboard`` (whose extra does not install ``prometheus-client``), as
well as by the Spark driver's ``/metrics`` endpoint.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

Kind = Literal["gauge", "counter"]
Parsed = dict[str, list[tuple[dict[str, str], float]]]

_FAMILY_NAME = re.compile(r"^streamhouse_[a-z0-9_]+$")
_LABEL_NAME = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_SAMPLE_LINE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{((?:[^\"\\]|\\.|\"(?:[^\"\\]|\\.)*\")*)\})?"
    r"\s+(\S+)"
    r"(?:\s+[-+]?[0-9]+)?\s*$"
)
_LABEL_PAIR = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\\n]|\\[\\"n])*)"\s*(?:,|$)')
_ESCAPE_SEQ = re.compile(r'\\([\\"n])')
_UNESCAPE = {"\\": "\\", '"': '"', "n": "\n"}


@dataclass(frozen=True)
class Sample:
    """One time-series sample inside a :class:`MetricFamily`."""

    value: float
    labels: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if isinstance(self.value, bool):
            raise ValueError("sample value must be a number, not bool")
        for key in self.labels:
            if not _LABEL_NAME.match(key) or key.startswith("__"):
                raise ValueError(f"invalid metric label name: {key!r}")
        object.__setattr__(self, "labels", MappingProxyType(dict(self.labels)))


@dataclass(frozen=True)
class MetricFamily:
    """A gauge or counter family under the ``streamhouse_`` namespace."""

    name: str
    help: str
    kind: Kind
    samples: tuple[Sample, ...]

    def __post_init__(self) -> None:
        if not _FAMILY_NAME.match(self.name):
            raise ValueError(
                f"metric family name must match ^streamhouse_[a-z0-9_]+$: {self.name!r}"
            )
        if self.kind not in ("gauge", "counter"):
            raise ValueError(f"metric kind must be 'gauge' or 'counter': {self.kind!r}")
        if self.kind == "counter" and not self.name.endswith("_total"):
            raise ValueError(f"counter family name must end with _total: {self.name!r}")


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _format_value(value: float) -> str:
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    if isinstance(value, int) or value.is_integer():
        return str(int(value))
    return repr(float(value))


def render(families: Sequence[MetricFamily]) -> str:
    """Render ``families`` in Prometheus text exposition format 0.0.4."""
    lines: list[str] = []
    for family in sorted(families, key=lambda item: item.name):
        if not family.samples:
            continue
        lines.append(f"# HELP {family.name} {_escape_help(family.help)}")
        lines.append(f"# TYPE {family.name} {family.kind}")
        for sample in family.samples:
            rendered_value = _format_value(sample.value)
            if sample.labels:
                pairs = ",".join(
                    f'{key}="{_escape_label(val)}"' for key, val in sorted(sample.labels.items())
                )
                lines.append(f"{family.name}{{{pairs}}} {rendered_value}")
            else:
                lines.append(f"{family.name} {rendered_value}")
    if not lines:
        return ""
    return "\n".join(lines) + "\n"


def _parse_float(raw: str) -> float:
    if raw == "+Inf":
        return math.inf
    if raw == "-Inf":
        return -math.inf
    if raw == "NaN":
        return math.nan
    try:
        return float(raw)
    except ValueError as error:
        raise ValueError(f"invalid exposition value: {raw!r}") from error


def _parse_labels(raw: str) -> dict[str, str]:
    stripped = raw.strip()
    if not stripped:
        return {}
    labels: dict[str, str] = {}
    pos = 0
    while pos < len(stripped):
        match = _LABEL_PAIR.match(stripped, pos)
        if match is None:
            raise ValueError(f"invalid exposition labels: {raw!r}")
        key, escaped_val = match.group(1), match.group(2)
        labels[key] = _ESCAPE_SEQ.sub(lambda m: _UNESCAPE[m.group(1)], escaped_val)
        pos = match.end()
    return labels


def parse(text: str) -> Parsed:
    """Parse Prometheus text exposition 0.0.4 into ``{sample_name: [(labels, value), ...]}``."""
    parsed: Parsed = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _SAMPLE_LINE.match(line)
        if match is None:
            raise ValueError(f"invalid exposition line: {raw_line!r}")
        name, raw_labels, raw_value = match.group(1), match.group(2), match.group(3)
        labels = {} if raw_labels is None else _parse_labels(raw_labels)
        value = _parse_float(raw_value)
        parsed.setdefault(name, []).append((labels, value))
    return parsed


def sum_buckets(parsed: Parsed, histogram: str) -> list[tuple[float, float]]:
    """Sum all ``<histogram>_bucket`` label series by their ``le`` upper bound."""
    series = parsed.get(f"{histogram}_bucket")
    if not series:
        return []
    totals: dict[float, float] = {}
    for labels, count in series:
        le_raw = labels.get("le")
        if le_raw is None:
            continue
        bound = _parse_float(le_raw)
        totals[bound] = totals.get(bound, 0.0) + count
    return sorted(totals.items(), key=lambda item: item[0])


def histogram_quantile(q: float, buckets: Sequence[tuple[float, float]]) -> float | None:
    """Linearly interpolate quantile ``q`` from cumulative ``(le, count)`` buckets."""
    if math.isnan(q) or q < 0.0 or q > 1.0:
        raise ValueError(f"quantile must be between 0 and 1, got {q!r}")
    ordered = sorted(buckets, key=lambda item: item[0])
    finite = [(bound, count) for bound, count in ordered if not math.isinf(bound)]
    if not finite:
        return None
    total = ordered[-1][1]
    if total <= 0.0:
        return None
    rank = q * total
    prev_bound = 0.0 if finite[0][0] > 0.0 else finite[0][0]
    prev_count = 0.0
    for bound, raw_count in finite:
        count = max(prev_count, raw_count)
        if count >= rank and count > 0.0:
            return prev_bound + ((rank - prev_count) / (count - prev_count)) * (bound - prev_bound)
        prev_bound = bound
        prev_count = count
    return finite[-1][0]
