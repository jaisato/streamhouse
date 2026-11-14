"""Prometheus text exposition renderer, parser and histogram helpers (stdlib only)."""

from __future__ import annotations

import math

import pytest
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from prometheus_client.parser import text_string_to_metric_families

from streamhouse.observability.exposition import (
    CONTENT_TYPE,
    MetricFamily,
    Sample,
    histogram_quantile,
    parse,
    render,
    sum_buckets,
)


def test_render_matches_the_text_format_and_prometheus_client_reads_it_back() -> None:
    assert CONTENT_TYPE == "text/plain; version=0.0.4; charset=utf-8"
    families = [
        MetricFamily(
            name="streamhouse_query_healthy",
            help="Whether each streaming query made progress within its window.",
            kind="gauge",
            samples=(
                Sample(1, {"query": "bronze"}),
                Sample(0, {"query": "silver"}),
            ),
        ),
        MetricFamily(
            name="streamhouse_empty",
            help="An empty family is omitted.",
            kind="gauge",
            samples=(),
        ),
        MetricFamily(
            name="streamhouse_events_dropped_total",
            help="Rows dropped\nwith a slash \\ in the help.",
            kind="counter",
            samples=(Sample(42, {"stage": "silver", "reason": "late"}),),
        ),
    ]

    text = render(families)

    assert text == (
        "# HELP streamhouse_events_dropped_total Rows dropped\\nwith a slash \\\\ in the help.\n"
        "# TYPE streamhouse_events_dropped_total counter\n"
        'streamhouse_events_dropped_total{reason="late",stage="silver"} 42\n'
        "# HELP streamhouse_query_healthy Whether each streaming query made progress within its"
        " window.\n"
        "# TYPE streamhouse_query_healthy gauge\n"
        'streamhouse_query_healthy{query="bronze"} 1\n'
        'streamhouse_query_healthy{query="silver"} 0\n'
    )
    read_back = {family.name: family for family in text_string_to_metric_families(text)}
    # prometheus_client's parser strips _total from counter family names and keeps it on samples.
    assert {
        (tuple(sorted(s.labels.items())), s.value)
        for s in read_back["streamhouse_query_healthy"].samples
    } == {((("query", "bronze"),), 1.0), ((("query", "silver"),), 0.0)}
    dropped_samples = [
        s for s in read_back["streamhouse_events_dropped"].samples if s.name.endswith("_total")
    ]
    assert [(s.labels, s.value) for s in dropped_samples] == [
        ({"reason": "late", "stage": "silver"}, 42.0)
    ]
    assert render([]) == ""


def test_render_formats_non_finite_floats_and_unlabelled_samples() -> None:
    family = MetricFamily(
        name="streamhouse_special_values",
        help="Special IEEE 754 values.",
        kind="gauge",
        samples=(
            Sample(math.nan, {"which": "nan"}),
            Sample(math.inf, {"which": "pos"}),
            Sample(-math.inf, {"which": "neg"}),
            Sample(0.25),
        ),
    )

    text = render([family])

    assert 'streamhouse_special_values{which="nan"} NaN\n' in text
    assert 'streamhouse_special_values{which="pos"} +Inf\n' in text
    assert 'streamhouse_special_values{which="neg"} -Inf\n' in text
    assert "streamhouse_special_values 0.25\n" in text
    parsed = parse(text)["streamhouse_special_values"]
    assert math.isnan(parsed[0][1])
    assert parsed[1] == ({"which": "pos"}, math.inf)
    assert parsed[2] == ({"which": "neg"}, -math.inf)
    assert parsed[3] == ({}, 0.25)


def test_parse_reads_what_prometheus_client_writes() -> None:
    registry = CollectorRegistry()
    requests = Counter(
        "streamhouse_api_requests",
        "HTTP requests.",
        ["method", "status"],
        registry=registry,
    )
    requests.labels(method="GET", status="200").inc(7)
    requests.labels(method="POST", status="401").inc(2)
    duration = Histogram(
        "streamhouse_api_duration_seconds",
        "Request duration.",
        ["route"],
        buckets=(0.1, 0.5, 1.0),
        registry=registry,
    )
    duration.labels(route="/me/data").observe(0.05)
    duration.labels(route="/me/data").observe(0.4)
    in_use = Gauge("streamhouse_api_slots_in_use", "Slots in use.", registry=registry)
    in_use.set(3)

    raw = generate_latest(registry).decode("utf-8")
    parsed = parse(raw)

    assert parsed["streamhouse_api_requests_total"] == [
        ({"method": "GET", "status": "200"}, 7.0),
        ({"method": "POST", "status": "401"}, 2.0),
    ]
    assert parsed["streamhouse_api_slots_in_use"] == [({}, 3.0)]
    assert parsed["streamhouse_api_duration_seconds_count"] == [({"route": "/me/data"}, 2.0)]
    assert parsed["streamhouse_api_duration_seconds_sum"] == [
        ({"route": "/me/data"}, pytest.approx(0.45))
    ]
    assert parsed["streamhouse_api_duration_seconds_bucket"] == [
        ({"le": "0.1", "route": "/me/data"}, 1.0),
        ({"le": "0.5", "route": "/me/data"}, 2.0),
        ({"le": "1.0", "route": "/me/data"}, 2.0),
        ({"le": "+Inf", "route": "/me/data"}, 2.0),
    ]


def test_parse_accepts_timestamps_empty_braces_trailing_commas_and_rejects_garbage() -> None:
    text = (
        "\n"
        "# a plain comment\n"
        "streamhouse_plain{} 12.5 1700000000000\n"
        'streamhouse_tagged{a="1",} 3\n'
    )
    assert parse(text) == {
        "streamhouse_plain": [({}, 12.5)],
        "streamhouse_tagged": [({"a": "1"}, 3.0)],
    }

    for broken in (
        "not a sample line at all",
        "streamhouse_bad{unclosed 1",
        'streamhouse_bad{a="1" b="2"} 1',
        "streamhouse_bad 1 extra tokens here",
        "streamhouse_bad not_a_float",
    ):
        with pytest.raises(ValueError, match="exposition"):
            parse(broken)


def test_label_values_are_escaped_and_read_back_equal() -> None:
    tricky = 'a"b\nc\\d'
    literal_backslash_n = "x\\ny"
    family = MetricFamily(
        name="streamhouse_escaped_labels",
        help="Escaped label values.",
        kind="gauge",
        samples=(
            Sample(1, {"value": tricky}),
            Sample(2, {"value": literal_backslash_n}),
        ),
    )

    parsed = parse(render([family]))

    assert parsed["streamhouse_escaped_labels"] == [
        ({"value": tricky}, 1.0),
        ({"value": literal_backslash_n}, 2.0),
    ]


@pytest.mark.parametrize(
    ("name", "kind"),
    [
        ("other_metric", "gauge"),
        ("streamhouse_", "gauge"),
        ("streamhouse_BadCase", "gauge"),
        ("streamhouse_bad-dash", "gauge"),
        ("streamhouse_missing_suffix", "counter"),
        ("streamhouse_ok_total", "histogram"),  # type: ignore[arg-type]
    ],
)
def test_a_bad_name_is_refused(name: str, kind: str) -> None:
    with pytest.raises(ValueError, match=r"metric|counter"):
        MetricFamily(name=name, help="bad", kind=kind, samples=())  # type: ignore[arg-type]


def test_a_bad_label_name_is_refused() -> None:
    with pytest.raises(ValueError, match="label"):
        Sample(1.0, {"bad-label": "x"})
    with pytest.raises(ValueError, match="label"):
        Sample(1.0, {"__reserved": "x"})
    with pytest.raises(ValueError, match="bool"):
        Sample(True)  # type: ignore[arg-type]


def test_histogram_quantile_interpolates_as_prometheus_does() -> None:
    buckets = [(0.1, 50.0), (0.5, 90.0), (1.0, 100.0), (math.inf, 100.0)]

    assert histogram_quantile(0.95, buckets) == pytest.approx(0.75)
    assert histogram_quantile(0.5, buckets) == pytest.approx(0.1)
    assert histogram_quantile(0.0, buckets) == pytest.approx(0.0)
    assert histogram_quantile(0.0, [(0.1, 0.0), (0.5, 10.0), (math.inf, 10.0)]) == pytest.approx(
        0.1
    )
    assert histogram_quantile(0.95, [(0.1, 10.0), (math.inf, 20.0)]) == pytest.approx(0.1)
    assert histogram_quantile(0.5, [(-1.0, 10.0), (1.0, 20.0), (math.inf, 20.0)]) == pytest.approx(
        -1.0
    )
    assert histogram_quantile(0.95, []) is None
    assert histogram_quantile(0.95, [(0.1, 0.0), (math.inf, 0.0)]) is None
    assert histogram_quantile(0.95, [(math.inf, 5.0)]) is None

    for bad_q in (-0.1, 1.1, math.nan):
        with pytest.raises(ValueError, match="quantile"):
            histogram_quantile(bad_q, buckets)


def test_sum_buckets_adds_the_series_of_every_route() -> None:
    text = (
        'streamhouse_api_request_duration_seconds_bucket{le="0.1",route="/me/data"} 30\n'
        'streamhouse_api_request_duration_seconds_bucket{le="0.5",route="/me/data"} 60\n'
        'streamhouse_api_request_duration_seconds_bucket{le="+Inf",route="/me/data"} 65\n'
        'streamhouse_api_request_duration_seconds_bucket{le="0.1",route="/me/sessions"} 20\n'
        'streamhouse_api_request_duration_seconds_bucket{le="0.5",route="/me/sessions"} 30\n'
        'streamhouse_api_request_duration_seconds_bucket{le="+Inf",route="/me/sessions"} 35\n'
        'streamhouse_api_request_duration_seconds_bucket{route="/me/sessions"} 999\n'
    )

    parsed = parse(text)

    assert sum_buckets(parsed, "streamhouse_api_request_duration_seconds") == [
        (0.1, 50.0),
        (0.5, 90.0),
        (math.inf, 100.0),
    ]
    assert sum_buckets(parsed, "streamhouse_missing") == []
