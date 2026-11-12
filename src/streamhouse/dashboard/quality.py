"""What the dashboard reads of the data quality checks: the latest day's suites and Art. 10 report.

``streamhouse quality`` writes, under the quality root (``s3://<quality bucket>`` in the stack)::

    gx/results/date=<D>/<suite>.json   one per suite: ``suite``, ``layer`` and ``results``, the
                                       outcome of its rows and of its profile
    art10/date=<D>/report.json         ``status`` and ``metrics`` of the day's Art. 10 report

:func:`latest_run` looks for the most recent day with a readable suite, from ``today`` back, and
takes that same day's report if there is one. The suites are listed and the files read by DuckDB
(``glob`` and ``read_text``), so a local directory and an ``s3://`` root, on a connection set up
for the store, read alike; the report is read without being listed, as an object store's
``glob`` of an exact key finds it even when it is not there. A file that is not there when it is
read (no row locally, the store's 404) is left out quietly. The paths are always parameters
(``?``), never SQL text. Both take ``[``,
``*`` and ``?`` for a pattern, so a root that holds one is refused before any query (a
:class:`ValueError`): left alone, a root such as ``q*``, ``q?`` or ``q[1]`` would list the
root itself and its siblings (``q1``, ``qa``...), so it could read the results of another root.
The dashboard's settings already refuse such a root when it starts; the check here holds for any
other caller.
The JSON is parsed here, once the query that read it has given its cursor (and, in the app, its
slot of the connection's gate) back. A file that is not UTF-8, not JSON or not of the expected
shape is left out with a warning that names it (its name alone, never the root): it never takes
the page down. A store that cannot be listed or read is a :class:`QualityUnreadable`, and so is a
query that finds no slot of the gate within its wait.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import duckdb

from streamhouse.api.error_text import log_fields
from streamhouse.dashboard.duck import Cursors, QueryWaitTimeout
from streamhouse.lakehouse.duck import NOT_FOUND
from streamhouse.logging import get_logger

_log = get_logger(__name__)

#: The layers in the order ``quality validate`` runs them: the suites are shown in this order.
LAYER_ORDER = ("bronze", "silver", "aggregates", "gold")

_LIST = "SELECT file FROM glob(?) ORDER BY file"
_READ = "SELECT content FROM read_text(?)"
#: What glob (and read_text) take for a pattern: a root holding one would list the root itself and
#: its siblings (``q1``, ``qa``...), and read another root's results.
_WILDCARDS = "[*?"


class QualityUnreadable(Exception):
    """The quality artefacts could not be listed or read: the store refused, or is not there.

    The text is fixed, so a page can show it as it is: it never names the root, nor repeats
    DuckDB's text, which can quote the store's answer. ``cause`` is the type name of the error.
    """

    MESSAGE = "No se han podido leer los resultados de calidad."

    def __init__(self, cause: str) -> None:
        super().__init__(self.MESSAGE)
        self.cause = cause


@dataclass(frozen=True)
class SuiteRow:
    """A suite of the day: its rows and its profile together.

    ``success`` is Great Expectations' for both (a warning alone makes it ``False``), and the
    failures by severity are the sum of the two.
    """

    suite: str
    layer: str
    success: bool
    critical_failures: int
    warning_failures: int


@dataclass(frozen=True)
class QualitySnapshot:
    """The latest ``day`` with results: its suites in layer order, and its Art. 10 report.

    ``art10_status`` is ``pass``, ``breach`` or ``insufficient_data``, and ``art10_metrics`` each
    metric as the report has it (``name``, ``value``, ``threshold``, ``status``, ``detail``);
    ``None`` and empty without a readable report of that day.
    """

    day: date
    suites: tuple[SuiteRow, ...]
    art10_status: str | None
    art10_metrics: tuple[dict[str, Any], ...]


def latest_run(
    con: Cursors, quality_uri: str, today: date, lookback_days: int = 7
) -> QualitySnapshot | None:
    """The most recent of ``today`` and the ``lookback_days - 1`` days before it with a suite.

    ``con`` is the process's one connection, set up for where the artefacts are; each query takes
    a cursor of it (in the app, through its gate, with a slot). ``None`` if no day of the window
    has a readable suite. A ``quality_uri`` that is blank or holds ``[``, ``*`` or ``?`` is a
    :class:`ValueError`, before any query.
    """
    root = quality_uri.strip().rstrip("/")
    if not root:
        raise ValueError("quality_uri must name the root of the quality artefacts")
    if any(char in root for char in _WILDCARDS):
        raise ValueError("quality_uri must not hold [, * or ?: glob would read it as a pattern")
    if lookback_days < 1:
        raise ValueError("lookback_days must be at least 1")
    for back in range(lookback_days):
        day = today - timedelta(days=back)
        files = _list(con, root, f"{root}/gx/results/date={day.isoformat()}/*.json")
        suites = [row for file in files if (row := _suite(con, root, day, file)) is not None]
        if suites:
            report = f"{root}/art10/date={day.isoformat()}/report.json"
            status, metrics = _art10(con, root, day, report)
            return QualitySnapshot(day, _in_layer_order(suites), status, metrics)
    return None


def _in_layer_order(suites: Sequence[SuiteRow]) -> tuple[SuiteRow, ...]:
    """By layer as :data:`LAYER_ORDER` has them (a layer it does not know last), then by name."""
    rank = {layer: index for index, layer in enumerate(LAYER_ORDER)}
    return tuple(sorted(suites, key=lambda row: (rank.get(row.layer, len(rank)), row.suite)))


def _suite(con: Cursors, root: str, day: date, file: str) -> SuiteRow | None:
    document = _json(con, root, day, file)
    if document is None:
        return None
    row = _suite_row(document)
    if row is None:
        _skipped(day, file, "unexpected_shape")
    return row


def _suite_row(document: object) -> SuiteRow | None:
    """The suite of a document of ``quality validate``; ``None`` if it is not of that shape."""
    if not isinstance(document, dict):
        return None
    suite, layer, results = document.get("suite"), document.get("layer"), document.get("results")
    if not isinstance(suite, str) or not isinstance(layer, str):
        return None
    if not isinstance(results, list) or not results:
        return None
    if not all(_is_result(result) for result in results):
        return None
    return SuiteRow(
        suite=suite,
        layer=layer,
        success=all(result["success"] for result in results),
        critical_failures=sum(result["critical_failures"] for result in results),
        warning_failures=sum(result["warning_failures"] for result in results),
    )


def _is_result(result: object) -> bool:
    return (
        isinstance(result, dict)
        and isinstance(result.get("success"), bool)
        and _is_count(result.get("critical_failures"))
        and _is_count(result.get("warning_failures"))
    )


def _is_count(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _art10(
    con: Cursors, root: str, day: date, path: str
) -> tuple[str | None, tuple[dict[str, Any], ...]]:
    """``status`` and ``metrics`` of the day's report; ``None`` and empty without a readable one.

    It is read without listing it first: an object store's ``glob`` of an exact key finds it
    whether or not it is there, so only the read can say that it is not.
    """
    document = _json(con, root, day, path)
    if document is None:
        return None, ()
    status = document.get("status") if isinstance(document, dict) else None
    metrics = document.get("metrics") if isinstance(document, dict) else None
    if not isinstance(status, str) or not isinstance(metrics, list):
        _skipped(day, path, "unexpected_shape")
        return None, ()
    if not all(isinstance(metric, dict) for metric in metrics):
        _skipped(day, path, "unexpected_shape")
        return None, ()
    return status, tuple(metrics)


def _json(con: Cursors, root: str, day: date, file: str) -> object | None:
    """The parsed content of ``file``; ``None`` if it is gone, or (with a warning) not JSON."""
    content = _content(con, root, day, file)
    if content is None:
        return None
    try:
        document: object = json.loads(content)
    except (ValueError, RecursionError):
        _skipped(day, file, "not_json")
        return None
    return document


def _list(con: Cursors, root: str, pattern: str) -> list[str]:
    """The files that match ``pattern``, in order; none if nothing matches."""
    try:
        return [str(file) for (file,) in _query(con, _LIST, pattern)]
    except duckdb.Error as error:
        raise _unreadable(error, root) from None


def _content(con: Cursors, root: str, day: date, file: str) -> str | None:
    """The text of ``file``; ``None`` if it is not there, or (with a warning) not UTF-8.

    Not there is no row on a local file system and the store's 404 on an object store, the same
    answers the reads of the Delta logs take for "does not exist"
    (:data:`~streamhouse.lakehouse.duck.NOT_FOUND`); any other refusal of the store is a
    :class:`QualityUnreadable`.
    """
    try:
        rows = _query(con, _READ, file)
    except duckdb.InvalidInputException:  # read_text's answer to a file that is not UTF-8
        _skipped(day, file, "not_utf8")
        return None
    except duckdb.IOException as error:
        if NOT_FOUND.search(str(error)):
            return None
        raise _unreadable(error, root) from None
    except duckdb.Error as error:
        raise _unreadable(error, root) from None
    return str(rows[0][0]) if rows else None


def _query(con: Cursors, sql: str, parameter: str) -> list[tuple[Any, ...]]:
    try:
        with con.cursor() as cursor:
            return cursor.execute(sql, [parameter]).fetchall()
    except QueryWaitTimeout as timeout:
        # The store was not asked: the other queries kept every slot of the connection.
        _log.warning("dashboard_query_wait_timeout", source="quality", waited_s=timeout.waited_s)
        raise QualityUnreadable(type(timeout).__name__) from None


def _unreadable(error: duckdb.Error, root: str) -> QualityUnreadable:
    # What failed, without where, as Gold's reads log it: log_fields takes out the root and any
    # other place DuckDB's text names (a file, the store's URL).
    _log.warning("dashboard_quality_unreadable", **log_fields(error, root))
    return QualityUnreadable(type(error).__name__)


def _skipped(day: date, file: str, reason: str) -> None:
    _log.warning(
        "dashboard_quality_file_skipped",
        day=day.isoformat(),
        file=file.rsplit("/", 1)[-1],
        reason=reason,
    )
