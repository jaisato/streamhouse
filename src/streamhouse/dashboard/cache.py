"""The dashboard's sources behind Streamlit's caches, and the one clock of its pages.

One DuckDB connection per process (:func:`connection`, ``st.cache_resource``), opened by
:func:`streamhouse.dashboard.duck.open_connection` as ``streamhouse dashboard serve`` opens its
own: the S3 secret, the memory limit of the settings and short network timeouts, so a store that
does not answer holds a page a few seconds, not minutes. Every query takes a cursor of it through
its gate (:class:`~streamhouse.dashboard.duck.QueryGate`), so the browser sessions' queries wait
their turn instead of sharing out its one memory limit. The settings and the control plane's
read-only client are one per process too: the client's builder warns about a missing token once,
not on every run of a page.

Each read keeps its answers for the time of its source (``st.cache_data``, at most
:data:`MAX_ENTRIES` answers each): Gold, rebuilt every hour, for :data:`GOLD_TTL_S`; the control
plane's health and the API's metrics for :data:`HEALTH_TTL_S`; the quality results, written once a
day, for :data:`QUALITY_TTL_S`. A read of Gold, of the quality results, of the control plane's
health or of the API's metrics that fails is not kept, nor is finding no quality results: the next
run of the page asks again. The
reads that depend on the time take it from :func:`now` when they run instead of as an argument, so
an answer is kept for its whole time: a window of the network ends when it was computed, and its
KPIs and its regions come from one read, with one ``now``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import duckdb
import pandas as pd  # type: ignore[import-untyped]  # no stubs in the dev group
import streamlit as st
from pydantic import SecretStr

from streamhouse.api.error_text import log_fields
from streamhouse.config import DashboardSettings, S3Settings
from streamhouse.dashboard import duck
from streamhouse.dashboard.data import GoldReader, NetworkKpis
from streamhouse.dashboard.health import (
    ApiOverview,
    HealthSnapshot,
    metrics_token,
    platform_health,
    read_only_client,
)
from streamhouse.dashboard.health import (
    api_overview as read_api_overview,
)
from streamhouse.dashboard.quality import QualitySnapshot, QualityUnreadable, latest_run
from streamhouse.lakehouse.duck import DuckDBSetupError
from streamhouse.logging import get_logger
from streamhouse.orchestration.alerts import AlertThresholds
from streamhouse.orchestration.control_client import ControlClient

_log = get_logger(__name__)

#: Seconds each source's answers are kept. The health's are 10: a driver that stops shows on its
#: page within about 11 s, those 10 and the call that fails.
GOLD_TTL_S = 300
HEALTH_TTL_S = 10
QUALITY_TTL_S = 3600
#: Answers kept per read: one per combination of its arguments (days, region, charge point...).
MAX_ENTRIES = 64
#: The most sessions a table shows; :func:`sessions` asks for one more, to know there are more.
SESSIONS_SHOWN = 500
#: The days, today included, the quality page looks back for a day with results.
QUALITY_LOOKBACK_DAYS = 7

_GOLD_SPINNER = "Leyendo Gold…"


def now() -> datetime:
    """The current instant, aware and in UTC: the one clock of the pages, which tests replace."""
    return datetime.now(UTC)


@st.cache_resource(show_spinner=False)
def dashboard_settings() -> DashboardSettings:
    """The dashboard's settings, read from the environment once per process."""
    return DashboardSettings()


@st.cache_resource(show_spinner=False)
def s3_settings() -> S3Settings:
    """The store's settings: its endpoint and credentials, and the buckets of the default roots."""
    return S3Settings()


@st.cache_resource(show_spinner="Conectando con el almacén…")
def connection() -> duck.QueryGate:
    """The process's one connection (:func:`streamhouse.dashboard.duck.open_connection`) behind
    its gate; a failure is not kept.

    The gate is all the reads get of it: every query of every browser session takes one of the
    ``max_concurrent_queries`` slots of the settings for as long as its cursor is open, and waits
    its turn, up to :data:`~streamhouse.dashboard.duck.QUERY_WAIT_S`, when they are all taken.
    A :class:`~streamhouse.lakehouse.duck.DuckDBSetupError` if it cannot be set up, DuckDB's own
    error if it refuses the memory limit, a ``ValidationError`` if the settings are not valid.
    """
    settings = dashboard_settings()
    return duck.QueryGate(
        duck.open_connection(settings, s3_settings()),
        settings.max_concurrent_queries,
        wait_s=duck.QUERY_WAIT_S,
    )


@st.cache_resource(show_spinner=False)
def control_client() -> ControlClient | None:
    """The control plane's read-only client, or ``None`` if it is not configured (see
    :func:`~streamhouse.dashboard.health.read_only_client`, which says so in the log)."""
    return read_only_client()


@st.cache_resource(show_spinner=False)
def api_metrics_token() -> SecretStr | None:
    """The API's ``/metrics`` bearer token, read and validated once per process."""
    return metrics_token()


@st.cache_resource(show_spinner=False)
def alert_thresholds() -> AlertThresholds:
    """The alert thresholds shared with the ``streaming_health`` DAG, read once per process."""
    return AlertThresholds.from_env()


def _gold() -> GoldReader:
    return GoldReader(connection, dashboard_settings().resolved_gold_uri(s3_settings()))


# --- Gold --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class NetworkWindow:
    """The network over ``[since, until)``: its KPIs and the same sessions per region."""

    since: datetime
    until: datetime
    kpis: NetworkKpis
    by_region: pd.DataFrame


@st.cache_data(ttl=GOLD_TTL_S, max_entries=MAX_ENTRIES, show_spinner=_GOLD_SPINNER)
def network(window_hours: int) -> NetworkWindow:
    """The network over the ``window_hours`` hours up to :func:`now`, asked once for both reads.

    The KPIs and the regions are of the very same window: they add up to the same sessions.
    """
    until = now()
    window = timedelta(hours=window_hours)
    reader = _gold()
    return NetworkWindow(
        since=until - window,
        until=until,
        kpis=reader.network_kpis(until, window),
        by_region=reader.network_by_region(until, window),
    )


@st.cache_data(ttl=GOLD_TTL_S, max_entries=MAX_ENTRIES, show_spinner=_GOLD_SPINNER)
def sessions_by_region(start: date, end: date) -> pd.DataFrame:
    """The sessions and their energy per region over the UTC days ``start`` to ``end``."""
    return _gold().sessions_by_region(start, end)


@st.cache_data(ttl=GOLD_TTL_S, max_entries=MAX_ENTRIES, show_spinner=_GOLD_SPINNER)
def charge_point_ids() -> list[str]:
    """The natural id of every charge point, in order."""
    return _gold().charge_point_ids()


@st.cache_data(ttl=GOLD_TTL_S, max_entries=MAX_ENTRIES, show_spinner=_GOLD_SPINNER)
def charge_point_energy(cp_id: str, start: date, end: date) -> pd.DataFrame:
    """The energy of the charge point ``cp_id`` per UTC hour of the days ``start`` to ``end``."""
    return _gold().charge_point_energy(cp_id, start, end)


@st.cache_data(ttl=GOLD_TTL_S, max_entries=MAX_ENTRIES, show_spinner=_GOLD_SPINNER)
def sessions(
    start: date, end: date, region: str | None, charge_point_id: str | None
) -> pd.DataFrame:
    """The newest sessions of the days, of ``region`` and ``charge_point_id`` unless ``None``.

    At most :data:`SESSIONS_SHOWN` plus one: a page shows the first :data:`SESSIONS_SHOWN`, and
    one more row says that there are more than it shows.
    """
    return _gold().sessions(
        start, end, region, limit=SESSIONS_SHOWN + 1, charge_point_id=charge_point_id
    )


@st.cache_data(ttl=GOLD_TTL_S, max_entries=MAX_ENTRIES, show_spinner=_GOLD_SPINNER)
def gold_last_update() -> datetime | None:
    """When a session last changed in Gold; ``None`` if it holds none.

    The age of Gold is :func:`now` minus this, which a page works out on every run: the age keeps
    growing while this answer is kept, instead of standing still for :data:`GOLD_TTL_S`.
    """
    at = now()
    age = _gold().gold_age(at)
    return None if age is None else at - age


# --- quality and health ------------------------------------------------------------------------


class _NoQualityResults(Exception):
    """No day of the window has quality results: raised, so the cache keeps nothing."""


@st.cache_data(
    ttl=QUALITY_TTL_S,
    max_entries=MAX_ENTRIES,
    show_spinner="Leyendo los resultados de calidad…",
)
def quality_results(today: date) -> QualitySnapshot:
    """The latest day with quality results within :data:`QUALITY_LOOKBACK_DAYS` up to ``today``.

    ``today`` is an argument so a new day is asked for at once, not an hour later. Without such a
    day it raises instead of answering, as ``st.cache_data`` keeps no exception: the next run asks
    again (:func:`quality_snapshot` makes it ``None``). A
    :class:`~streamhouse.dashboard.quality.QualityUnreadable` if the store cannot be read or the
    connection cannot be set up (as :class:`GoldReader` does for Gold).
    """
    root = dashboard_settings().resolved_quality_uri(s3_settings())
    try:
        con = connection()
    except (DuckDBSetupError, duckdb.Error) as error:
        # As GoldReader logs the same failure, and the reads of the quality artefacts theirs:
        # what failed, without where (a setup error gives the type of DuckDB's error, as cause).
        _log.warning("dashboard_quality_unreadable", **log_fields(error, root))
        raise QualityUnreadable(type(error).__name__) from None
    snapshot = latest_run(con, root, today, lookback_days=QUALITY_LOOKBACK_DAYS)
    if snapshot is None:
        raise _NoQualityResults
    return snapshot


def quality_snapshot(today: date) -> QualitySnapshot | None:
    """:func:`quality_results`, kept for its hour; ``None``, never kept, without results.

    Until the first validation writes its results the page asks again on every run, up to
    :data:`QUALITY_LOOKBACK_DAYS` listings of the store, so they show as soon as they are there.
    """
    try:
        return quality_results(today)
    except _NoQualityResults:
        return None


class _ControlPlaneFailed(Exception):
    """Raised so ``st.cache_data`` never caches a failed ``/health`` call."""

    def __init__(self, snapshot: HealthSnapshot) -> None:
        super().__init__()
        self.snapshot = snapshot


@st.cache_data(
    ttl=HEALTH_TTL_S,
    max_entries=MAX_ENTRIES,
    show_spinner="Consultando el plano de control…",
)
def control_plane_health() -> HealthSnapshot | None:
    """``GET /health`` of the control plane; raises :class:`_ControlPlaneFailed` on failure so it is
    not kept in ``st.cache_data``."""
    client = control_client()
    if client is None:
        return None
    snapshot = platform_health(client)
    if snapshot.error is not None:
        raise _ControlPlaneFailed(snapshot)
    return snapshot


def health_snapshot() -> HealthSnapshot | None:
    """:func:`control_plane_health`, kept for :data:`HEALTH_TTL_S` when reachable; failures are not
    cached."""
    try:
        return control_plane_health()
    except _ControlPlaneFailed as failed:
        return failed.snapshot


class _ApiOverviewFailed(Exception):
    """Raised so ``st.cache_data`` never caches a failed API ``/metrics`` call."""

    def __init__(self, overview: ApiOverview) -> None:
        super().__init__()
        self.overview = overview


@st.cache_data(
    ttl=HEALTH_TTL_S,
    max_entries=MAX_ENTRIES,
    show_spinner="Consultando las métricas de la API…",
)
def api_overview() -> ApiOverview | None:
    """API ``/ready`` and ``/metrics``; ``None`` without token; raises on failure."""
    token = api_metrics_token()
    if token is None:
        return None
    overview = read_api_overview(dashboard_settings().api_url, token)
    if overview.error is not None:
        raise _ApiOverviewFailed(overview)
    return overview


def api_snapshot() -> ApiOverview | None:
    """:func:`api_overview`, kept for :data:`HEALTH_TTL_S` when readable; failures are uncached."""
    try:
        return api_overview()
    except _ApiOverviewFailed as failed:
        return failed.overview
