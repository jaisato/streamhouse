"""The six pages as Streamlit runs them (``AppTest`` of ``app.py``), over the session's Gold build.

An ``AppTest`` starts a runner of its own, so each test starts one and switches between pages
within it: the cases that can share a runner do. The dashboard's clock is fixed at 2026-11-03
00:00 UTC, the end of the fixtures' busiest day, and the reader of ``conftest.py`` answers the
same questions to compare with. The control plane and the API are the stub server; a store that
fails is a port nobody listens on, or a server that accepts and never answers. The secrets are
made per run and looked for in every element of the pages.
"""

from __future__ import annotations

import json
import secrets
import shutil
import socket
import threading
import time
import warnings
from collections.abc import Iterator
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pyarrow as pa
import pytest
import streamlit as st
from streamlit.commands.page_config import _get_favicon_string
from streamlit.testing.v1 import AppTest
from structlog.testing import capture_logs

from streamhouse.dashboard import cache, views
from streamhouse.dashboard.api_client import MASKED_KEY, ApiUnreachable, masked_curl
from streamhouse.dashboard.data import GoldReader, GoldUnreadable
from streamhouse.dashboard.health import NOT_CONFIGURED, UNKNOWN_NAME, UNREACHABLE
from streamhouse.dashboard.quality import QualityUnreadable, latest_run
from streamhouse.lakehouse import duck as lakehouse_duck
from streamhouse.lakehouse.duck import DuckDBSetupError
from streamhouse.orchestration.alerts import API_METRICS_TOKEN_ENV
from streamhouse.orchestration.control_client import CONTROL_READ_TOKEN_ENV, CONTROL_URL_ENV
from tests.unit.conftest import Gold
from tests.unit.dashboard.test_health import FIXED_API_METRICS
from tests.unit.dashboard.test_quality import write_report, write_suite
from tests.unit.orchestration.stub_server import Stub, running_stub

APP = Path(cache.__file__).parent / "app.py"
NOW = datetime(2026, 11, 3, tzinfo=UTC)
TODAY = NOW.date()
DAY = date(2026, 11, 2)
#: The page files, as ``switch_page`` takes them, and their titles.
NETWORK = "screens/network.py"
CHARGE_POINT = "screens/charge_point.py"
SESSIONS = "screens/sessions.py"
QUALITY = "screens/quality.py"
HEALTH = "screens/health.py"
PORTABILITY = "screens/portability.py"
TITLES = {
    NETWORK: "Red",
    CHARGE_POINT: "Punto de carga",
    SESSIONS: "Sesiones",
    QUALITY: "Calidad",
    HEALTH: "Salud",
    PORTABILITY: "Portabilidad",
}
DEMO_KEY_ENV = "STREAMHOUSE_DASHBOARD_DEMO_API_KEY"
API_URL_ENV = "STREAMHOUSE_DASHBOARD_API_URL"
GOLD_URI_ENV = "STREAMHOUSE_DASHBOARD_GOLD_URI"
QUALITY_URI_ENV = "STREAMHOUSE_DASHBOARD_QUALITY_URI"
#: Days without a session in the fixtures.
QUIET_DAYS = (date(2026, 10, 1), date(2026, 10, 2))


@pytest.fixture(autouse=True)
def _caches_of_this_test_only() -> Iterator[None]:
    """Streamlit's caches belong to the process: each test starts and leaves them empty."""
    st.cache_data.clear()
    st.cache_resource.clear()
    yield
    st.cache_data.clear()
    st.cache_resource.clear()


@pytest.fixture
def quality_root(tmp_path: Path) -> Path:
    root = tmp_path / "quality"
    root.mkdir()
    return root


@pytest.fixture
def api_stub() -> Iterator[Stub]:
    with running_stub() as state:
        yield state


@pytest.fixture
def dashboard(built: Gold, quality_root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The dashboard over the Gold build and an empty quality root, with its clock at NOW."""
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "http://127.0.0.1:1")  # nobody listens
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(10))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(20))
    monkeypatch.setenv(GOLD_URI_ENV, str(built.root))
    monkeypatch.setenv(QUALITY_URI_ENV, str(quality_root))
    monkeypatch.setattr(cache, "now", lambda: NOW)


@pytest.fixture
def silent_store() -> Iterator[str]:
    """The URL of a server that accepts every connection and never answers."""
    server = socket.create_server(("127.0.0.1", 0))
    server.settimeout(0.05)
    held: list[socket.socket] = []
    done = threading.Event()

    def accept() -> None:
        while not done.is_set():
            try:
                connection, _ = server.accept()
            except TimeoutError:
                continue
            held.append(connection)

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.getsockname()[1]}"
    done.set()
    thread.join()
    for connection in held:
        connection.close()
    server.close()


def started(timeout: float = 30) -> AppTest:
    """The app after its first run, on its default page."""
    app = AppTest.from_file(APP, default_timeout=timeout).run()
    assert not app.exception, app.exception
    return app


def opened(app: AppTest, page: str) -> AppTest:
    """``app`` switched to ``page`` and run: no exception, and the page's title."""
    app.switch_page(page).run()
    assert not app.exception, app.exception
    assert app.title.values == [TITLES[page]]
    return app


def page_text(app: AppTest) -> str:
    """Every element of the page as its message, what the browser would receive, in protobuf's
    text format: quotes and what is not ASCII come escaped, so it is searched for letters, digits
    and ``_`` only, which is what the secrets of these tests are made of."""
    return "\n".join(str(node.proto) for node in app.main)


def metrics(app: AppTest) -> dict[str, str]:
    return {metric.label: metric.value for metric in app.metric}


def charts(app: AppTest) -> list[Any]:
    return list(app.get("vega_lite_chart"))


def drawn(app: AppTest) -> dict[str, tuple[dict[str, Any], pd.DataFrame]]:
    """Each chart of the page by the field of its x axis: that axis as Vega-Lite is told to draw
    it, and the rows the chart draws (the one dataset it is sent)."""
    found = {}
    for chart in charts(app):
        (dataset,) = chart.proto.datasets
        axis = json.loads(chart.proto.spec)["encoding"]["x"]
        found[axis["field"]] = (axis, pa.ipc.open_stream(dataset.data.data).read_pandas())
    return found


def _query(*, healthy: bool, message: str = "Waiting for next trigger") -> dict[str, Any]:
    """A query as ``GET /health`` of the control plane reports it, ``message`` its status."""
    return {
        "healthy": healthy,
        "active": True,
        "last_progress": {
            "at": "2026-11-02T23:59:30+00:00",
            "batch_id": 7,
            "input_rows": 40,
            "batch_duration_ms": 800,
            "max_offsets_behind_latest": 0 if healthy else 1200,
            "healthy": healthy,
        },
        "status": {"message": message},
    }


# --- every page --------------------------------------------------------------------------------


@pytest.mark.usefixtures("dashboard")
def test_the_app_runs_and_opens_each_of_its_six_pages_without_an_exception() -> None:
    with capture_logs() as logs:
        app = started()
        assert app.title.values == ["Red"]  # the default page
        for page in TITLES:
            opened(app, page)
            if page == QUALITY:
                assert app.info.values == ["Sin resultados de calidad en los últimos 7 días"]
            elif page == HEALTH:
                assert app.warning.values == [NOT_CONFIGURED]
            elif page == PORTABILITY:
                assert app.warning.values == ["Clave de demo sin configurar"]
        # Again once the health's answer is gone, as it is after its 10 s: the client is asked.
        cache.control_plane_health.clear()
        opened(app, HEALTH)
        assert app.warning.values == [NOT_CONFIGURED]

    # The control plane's client is built once per process, not on every run of the page.
    unconfigured = [log for log in logs if log["event"] == "dashboard_control_plane_not_configured"]
    assert unconfigured == [
        {
            "event": "dashboard_control_plane_not_configured",
            "missing": CONTROL_READ_TOKEN_ENV,
            "log_level": "warning",
        }
    ]


def test_the_favicon_is_an_emoji_the_browser_draws_without_asking_anyone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Without one, the browser takes each page's icon, and a `:material/…:` icon becomes an
    # address of fonts.gstatic.com: every visit would tell a third party who looks. An emoji
    # reaches the browser as `emoji:<it>`, which it draws as an SVG of a `data:` URI.
    configs: list[dict[str, Any]] = []
    set_page_config = st.set_page_config

    def recorded(**config: Any) -> None:
        configs.append(config)
        set_page_config(**config)

    monkeypatch.setattr(st, "set_page_config", recorded)

    started()

    [config] = configs
    assert config["page_title"] == "streamhouse"
    assert _get_favicon_string(config["page_icon"]) == f"emoji:{config['page_icon']}"


def test_each_page_has_its_route_in_spanish_and_the_first_is_the_root(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pages: list[tuple[str, str | None, str]] = []
    make_page = st.Page

    def recorded(*args: Any, **kwargs: Any) -> st.Page:
        page = make_page(*args, **kwargs)
        pages.append((kwargs["title"], kwargs.get("url_path"), page.url_path))
        return page

    monkeypatch.setattr(st, "Page", recorded)

    started()

    # The default page is served at the root: its ``url_path`` is empty, whatever it is given.
    # ``/red`` is not a route (Streamlit says "page not found" and opens Red). None is
    # /quality/, which is left to whatever serves the Data Docs.
    assert pages == [
        ("Red", "red", ""),
        ("Punto de carga", "punto-de-carga", "punto-de-carga"),
        ("Sesiones", "sesiones", "sesiones"),
        ("Calidad", "calidad", "calidad"),
        ("Salud", "salud", "salud"),
        ("Portabilidad", "portabilidad", "portabilidad"),
    ]


# --- Gold --------------------------------------------------------------------------------------


@pytest.mark.usefixtures("dashboard")
def test_the_network_page_shows_the_kpis_of_the_window_and_the_regions_of_its_days(
    reader: GoldReader,
) -> None:
    app = started()  # the default page

    # The last 24 hours up to 2026-11-03 00:00 are 2026-11-02 (tests of the reader).
    assert metrics(app) == {
        "Sesiones": "11",
        "Energía (kWh)": "17.640",
        "Ingresos con IVA": "7.36",
        "Puntos de carga activos": "9",
    }
    pd.testing.assert_frame_equal(
        app.dataframe[0].value, reader.network_by_region(NOW, timedelta(days=1))
    )
    assert len(charts(app)) == 1
    assert app.caption.values == ["Del 02/11/2026 00:00 al 03/11/2026 00:00 (UTC)."]

    app.radio(key="network_window").set_value("Últimos 7 días").run()

    week = reader.network_kpis(NOW, timedelta(days=7))
    assert metrics(app) == {
        "Sesiones": str(week.sessions),
        "Energía (kWh)": str(week.energy_kwh),
        "Ingresos con IVA": str(week.revenue_eur),
        "Puntos de carga activos": str(week.active_charge_points),
    }
    assert week.sessions > 11
    pd.testing.assert_frame_equal(
        app.dataframe[0].value, reader.network_by_region(NOW, timedelta(days=7))
    )
    assert app.caption.values == ["Del 27/10/2026 00:00 al 03/11/2026 00:00 (UTC)."]


@pytest.mark.usefixtures("dashboard")
def test_the_regions_of_the_network_page_add_up_to_its_kpis_at_any_hour(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A window of 24 hours that does not end at midnight touches two days.
    monkeypatch.setattr(cache, "now", lambda: datetime(2026, 11, 2, 15, tzinfo=UTC))
    app = started()

    assert (metrics(app)["Sesiones"], metrics(app)["Energía (kWh)"]) == ("10", "13.320")
    regions = app.dataframe[0].value
    assert (regions["sessions"].sum(), regions["energy_kwh"].sum()) == (10, pytest.approx(13.32))
    assert app.caption.values == ["Del 01/11/2026 15:00 al 02/11/2026 15:00 (UTC)."]

    monkeypatch.setattr(cache, "now", lambda: datetime(2026, 11, 3, 12, tzinfo=UTC))
    cache.network.clear()  # as when its five minutes are over
    app.run()

    assert (metrics(app)["Sesiones"], metrics(app)["Energía (kWh)"]) == ("9", "12.960")
    regions = app.dataframe[0].value
    assert (regions["sessions"].sum(), regions["energy_kwh"].sum()) == (9, pytest.approx(12.96))

    # A window without sessions: zeros, and no table.
    monkeypatch.setattr(cache, "now", lambda: datetime(2026, 10, 2, tzinfo=UTC))
    cache.network.clear()
    app.run()

    assert metrics(app)["Sesiones"] == "0"
    assert app.info.values == ["Sin sesiones en la ventana."]
    assert not app.dataframe


@pytest.mark.usefixtures("dashboard")
def test_the_charge_point_page_shows_the_energy_per_hour_and_the_sessions_of_the_point(
    reader: GoldReader,
) -> None:
    app = opened(started(), CHARGE_POINT)
    assert app.selectbox[0].options == reader.charge_point_ids()

    app.selectbox[0].select("CP-ES-BIO-0003")
    app.date_input(key="charge_point_days").set_value((DAY, DAY)).run()

    energy = reader.charge_point_energy("CP-ES-BIO-0003", DAY, DAY)
    sessions = reader.sessions(DAY, DAY, None, charge_point_id="CP-ES-BIO-0003")
    assert [metric.label for metric in app.metric] == ["Energía de esos días (kWh)"]
    assert float(app.metric[0].value) == pytest.approx(energy["energy_kwh"].sum())
    assert len(charts(app)) == 1
    shown = app.dataframe[0].value
    assert list(shown["session_id"]) == list(sessions["session_id"])
    assert set(shown["charge_point_id"]) == {"CP-ES-BIO-0003"}
    assert len(shown) == 2

    # Days without readings nor sessions of the point.
    app.date_input(key="charge_point_days").set_value(QUIET_DAYS).run()

    assert app.info.values == [
        "Sin lecturas de este punto en esos días.",
        "Sin sesiones en esos días.",
    ]
    assert float(app.metric[0].value) == 0
    assert not charts(app)
    assert not app.dataframe


@pytest.mark.usefixtures("dashboard")
def test_the_sessions_page_filters_by_region_shows_no_driver_and_says_when_it_hits_the_cap(
    reader: GoldReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    limits: list[int] = []
    sessions = GoldReader.sessions

    def recorded(self: GoldReader, *args: Any, **kwargs: Any) -> pd.DataFrame:
        if "limit" in kwargs:  # the dashboard's calls; the reference's below keep the default
            limits.append(kwargs["limit"])
        return sessions(self, *args, **kwargs)

    monkeypatch.setattr(GoldReader, "sessions", recorded)
    app = opened(started(), SESSIONS)
    # The default days are the seven up to today: the fixtures' three are among them.
    assert app.date_input(key="sessions_days").value == (TODAY - timedelta(days=6), TODAY)

    app.selectbox[0].select("MAD").run()

    shown = app.dataframe[0].value
    mad = reader.sessions(TODAY - timedelta(days=6), TODAY, "MAD")
    assert not shown.empty
    assert set(shown["region"]) == {"MAD"}
    assert list(shown["session_id"]) == list(mad["session_id"])
    assert [column for column in shown.columns if "driver" in str(column)] == []
    assert len(charts(app)) == 2  # the distributions of the duration and of the energy
    assert app.caption.values == [views.DISTRIBUTION_NOTE]

    # The query asks for one row more than the table shows.
    assert limits == [cache.SESSIONS_SHOWN + 1] * 2  # all the regions, then MAD's

    # Past the cap, the newest rows and a line that says so.
    monkeypatch.setattr(cache, "SESSIONS_SHOWN", 3)
    cache.sessions.clear()
    limits.clear()
    app.selectbox[0].select(views.ALL_REGIONS).run()

    every = reader.sessions(TODAY - timedelta(days=6), TODAY, None)
    assert limits == [4]
    assert list(app.dataframe[0].value["session_id"]) == list(every["session_id"][:3])
    assert app.caption.values == [
        "Hay más sesiones en esos días: se muestran las 3 más recientes.",
        views.DISTRIBUTION_NOTE,
    ]

    # Days without sessions: only "all the regions" to choose, and no table nor distribution.
    app.date_input(key="sessions_days").set_value(QUIET_DAYS).run()

    assert app.selectbox[0].options == [views.ALL_REGIONS]
    assert app.info.values == ["Sin sesiones en esos días."]
    assert not app.dataframe
    assert not charts(app)

    # While only the first day of the range is chosen, the page waits for the last one.
    app.date_input(key="sessions_days").set_value((DAY,)).run()

    assert app.info.values == ["Elige también el último día."]
    assert not app.dataframe
    assert not app.exception


@pytest.mark.usefixtures("dashboard")
def test_the_sessions_page_draws_no_distribution_of_a_value_no_row_of_its_table_has(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Sessions still open have neither a duration nor a receipt: an empty chart would be drawn,
    # and altair would leave a warning in the log.
    sessions = GoldReader.sessions

    def without_energy(self: GoldReader, *args: Any, **kwargs: Any) -> pd.DataFrame:
        return sessions(self, *args, **kwargs).assign(energy_kwh=None)

    monkeypatch.setattr(GoldReader, "sessions", without_energy)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        app = opened(started(), SESSIONS)

    assert not app.dataframe[0].value.empty
    assert len(charts(app)) == 1  # the duration's
    assert app.caption.values == [
        "Energía (kWh): ninguna sesión de la tabla lo tiene.",
        views.DISTRIBUTION_NOTE,
    ]


@pytest.mark.usefixtures("dashboard")
def test_the_sessions_page_draws_each_interval_of_a_narrow_range_as_a_category_of_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Energies of 0.001 to 0.009 kWh: named with one decimal, the ten intervals were all 0.0-0.0,
    # one category of the chart, and it drew them as a single bar.
    sessions = GoldReader.sessions

    def narrow_energy(self: GoldReader, *args: Any, **kwargs: Any) -> pd.DataFrame:
        frame = sessions(self, *args, **kwargs)
        return frame.assign(energy_kwh=[(row % 9 + 1) / 1000 for row in range(len(frame))])

    monkeypatch.setattr(GoldReader, "sessions", narrow_energy)
    app = opened(started(), SESSIONS)

    table = app.dataframe[0].value
    assert len(table) >= 9  # each energy from 0.001 to 0.009 is in the table
    axis, rows = drawn(app)["Energía (kWh)"]
    assert axis["sort"] is None  # the order of the rows, which is the intervals'
    assert rows["Energía (kWh)"].tolist() == [
        "0.0010-0.0018",
        "0.0018-0.0026",
        "0.0026-0.0034",
        "0.0034-0.0042",
        "0.0042-0.0050",
        "0.0050-0.0058",
        "0.0058-0.0066",
        "0.0066-0.0074",
        "0.0074-0.0082",
        "0.0082-0.0090",
    ]
    assert rows["Energía (kWh)"].nunique() == 10  # ten categories, one bar each
    assert rows["Sesiones"].sum() == len(table)


# --- quality, health and portability -----------------------------------------------------------


@pytest.mark.usefixtures("dashboard")
def test_the_quality_page_shows_the_latest_day_its_suites_its_art10_report_and_the_data_docs(
    quality_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    yesterday = TODAY - timedelta(days=1)
    write_suite(quality_root, yesterday, "silver_meter_values", "silver", critical=1)
    write_suite(quality_root, yesterday, "bronze_events", "bronze", warnings=2)
    write_report(quality_root, yesterday)
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DATA_DOCS_URL", "http://127.0.0.1:8080/quality/")
    with duckdb.connect() as con:
        reference = latest_run(con, str(quality_root), TODAY)
    assert reference is not None
    assert reference.art10_status is not None

    app = opened(started(), QUALITY)

    assert app.subheader.values[0] == "Resultados del 02/11/2026"
    suites = app.dataframe[0].value
    assert suites.to_dict("records") == [asdict(row) for row in reference.suites]
    # Two suites, one with critical failures and one with warnings; the report's verdict.
    assert metrics(app) == {
        "Suites": "2",
        "Con fallos críticos": "1",
        "Con avisos": "1",
        "Informe del Art. 10": views.ART10_STATUS[reference.art10_status],
    }
    report = app.dataframe[1].value
    assert list(report["name"]) == [metric["name"] for metric in reference.art10_metrics]
    [docs] = app.get("link_button")
    assert docs.url == "http://127.0.0.1:8080/quality/"

    # Today's suites without today's report, once the hour of yesterday's answer is over.
    write_suite(quality_root, TODAY, "gold_marts", "gold")
    cache.quality_results.clear()
    app.run()

    assert app.subheader.values[0] == "Resultados del 03/11/2026"
    assert metrics(app)["Informe del Art. 10"] == "Sin informe"
    assert app.info.values == ["Sin informe del Art. 10 de ese día."]
    assert len(app.dataframe) == 1


@pytest.mark.usefixtures("dashboard")
def test_the_quality_page_without_results_shows_the_first_ones_on_its_next_run(
    quality_root: Path,
) -> None:
    # What the runbook asks for when there are none: run the validation. Its results show on the
    # next run of the page, not an hour later, and nothing has to be emptied.
    app = opened(started(), QUALITY)
    assert app.info.values == [views.NO_QUALITY_RESULTS]

    write_suite(quality_root, TODAY, "gold_marts", "gold")
    app.run()

    assert app.subheader.values[0] == "Resultados del 03/11/2026"
    assert metrics(app)["Suites"] == "1"


@pytest.mark.usefixtures("dashboard")
def test_the_quality_page_links_no_data_docs_unless_their_address_is_set() -> None:
    # Nothing serves them in compose: the page says where they are published instead.
    app = opened(started(), QUALITY)

    assert not app.get("link_button")
    assert app.caption.values == [
        "Las Data Docs de Great Expectations se publican en el bucket de calidad (data_docs/). "
        "Para enlazarlas desde aquí, define STREAMHOUSE_DASHBOARD_DATA_DOCS_URL."
    ]
    assert app.info.values == ["Sin resultados de calidad en los últimos 7 días"]


def test_the_health_page_shows_the_queries_that_are_not_healthy_and_the_age_of_gold(
    dashboard: None, stub: Stub, reader: GoldReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Gold's last change is late on 2026-11-03 (README): the clock past it, so Gold has an age.
    later = datetime(2026, 11, 4, 1, 30, tzinfo=UTC)
    monkeypatch.setattr(cache, "now", lambda: later)
    token = secrets.token_hex(16)
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, token)
    monkeypatch.setenv(CONTROL_URL_ENV, stub.url)
    stub.status = 503
    stub.body = {
        "status": "unhealthy",
        "queries": {
            "bronze": _query(healthy=True),
            "silver": _query(healthy=False, message="Processing new data"),
        },
        "maintenance": {"running": "optimize", "last": None},
    }

    app = opened(started(), HEALTH)

    assert app.error.values == [
        "Queries no sanas: silver",
        "query_unhealthy{maintenance=optimize,query=silver}: "
        "La consulta silver no está sana durante optimize.",
    ]
    queries = app.dataframe[0].value
    assert list(queries["name"]) == ["bronze", "silver"]
    assert list(queries["healthy"]) == [True, False]
    assert list(queries["max_offsets_behind_latest"]) == [0, 1200]
    assert list(queries["message"]) == ["Waiting for next trigger", "Processing new data"]
    assert app.info.values == ["Mantenimiento en curso: optimize"]
    assert "Métricas de la API sin configurar." in app.caption.values
    age = reader.gold_age(later)
    assert age is not None
    assert timedelta(hours=1) < age < timedelta(hours=2)
    assert metrics(app) == {"Antigüedad de Gold": views.format_age(age)}
    assert stub.requests == [
        {"method": "GET", "path": "/health", "authorization": f"Bearer {token}"}
    ]
    assert token not in page_text(app)

    # Every query healthy and no maintenance, once the 10 s of the last answer are over.
    stub.status = 200
    stub.body = {
        "status": "ok",
        "queries": {"bronze": _query(healthy=True)},
        "maintenance": {"running": None, "last": None},
    }
    cache.control_plane_health.clear()
    app.run()

    assert app.success.values == ["Todas las queries están sanas.", "Sin alertas."]
    assert not app.error
    assert app.caption.values == [
        "Sin mantenimiento en curso.",
        "Métricas de la API sin configurar.",
    ]
    assert list(app.dataframe[0].value["name"]) == ["bronze"]

    # A 503 before any query has started: not healthy, and no query to show.
    stub.status = 503
    stub.body = {"status": "unhealthy", "queries": {}, "maintenance": {"running": None}}
    cache.control_plane_health.clear()
    app.run()

    assert app.error.values == [
        "El plano de control dice que no está sano.",
        "query_unhealthy: El driver de streaming no tiene consultas sanas.",
    ]
    assert not app.dataframe


@pytest.mark.usefixtures("dashboard")
def test_the_health_page_shows_no_place_nor_error_of_a_status_nor_markdown_in_a_name(
    stub: Stub, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Spark goes on after "Getting offsets from" with the Delta source a query reads, its place in
    # the store, and after "Terminated with exception" with the error the query died of; the
    # names go into Markdown (st.error, st.info). The page has no authentication.
    marker = secrets.token_hex(8)
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, secrets.token_hex(16))
    monkeypatch.setenv(CONTROL_URL_ENV, stub.url)
    place = f"DeltaSource[s3a://lakehouse/{marker}/silver/meter_values]"
    stub.status = 503
    stub.body = {
        "status": "unhealthy",
        "queries": {
            "cp_metrics_1m": _query(healthy=True, message=f"Getting offsets from {place}"),
            "silver": _query(
                healthy=False,
                message=f"Terminated with exception: refused by objectstore:8333 {marker}",
            ),
            f"bronze **{marker}** [link](http://{marker}.example)": _query(healthy=False),
        },
        "maintenance": {
            "running": f"optimize **x** [{marker}](http://evil.example)",
            "last_by_op": {
                "backfill": {"error": f"Py4JJavaError: s3a://lakehouse/{marker} objectstore:8333"}
            },
        },
    }

    app = opened(started(), HEALTH)

    queries = app.dataframe[0].value
    assert list(queries["message"]) == [
        "Getting offsets from",
        "Terminated with exception",
        "Waiting for next trigger",
    ]
    assert list(queries["name"]) == ["cp_metrics_1m", "silver", UNKNOWN_NAME]
    assert app.error.values == [
        f"Queries no sanas: silver, {UNKNOWN_NAME}",
        f"query_unhealthy{{maintenance={UNKNOWN_NAME},query={UNKNOWN_NAME}}}: "
        f"La consulta {UNKNOWN_NAME} no está sana durante {UNKNOWN_NAME}.",
        f"query_unhealthy{{maintenance={UNKNOWN_NAME},query=silver}}: "
        f"La consulta silver no está sana durante {UNKNOWN_NAME}.",
    ]
    assert app.warning.values == [
        "maintenance_failed{op=backfill}: La última ejecución de backfill falló."
    ]
    assert app.info.values == [f"Mantenimiento en curso: {UNKNOWN_NAME}"]
    page = page_text(app)
    assert marker not in page
    assert "s3a" not in page
    assert "objectstore" not in page


@pytest.mark.usefixtures("dashboard")
def test_the_health_page_shows_real_metrics(
    stub: Stub, api_stub: Stub, reader: GoldReader, monkeypatch: pytest.MonkeyPatch
) -> None:
    later = datetime(2026, 11, 4, 1, 30, tzinfo=UTC)
    monkeypatch.setattr(cache, "now", lambda: later)
    read_tok = secrets.token_hex(16)
    api_tok = secrets.token_hex(16)
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, read_tok)
    monkeypatch.setenv(CONTROL_URL_ENV, stub.url)
    monkeypatch.setenv(API_URL_ENV, api_stub.url)
    monkeypatch.setenv(API_METRICS_TOKEN_ENV, api_tok)

    five_topics = {
        "ev.payments.receipts": 2,
        "ev.sessions.ended": 4,
        "ev.sessions.started": 6,
        "ev.telemetry.heartbeats": 12,
        "ev.telemetry.meter_values": 45,
    }
    stub.status = 200
    stub.body = {
        "status": "ok",
        "queries": {
            "bronze": {
                "healthy": True,
                "active": True,
                "last_progress": {
                    "at": "2026-11-04T01:29:57+00:00",
                    "age_s": 3.0,
                    "batch_id": 12,
                    "input_rows": 250,
                    "batch_duration_ms": 420,
                    "max_offsets_behind_latest": 45,
                    "offsets_behind_by_topic": five_topics,
                    "state_memory_bytes": None,
                    "state_rows": None,
                    "healthy": True,
                },
                "status": {"message": "Waiting for next trigger"},
            },
            "silver": {
                "healthy": True,
                "active": True,
                "last_progress": {
                    "at": "2026-11-04T01:29:58+00:00",
                    "age_s": 2.0,
                    "batch_id": 12,
                    "input_rows": 240,
                    "batch_duration_ms": 610,
                    "max_offsets_behind_latest": None,
                    "state_memory_bytes": 15_728_640,  # 15.0 MiB
                    "state_rows": 8500,
                    "healthy": True,
                },
                "status": {"message": "Waiting for next trigger"},
            },
        },
        "maintenance": {"running": None, "last_by_op": {}},
        "driver": {
            "jvm_heap_used_bytes": 536_870_912,  # 0.50 GiB
            "jvm_heap_max_bytes": 2_147_483_648,  # 2.00 GiB
        },
    }
    api_stub.routes = {
        "/ready": (200, {"status": "ok"}),
        "/metrics": (200, FIXED_API_METRICS),
    }

    app = opened(started(), HEALTH)

    queries = app.dataframe[0].value
    assert list(queries["age_s"]) == [3.0, 2.0]
    assert pd.isna(queries["state_mib"].iloc[0])
    assert queries["state_mib"].iloc[1] == pytest.approx(15.0)
    assert pd.isna(queries["state_rows"].iloc[0])
    assert queries["state_rows"].iloc[1] == pytest.approx(8500.0)
    columns_json = json.dumps(json.loads(app.dataframe[0].proto.columns), ensure_ascii=False)
    for col_title in ("Edad del último progreso (s)", "Estado (MiB)", "Filas de estado"):
        assert col_title in columns_json

    _, lag_rows = drawn(app)["topic"]
    assert dict(zip(lag_rows["topic"], lag_rows["offsets"], strict=True)) == five_topics

    age = reader.gold_age(later)
    assert age is not None
    assert metrics(app) == {
        "Heap del driver": "0.50 / 2.00 GiB",
        "Peticiones": "100",
        "% 5xx": "5.00 %",
        "p95 (ms)": "750.0",
        "Exportaciones pendientes": "2",
        "La más antigua": "146 s",
        "Ancla de la auditoría": "612 s",
        "Antigüedad de Gold": views.format_age(age),
    }
    assert any("desde el arranque de la API" in cap for cap in app.caption.values)
    auth_df = app.dataframe[1].value
    assert dict(zip(auth_df["reason"], auth_df["count"], strict=True)) == {
        "missing": 4,
        "revoked": 1,
    }
    assert app.success.values == ["Todas las queries están sanas.", "Sin alertas."]
    assert [req["path"] for req in api_stub.requests] == ["/ready", "/metrics"]
    assert api_stub.requests[1]["authorization"] == f"Bearer {api_tok}"


@pytest.mark.usefixtures("dashboard")
def test_the_health_page_lists_the_alerts(
    stub: Stub, closed_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, secrets.token_hex(16))
    monkeypatch.setenv(CONTROL_URL_ENV, stub.url)
    stub.status = 200
    stub.body = {
        "status": "ok",
        "queries": {
            "bronze": {
                "healthy": True,
                "active": True,
                "last_progress": {
                    "at": "2026-11-02T23:59:30+00:00",
                    "age_s": 1.0,
                    "batch_id": 7,
                    "input_rows": 40,
                    "batch_duration_ms": 800,
                    "max_offsets_behind_latest": 150_000,
                    "offsets_behind_by_topic": {"ev.telemetry.meter_values": 150_000},
                    "healthy": True,
                },
                "status": {"message": "Waiting for next trigger"},
            }
        },
        "maintenance": {"running": None, "last_by_op": {}},
    }

    app = opened(started(), HEALTH)
    assert len(app.warning.values) == 1
    assert "ev.telemetry.meter_values" in app.warning.values[0]
    assert "kafka_lag_high" in app.warning.values[0]

    # Driver down -> critical driver_unreachable error.
    st.cache_resource.clear()
    cache.control_plane_health.clear()
    monkeypatch.setenv(CONTROL_URL_ENV, closed_url)
    app.run()

    assert any("driver_unreachable" in err for err in app.error.values)


@pytest.mark.usefixtures("dashboard")
def test_no_token_reaches_the_page(
    stub: Stub, api_stub: Stub, monkeypatch: pytest.MonkeyPatch
) -> None:
    read_tok = f"shrt_{secrets.token_hex(16)}"
    api_tok = f"shmt_{secrets.token_hex(16)}"
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, read_tok)
    monkeypatch.setenv(CONTROL_URL_ENV, stub.url)
    monkeypatch.setenv(API_URL_ENV, api_stub.url)
    monkeypatch.setenv(API_METRICS_TOKEN_ENV, api_tok)
    stub.status = 200
    stub.body = {
        "status": "ok",
        "queries": {"bronze": _query(healthy=True)},
        "maintenance": {"running": None},
    }
    api_stub.routes = {
        "/ready": (200, {"status": "ok"}),
        "/metrics": (200, FIXED_API_METRICS),
    }

    app = opened(started(), HEALTH)
    rendered = page_text(app)
    assert read_tok not in rendered
    assert api_tok not in rendered

    # Rejection statuses also never leak either token.
    stub.status = 401
    api_stub.routes["/metrics"] = (401, {"error": "unauthorized"})
    cache.control_plane_health.clear()
    cache.api_overview.clear()
    app.run()

    rendered_rejected = page_text(app)
    assert read_tok not in rendered_rejected
    assert api_tok not in rendered_rejected


@pytest.mark.usefixtures("dashboard")
def test_health_failures_are_not_cached_and_the_fragment_refreshes_every_ten_seconds(
    stub: Stub, api_stub: Stub, monkeypatch: pytest.MonkeyPatch
) -> None:
    intervals: list[Any] = []
    real_fragment = st.fragment

    def recorded_fragment(*args: Any, **kwargs: Any) -> Any:
        intervals.append(kwargs.get("run_every"))
        return real_fragment(*args, **kwargs)

    monkeypatch.setattr(st, "fragment", recorded_fragment)
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, secrets.token_hex(16))
    monkeypatch.setenv(CONTROL_URL_ENV, stub.url)
    monkeypatch.setenv(API_URL_ENV, api_stub.url)
    monkeypatch.setenv(API_METRICS_TOKEN_ENV, secrets.token_hex(16))

    # First run: both driver (401) and API metrics (500) fail -> neither failure is cached.
    stub.status = 401
    api_stub.routes = {"/ready": (503, {"status": "down"}), "/metrics": (500, "err")}
    app = opened(started(), HEALTH)
    assert UNREACHABLE in app.error.values
    assert ApiUnreachable.MESSAGE in app.error.values
    assert intervals == [cache.HEALTH_TTL_S]
    assert cache.HEALTH_TTL_S == 10

    # Without clearing any cache, once both recover the very next run shows live healthy data.
    stub.status = 200
    stub.body = {
        "status": "ok",
        "queries": {"bronze": _query(healthy=True)},
        "maintenance": {"running": None},
    }
    api_stub.routes = {
        "/ready": (200, {"status": "ok"}),
        "/metrics": (200, "streamhouse_api_audit_anchor_readable 1\n"),
    }
    app.run()
    assert app.success.values == ["Todas las queries están sanas.", "Sin alertas."]
    assert not app.error


@pytest.mark.usefixtures("dashboard")
def test_the_health_page_says_when_gold_holds_no_session_yet(
    built: Gold, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Gold built before the first session closed: its fact of sessions is there, and empty.
    empty = tmp_path / "gold"
    empty.mkdir()
    for mart in built.root.glob("*.parquet"):
        shutil.copy(mart, empty / mart.name)
    sessions = str(empty / "fact_charging_session.parquet")
    with duckdb.connect() as con:
        rows = con.sql("SELECT * FROM read_parquet(?) WHERE false", params=[sessions])
        rows.write_parquet(str(tmp_path / "none.parquet"))
    shutil.move(tmp_path / "none.parquet", sessions)
    monkeypatch.setenv(GOLD_URI_ENV, str(empty))

    app = opened(started(), HEALTH)

    assert app.warning.values == [NOT_CONFIGURED]
    assert app.info.values == ["Gold no tiene sesiones todavía."]
    assert not app.metric
    assert not app.error


def test_the_portability_page_calls_the_api_with_the_demo_key_and_never_shows_it(
    dashboard: None, stub: Stub, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = f"shk_{secrets.token_hex(16)}"
    monkeypatch.setenv(DEMO_KEY_ENV, key)
    monkeypatch.setenv(API_URL_ENV, stub.url)
    stub.body = {"key_id": secrets.token_hex(8), "role": "holder", "subject": "pseudo"}
    calls = [
        ("/me", None),
        ("/me/sessions", {"limit": "10"}),
        ("/me/data", {"type": "meter_values", "limit": "10"}),
    ]

    app = opened(started(), PORTABILITY)

    assert [request["path"] for request in stub.requests] == [
        "/me",
        "/me/sessions?limit=10",
        "/me/data?type=meter_values&limit=10",
    ]
    assert {request["authorization"] for request in stub.requests} == {f"Bearer {key}"}
    assert app.code.values == [masked_curl(stub.url, path, params) for path, params in calls]
    assert all(MASKED_KEY in command for command in app.code.values)
    assert [json.loads(body) for body in app.json.values] == [stub.body] * 3
    assert not app.error
    # The search covers what the page shows: the commands and the bodies are found, the key not.
    assert f"{stub.url}/me/sessions?limit=10" in page_text(app)
    assert stub.body["key_id"] in page_text(app)
    assert key not in page_text(app)

    # Any other status is the API's answer, shown with its body: not an error of the page.
    stub.status = 401
    stub.body = {"error": {"code": "invalid_key", "message": "La clave no es válida."}}
    app.run()

    assert app.warning.values == ["La API ha respondido 401."] * 3
    assert [json.loads(body) for body in app.json.values] == [stub.body] * 3
    assert not app.error
    assert key not in page_text(app)

    # An answer that is not JSON (a proxy's page, say) is said to be so.
    stub.status = 502
    stub.body = b"<html>Bad Gateway</html>"
    app.run()

    assert app.warning.values == ["La API ha respondido 502."] * 3
    assert app.caption.values[1:] == ["La respuesta no es JSON."] * 3
    assert not app.json
    assert not app.error


def test_the_dashboard_curl_shows_the_public_api_url(
    dashboard: None, stub: Stub, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = f"shk_{secrets.token_hex(16)}"
    monkeypatch.setenv(DEMO_KEY_ENV, key)
    monkeypatch.setenv(API_URL_ENV, stub.url)
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_PUBLIC_API_URL", "https://api.example.test")
    stub.body = {"key_id": secrets.token_hex(8), "role": "holder", "subject": "pseudo"}

    app = opened(started(), PORTABILITY)

    calls = [
        ("/me", None),
        ("/me/sessions", {"limit": "10"}),
        ("/me/data", {"type": "meter_values", "limit": "10"}),
    ]
    assert len(stub.requests) == 3
    assert app.code.values == [
        masked_curl("https://api.example.test", path, params) for path, params in calls
    ]
    assert app.code.values[0].startswith(
        f"curl -H 'Authorization: Bearer {MASKED_KEY}' https://api.example.test/me"
    )
    assert all("https://api.example.test/me" in cmd for cmd in app.code.values)
    assert stub.url not in "\n".join(app.code.values)
    assert key not in page_text(app)


# --- sources that fail -------------------------------------------------------------------------


def test_each_page_shows_a_fixed_error_without_a_trace_when_its_source_fails(
    dashboard: None, closed_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = f"shk_{secrets.token_hex(16)}"
    monkeypatch.setenv(GOLD_URI_ENV, str(tmp_path / "no-gold"))
    monkeypatch.setenv(QUALITY_URI_ENV, "s3://quality")  # on the store, where nobody listens
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, secrets.token_hex(16))
    monkeypatch.setenv(CONTROL_URL_ENV, closed_url)
    monkeypatch.setenv(DEMO_KEY_ENV, key)
    monkeypatch.setenv(API_URL_ENV, closed_url)
    errors = {
        NETWORK: [GoldUnreadable.MESSAGE],
        CHARGE_POINT: [GoldUnreadable.MESSAGE],
        SESSIONS: [GoldUnreadable.MESSAGE],
        QUALITY: [QualityUnreadable.MESSAGE],
        HEALTH: [
            UNREACHABLE,
            "driver_unreachable: El plano de control del driver de streaming no responde.",
            GoldUnreadable.MESSAGE,
        ],
        PORTABILITY: [ApiUnreachable.MESSAGE],
    }

    app = started()
    for page, expected in errors.items():
        opened(app, page)
        assert app.error.values == expected, page
        assert key not in page_text(app)


@pytest.mark.parametrize("cause", ["extension-or-secret", "memory-limit-duckdb-refuses"])
@pytest.mark.usefixtures("dashboard")
def test_a_connection_that_cannot_be_set_up_is_the_fixed_error_of_each_page_that_reads_the_store(
    cause: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(s3: object = None, **_: object) -> None:
        raise DuckDBSetupError("127.0.0.1:1", "IOException")

    if cause == "extension-or-secret":
        monkeypatch.setattr(lakehouse_duck, "connect", refuse)
    else:  # it fits the settings' pattern, and the connection's SET is DuckDB's own error
        monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT", "99999999999GB")

    app = started()
    assert app.error.values == [GoldUnreadable.MESSAGE]
    opened(app, QUALITY)
    assert app.error.values == [QualityUnreadable.MESSAGE]
    opened(app, HEALTH)
    assert app.error.values == [GoldUnreadable.MESSAGE]


@pytest.mark.usefixtures("dashboard")
def test_missing_or_malformed_configuration_is_a_fixed_text_that_shows_no_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = secrets.token_hex(16)
    key = f"shk_{secrets.token_hex(16)}"
    monkeypatch.delenv("STREAMHOUSE_S3_SECRET_KEY")
    monkeypatch.setenv(CONTROL_READ_TOKEN_ENV, f"{token}\n")  # as read from a file
    monkeypatch.setenv(DEMO_KEY_ENV, f"{key}\n")
    texts = []

    app = started()
    assert app.error.values == [views.SETTINGS_INVALID]
    texts.append(page_text(app))
    for page in (CHARGE_POINT, SESSIONS, QUALITY):
        opened(app, page)
        assert app.error.values == [views.SETTINGS_INVALID], page
    opened(app, HEALTH)
    assert app.warning.values == [NOT_CONFIGURED]
    assert app.error.values == [views.SETTINGS_INVALID]
    texts.append(page_text(app))
    opened(app, PORTABILITY)
    assert app.error.values == [views.DEMO_KEY_INVALID]
    texts.append(page_text(app))

    assert not [text for text in texts if token in text or key in text]


@pytest.mark.usefixtures("dashboard")
def test_dashboard_settings_that_are_not_valid_are_the_fixed_text_of_the_pages_that_read_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(API_URL_ENV, "ftp://api:8000")
    monkeypatch.setenv(API_METRICS_TOKEN_ENV, secrets.token_hex(16))

    app = started()
    for page in (QUALITY, PORTABILITY):
        opened(app, page)
        assert app.error.values == [views.SETTINGS_INVALID], page
    opened(app, HEALTH)
    assert app.error.values == [views.SETTINGS_INVALID, views.SETTINGS_INVALID]

    monkeypatch.setenv("STREAMHOUSE_ALERTS_MAX_OFFSETS_BEHIND", "not-an-int")
    cache.alert_thresholds.clear()
    app.run()
    assert app.error.values == [
        views.SETTINGS_INVALID,
        views.SETTINGS_INVALID,
        views.SETTINGS_INVALID,
    ]


@pytest.mark.usefixtures("dashboard")
def test_a_gold_missing_a_mart_is_the_fixed_error_of_the_read_that_needs_it(
    built: Gold, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The charge points and the regions can be read; the readings and the sites cannot.
    partial = tmp_path / "gold"
    partial.mkdir()
    for mart in built.root.glob("*.parquet"):
        if mart.stem not in {"dim_site", "fact_meter_reading_1min"}:
            shutil.copy(mart, partial / mart.name)
    monkeypatch.setenv(GOLD_URI_ENV, str(partial))

    app = started()
    for page in (CHARGE_POINT, SESSIONS):
        opened(app, page)
        assert app.error.values == [GoldUnreadable.MESSAGE], page
        assert app.selectbox, page  # the first read went through

    # A Gold without charge points yet.
    with duckdb.connect() as con:
        con.sql(
            "SELECT * FROM read_parquet(?) WHERE false",
            params=[str(partial / "dim_charge_point.parquet")],
        ).write_parquet(str(tmp_path / "empty.parquet"))
    shutil.move(tmp_path / "empty.parquet", partial / "dim_charge_point.parquet")
    cache.charge_point_ids.clear()
    opened(app, CHARGE_POINT)

    assert app.info.values == ["Gold no tiene puntos de carga todavía."]
    assert not app.error


@pytest.mark.usefixtures("dashboard")
def test_a_store_that_does_not_answer_holds_a_page_only_a_few_seconds(
    silent_store: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", silent_store)
    monkeypatch.setenv(GOLD_URI_ENV, "s3://lakehouse/gold")
    monkeypatch.setenv(QUALITY_URI_ENV, "s3://quality")

    began = time.monotonic()
    app = started(timeout=120)
    network_s = time.monotonic() - began
    assert app.error.values == [GoldUnreadable.MESSAGE]
    began = time.monotonic()
    opened(app, QUALITY)
    quality_s = time.monotonic() - began
    assert app.error.values == [QualityUnreadable.MESSAGE]

    # DuckDB's own timeouts (30 s, and three retries) would hold each of them for two minutes.
    assert network_s < 15, network_s
    assert quality_s < 15, quality_s
