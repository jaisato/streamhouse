"""The dashboard's cache, what its pages may read and what they share, without running the app.

How long each source is cached is read from what the decorators recorded, so a change of a
decorator, not only of a constant, shows here. The pages are scripts that ``st.navigation`` runs,
so what they import is read from their source; whether those imports load PySpark is asked of a
fresh interpreter, as this one has it loaded for the Spark tests.
"""

from __future__ import annotations

import ast
import json
import secrets
import subprocess
import sys
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pytest
import streamlit as st
from pydantic import SecretStr
from streamlit.runtime.caching.cache_type import CacheType
from streamlit.runtime.caching.cache_utils import CachedFunc
from streamlit.runtime.pages_manager import PagesManager
from structlog.testing import capture_logs

from streamhouse.config import DashboardSettings, S3Settings
from streamhouse.dashboard import cache, duck, views
from streamhouse.dashboard.data import GoldUnreadable
from streamhouse.dashboard.quality import QualityUnreadable
from streamhouse.lakehouse import duck as lakehouse_duck
from streamhouse.lakehouse.duck import HTTP_RETRIES, HTTP_TIMEOUT_S, DuckDBSetupError
from tests.unit.conftest import Gold
from tests.unit.dashboard.test_quality import write_suite

DASHBOARD = Path(cache.__file__).parent
#: A day of the fixtures with sessions.
DAY = date(2026, 11, 2)
#: What ``streamlit run`` is given, the pages it navigates and what they share.
SCRIPTS = (
    DASHBOARD / "app.py",
    *sorted((DASHBOARD / "screens").glob("*.py")),
    DASHBOARD / "cache.py",
    DASHBOARD / "duck.py",
    DASHBOARD / "views.py",
)
#: Every module and script of the dashboard: ``serve``, the app, its pages and what they share.
EVERY_FILE = tuple(sorted(DASHBOARD.rglob("*.py")))

GOLD_READS = (
    cache.network,
    cache.sessions_by_region,
    cache.charge_point_ids,
    cache.charge_point_energy,
    cache.sessions,
    cache.gold_last_update,
)


def _info(func: Callable[..., Any]) -> Any:
    """What ``st.cache_data`` or ``st.cache_resource`` recorded of ``func``."""
    assert isinstance(func, CachedFunc), f"{func} is not cached"
    return func._info


def test_each_source_has_its_time_in_the_cache_and_its_most_answers() -> None:
    # The health within 10 s: a driver that stops shows on its page within the 15 s asked of it,
    # its answer's 10 s plus the call that fails.
    assert (cache.GOLD_TTL_S, cache.HEALTH_TTL_S, cache.QUALITY_TTL_S) == (300, 10, 3600)
    assert cache.MAX_ENTRIES == 64


def test_no_directory_next_to_the_app_is_one_streamlit_discovers_on_its_own() -> None:
    # Streamlit looks for a ``pages`` directory beside the main script when its first session
    # starts and, if there is one, lists its files as the menu until ``st.navigation`` replaces
    # it. The pages live in a directory it does not look for: ask its own page manager.
    before = PagesManager.uses_pages_directory
    PagesManager.uses_pages_directory = None
    try:
        PagesManager(str(DASHBOARD / "app.py"))
        discovered = PagesManager.uses_pages_directory
    finally:
        PagesManager.uses_pages_directory = before

    assert discovered is False
    assert not (DASHBOARD / "pages").exists()
    assert (DASHBOARD / "screens").is_dir()


@pytest.mark.parametrize(
    ("func", "ttl"),
    [
        *((func, cache.GOLD_TTL_S) for func in GOLD_READS),
        (cache.quality_results, cache.QUALITY_TTL_S),
        (cache.control_plane_health, cache.HEALTH_TTL_S),
        (cache.api_overview, cache.HEALTH_TTL_S),
    ],
    ids=lambda value: value.__name__ if callable(value) else str(value),
)
def test_each_read_is_cached_for_the_time_of_its_source(func: Callable[..., Any], ttl: int) -> None:
    info = _info(func)

    assert info.cache_type is CacheType.DATA
    assert (info.ttl, info.max_entries) == (ttl, cache.MAX_ENTRIES)


@pytest.mark.parametrize(
    "func",
    [
        cache.connection,
        cache.control_client,
        cache.api_metrics_token,
        cache.alert_thresholds,
        cache.dashboard_settings,
        cache.s3_settings,
    ],
    ids=lambda func: func.__name__,
)
def test_the_connection_the_control_client_and_the_settings_are_one_per_process(
    func: Callable[..., Any],
) -> None:
    info = _info(func)

    assert info.cache_type is CacheType.RESOURCE
    assert (info.ttl, info.max_entries) == (None, None)


def test_the_connection_keeps_to_the_memory_limit_and_to_short_network_timeouts() -> None:
    s3 = S3Settings(
        endpoint="http://127.0.0.1:1",  # nothing listens: setting up a connection never asks it
        access_key=SecretStr(secrets.token_hex(10)),
        secret_key=SecretStr(secrets.token_hex(20)),
        _env_file=None,
    )
    settings = DashboardSettings(duckdb_memory_limit="100MB", _env_file=None)
    limits = (
        "SELECT current_setting('memory_limit'), current_setting('threads'),"
        " current_setting('http_timeout'), current_setting('http_retries'),"
        " current_setting('httpfs_connection_caching')"
    )
    with duckdb.connect() as reference:
        reference.execute("SET memory_limit = '100MB'")
        [(hundred_mb,)] = reference.execute("SELECT current_setting('memory_limit')").fetchall()

    con = duck.open_connection(settings, s3)
    try:
        # A query's cursor sees them too: they are the database's, not the connection's.
        with con.cursor() as cursor:
            assert cursor.execute(limits).fetchall() == [
                (hundred_mb, duck.DUCKDB_THREADS, HTTP_TIMEOUT_S, HTTP_RETRIES, True)
            ]
    finally:
        con.close()


#: Every read of the store in the cache, by its name, and the call that asks it here with its
#: arguments: the quality results through the function a page calls, which makes "none yet" None.
STORE_READS: dict[str, tuple[Callable[..., Any], tuple[Any, ...]]] = {
    "network": (cache.network, (24,)),
    "sessions_by_region": (cache.sessions_by_region, (DAY, DAY)),
    "charge_point_ids": (cache.charge_point_ids, ()),
    "charge_point_energy": (cache.charge_point_energy, ("CP-ES-BIO-0003", DAY, DAY)),
    "sessions": (cache.sessions, (DAY, DAY, None, None)),
    "gold_last_update": (cache.gold_last_update, ()),
    "quality_results": (cache.quality_snapshot, (DAY,)),
}


def test_the_reads_of_the_store_are_every_cached_read_but_the_control_plane_s() -> None:
    # A read added to the cache shows here, and must then show that it waits for the gate.
    reads = {
        name
        for name, value in vars(cache).items()
        if isinstance(value, CachedFunc) and value._info.cache_type is CacheType.DATA
    }

    assert reads == {*STORE_READS, "control_plane_health", "api_overview"}


class _Cursors:
    """The app's connection with a count of the cursors made of it: of the queries run on it."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con
        self.made = 0

    def cursor(self) -> duckdb.DuckDBPyConnection:
        self.made += 1
        return self._con.cursor()


@pytest.fixture
def store(built: Gold, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The cache over the Gold build and an empty quality root; its caches empty, then emptied."""
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "http://127.0.0.1:1")  # nobody listens
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(10))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(20))
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_GOLD_URI", str(built.root))
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_QUALITY_URI", str(tmp_path))
    st.cache_data.clear()
    st.cache_resource.clear()
    yield
    st.cache_data.clear()
    st.cache_resource.clear()


@pytest.mark.usefixtures("store")
def test_the_connection_of_the_app_is_a_gate_with_the_slots_of_its_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES", "3")

    gate = cache.connection()

    assert isinstance(gate, duck.QueryGate)
    assert gate.slots == 3


@pytest.mark.usefixtures("store")
def test_every_read_of_the_store_waits_for_a_slot_of_the_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # One slot, held here, and no wait: a read that queried without a slot of its own would
    # answer from Gold, or from the quality root, instead of failing at once.
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES", "1")
    monkeypatch.setattr(duck, "QUERY_WAIT_S", 0.0)
    connections: list[_Cursors] = []
    open_connection = duck.open_connection

    def counted(settings: DashboardSettings, s3: S3Settings) -> _Cursors:
        connections.append(_Cursors(open_connection(settings, s3)))
        return connections[-1]

    monkeypatch.setattr(duck, "open_connection", counted)
    gate = cache.connection()

    with gate.cursor():
        for name, (read, args) in STORE_READS.items():
            expected = QualityUnreadable if read is cache.quality_snapshot else GoldUnreadable
            with capture_logs() as logs, pytest.raises(expected):
                read(*args)
            assert [(log["event"], log["waited_s"]) for log in logs] == [
                ("dashboard_query_wait_timeout", 0.0)
            ], name

    [connection] = connections
    assert connection.made == 1  # the slot held here
    # Once it is free, each read queries, through the gate, and answers.
    for read, args in STORE_READS.values():
        read(*args)
    assert connection.made > len(STORE_READS)


@pytest.mark.parametrize("cause", ["extension-or-secret", "memory-limit-duckdb-refuses"])
@pytest.mark.usefixtures("store")
def test_a_connection_that_cannot_be_set_up_is_logged_alike_by_gold_and_by_quality(
    cause: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # One way to say it in both, so the runbook tells the causes apart in both.
    def refuse(s3: object = None, **_: object) -> None:
        raise DuckDBSetupError("objectstore:8333", "IOException")

    if cause == "extension-or-secret":
        monkeypatch.setattr(lakehouse_duck, "connect", refuse)
    else:  # it fits the settings' pattern, and the connection's SET is DuckDB's own error
        monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT", "99999999999GB")

    with capture_logs() as logs:
        with pytest.raises(GoldUnreadable):
            cache.charge_point_ids()
        with pytest.raises(QualityUnreadable):
            cache.quality_snapshot(DAY)

    gold, quality = logs
    assert (gold["event"], quality["event"]) == (
        "dashboard_gold_unreadable",
        "dashboard_quality_unreadable",
    )
    assert gold.pop("query") == "charge_point_ids"
    assert {**gold, "event": None} == {**quality, "event": None}
    assert ("cause" in quality) is (cause == "extension-or-secret")
    assert "objectstore" not in repr(logs)


@pytest.mark.usefixtures("store")
def test_no_quality_results_are_not_kept_and_the_first_ones_are(tmp_path: Path) -> None:
    # Nothing to show yet is asked again on the next run, so the first validation shows at once;
    # results, once found, are kept for the hour of their source.
    assert cache.quality_snapshot(DAY) is None

    written = write_suite(tmp_path, DAY, "gold_marts", "gold")
    found = cache.quality_snapshot(DAY)
    assert found is not None
    assert (found.day, [row.suite for row in found.suites]) == (DAY, ["gold_marts"])

    written.unlink()
    assert cache.quality_snapshot(DAY) == found


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        (
            [0.0, 1.0, 1.5, 4.0, None],
            {"Duración (min)": ["0.0-2.0", "2.0-4.0"], "Sesiones": [3, 1]},
        ),
        # 0.2 + (0.9 - 0.2) falls short of 0.9 in floating point: the largest value still counts.
        ([0.2, 0.9], {"Duración (min)": ["0.2-0.6", "0.6-0.9"], "Sesiones": [1, 1]}),
        ([2.5, 2.5], {"Duración (min)": ["2.5"], "Sesiones": [2]}),
        # A few units in the last place apart: one interval, named by the value both read.
        ([0.3, 0.30000000000000004], {"Duración (min)": ["0.3"], "Sesiones": [2]}),
        ([None, None], {"Duración (min)": [], "Sesiones": []}),
    ],
    ids=["intervals", "largest-value", "all-equal", "nearly-equal", "only-nulls"],
)
def test_a_histogram_counts_the_values_in_equal_intervals_in_order(
    values: list[float | None], expected: dict[str, list[Any]]
) -> None:
    frame = views.histogram(pd.Series(values, dtype="float64"), "Duración (min)", bins=2)

    assert frame.to_dict("list") == expected


@pytest.mark.parametrize(
    "values",
    [
        [0.0, 1.0, float("inf"), 1.5, 4.0],
        [0.0, 1.0, float("-inf"), 1.5, 4.0],
        [float("-inf"), 0.0, 1.0, None, 1.5, 4.0, float("inf")],
    ],
    ids=["infinity", "minus-infinity", "both-and-a-null"],
)
def test_a_histogram_leaves_out_infinities_as_it_does_nulls(values: list[float | None]) -> None:
    frame = views.histogram(pd.Series(values, dtype="float64"), "Duración (min)", bins=2)

    assert frame.to_dict("list") == {"Duración (min)": ["0.0-2.0", "2.0-4.0"], "Sesiones": [3, 1]}


def test_a_histogram_of_only_infinities_and_nulls_has_no_rows() -> None:
    values = pd.Series([float("inf"), float("-inf"), None], dtype="float64")

    frame = views.histogram(values, "Duración (min)")

    assert frame.to_dict("list") == {"Duración (min)": [], "Sesiones": []}


def test_a_histogram_of_a_narrow_range_names_each_interval_apart_by_its_own_edges() -> None:
    # With one decimal, the ten intervals of 0.001 to 0.009 would all be named 0.0-0.0, and the
    # chart would draw them as one bar. Their width, 0.0008, takes four decimals.
    values = [step / 1000 for step in range(1, 10)]
    frame = views.histogram(pd.Series([*values, None, float("nan")]), "Energía (kWh)")

    assert frame["Energía (kWh)"].tolist() == [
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
    assert frame["Energía (kWh)"].nunique() == 10
    assert frame["Sesiones"].tolist() == [1, 1, 1, 1, 1, 0, 1, 1, 1, 1]
    assert frame["Sesiones"].sum() == len(values)


@pytest.mark.parametrize(
    ("low", "high", "names"),
    [
        (0.0, 40.0, ["0.0-20.0", "20.0-40.0"]),
        # A width of two units of the first decimal is still one decimal.
        (0.0, 0.4, ["0.0-0.2", "0.2-0.4"]),
        # One unit is not enough: 0.05 and 0.15 both read 0.1.
        (0.05, 0.25, ["0.05-0.15", "0.15-0.25"]),
        # Rounded to three decimals the width reads 0.001, but 0.0018 is not 0.002.
        (0.001, 0.0026, ["0.0010-0.0018", "0.0018-0.0026"]),
        (0.001, 100000.0, ["0.0-50000.0", "50000.0-100000.0"]),
        (-1.0, 1.0, ["-1.0-0.0", "0.0-1.0"]),
    ],
    ids=["tens", "two-units", "one-unit", "rounded-width", "huge", "negative"],
)
def test_the_names_of_a_histogram_have_the_decimals_the_width_of_its_intervals_needs(
    low: float, high: float, names: list[str]
) -> None:
    frame = views.histogram(pd.Series([low, high]), "Energía (kWh)", bins=2)

    assert frame.to_dict("list") == {"Energía (kWh)": names, "Sesiones": [1, 1]}


def test_a_histogram_of_a_huge_range_reads_its_intervals_with_one_decimal() -> None:
    frame = views.histogram(pd.Series([0.001, 100000.0]), "Energía (kWh)")

    assert frame.to_dict("list") == {
        "Energía (kWh)": [f"{10000 * step:.1f}-{10000 * (step + 1):.1f}" for step in range(10)],
        "Sesiones": [1, 0, 0, 0, 0, 0, 0, 0, 0, 1],
    }


@pytest.mark.parametrize(
    ("values", "name"),
    [
        ([0.004], "0.004"),  # not 0.0, which would read as nothing
        ([100 / 3], "33.3"),  # 33 min 20 s
        ([0.0, 0.0, None], "0.0"),
        ([-3.0], "-3.0"),
    ],
    ids=["small", "tens", "zeros", "negative"],
)
def test_a_histogram_of_one_value_names_its_one_interval_by_it(
    values: list[float | None], name: str
) -> None:
    frame = views.histogram(pd.Series(values, dtype="float64"), "Energía (kWh)")

    present = [value for value in values if value is not None]
    assert frame.to_dict("list") == {"Energía (kWh)": [name], "Sesiones": [len(present)]}


@pytest.mark.parametrize(
    ("values", "name"),
    [
        # Edges a few units in the last place apart, which no five decimals tell apart.
        ([123.456, 123.45600000000015], "123.5"),
        ([1000000.1, 1000000.1000000013], "1000000.1"),
        # Ten intervals 0.000002 wide would take six decimals: five read both edges.
        ([0.0, 0.00002], "0.00000-0.00002"),
    ],
    ids=["123", "a-million", "past-five-decimals"],
)
def test_values_too_close_for_intervals_whose_names_read_apart_are_one_interval(
    values: list[float], name: str
) -> None:
    frame = views.histogram(pd.Series(values, dtype="float64"), "Energía (kWh)")

    assert frame.to_dict("list") == {"Energía (kWh)": [name], "Sesiones": [2]}


@pytest.mark.parametrize(
    ("age", "text"),
    [
        (timedelta(seconds=59), "menos de 1 min"),
        (timedelta(hours=-3), "menos de 1 min"),  # a clock behind Gold's
        (timedelta(minutes=7, seconds=30), "7 min"),
        (timedelta(hours=1, minutes=5), "1 h 05 min"),
        (timedelta(days=2, hours=3, minutes=59), "2 d 3 h"),
    ],
)
def test_the_age_of_gold_reads_in_days_hours_or_minutes(age: timedelta, text: str) -> None:
    assert views.format_age(age) == text


def _imports(script: Path) -> tuple[set[str], set[tuple[str, str]]]:
    """The modules ``script`` imports, and each ``(module, name)`` of its ``from`` imports: the
    name may be a submodule (``from streamhouse.dashboard import cache``) or not."""
    modules: set[str] = set()
    names: set[tuple[str, str]] = set()
    for node in ast.walk(ast.parse(script.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            modules.add(node.module)
            names.update((node.module, alias.name) for alias in node.names)
    return modules, names


def _imported_by(scripts: tuple[Path, ...]) -> tuple[set[str], set[tuple[str, str]]]:
    """What :func:`_imports` finds in each of ``scripts``, together."""
    modules: set[str] = set()
    names: set[tuple[str, str]] = set()
    for script in scripts:
        script_modules, script_names = _imports(script)
        modules |= script_modules
        names |= script_names
    return modules, names


def _loaded(scripts: tuple[Path, ...], packages: tuple[str, ...]) -> list[str]:
    """Which of ``packages`` are loaded once what ``scripts`` import is, submodules named in a
    ``from`` import among it: asked of an interpreter that has loaded nothing yet (the scripts
    themselves are not run: a page is a script of Streamlit's)."""
    modules, names = _imported_by(scripts)
    probe = (
        "import importlib, importlib.util, json, sys\n"
        f"for module in {sorted(modules)!r}:\n"
        "    importlib.import_module(module)\n"
        f"for package, name in {sorted(names)!r}:\n"
        "    if hasattr(sys.modules[package], '__path__') and importlib.util.find_spec(\n"
        "        f'{package}.{name}'\n"
        "    ):\n"
        "        importlib.import_module(f'{package}.{name}')\n"
        f"loaded = {{module.split('.')[0] for module in sys.modules}} & set({packages!r})\n"
        "print(json.dumps(sorted(loaded)))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True, timeout=120
    )
    loaded: list[str] = json.loads(result.stdout)
    return loaded


def test_no_page_imports_pyspark_nor_reads_silver() -> None:
    modules, names = _imported_by(SCRIPTS)

    spelt = modules | {f"{module}.{name}" for module, name in names}
    assert not {module for module in spelt if module.split(".")[0] in {"pyspark", "delta"}}
    assert [script.name for script in SCRIPTS if "silver" in script.read_text().lower()] == []
    # Nor through what they import.
    assert _loaded(SCRIPTS, ("pyspark",)) == []


def test_no_module_nor_page_of_the_dashboard_loads_the_api_s_packages() -> None:
    """The dashboard opens DuckDB with the lakehouse's connections to the store, and the
    portability page takes the API's record types alone: neither the module of ``serve`` nor the
    app, its pages and what they share load FastAPI, SQLAlchemy, Alembic or boto3 (the dashboard
    extra does not install them). Every file of the package, a new one among them."""
    assert {script.name for script in EVERY_FILE} >= {"cli.py", "app.py", "portability.py"}

    assert _loaded(EVERY_FILE, ("fastapi", "sqlalchemy", "alembic", "boto3")) == []
