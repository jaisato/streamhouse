"""Fixtures of the DAG tests: an isolated Airflow home and the DAG folder on ``sys.path``.

The whole directory is skipped when Airflow is not installed (``uv sync --group airflow``). Airflow
reads its configuration, and creates ``AIRFLOW_HOME``, the first time it is imported, so nothing
here or in the tests imports it at module level: the ``airflow_home`` fixture prepares the
environment first and the module fixtures import afterwards.
"""

from __future__ import annotations

import importlib
import os
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from streamhouse.orchestration.schedules import CONTROL_PLANE_POOL, DOCKER_TASKS_POOL

ROOT = Path(__file__).resolve().parents[2]
DAGS = ROOT / "airflow" / "dags"


@pytest.fixture(scope="session", autouse=True)
def airflow_home(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """Point Airflow at an empty home without examples, in unit-test mode, before it is imported."""
    home = tmp_path_factory.mktemp("airflow-home")
    patch = pytest.MonkeyPatch()
    patch.setenv("AIRFLOW_HOME", str(home))
    patch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    patch.setenv("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    # unit_tests.cfg turns cron strings into CronDataIntervalTimetable; production (compose) keeps
    # Airflow 3's CronTriggerTimetable, so the tests parse the DAGs as production does.
    patch.setenv("AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS", "False")
    patch.syspath_prepend(str(DAGS))
    pytest.importorskip("airflow")
    yield home
    patch.undo()


@pytest.fixture(scope="session")
def operators(airflow_home: Path) -> ModuleType:
    """``streamhouse_common.operators``, imported once Airflow is configured."""
    return importlib.import_module("streamhouse_common.operators")


@pytest.fixture(scope="session")
def assets(airflow_home: Path) -> ModuleType:
    """``streamhouse_common.assets``, imported once Airflow is configured."""
    return importlib.import_module("streamhouse_common.assets")


@pytest.fixture(scope="session")
def dagbag(airflow_home: Path) -> Iterator[Any]:
    """The DAG folder parsed as the DAG processor does: without any ``STREAMHOUSE_*`` variable.

    ``known_pools`` turns a task in a pool that ``init.sh`` does not create into a DAG warning.
    """
    from airflow.dag_processing.dagbag import DagBag

    patch = pytest.MonkeyPatch()
    for name in list(os.environ):
        if name.startswith("STREAMHOUSE_"):
            patch.delenv(name)
    try:
        yield DagBag(
            dag_folder=str(DAGS),
            known_pools={"default_pool", CONTROL_PLANE_POOL, DOCKER_TASKS_POOL},
        )
    finally:
        patch.undo()
