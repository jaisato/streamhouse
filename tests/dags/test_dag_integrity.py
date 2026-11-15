"""Integrity of the DAG folder: it parses with no environment and every decision is the agreed one.

The DAG processor parses the folder without the scheduler's environment, so the bag is built
with every ``STREAMHOUSE_*`` variable removed. Schedules, pools and timeouts are read from
:mod:`streamhouse.orchestration.schedules`, the single source of the decisions.
"""

from __future__ import annotations

import ast
import copy
import importlib
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from streamhouse.orchestration.schedules import (
    CONTROL_PLANE_POOL,
    DAG_SCHEDULES,
    DOCKER_TASKS_POOL,
    OPERATION_TIMEOUTS,
    RECONCILE_DEFAULT_PRODUCER_ID,
)

DAGS = Path(__file__).resolve().parents[2] / "airflow" / "dags"
COMMON = DAGS / "streamhouse_common"
DAG_FILES = sorted(DAGS.glob("*.py"))
COMMON_FILES = sorted(COMMON.glob("*.py"))

#: The tasks that POST to the control plane, by ``(dag_id, task_id)``, and their operation.
CONTROL_TASKS = {
    ("streaming_backfill", "backfill_late_events"): "backfill",
    ("lakehouse_compaction_hourly", "compact_recent_partitions"): "compact",
    ("lakehouse_maintenance_daily", "apply_retention"): "retention",
    ("lakehouse_maintenance_daily", "optimize_tables"): "optimize",
    ("lakehouse_vacuum_weekly", "vacuum_tables"): "vacuum",
}
#: The tasks that only read the control plane (``GET /health``).
READ_ONLY_TASKS = {
    ("streaming_backfill", "wait_for_driver"),
    ("lakehouse_compaction_hourly", "wait_for_driver"),
    ("lakehouse_maintenance_daily", "wait_for_driver"),
    ("lakehouse_vacuum_weekly", "wait_for_driver"),
    ("streaming_health", "check_health"),
    ("streaming_health", "notify_if_unhealthy"),
}
#: Leaf markers that execute in-process in the scheduler without a worker or pool slot.
EMPTY_TASKS = {
    ("streaming_health", "health_ok"),
}
#: The tasks that start a container in the application image.
DOCKER_TASKS = {
    ("orchestration_smoke", "app_image_version"),
    ("lakehouse_reconcile", "reconcile_run"),
    ("silver_to_gold_dbt", "dbt_build"),
    ("quality_gx", "validate_layers"),
    ("art10_bias_report", "art10_report"),
    ("portability_sweep", "sweep"),
}

#: The layer each DAG is tagged with, besides ``streamhouse``.
LAYERS = {
    "streaming_health": "streaming",
    "streaming_backfill": "silver",
    "lakehouse_compaction_hourly": "lakehouse",
    "lakehouse_maintenance_daily": "lakehouse",
    "lakehouse_vacuum_weekly": "lakehouse",
    "orchestration_smoke": "orchestration",
    "lakehouse_reconcile": "lakehouse",
    "silver_to_gold_dbt": "gold",
    "quality_gx": "quality",
    "art10_bias_report": "quality",
    "portability_sweep": "portability",
}

#: Expected ``upstream → downstream`` edges of each DAG.
EDGES = {
    "streaming_health": {
        ("check_health", "notify_if_unhealthy"),
        ("check_health", "health_ok"),
    },
    "streaming_backfill": {("wait_for_driver", "backfill_late_events")},
    "lakehouse_compaction_hourly": {("wait_for_driver", "compact_recent_partitions")},
    "lakehouse_maintenance_daily": {
        ("wait_for_driver", "apply_retention"),
        ("apply_retention", "optimize_tables"),
    },
    "lakehouse_vacuum_weekly": {("wait_for_driver", "vacuum_tables")},
    "orchestration_smoke": set(),
    "lakehouse_reconcile": set(),
    "silver_to_gold_dbt": set(),
    "quality_gx": set(),
    "art10_bias_report": set(),
    "portability_sweep": set(),
}


def _dag(dagbag: Any, dag_id: str) -> Any:
    return dagbag.dags[dag_id]


def _all_tasks(dagbag: Any) -> dict[tuple[str, str], Any]:
    return {(dag.dag_id, task.task_id): task for dag in dagbag.dags.values() for task in dag.tasks}


# --- Parsing -----------------------------------------------------------------------------------


def test_the_dag_folder_parses_without_errors_or_warnings(dagbag: Any) -> None:
    assert dagbag.import_errors == {}
    assert [(w.dag_id, w.message) for w in dagbag.dag_warnings] == []


def test_the_dags_are_exactly_the_scheduled_ones(dagbag: Any) -> None:
    assert set(dagbag.dag_ids) == set(DAG_SCHEDULES)


def test_the_shared_package_is_not_parsed_as_dags(dagbag: Any) -> None:
    files = {Path(dag.fileloc).parent for dag in dagbag.dags.values()}

    assert files == {DAGS}


# --- Schedules ---------------------------------------------------------------------------------


def _asset_names(condition: Any) -> set[str]:
    """Names of the assets in an asset condition (an asset, or nested ``AssetAll``/``AssetAny``)."""
    if hasattr(condition, "objects"):
        return set().union(*(_asset_names(child) for child in condition.objects))
    return {condition.name}


def assert_schedule(dag: Any, expected: str | None) -> None:
    """Check that ``dag`` runs on ``expected``: cron, ``None`` (manual) or ``"asset:<name>"``."""
    timetable = type(dag.timetable).__name__
    if expected is None:
        assert dag.schedule is None
        assert timetable == "NullTimetable"
    elif expected.startswith("asset:"):
        assert timetable == "AssetTriggeredTimetable"
        assert _asset_names(dag.timetable.asset_condition) == {expected.removeprefix("asset:")}
    else:
        assert dag.schedule == expected
        # Production's timetable (AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS=False in compose).
        assert timetable == "CronTriggerTimetable"


@pytest.mark.parametrize("dag_id", sorted(DAG_SCHEDULES))
def test_each_dag_runs_on_its_schedule(dagbag: Any, dag_id: str) -> None:
    assert_schedule(_dag(dagbag, dag_id), DAG_SCHEDULES[dag_id])


def test_the_schedule_check_understands_asset_triggered_dags(airflow_home: Path) -> None:
    from airflow.sdk import DAG, Asset

    with DAG("on_silver", schedule=[Asset(name="silver", uri="s3://lakehouse/silver")]) as dag:
        pass

    assert_schedule(dag, "asset:silver")
    with pytest.raises(AssertionError):
        assert_schedule(dag, "asset:gold")
    with pytest.raises(AssertionError):
        assert_schedule(dag, None)


def test_the_dag_factory_turns_an_asset_schedule_into_that_asset(
    airflow_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    defaults = importlib.import_module("streamhouse_common.defaults")
    monkeypatch.setattr(defaults, "DAG_SCHEDULES", {"on_silver": "asset:silver"})

    dag = defaults.streamhouse_dag("on_silver", layer="gold", doc_md="Prueba.")

    assert_schedule(dag, "asset:silver")


def test_the_dag_factory_rejects_an_unknown_asset(
    airflow_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    defaults = importlib.import_module("streamhouse_common.defaults")
    monkeypatch.setattr(defaults, "DAG_SCHEDULES", {"on_bronze": "asset:bronze"})

    with pytest.raises(ValueError, match="bronze"):
        defaults.streamhouse_dag("on_bronze", layer="gold", doc_md="Prueba.")


# --- DAG settings ------------------------------------------------------------------------------


@pytest.mark.parametrize("dag_id", sorted(DAG_SCHEDULES))
def test_each_dag_never_catches_up_nor_overlaps_and_is_documented(dagbag: Any, dag_id: str) -> None:
    dag = _dag(dagbag, dag_id)

    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert set(dag.tags) == {"streamhouse", LAYERS[dag_id]}
    assert dag.doc_md
    assert dag.default_args == {
        "owner": "streamhouse",
        "retries": 4,
        "retry_delay": timedelta(minutes=10),
    }


@pytest.mark.parametrize("dag_id", sorted(DAG_SCHEDULES))
def test_each_dag_has_the_agreed_tasks_and_order(dagbag: Any, dag_id: str) -> None:
    dag = _dag(dagbag, dag_id)
    edges = {(task.task_id, down) for task in dag.tasks for down in task.downstream_task_ids}

    assert edges == EDGES[dag_id]


def test_every_task_is_classified(dagbag: Any) -> None:
    assert set(_all_tasks(dagbag)) == (
        set(CONTROL_TASKS) | READ_ONLY_TASKS | EMPTY_TASKS | DOCKER_TASKS
    )


# --- Tasks -------------------------------------------------------------------------------------


@pytest.mark.parametrize(("key", "op"), sorted(CONTROL_TASKS.items()))
def test_control_plane_operations_take_the_pool_and_timeout_of_their_operation(
    dagbag: Any, key: tuple[str, str], op: str
) -> None:
    task = _all_tasks(dagbag)[key]

    assert task.pool == CONTROL_PLANE_POOL
    assert task.execution_timeout == OPERATION_TIMEOUTS[op]
    assert task.retries == 4
    assert task.retry_delay == timedelta(minutes=10)
    assert task.owner == "streamhouse"


def test_the_backfill_updates_silver(dagbag: Any, assets: ModuleType) -> None:
    task = _all_tasks(dagbag)[("streaming_backfill", "backfill_late_events")]

    assert task.outlets == [assets.SILVER]


@pytest.mark.parametrize(
    "key", sorted(key for key in READ_ONLY_TASKS if key[1] == "wait_for_driver")
)
def test_the_driver_sensors_reschedule_every_minute_for_fifteen_minutes(
    dagbag: Any, key: tuple[str, str]
) -> None:
    task = _all_tasks(dagbag)[key]

    assert task.mode == "reschedule"
    assert task.poke_interval == 60
    assert task.timeout == 900
    assert task.pool != CONTROL_PLANE_POOL


def test_the_health_check_retries_twice_quickly(dagbag: Any) -> None:
    dag = _dag(dagbag, "streaming_health")
    task = _all_tasks(dagbag)[("streaming_health", "check_health")]
    notify = _all_tasks(dagbag)[("streaming_health", "notify_if_unhealthy")]
    ok = _all_tasks(dagbag)[("streaming_health", "health_ok")]

    assert task.retries == 2
    assert task.retry_delay == timedelta(minutes=2)
    assert task.execution_timeout == timedelta(minutes=1)
    assert task.pool != CONTROL_PLANE_POOL
    assert notify.trigger_rule == "one_failed"
    assert notify.retries == 0
    assert notify.execution_timeout == timedelta(minutes=1)
    assert notify.pool != CONTROL_PLANE_POOL
    assert ok.inherits_from_empty_operator is True
    assert ok.trigger_rule == "all_success"
    assert ok.retries == 0
    assert ok.pool != CONTROL_PLANE_POOL
    assert "API" in dag.doc_md


def test_streaming_health_preserves_failed_dagrun_state_when_notifier_succeeds(
    dagbag: Any,
) -> None:
    from typing import NamedTuple

    from airflow.models.dagrun import DagRun
    from airflow.utils.state import State, TaskInstanceState

    class _FakeTI(NamedTuple):
        task_id: str
        state: object

    dag = _dag(dagbag, "streaming_health")
    dagrun = DagRun()

    healthy_leaves = dagrun._tis_for_dagrun_state(
        dag=dag,
        tis=[
            _FakeTI("check_health", TaskInstanceState.SUCCESS),
            _FakeTI("notify_if_unhealthy", TaskInstanceState.SKIPPED),
            _FakeTI("health_ok", TaskInstanceState.SUCCESS),
        ],
    )
    assert healthy_leaves
    assert all(ti.state in State.success_states for ti in healthy_leaves)
    assert not any(ti.state in State.failed_states for ti in healthy_leaves)

    unhealthy_leaves = dagrun._tis_for_dagrun_state(
        dag=dag,
        tis=[
            _FakeTI("check_health", TaskInstanceState.FAILED),
            _FakeTI("notify_if_unhealthy", TaskInstanceState.SUCCESS),
            _FakeTI("health_ok", TaskInstanceState.UPSTREAM_FAILED),
        ],
    )
    assert any(ti.state in State.failed_states for ti in unhealthy_leaves)


def test_every_docker_task_is_the_restricted_operator_in_its_pool(
    dagbag: Any, operators: ModuleType
) -> None:
    from airflow.providers.docker.operators.docker import DockerOperator

    tasks = _all_tasks(dagbag)
    docker = {key for key, task in tasks.items() if isinstance(task, DockerOperator)}

    assert docker == DOCKER_TASKS
    for key in DOCKER_TASKS:
        assert isinstance(tasks[key], operators.StreamhouseDockerOperator)
        assert tasks[key].pool == DOCKER_TASKS_POOL
        assert tasks[key].execution_timeout is not None


def test_only_control_plane_operations_use_its_pool(dagbag: Any) -> None:
    in_pool = {key for key, task in _all_tasks(dagbag).items() if task.pool == CONTROL_PLANE_POOL}

    assert in_pool == set(CONTROL_TASKS)


def test_the_smoke_task_prints_the_image_version(dagbag: Any) -> None:
    task = _all_tasks(dagbag)[("orchestration_smoke", "app_image_version")]

    assert task.command == ["--version"]
    assert task.do_xcom_push is True


# --- silver_to_gold_dbt ------------------------------------------------------------------------


def test_gold_is_rebuilt_whenever_the_backfill_updates_silver(dagbag: Any) -> None:
    dag = _dag(dagbag, "silver_to_gold_dbt")

    assert DAG_SCHEDULES["silver_to_gold_dbt"] == "asset:silver"
    assert_schedule(dag, "asset:silver")
    # The asset the backfill lists in its outlets is the very one that triggers the rebuild.
    backfill = _all_tasks(dagbag)[("streaming_backfill", "backfill_late_events")]
    emitted = {asset.name for asset in backfill.outlets}
    assert _asset_names(dag.timetable.asset_condition) == emitted


def test_the_gold_task_runs_the_prod_dbt_build_in_a_container_and_updates_gold(
    dagbag: Any, assets: ModuleType, operators: ModuleType
) -> None:
    task = _all_tasks(dagbag)[("silver_to_gold_dbt", "dbt_build")]

    assert isinstance(task, operators.StreamhouseDockerOperator)
    assert task.command == ["gold", "build", "--target", "prod"]
    assert task.pool == DOCKER_TASKS_POOL
    assert task.retries == 2
    assert task.retry_delay == timedelta(minutes=10)
    assert task.execution_timeout == timedelta(minutes=45)
    assert task.outlets == [assets.GOLD]
    assert task.do_xcom_push is False


# --- quality_gx and art10_bias_report ------------------------------------------------------------


#: The ``--date`` of both quality DAGs. A manual run has no logical date unless asked for one
#: (``airflow dags trigger`` and the API default to none), so ``ds`` does not exist in its context.
YESTERDAY = "{{ macros.ds_add((dag_run.logical_date or dag_run.run_after) | ds, -1) }}"


def _render_yesterday(
    dag: Any,
    argument: str,
    logical_date: datetime | None,
    run_after: datetime = datetime(2026, 11, 8, 12, 0, tzinfo=UTC),
) -> str:
    """``argument`` as Airflow renders it; there is no ``ds`` in the context on purpose."""
    from airflow.sdk.execution_time import macros

    dag_run = SimpleNamespace(logical_date=logical_date, run_after=run_after)
    rendered: str = (
        dag.get_template_env().from_string(argument).render(dag_run=dag_run, macros=macros)
    )
    return rendered


def _utc(iso_day: str) -> datetime:
    return datetime.fromisoformat(f"{iso_day}T04:00:00+00:00")


def test_the_validation_task_checks_every_layer_for_yesterday(
    dagbag: Any, operators: ModuleType
) -> None:
    dag = _dag(dagbag, "quality_gx")
    task = _all_tasks(dagbag)[("quality_gx", "validate_layers")]

    assert isinstance(task, operators.StreamhouseDockerOperator)
    assert task.command == [
        "quality",
        "validate",
        "--layer",
        "all",
        "--date",
        YESTERDAY,
    ]
    assert [_render_yesterday(dag, part, _utc("2026-11-08")) for part in task.command] == [
        "quality",
        "validate",
        "--layer",
        "all",
        "--date",
        "2026-11-07",
    ]
    assert task.pool == DOCKER_TASKS_POOL
    assert task.retries == 2
    assert task.retry_delay == timedelta(minutes=10)
    assert task.execution_timeout == timedelta(minutes=45)
    assert task.outlets == []
    assert task.do_xcom_push is False
    assert "command" in task.template_fields


def test_the_report_task_fails_on_a_breach_and_never_retries(
    dagbag: Any, operators: ModuleType
) -> None:
    dag = _dag(dagbag, "art10_bias_report")
    task = _all_tasks(dagbag)[("art10_bias_report", "art10_report")]

    assert isinstance(task, operators.StreamhouseDockerOperator)
    assert task.command == [
        "quality",
        "art10-report",
        "--date",
        YESTERDAY,
        "--fail-on-breach",
    ]
    assert [_render_yesterday(dag, part, _utc("2026-11-08")) for part in task.command] == [
        "quality",
        "art10-report",
        "--date",
        "2026-11-07",
        "--fail-on-breach",
    ]
    assert task.pool == DOCKER_TASKS_POOL
    assert task.retries == 0
    assert task.execution_timeout == timedelta(minutes=30)
    assert task.do_xcom_push is False


def test_the_day_rolls_over_the_month_and_the_year(dagbag: Any) -> None:
    dag = _dag(dagbag, "quality_gx")

    argument = _all_tasks(dagbag)[("quality_gx", "validate_layers")].command[-1]

    assert _render_yesterday(dag, argument, _utc("2026-12-01")) == "2026-11-30"
    assert _render_yesterday(dag, argument, _utc("2027-01-01")) == "2026-12-31"


@pytest.mark.parametrize(
    ("dag_id", "task_id"),
    [("quality_gx", "validate_layers"), ("art10_bias_report", "art10_report")],
)
def test_a_manual_run_without_a_logical_date_uses_the_day_before_it_was_triggered(
    dagbag: Any, dag_id: str, task_id: str
) -> None:
    # What `airflow dags trigger <dag>` creates: no logical date, so no `ds` in the task context.
    dag = _dag(dagbag, dag_id)
    command = _all_tasks(dagbag)[(dag_id, task_id)].command
    argument = command[command.index("--date") + 1]

    assert _render_yesterday(dag, argument, None) == "2026-11-07"
    assert (
        _render_yesterday(dag, argument, None, run_after=datetime(2027, 1, 1, 0, 30, tzinfo=UTC))
        == "2026-12-31"
    )


def test_the_quality_dags_are_documented_in_spanish_and_staggered(dagbag: Any) -> None:
    gx, report = _dag(dagbag, "quality_gx"), _dag(dagbag, "art10_bias_report")

    assert "Great Expectations" in gx.doc_md
    assert "Art. 10" in report.doc_md
    assert (gx.schedule, report.schedule) == ("0 4 * * *", "30 4 * * *")


# --- portability_sweep -------------------------------------------------------------------------


def test_the_sweep_runs_the_api_sweep_hourly_with_two_retries_and_ten_minutes(
    dagbag: Any,
) -> None:
    dag = _dag(dagbag, "portability_sweep")
    task = dag.get_task("sweep")

    assert [t.task_id for t in dag.tasks] == ["sweep"]
    assert_schedule(dag, "15 * * * *")
    assert task.command == ["api", "sweep", "--json"]
    assert task.pool == DOCKER_TASKS_POOL
    assert task.retries == 2
    # Its doc_md and docs/orchestration.md say ten minutes between them: today the default of
    # every DAG, pinned here so that a new default does not leave both wrong unnoticed.
    assert task.retry_delay == timedelta(minutes=10)
    assert task.execution_timeout == timedelta(minutes=10)
    assert dag.max_active_runs == 1
    assert dag.catchup is False


def test_the_sweep_is_documented_in_spanish_and_points_to_the_runbook(dagbag: Any) -> None:
    doc = _dag(dagbag, "portability_sweep").doc_md

    assert "ancla" in doc
    assert "docs/api.md" in doc


# --- lakehouse_reconcile -----------------------------------------------------------------------


def _reconcile(dagbag: Any) -> tuple[Any, Any]:
    dag = _dag(dagbag, "lakehouse_reconcile")
    return dag, dag.get_task("reconcile_run")


def _render(dag: Any, task: Any, **conf: str) -> str:
    params = copy.deepcopy(dag.params)
    params.update(conf)
    rendered: str = (
        dag.get_template_env().from_string(task.command).render(params=params.validate())
    )
    return rendered


def test_the_reconcile_task_runs_once_and_pushes_its_json(dagbag: Any) -> None:
    _, task = _reconcile(dagbag)

    assert task.retries == 0
    assert task.execution_timeout == timedelta(minutes=15)
    assert task.do_xcom_push is True
    assert "command" in task.template_fields


def test_the_reconcile_command_without_a_manifest_uses_the_default_one(dagbag: Any) -> None:
    dag, task = _reconcile(dagbag)

    assert _render(dag, task, run_id="run-1") == (
        f"lakehouse reconcile --run-id run-1 --producer-id {RECONCILE_DEFAULT_PRODUCER_ID} --json"
    )


def test_the_reconcile_command_passes_the_manifest_and_producer_when_given(dagbag: Any) -> None:
    dag, task = _reconcile(dagbag)

    rendered = _render(
        dag, task, run_id="run-1", producer_id="other", manifest="s3://lakehouse/manifests"
    )

    assert rendered == (
        "lakehouse reconcile --run-id run-1 --producer-id other "
        "--manifest s3://lakehouse/manifests --json"
    )


@pytest.mark.parametrize(
    "conf",
    [
        {},
        {"run_id": ""},
        {"run_id": "run 1"},
        {"run_id": "run-1;rm"},
        {"run_id": "--json"},
        {"run_id": "-x"},
        {"run_id": "run-1", "producer_id": "-x"},
        {"run_id": "run-1", "producer_id": "a b"},
        {"run_id": "run-1", "manifest": "--late-cutoff"},
        {"run_id": "run-1", "manifest": "relative/path"},
        {"run_id": "run-1", "manifest": "s3://bucket/$(id)"},
    ],
    ids=str,
)
def test_the_reconcile_params_reject_values_that_are_not_plain_names(
    dagbag: Any, conf: dict[str, str]
) -> None:
    from airflow.sdk.exceptions import ParamValidationError

    dag, task = _reconcile(dagbag)

    with pytest.raises(ParamValidationError):
        _render(dag, task, **conf)


# --- What the DAG modules may import and do while parsing ----------------------------------------

STDLIB = sys.stdlib_module_names | {"__future__"}
#: Packages (with their submodules) a DAG module may import besides the stdlib.
ALLOWED_PACKAGES = (
    "airflow.sdk",
    "airflow.providers",
    "streamhouse_common",
    "streamhouse.orchestration",
)


def _imported_modules(path: Path) -> list[str]:
    modules = []
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f"{path.name}: relative import"
            assert node.module is not None
            modules.append(node.module)
    return modules


def _allowed(module: str) -> bool:
    if module.split(".")[0] in STDLIB:
        return True
    return any(
        module.startswith(f"{package}.") or (module == package and package != "airflow.providers")
        for package in ALLOWED_PACKAGES
    )


@pytest.mark.parametrize("path", DAG_FILES + COMMON_FILES, ids=lambda path: path.name)
def test_dag_modules_import_only_the_stdlib_the_task_sdk_and_orchestration(path: Path) -> None:
    # The Airflow image installs streamhouse with --no-deps: only streamhouse.orchestration works.
    rejected = [module for module in _imported_modules(path) if not _allowed(module)]

    assert rejected == []


@pytest.mark.parametrize(
    ("module", "allowed"),
    [
        ("datetime", True),
        ("airflow.sdk", True),
        ("airflow.sdk.definitions.param", True),
        ("airflow.providers.docker.operators.docker", True),
        ("streamhouse_common.operators", True),
        ("streamhouse.orchestration.tasks", True),
        ("airflow", False),
        ("airflow.models", False),
        ("airflow.operators.python", False),
        ("airflow.sdk_extra", False),
        ("streamhouse", False),
        ("streamhouse.config", False),
        ("streamhouse.orchestrationx", False),
        ("pydantic", False),
    ],
)
def test_the_import_rule(module: str, allowed: bool) -> None:
    assert _allowed(module) is allowed


class _ParseTimeVisitor(ast.NodeVisitor):
    """Collects what a module does outside function bodies, i.e. while it is being parsed."""

    def __init__(self) -> None:
        self.found: list[str] = []

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        for decorator in node.decorator_list:
            self.visit(decorator)

    visit_AsyncFunctionDef = visit_FunctionDef  # type: ignore[assignment]

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr in {"environ", "getenv", "from_env"}:
            self.found.append(f"line {node.lineno}: .{node.attr}")
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id in {"environ", "getenv"}:
            self.found.append(f"line {node.lineno}: {node.id}")


@pytest.mark.parametrize("path", DAG_FILES + COMMON_FILES, ids=lambda path: path.name)
def test_nothing_reads_the_environment_or_builds_a_client_while_parsing(path: Path) -> None:
    visitor = _ParseTimeVisitor()
    visitor.visit(ast.parse(path.read_text(), filename=str(path)))

    assert visitor.found == []
