"""What every streamhouse DAG shares: schedule from ``schedules``, no catch-up, one run at a time.

:func:`streamhouse_dag` builds the DAG of a ``dag_id`` of
:data:`~streamhouse.orchestration.schedules.DAG_SCHEDULES`, so a schedule only changes there.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.sdk import DAG, Asset

from streamhouse.orchestration.schedules import DAG_SCHEDULES
from streamhouse_common.assets import GOLD, SILVER

#: First logical date of the scheduled DAGs; with ``catchup=False`` only the latest run happens.
START_DATE = datetime(2026, 11, 1, tzinfo=UTC)

#: Assets a DAG can be scheduled on with ``"asset:<name>"``.
ASSETS: dict[str, Asset] = {asset.name: asset for asset in (SILVER, GOLD)}


def default_args() -> dict[str, Any]:
    """Arguments of every task unless it sets its own: four retries, ten minutes apart."""
    return {"owner": "streamhouse", "retries": 4, "retry_delay": timedelta(minutes=10)}


def _schedule(dag_id: str) -> str | list[Asset] | None:
    schedule = DAG_SCHEDULES[dag_id]
    if schedule is None or not schedule.startswith("asset:"):
        return schedule
    name = schedule.removeprefix("asset:")
    if name not in ASSETS:
        raise ValueError(f"{dag_id}: unknown asset {name!r}; expected one of {sorted(ASSETS)}")
    return [ASSETS[name]]


def streamhouse_dag(dag_id: str, *, layer: str, doc_md: str, **kwargs: Any) -> DAG:
    """The DAG ``dag_id`` on its schedule, tagged ``["streamhouse", layer]``, never catching up."""
    return DAG(
        dag_id,
        schedule=_schedule(dag_id),
        start_date=START_DATE,
        catchup=False,
        max_active_runs=1,
        default_args=default_args(),
        tags=["streamhouse", layer],
        doc_md=doc_md,
        **kwargs,
    )
