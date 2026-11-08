"""The control-plane tasks of the DAGs: wait for the driver, then run one operation.

The client is built by :meth:`ControlClient.from_env` inside each task, when it runs: the DAG
processor parses the DAGs without the token. Errors propagate, so a 409 (another operation is
running) fails the attempt and Airflow retries it later.
"""

from __future__ import annotations

from typing import Any

from airflow.sdk import Asset, XComArg, task

from streamhouse.orchestration.control_client import ControlClient
from streamhouse.orchestration.schedules import CONTROL_PLANE_POOL, OPERATION_TIMEOUTS
from streamhouse.orchestration.tasks import Operation, driver_ready, run_operation

#: How often (seconds) the sensor asks ``/health`` and how long it waits before failing the run.
DRIVER_POKE_INTERVAL_S = 60
DRIVER_WAIT_TIMEOUT_S = 900


@task.sensor(
    task_id="wait_for_driver",
    poke_interval=DRIVER_POKE_INTERVAL_S,
    timeout=DRIVER_WAIT_TIMEOUT_S,
    mode="reschedule",
)
def wait_for_driver() -> bool:
    """Wait until every query of the driver is healthy (a 503 or no answer keeps waiting)."""
    return driver_ready(ControlClient.from_env())


def operation(
    op: Operation, *, task_id: str, outlets: list[Asset] | None = None, **params: int
) -> XComArg:
    """A task that runs ``op`` on the control plane, alone (pool ``control_plane``) and bounded.

    Its ``execution_timeout`` is ``OPERATION_TIMEOUTS[op]``; the HTTP client gives up five
    minutes earlier (``run_operation``). The task's XCom is the body of the 200.
    """

    def run() -> dict[str, Any]:
        return run_operation(ControlClient.from_env(), op, **params)

    run.__name__ = task_id
    run.__doc__ = f"Run ``{op}`` on the control plane of the streaming driver."
    return task(
        task_id=task_id,
        pool=CONTROL_PLANE_POOL,
        execution_timeout=OPERATION_TIMEOUTS[op],
        outlets=outlets or [],
    )(run)()
