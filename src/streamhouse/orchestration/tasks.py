"""What the Airflow tasks do with the control plane, testable without Airflow.

Each DAG task is a thin ``@task`` over one of these functions and a client from
:meth:`ControlClient.from_env`. Errors propagate so that Airflow marks the attempt failed and
retries it: a :class:`ControlPlaneBusy` (another operation is running) is never a success.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from typing import Any, Literal

from streamhouse.orchestration.control_client import (
    ControlClient,
    ControlPlaneError,
    ControlResponse,
)
from streamhouse.orchestration.schedules import OPERATION_HTTP_TIMEOUTS

Operation = Literal["optimize", "vacuum", "retention", "backfill", "compact"]

_log = logging.getLogger(__name__)


def run_operation(client: ControlClient, op: Operation, **params: int) -> dict[str, Any]:
    """Run ``op`` on the control plane and return the body of its 200.

    ``params`` are the operation's own (``retain_hours`` for ``vacuum``, ``hours`` for
    ``backfill``); one it does not take is a :class:`TypeError`. The HTTP timeout is
    :data:`~streamhouse.orchestration.schedules.OPERATION_HTTP_TIMEOUTS` of ``op``.
    :class:`ControlPlaneBusy` and :class:`ControlPlaneError` pass through.
    """
    calls: Mapping[str, Callable[..., ControlResponse]] = {
        "optimize": client.optimize,
        "vacuum": client.vacuum,
        "retention": client.retention,
        "backfill": client.backfill,
        "compact": client.compact,
    }
    if op not in calls:
        raise ValueError(f"unknown control plane operation {op!r}; expected one of {sorted(calls)}")
    return calls[op](**params, timeout_s=OPERATION_HTTP_TIMEOUTS[op]).body


def driver_ready(client: ControlClient) -> bool:
    """Whether every query of the driver is up and healthy: the sensor before an operation.

    ``True`` only on a 200 of ``/health``. A 503 (still starting, or a query unhealthy) and a
    network error (the driver is restarting) are ``False``, so the sensor keeps polling; any other
    answer, such as a 401 from a wrong token, raises because waiting would not fix it.
    """
    try:
        response = client.health()
    except ControlPlaneError as error:
        if error.status is not None:
            raise
        _log.warning("the driver is not reachable yet: %s", error)
        return False
    return response.status == 200


def require_healthy(client: ControlClient) -> dict[str, Any]:
    """Return the ``/health`` body of a healthy driver; raise naming the unhealthy queries."""
    response = client.health()
    if response.status == 200:
        return response.body
    raise ControlPlaneError(
        f"the streaming driver is unhealthy: {_unhealthy(response.body)}",
        status=response.status,
        body=response.body,
    )


def _unhealthy(body: Mapping[str, Any]) -> str:
    """The unhealthy queries of a ``/health`` body, with their status message when there is one."""
    queries = body.get("queries")
    if not isinstance(queries, Mapping) or not queries:
        return "no query reported"
    parts = []
    for name, query in queries.items():
        if isinstance(query, Mapping) and query.get("healthy"):
            continue
        status = query.get("status") if isinstance(query, Mapping) else None
        message = status.get("message") if isinstance(status, Mapping) else None
        parts.append(f"{name} ({message})" if message else str(name))
    return ", ".join(parts)
