"""Run dbt in-process on the Gold project with the environment its profiles and sources read.

``dbt/profiles.yml`` and ``dbt/models/staging/_sources.yml`` take every location from
``STREAMHOUSE_DBT_*`` variables and the S3 credentials from ``DBT_ENV_SECRET_STREAMHOUSE_S3_*``
(:func:`dbt_environment`): dbt scrubs the values of ``DBT_ENV_SECRET_*`` variables from its logs and
error messages. :func:`build_gold` sets them in ``os.environ`` only while dbt runs, then puts back
what was there: the S3 credentials never stay in the process environment, and nothing here prints
or logs them.
"""

from __future__ import annotations

import os
import signal
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from dbt.cli.main import dbtRunner

from streamhouse.config import S3Settings
from streamhouse.logging import get_logger

_log = get_logger(__name__)

#: The prefix dbt scrubs from its output: the variables that carry a credential start with it.
SECRET_PREFIX = "DBT_ENV_SECRET_"  # noqa: S105 - a variable-name prefix, not a secret
#: The reference prefix of the ``ci`` fixtures (``tests/fixtures/lakehouse/reference``).
DEFAULT_REFERENCE_PREFIX = "reference"

#: Where dbt writes its compiled project and its logs, when set (the image points both at its
#: tmpfs, /tmp/dbt/...); otherwise ``target/`` and ``logs/`` inside the project.
TARGET_PATH_ENV = "DBT_TARGET_PATH"
LOG_PATH_ENV = "DBT_LOG_PATH"


def dbt_environment(
    s3: S3Settings | None,
    lakehouse_uri: str,
    aggregates_uri: str,
    external_root: str,
    extension_directory: str,
    *,
    reference_prefix: str = DEFAULT_REFERENCE_PREFIX,
) -> dict[str, str]:
    """The variables the profiles and the sources read.

    ``lakehouse_uri`` is the root the reference is read under (``s3://<lakehouse>`` or a local
    directory), ``reference_prefix`` the directory of its tables, ``aggregates_uri`` the root of
    the Delta aggregates (``s3://<streaming bucket>``, which is not the lakehouse bucket unless
    both settings say so), ``external_root`` where the ``external`` marts are written, and
    ``extension_directory`` DuckDB's (empty: its default). With ``s3``, the secret of the ``prod``
    target: the endpoint without its scheme and ``use_ssl`` from the scheme, as
    :func:`streamhouse.lakehouse.duck.connect` does, and the two credentials under
    :data:`SECRET_PREFIX`.
    """
    environ = {
        "STREAMHOUSE_DBT_LAKEHOUSE_URI": lakehouse_uri,
        "STREAMHOUSE_DBT_AGGREGATES_URI": aggregates_uri,
        "STREAMHOUSE_DBT_REFERENCE_PREFIX": reference_prefix,
        "STREAMHOUSE_DBT_EXTERNAL_ROOT": external_root,
        "STREAMHOUSE_DBT_EXTENSION_DIRECTORY": extension_directory,
    }
    if s3 is not None:
        endpoint = urlsplit(s3.endpoint)
        environ |= {
            "STREAMHOUSE_DBT_S3_ENDPOINT": endpoint.netloc,
            "STREAMHOUSE_DBT_S3_USE_SSL": "true" if endpoint.scheme == "https" else "false",
            "STREAMHOUSE_DBT_S3_REGION": s3.region,
            f"{SECRET_PREFIX}STREAMHOUSE_S3_KEY_ID": s3.access_key.get_secret_value(),
            f"{SECRET_PREFIX}STREAMHOUSE_S3_SECRET": s3.secret_key.get_secret_value(),
        }
    return environ


@contextmanager
def _applied(environ: Mapping[str, str]) -> Iterator[None]:
    """``environ`` in ``os.environ`` for the block; afterwards each key is as it was."""
    previous = {name: os.environ.get(name) for name in environ}
    try:
        os.environ.update(environ)
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@contextmanager
def _sigterm_interrupts() -> Iterator[None]:
    """A SIGTERM raises ``KeyboardInterrupt`` for the block, as Ctrl+C does; then the old handler.

    In a task container ``streamhouse`` is PID 1, and PID 1 ignores a signal it does not handle:
    ``docker stop`` (Airflow killing the task) would wait out its grace period while dbt kept
    writing. dbt treats the interrupt like Ctrl+C: it cancels its connections and stops.
    """
    previous = signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def build_gold(
    *,
    target: Literal["prod", "ci"],
    select: str | None = None,
    project_dir: Path,
    environ: Mapping[str, str],
) -> int:
    """``dbt build`` of the project on ``target`` (only ``select``, if given); 0 if it succeeded.

    ``profiles.yml`` lives in the project directory. dbt prints its own progress; on failure only
    the type of dbt's error is logged, never its text nor the environment.
    """
    target_path = os.environ.get(TARGET_PATH_ENV) or str(project_dir / "target")
    log_path = os.environ.get(LOG_PATH_ENV) or str(project_dir / "logs")
    args = [
        "build",
        "--target",
        target,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target-path",
        target_path,
        "--log-path",
        log_path,
    ]
    if select is not None:
        args += ["--select", select]
    with _applied(environ), _sigterm_interrupts():
        result = dbtRunner().invoke(args)
    if result.success:
        return 0
    error = type(result.exception).__name__ if result.exception is not None else "NodesFailed"
    _log.error("gold_build_failed", target=target, error=error)
    return 1
